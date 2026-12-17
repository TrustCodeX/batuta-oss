package main

import (
	"context"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type queueTransport struct {
	Mode     string `json:"mode"`
	Profile  string `json:"profile,omitempty"`
	Stream   string `json:"stream,omitempty"`
	Revision string `json:"revision,omitempty"`
}

func transportRoute(key string) wakeRoute {
	q, d, _ := strings.Cut(key, "@")
	return wakeRoute{q, d, "batuta.work." + strings.Replace(key, "@", ".", 1)}
}

func (s *Store) effectiveTransport(state *State, key string) queueTransport {
	if cfg, ok := state.QueueTransports[key]; ok {
		return cfg
	}
	if cfg, ok := s.transportDefaults[key]; ok {
		return cfg
	}
	return queueTransport{Mode: "http"}
}

func (s *Store) transportInfo(state *State, key string, profiles []string) Object {
	cfg := s.effectiveTransport(state, key)
	s.notificationMu.RLock()
	applied, ok := s.appliedTransports[key]
	s.notificationMu.RUnlock()
	_, override := state.QueueTransports[key]
	return Object{"current": cfg, "subject": transportRoute(key).subject, "profiles": profiles, "postgres": s.pg != nil,
		"override": override, "applied": applied == cfg || !ok && cfg.Mode == "http" && !override,
		"default": s.transportDefaults[key].Stream}
}

func checkWorkerStream(ctx context.Context, profile workerBroker, subject, stream string) (string, error) {
	nc, err := profile.connect(false)
	if err != nil {
		return "", problem(422, "Não foi possível conectar ao perfil NATS. Verifique a conexão e a credencial.")
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return "", problem(422, "JetStream indisponível.")
	}
	op, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	name, err := js.StreamNameBySubject(op, subject)
	if err != nil || !wakeToken.MatchString(name) || stream != "" && name != stream {
		return "", problem(422, "Confira o stream, o assunto e a permissão de consulta de streams no NATS.")
	}
	return name, nil
}

func (a *api) queueTransport(w http.ResponseWriter, r *http.Request) error {
	q, d, err := queueSelector(r)
	if err != nil {
		return err
	}
	key := queueKey(q, d)
	profiles, profileErr := workerBrokers()
	if r.Method == http.MethodGet {
		return a.showActive(w, func(st *State) any {
			return a.store.transportInfo(st, key, append([]string{}, slices.Sorted(maps.Keys(profiles))...))
		})
	}
	if a.store.pg == nil {
		return problem(409, "A configuração dinâmica requer PostgreSQL.")
	}
	var cfg queueTransport
	if err := decode(w, r, &cfg); err != nil {
		return err
	}
	switch cfg.Mode {
	case "http", "default":
		if cfg.Stream != "" || cfg.Profile != "" || r.Method == http.MethodPost {
			return problem(400, "Informe apenas o modo e a revisão.")
		}
	case "jetstream":
		profile, ok := profiles[cfg.Profile]
		discover := r.Method == http.MethodPost && cfg.Stream == ""
		if profileErr != nil || !ok || (!discover && !wakeToken.MatchString(cfg.Stream)) {
			return problem(400, "Escolha um perfil disponível e um nome de stream válido.")
		}
		stream, err := checkWorkerStream(r.Context(), profile, transportRoute(key).subject, cfg.Stream)
		if err != nil {
			return err
		}
		if r.Method == http.MethodPost {
			respond(w, 200, Object{"ok": true, "stream": stream})
			return nil
		}
	default:
		return problem(400, "Transporte inválido.")
	}
	err = a.store.updateActive(func(st *State) error {
		before := a.store.effectiveTransport(st, key)
		if before.Revision != cfg.Revision {
			return problem(409, "Outra alteração foi salva. Reabra a configuração.")
		}
		if st.QueueTransports == nil {
			st.QueueTransports = map[string]queueTransport{}
		}
		if cfg.Mode == "default" {
			if _, ok := st.QueueTransports[key]; !ok {
				return nil
			}
			delete(st.QueueTransports, key)
		} else {
			if before == cfg && before.Revision != "" {
				return nil
			}
			cfg.Revision = newID()
			st.QueueTransports[key] = cfg
		}
		all := maps.Clone(a.store.transportDefaults)
		if all == nil {
			all = map[string]queueTransport{}
		}
		maps.Copy(all, st.QueueTransports)
		count := 0
		for _, v := range all {
			if v.Mode == "jetstream" {
				count++
			}
		}
		if count > 32 || len(st.QueueTransports) > 1024 {
			return problem(409, "Limite de 32 filas JetStream ou 1024 configurações atingido.")
		}
		after := a.store.effectiveTransport(st, key)
		target := key
		if after.Mode == "jetstream" {
			target += " → " + after.Profile + "/" + after.Stream
		}
		st.audit(authenticatedPrincipal(r), "queue.transport."+cfg.Mode, "queue", target, "")
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, Object{"ok": true})
	return nil
}
