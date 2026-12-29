package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"net/http"
	"os"
	"regexp"
	"sort"
	"time"

	"trustcode.me/batuta/engine/rpc"
)

type settingScope struct {
	Workflow   string `json:"workflow"`
	Step       string `json:"step"`
	Credential string `json:"credential"`
	Kind       string `json:"kind"`
}

type settingInfo struct {
	settingScope
	ID      string    `json:"id"`
	Name    string    `json:"name"`
	Value   string    `json:"value,omitempty"`
	Updated time.Time `json:"updatedAt"`
}

type runtimeSetting struct {
	settingInfo
	Ciphertext []byte `json:"ciphertext,omitempty"`
}

var settingName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]{0,79}$`)

func settingsCipher() (cipher.AEAD, error) {
	key, err := base64.StdEncoding.DecodeString(os.Getenv("BATUTA_SETTINGS_KEY"))
	if err != nil || len(key) != 32 {
		return nil, problem(503, "configure BATUTA_SETTINGS_KEY com 32 bytes em base64")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func (a *api) listSettings(w http.ResponseWriter, r *http.Request) error {
	if authenticatedPrincipal(r).Role != "admin" {
		return problem(403, "apenas administradores")
	}
	_, keyErr := settingsCipher()
	return a.showActive(w, func(s *State) any {
		items := make([]settingInfo, 0, len(s.Settings))
		for _, v := range s.Settings {
			items = append(items, v.settingInfo)
		}
		sort.Slice(items, func(i, j int) bool { return items[i].Updated.After(items[j].Updated) })
		return Object{"items": items, "secretsEnabled": keyErr == nil}
	})
}

func (a *api) putSetting(w http.ResponseWriter, r *http.Request) error {
	actor := authenticatedPrincipal(r)
	if actor.Role != "admin" {
		return problem(403, "apenas administradores")
	}
	var req struct {
		settingScope
		Value string `json:"value"`
	}
	name := r.PathValue("name")
	if decode(w, r, &req) != nil || !settingName.MatchString(name) || !validName.MatchString(req.Workflow) || !validName.MatchString(req.Step) || (req.Kind != "env" && req.Kind != "secret") || len(req.Value) == 0 || len(req.Value) > 16384 {
		return problem(400, "informe nome em maiúsculas, workflow, etapa, tipo e valor de até 16 KiB")
	}
	id := fingerprint([]string{req.Credential, req.Workflow, req.Step, name})
	item := runtimeSetting{settingInfo: settingInfo{settingScope: req.settingScope, ID: id, Name: name, Updated: time.Now().UTC()}}
	if req.Kind == "secret" {
		c, err := settingsCipher()
		if err != nil {
			return err
		}
		item.Ciphertext = c.Seal(nil, nil, []byte(req.Value), []byte(id))
	} else {
		item.Value = req.Value
	}
	if err := a.store.updateActive(func(s *State) error {
		cred, ok := s.WorkerCredentials[req.Credential]
		if !ok || cred.RevokedAt != nil || !time.Now().Before(cred.ExpiresAt) {
			return problem(400, "selecione uma credencial de worker ativa")
		}
		if old, exists := s.Settings[id]; exists {
			if old.Kind != req.Kind {
				return problem(409, "exclua a configuração antes de mudar o tipo")
			}
		} else if len(s.Settings) >= 1000 {
			return problem(409, "limite de configurações atingido")
		}
		if s.Settings == nil {
			s.Settings = map[string]runtimeSetting{}
		}
		s.Settings[id] = item
		s.audit(actor, "setting.put", req.Kind, name+"/"+id, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, item.settingInfo)
	return nil
}

func (a *api) deleteSetting(w http.ResponseWriter, r *http.Request) error {
	actor := authenticatedPrincipal(r)
	if actor.Role != "admin" {
		return problem(403, "apenas administradores")
	}
	id := r.PathValue("id")
	if err := a.store.updateActive(func(s *State) error {
		old, ok := s.Settings[id]
		if !ok {
			return problem(404, "configuração inexistente")
		}
		delete(s.Settings, id)
		s.audit(actor, "setting.delete", old.Kind, old.Name+"/"+id, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) resolveSettings(ctx context.Context, id, lease string) (*rpc.SettingsResponse, error) {
	caller := actingWorker(ctx)
	if caller.ID == "" {
		return nil, problem(403, "use uma credencial individual de worker")
	}
	result := &rpc.SettingsResponse{Env: map[string]string{}, Secrets: map[string]string{}}
	var denied error
	_, err := a.store.readActive(func(s *State) any {
		run, t, step := s.findTask(id)
		now := time.Now().UTC()
		if t == nil || !leaseActive(t, run, step, now) || !secretEqual(lease, t.Lease) {
			denied = problem(409, "lease inválido ou expirado")
			return nil
		}
		if denied = s.permitWorkerAttempt(caller, t, now); denied != nil {
			return nil
		}
		denied = s.readSettings(caller.ID, run.Definition.Name, t.Ref, result)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if denied != nil {
		return nil, denied
	}
	return result, nil
}

func (a *api) resolveSettingsHTTP(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Lease string `json:"lease"`
	}
	if err := decode(w, r, &req); err != nil {
		return err
	}
	v, err := a.resolveSettings(r.Context(), r.PathValue("id"), req.Lease)
	if err != nil {
		return err
	}
	respond(w, 200, Object{"env": v.Env, "secrets": v.Secrets})
	return nil
}

func (g *grpcAPI) ResolveSettings(ctx context.Context, req *rpc.SettingsRequest) (*rpc.SettingsResponse, error) {
	ctx, err := g.workerContext(ctx)
	if err != nil {
		return nil, err
	}
	v, err := g.api.resolveSettings(ctx, req.TaskId, req.Lease)
	return v, rpcError(err)
}

func (s *State) readSettings(credential, workflow, ref string, result *rpc.SettingsResponse) error {
	for _, v := range s.Settings {
		if v.Credential != credential || v.Workflow != workflow || v.Step != ref {
			continue
		}
		if v.Kind == "env" {
			result.Env[v.Name] = v.Value
			continue
		}
		c, e := settingsCipher()
		if e != nil {
			return e
		}
		aad := fingerprint([]string{credential, workflow, ref, v.Name})
		if len(v.Ciphertext) < c.Overhead() {
			return problem(503, "secret inválido")
		}
		plain, e := c.Open(nil, nil, v.Ciphertext, []byte(aad))
		if e != nil {
			return problem(503, "secret indisponível")
		}
		result.Secrets[v.Name] = string(plain)
	}
	return nil
}
