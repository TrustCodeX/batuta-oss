package main

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"trustcode.me/batuta/engine/rpc"
)

type installation struct {
	Manifest *rpc.ExtensionManifest `json:"manifest"`
	Seen     time.Time              `json:"seen"`
}
type extensionChannel struct {
	Credential string   `json:"credential,omitempty"`
	ID         string   `json:"id,omitempty"`
	Version    string   `json:"version,omitempty"`
	Action     string   `json:"action,omitempty"`
	Workspace  string   `json:"workspace,omitempty"`
	Approvers  []string `json:"approvers,omitempty"`
}

type extensionBinding struct {
	extensionChannel
	Channels []extensionChannel `json:"channels,omitempty"`
	Policy   string             `json:"policy,omitempty"`
}

var extensionVersion = regexp.MustCompile(`^[0-9]{1,6}\.[0-9]{1,6}\.[0-9]{1,6}$`)

func (s *State) registerExtension(c workerAuthorization, m *rpc.ExtensionManifest, now time.Time) error {
	if m == nil || !validName.MatchString(m.Id) || !extensionVersion.MatchString(m.Version) || len(m.Actions) < 1 || len(m.Actions) > 32 || strings.TrimSpace(m.Name) == "" || len(m.Name) > 80 || proto.Size(m) > 32768 {
		return problem(400, "manifesto inválido")
	}
	ids := map[string]bool{}
	for _, action := range m.Actions {
		if action == nil || !validName.MatchString(action.Id) || ids[action.Id] || action.Label == "" || len(action.Label) > 100 || len(action.Fields) > 32 || (action.Type != "WORKER" && action.Type != "HUMAN") {
			return problem(400, "ação inválida")
		}
		ids[action.Id] = true
		if err := s.permitWorkerQueue(c, action.Queue, "", now); err != nil {
			return err
		}
		keys := map[string]bool{"constructor": true, "prototype": true}
		for _, field := range action.Fields {
			if field == nil || !validName.MatchString(field.Key) || keys[field.Key] || field.Label == "" || len(field.Label) > 120 {
				return problem(400, "campo inválido")
			}
			keys[field.Key] = true
		}
	}
	if s.Extensions == nil {
		s.Extensions = map[string]installation{}
	}
	if old, ok := s.Extensions[c.ID]; ok {
		if !proto.Equal(old.Manifest, m) {
			return problem(409, "manifesto alterado exige nova credencial")
		}
	} else {
		s.appendAudit(AuditEntry{Actor: c.ID, AuthMethod: "worker", Action: "extension.register", Resource: "extension", Target: m.Id + "@" + m.Version}, now)
	}
	s.Extensions[c.ID] = installation{Manifest: m, Seen: now}
	return nil
}

func (a *api) extensions(w http.ResponseWriter, r *http.Request) error {
	actor := authenticatedPrincipal(r)
	if actor.Role != "admin" && actor.Role != "developer" {
		return problem(403, "apenas administradores")
	}
	return a.showActive(w, func(s *State) any {
		type entry struct {
			installation
			Environment string `json:"environment"`
			Credential  string `json:"credential"`
			Name        string `json:"name"`
			Online      bool   `json:"online"`
		}
		items := []entry{}
		now := time.Now()
		for id, v := range s.Extensions {
			c, ok := s.WorkerCredentials[id]
			if !ok || actor.checkDevelopment(c.Environment) != nil || c.RevokedAt != nil || !now.Before(c.ExpiresAt) {
				continue
			}
			items = append(items, entry{v, integrationEnvironment(c.Environment), id, c.Name, now.Sub(v.Seen) < 90*time.Second})
		}
		sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
		return items
	})
}

func (s *State) validateExtension(step Step, environment string) error {
	b := step.Extension
	if b.Channels != nil {
		if step.Type != "HUMAN" || len(b.Channels) < 2 || b.ID != "" || b.Credential != "" || b.Version != "" || b.Action != "" || b.Workspace != "" || len(b.Approvers) > 0 {
			return fmt.Errorf("use apenas channels e policy para aprovação em vários canais")
		}
	}
	if step.Type == "HUMAN" {
		if step.Timeout <= 0 || step.TimeoutPolicy == "ALERT_ONLY" || step.Optional || b.count() < 1 || b.count() > 50 || !slices.Contains([]string{"all", "any", "majority"}, b.Policy) {
			return fmt.Errorf("informe prazo, 1 a 50 aprovadores e política de aprovação")
		}
	}
	seen := map[string]bool{}
	for _, ch := range b.targets() {
		if integrationEnvironment(s.WorkerCredentials[ch.Credential].Environment) != integrationEnvironment(environment) {
			return fmt.Errorf("selecione uma instalação do ambiente %s", integrationEnvironment(environment))
		}
		if err := s.validateChannel(step, ch); err != nil {
			return err
		}
		if step.Type != "HUMAN" {
			continue
		}
		if len(ch.Approvers) == 0 || !validName.MatchString(ch.Workspace) {
			return fmt.Errorf("informe workspace e aprovadores de cada canal")
		}
		for _, user := range ch.Approvers {
			key := ch.actor(user)
			if !validName.MatchString(user) || seen[key] {
				return fmt.Errorf("aprovador inválido ou duplicado")
			}
			seen[key] = true
		}
	}
	return nil
}

func (s *State) validateChannel(step Step, b extensionChannel) error {
	m := s.Extensions[b.Credential].Manifest
	c := s.WorkerCredentials[b.Credential]
	if m == nil || b.ID != m.Id || b.Version != m.Version || c.RevokedAt != nil || !time.Now().Before(c.ExpiresAt) {
		return fmt.Errorf("instalação ou versão indisponível")
	}
	for _, action := range m.Actions {
		if action.Id != b.Action || step.Type != action.Type {
			continue
		}
		if step.Domain != "" || step.AsyncComplete {
			return fmt.Errorf("domínio ou conclusão assíncrona incompatível")
		}
		for _, field := range action.Fields {
			value, ok := step.Input[field.Key].(string)
			if field.Required && (!ok || strings.TrimSpace(value) == "") {
				return fmt.Errorf("campo obrigatório: %s", field.Key)
			}
		}
		if step.Type == "WORKER" {
			if step.Queue != action.Queue {
				return fmt.Errorf("fila incompatível")
			}
			return nil
		}
		return nil
	}
	return fmt.Errorf("ação não registrada")
}

func (a *api) extensionHTTP(w http.ResponseWriter, r *http.Request) error {
	var req rpc.ExtensionRequest
	if err := decodeBounded(w, r, &req, 65536); err != nil {
		return err
	}
	res, err := a.extension(r.Context(), &req)
	if err != nil {
		return err
	}
	respond(w, 200, res)
	return nil
}
func (g *grpcAPI) Extension(ctx context.Context, req *rpc.ExtensionRequest) (*rpc.ExtensionResponse, error) {
	ctx, err := g.workerContext(ctx)
	if err != nil {
		return nil, err
	}
	res, err := g.api.extension(ctx, req)
	return res, rpcError(err)
}

func (a *api) extension(ctx context.Context, req *rpc.ExtensionRequest) (*rpc.ExtensionResponse, error) {
	caller := actingWorker(ctx)
	if caller.ID == "" {
		return nil, problem(403, "credencial individual obrigatória")
	}
	result := &rpc.ExtensionResponse{}
	if req.Op == "claim" {
		// Avoid serializing and rewriting the entire state on an idle poll.
		pending, err := a.store.readActive(func(s *State) any { return s.pendingDelivery(caller.ID, time.Now()) != nil })
		if err != nil {
			return nil, err
		}
		if string(pending) != "true" {
			return result, nil
		}
	}
	// Keep operation labels bounded even for unknown client input.
	operation := "extension_unknown"
	switch req.Op {
	case "register", "claim", "delivered", "vote":
		operation = "extension_" + req.Op
	}
	apply := func(s *State) error {
		now := time.Now().UTC()
		if !isWorkerCredentialActive(s.WorkerCredentials[caller.ID], caller.Digest, now) {
			return problem(403, "credencial inativa")
		}
		if req.Op == "register" {
			return s.registerExtension(caller, req.Manifest, now)
		}
		if s.Extensions[caller.ID].Manifest == nil {
			return problem(403, "extensão sem registro")
		}
		if req.Op == "claim" {
			if pending := s.pendingDelivery(caller.ID, now); pending != nil {
				return pending.claim(s, now, result)
			}
			return nil
		}
		run, t, step := s.findTask(req.Task)
		if t == nil {
			return problem(409, "aprovação encerrada ou indisponível")
		}
		if t.Approval == nil || step.Extension == nil {
			return problem(403, "aprovação fora do escopo")
		}
		ch, ok := step.Extension.resolve(caller.ID, req.Workspace, req.Recipient)
		if !ok {
			return problem(403, "aprovação fora do escopo")
		}
		if run.Status != "RUNNING" || !signalEligible(t, now) || last(run, t.Ref) != t || step.totalExpired(run, now) {
			return problem(409, "aprovação encerrada ou indisponível")
		}
		switch req.Op {
		case "delivered":
			key := step.Extension.key(ch, req.Recipient)
			d := t.Approval.Deliveries[key]
			if !secretEqual(cookieDigest(req.Receipt), d.Digest) || !now.Before(d.Until) {
				return problem(409, "reserva inválida")
			}
			d.Sent = true
			t.Approval.Deliveries[key] = d
			return nil
		case "vote":
			return s.vote(run, t, step, ch, req, now, result)
		default:
			return problem(400, "operação desconhecida")
		}
	}
	if req.Op == "register" {
		if handled, err := a.store.refreshInstallation(caller, apply); handled || err != nil {
			if err != nil {
				return nil, err
			}
			return result, nil
		}
	}
	if err := a.store.updateState(operation, apply, true); err != nil {
		return nil, err
	}
	return result, nil
}
