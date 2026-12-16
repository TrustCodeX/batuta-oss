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
type extensionBinding struct {
	Credential string   `json:"credential"`
	ID         string   `json:"id"`
	Version    string   `json:"version"`
	Action     string   `json:"action"`
	Workspace  string   `json:"workspace,omitempty"`
	Approvers  []string `json:"approvers,omitempty"`
	Policy     string   `json:"policy,omitempty"`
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
	if authenticatedPrincipal(r).Role != "admin" {
		return problem(403, "apenas administradores")
	}
	return a.showActive(w, func(s *State) any {
		type entry struct {
			installation
			Credential string `json:"credential"`
			Name       string `json:"name"`
			Online     bool   `json:"online"`
		}
		items := []entry{}
		now := time.Now()
		for id, v := range s.Extensions {
			c, ok := s.WorkerCredentials[id]
			if !ok || c.RevokedAt != nil || !now.Before(c.ExpiresAt) {
				continue
			}
			items = append(items, entry{v, id, c.Name, now.Sub(v.Seen) < 90*time.Second})
		}
		sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
		return items
	})
}

func (s *State) validateExtension(step Step) error {
	b := step.Extension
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
		if step.Timeout <= 0 || step.TimeoutPolicy == "ALERT_ONLY" || step.Optional || len(b.Approvers) < 1 || len(b.Approvers) > 50 || !validName.MatchString(b.Workspace) || !slices.Contains([]string{"all", "any", "majority"}, b.Policy) {
			return fmt.Errorf("informe prazo, workspace, aprovadores e política de aprovação")
		}
		for i, id := range b.Approvers {
			if !validName.MatchString(id) || slices.Contains(b.Approvers[:i], id) {
				return fmt.Errorf("aprovador inválido ou duplicado")
			}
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
	err := a.store.updateActive(func(s *State) error {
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
		if t.Approval == nil || step.Extension == nil || step.Extension.Credential != caller.ID || req.Workspace != step.Extension.Workspace || !slices.Contains(step.Extension.Approvers, req.Recipient) {
			return problem(403, "aprovação fora do escopo")
		}
		if run.Status != "RUNNING" || !signalEligible(t, now) || last(run, t.Ref) != t || step.totalExpired(run, now) {
			return problem(409, "aprovação encerrada ou indisponível")
		}
		switch req.Op {
		case "delivered":
			d := t.Approval.Deliveries[req.Recipient]
			if !secretEqual(cookieDigest(req.Receipt), d.Digest) || !now.Before(d.Until) {
				return problem(409, "reserva inválida")
			}
			d.Sent = true
			t.Approval.Deliveries[req.Recipient] = d
			return nil
		case "vote":
			return s.vote(run, t, step, req, now, result)
		default:
			return problem(400, "operação desconhecida")
		}
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
