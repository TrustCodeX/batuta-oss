package main

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"time"
)

const workerTokenPrefix = "btw_"
const maxWorkerCredentials = 1000
const maxWorkerGrants = 64
const defaultWorkerCredentialTTL = 90 * 24 * time.Hour

type workerQueueGrant struct {
	Queue  string `json:"queue"`
	Domain string `json:"domain,omitempty"`
}

type workerCredentialInfo struct {
	Environment string             `json:"environment,omitempty"`
	ID          string             `json:"id"`
	Name        string             `json:"name"`
	Grants      []workerQueueGrant `json:"grants"`
	CreatedAt   time.Time          `json:"createdAt"`
	CreatedBy   string             `json:"createdBy"`
	ExpiresAt   time.Time          `json:"expiresAt"`
	RevokedAt   *time.Time         `json:"revokedAt,omitempty"`
	RevokedBy   string             `json:"revokedBy,omitempty"`
}

type workerCredential struct {
	workerCredentialInfo
	Digest string `json:"digest,omitempty"`
}

type workerAuthorization struct {
	notified bool
	ID       string
	Digest   string
}

func isWorkerCredentialActive(value workerCredential, digest string, now time.Time) bool {
	return value.RevokedAt == nil && now.Before(value.ExpiresAt) && secretEqual(digest, value.Digest)
}

func (a *api) workerPrincipal(provided string) (principal, error) {
	if !a.store.disableSharedWorkerToken && secretEqual(provided, a.worker) {
		return principal{Role: "worker", Method: "token"}, nil
	}
	payload, found := strings.CutPrefix(provided, workerTokenPrefix)
	if !found || len(payload) != 32+1+43 {
		return principal{}, nil
	}
	id, _, split := strings.Cut(payload, ".")
	if !split || len(id) != 32 {
		return principal{}, nil
	}
	digest := cookieDigest(provided)
	var authorized bool
	if a.store.pg != nil {
		var err error
		authorized, err = a.store.pg.authorizeWorker(id, digest)
		if err != nil {
			return principal{}, err
		}
	} else if _, err := a.store.readActive(func(s *State) any {
		authorized = isWorkerCredentialActive(s.WorkerCredentials[id], digest, time.Now())
		return nil
	}); err != nil {
		return principal{}, err
	}
	if !authorized {
		return principal{}, nil
	}
	return principal{Role: "worker", Method: "token", Worker: workerAuthorization{ID: id, Digest: digest}}, nil
}

func actingWorker(ctx context.Context) workerAuthorization {
	return principalIn(ctx).Worker
}

func (s *State) permitWorkerQueue(caller workerAuthorization, queue, domain string, now time.Time) error {
	if caller.ID == "" {
		return nil
	}
	value := s.WorkerCredentials[caller.ID]
	if !isWorkerCredentialActive(value, caller.Digest, now) {
		return problem(http.StatusUnauthorized, "credencial de worker expirada ou revogada")
	}
	for _, grant := range value.Grants {
		if grant.Queue == queue && grant.Domain == domain {
			return nil
		}
	}
	return problem(http.StatusForbidden, "credencial de worker sem acesso à fila e ao domínio")
}

func (s *State) permitWorkerAttempt(caller workerAuthorization, task *Task, now time.Time) error {
	if caller.ID != task.CredentialID {
		return problem(http.StatusForbidden, "tentativa pertence a outra credencial de worker")
	}
	return s.permitWorkerQueue(caller, task.Queue, task.Domain, now)
}

func (a *api) workerCredentials(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	switch r.URL.Query().Get("status") {
	case "", "active", "expired", "revoked":
	default:
		return problem(400, "status de credencial inválido")
	}
	now := time.Now()
	return a.showActive(w, func(s *State) any {
		items := []workerCredentialInfo{}
		for _, credential := range s.WorkerCredentials {
			status := "active"
			if credential.RevokedAt != nil {
				status = "revoked"
			} else if !now.Before(credential.ExpiresAt) {
				status = "expired"
			}
			if selected := r.URL.Query().Get("status"); selected == "" || selected == status {
				items = append(items, credential.workerCredentialInfo)
			}
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].CreatedAt.Equal(items[j].CreatedAt) {
				return items[i].ID < items[j].ID
			}
			return items[i].CreatedAt.After(items[j].CreatedAt)
		})
		return viewPage(items, offset, limit)
	})
}

func (a *api) getWorkerCredential(w http.ResponseWriter, r *http.Request) error {
	return a.showActive(w, func(s *State) any {
		credential, ok := s.WorkerCredentials[r.PathValue("id")]
		if !ok {
			return nil
		}
		return credential.workerCredentialInfo
	})
}

func (a *api) createWorkerCredential(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		Environment   string             `json:"environment"`
		Name          string             `json:"name"`
		Grants        []workerQueueGrant `json:"grants"`
		ExpiresInDays *int               `json:"expiresInDays"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if !validEnvironment(request.Environment) {
		return problem(400, "ambiente de credencial inválido")
	}
	if !validName.MatchString(request.Name) || len(request.Grants) == 0 || len(request.Grants) > maxWorkerGrants {
		return problem(400, "informe um nome e entre 1 e 64 permissões de fila")
	}
	if request.ExpiresInDays != nil && (*request.ExpiresInDays < 1 || *request.ExpiresInDays > 365) {
		return problem(400, "validade da credencial precisa estar entre 1 e 365 dias")
	}
	seen := map[workerQueueGrant]bool{}
	for _, grant := range request.Grants {
		if !validName.MatchString(grant.Queue) || (grant.Domain != "" && !validName.MatchString(grant.Domain)) {
			return problem(400, "fila ou domínio inválido na permissão")
		}
		if seen[grant] {
			return problem(400, "permissão de fila duplicada")
		}
		seen[grant] = true
	}
	ttl := defaultWorkerCredentialTTL
	if request.ExpiresInDays != nil {
		ttl = time.Duration(*request.ExpiresInDays) * 24 * time.Hour
	}
	id := newID()
	secret := workerTokenPrefix + id + "." + secretID()
	now := time.Now().UTC()
	info := workerCredentialInfo{Environment: request.Environment, ID: id, Name: request.Name, Grants: request.Grants, CreatedAt: now, CreatedBy: authenticatedPrincipal(r).actorLabel(), ExpiresAt: now.Add(ttl)}
	if err := a.store.updateExecution(func(s *State) error {
		for _, credential := range s.WorkerCredentials {
			if credential.Name == request.Name && credential.RevokedAt == nil && now.Before(credential.ExpiresAt) {
				return problem(409, "nome já usado por uma credencial ativa")
			}
		}
		if len(s.WorkerCredentials) >= maxWorkerCredentials {
			return problem(409, "limite de credenciais atingido")
		}
		if s.WorkerCredentials == nil {
			s.WorkerCredentials = map[string]workerCredential{}
		}
		s.WorkerCredentials[id] = workerCredential{workerCredentialInfo: info, Digest: cookieDigest(secret)}
		s.audit(authenticatedPrincipal(r), "worker-credential.create", "worker-credential", info.Name+"/"+id, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, http.StatusCreated, struct {
		workerCredentialInfo
		Token string `json:"token"`
	}{info, secret})
	return nil
}

func (a *api) revokeWorkerCredential(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	if err := a.store.updateExecution(func(s *State) error {
		value, ok := s.WorkerCredentials[id]
		if !ok {
			return problem(404, "credencial de worker não encontrada")
		}
		if value.RevokedAt == nil {
			value.RevokedAt, value.RevokedBy = newTime(time.Now().UTC()), authenticatedPrincipal(r).actorLabel()
			value.Digest = ""
			s.WorkerCredentials[id] = value
			s.audit(authenticatedPrincipal(r), "worker-credential.revoke", "worker-credential", value.Name+"/"+id, "")
		}
		return nil
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}
