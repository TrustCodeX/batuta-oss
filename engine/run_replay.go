package main

import (
	"net/http"
	"time"
)

type replayReceipt struct {
	RunID       string `json:"runId"`
	Fingerprint string `json:"fingerprint"`
}

type runReplay struct {
	key         string
	fingerprint string
}

func newRunReplay(r *http.Request, scope, target string, body any) (runReplay, error) {
	key := r.Header.Get("Idempotency-Key")
	if len(key) > 128 {
		return runReplay{}, problem(400, "idempotency key muito longa")
	}
	if key == "" {
		return runReplay{}, nil
	}
	return runReplay{key: fingerprint([]string{scope, target, key}), fingerprint: fingerprint(body)}, nil
}

type runLookup func(string) (*Run, error)

func (s *State) lookupRun(id string) (*Run, error) {
	return s.Runs[id], nil
}

func (s *State) replayRun(replay runReplay) (*Run, error) {
	return s.replayRunWith(replay, s.lookupRun)
}

func (s *State) replayRunWith(replay runReplay, lookup runLookup) (*Run, error) {
	if receipt, ok := s.RunOperationReceipts[replay.key]; ok {
		if receipt.Fingerprint != replay.fingerprint {
			return nil, problem(409, "a chave já foi usada com outra entrada")
		}
		if run, err := lookup(receipt.RunID); err != nil || run != nil {
			return run, err
		}
		return nil, problem(409, "a execução associada à chave não está disponível")
	}
	return nil, nil
}

func (s *State) rememberRun(replay runReplay, run *Run) {
	if replay.key == "" {
		return
	}
	if s.RunOperationReceipts == nil {
		s.RunOperationReceipts = map[string]replayReceipt{}
	}
	s.RunOperationReceipts[replay.key] = replayReceipt{RunID: run.ID, Fingerprint: replay.fingerprint}
}

func (a *api) performRunAction(r *http.Request, action string, restart *restartRequest) (*Run, error) {
	id := r.PathValue("id")
	var replay runReplay
	if action == "restart" || action == "retry" {
		var err error
		replay, err = newRunReplay(r, action, id, restart)
		if err != nil {
			return nil, err
		}
	}
	var next *Run
	err := a.store.updateRunAction(func(s *State, lookup runLookup) error {
		existing, err := lookup(id)
		if err != nil {
			return err
		}
		if existing == nil || !authenticatedPrincipal(r).allowsWorkflow(existing.Definition.Name) {
			return problem(404, "execução não encontrada")
		}
		next, err = s.replayRunWith(replay, lookup)
		if next != nil || err != nil {
			return err
		}
		now := time.Now().UTC()
		if restart != nil {
			next, err = s.restart(existing, *restart, now)
		} else {
			next, err = s.action(existing, action, now)
		}
		if err != nil {
			return err
		}
		if restart != nil && restart.CancelCurrent {
			s.audit(authenticatedPrincipal(r), "run.cancel", "run", existing.ID, existing.ID)
		}
		s.rememberRun(replay, next)
		s.audit(authenticatedPrincipal(r), "run."+action, "run", existing.ID, next.ID)
		return nil
	})
	return next, err
}
