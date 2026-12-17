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

func (s *State) replayRun(replay runReplay) (*Run, error) {
	if receipt, ok := s.RunOperationReceipts[replay.key]; ok {
		if receipt.Fingerprint != replay.fingerprint {
			return nil, problem(409, "a chave já foi usada com outra entrada")
		}
		if run := s.Runs[receipt.RunID]; run != nil {
			return run, nil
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
	err := a.store.update(func(s *State) error {
		existing := s.Runs[id]
		if existing == nil || !authenticatedPrincipal(r).allowsWorkflow(existing.Definition.Name) {
			return problem(404, "execução não encontrada")
		}
		var err error
		next, err = s.replayRun(replay)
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
