package main

import (
	"encoding/json"
	"net/http"
	"time"
)

const maxRunSignals = 256
const signalPayloadLimit = 32 << 10

type RunSignal struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Payload    Object     `json:"payload"`
	ReceivedAt time.Time  `json:"receivedAt"`
	ReceivedBy string     `json:"receivedBy"`
	TaskID     string     `json:"taskId,omitempty"`
	TaskRef    string     `json:"taskRef,omitempty"`
	ConsumedAt *time.Time `json:"consumedAt,omitempty"`
}

func (a *api) sendRunSignal(w http.ResponseWriter, r *http.Request) error {
	var message struct {
		Name    string `json:"name"`
		Payload Object `json:"payload"`
	}
	if err := decode(w, r, &message); err != nil {
		return err
	}
	if !validEventName.MatchString(message.Name) {
		return problem(400, "nome do sinal inválido")
	}
	if message.Payload == nil {
		message.Payload = Object{}
	}
	raw, err := json.Marshal(message.Payload)
	if err != nil {
		return err
	}
	if len(raw) > signalPayloadLimit {
		return problem(413, "payload do sinal excede 32 KiB")
	}
	var dedupKey string
	if key := r.Header.Get("Idempotency-Key"); key != "" {
		if len(key) > 200 {
			return problem(400, "chave de idempotência excede 200 caracteres")
		}
		dedupKey = "run-signal/" + r.PathValue("id") + "/" + cookieDigest(key)
	}
	var view RunSignal
	status := http.StatusCreated
	if err := a.store.update(func(s *State) error {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return problem(404, "execução não encontrada")
		}
		if originalID := s.Idempotency[dedupKey]; dedupKey != "" && originalID != "" {
			for _, previous := range run.Signals {
				if previous.ID != originalID {
					continue
				}
				if previous.Name != message.Name || fingerprint(previous.Payload) != fingerprint(message.Payload) {
					return problem(409, "chave de idempotência já usada com outro sinal ou payload")
				}
				view = previous
				status = http.StatusOK
				return nil
			}
		}
		if final(run.Status) {
			return problem(409, "execução encerrada")
		}
		if len(run.Signals) >= maxRunSignals {
			return problem(409, "limite de sinais da execução atingido")
		}
		now := time.Now().UTC()
		signal := RunSignal{ID: newID(), Name: message.Name, Payload: message.Payload, ReceivedAt: now,
			ReceivedBy: authenticatedPrincipal(r).actorLabel()}
		run.Signals = append(run.Signals, signal)
		if dedupKey != "" {
			if s.Idempotency == nil {
				s.Idempotency = map[string]string{}
			}
			s.Idempotency[dedupKey] = signal.ID
		}
		run.note(now, "Sinal recebido · "+message.Name)
		s.audit(authenticatedPrincipal(r), "run.signal", "run", run.ID, run.ID)
		s.advance(run, now)
		view = run.Signals[len(run.Signals)-1]
		return nil
	}); err != nil {
		return err
	}
	respond(w, status, view)
	return nil
}

func (a *api) listRunSignals(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	q := r.URL.Query()
	name, state := q.Get("name"), q.Get("state")
	if name != "" && !validEventName.MatchString(name) {
		return problem(400, "nome do sinal inválido")
	}
	if state != "" && state != "pending" && state != "consumed" {
		return problem(400, "estado de sinal inválido")
	}
	return a.show(w, func(s *State) any {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return nil
		}
		items := []RunSignal{}
		for _, signal := range run.Signals {
			if (name != "" && signal.Name != name) ||
				(state == "pending" && signal.ConsumedAt != nil) || (state == "consumed" && signal.ConsumedAt == nil) {
				continue
			}
			items = append(items, signal)
		}
		return viewPage(items, offset, limit)
	})
}

func (a *api) getRunSignal(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		run := s.Runs[r.PathValue("id")]
		if run != nil {
			for _, signal := range run.Signals {
				if signal.ID == r.PathValue("signal") {
					return signal
				}
			}
		}
		return nil
	})
}

func (s *State) awaitRunSignal(r *Run, t *Task, step Step, now time.Time) {
	for index := range r.Signals {
		signal := &r.Signals[index]
		if signal.Name != step.Signal || signal.ConsumedAt != nil {
			continue
		}
		signal.ConsumedAt, signal.TaskID, signal.TaskRef = newTime(now), t.ID, t.Ref
		r.note(now, t.Ref+" · sinal consumido "+signal.Name)
		if err := schemaViolation(step.OutputSchema, signal.Payload); err != nil {
			s.fail(r, t, step, "FAILED", err.Error(), now)
			return
		}
		t.finish("COMPLETED", signal.Payload, "", now)
		return
	}
}
