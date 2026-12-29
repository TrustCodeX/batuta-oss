package main

import (
	"net/http"
	"strings"
	"time"
)

type queuePause struct {
	At     time.Time `json:"pausedAt"`
	Reason string    `json:"reason,omitempty"`
}

func (a *api) setQueuePause(w http.ResponseWriter, r *http.Request) error {
	queue, domain, err := queueSelector(r)
	if err != nil {
		return err
	}
	var request struct {
		Paused *bool  `json:"paused"`
		Reason string `json:"reason"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	request.Reason = strings.TrimSpace(request.Reason)
	if request.Paused == nil || len(request.Reason) > 300 {
		return problem(400, "informe paused e um motivo opcional de até 300 bytes")
	}
	key := queueKey(queue, domain)
	result := Object{"queue": queue, "domain": domain, "paused": *request.Paused}
	if err := a.store.updateActive(func(s *State) error {
		before, paused := s.PausedQueues[key]
		if paused == *request.Paused {
			if paused {
				result["pause"] = before
			}
			return nil
		}
		action := "queue.resume"
		if *request.Paused {
			action = "queue.pause"
			if s.PausedQueues == nil {
				s.PausedQueues = map[string]queuePause{}
			}
			value := queuePause{At: time.Now().UTC(), Reason: request.Reason}
			s.PausedQueues[key] = value
			result["pause"] = value
		} else {
			delete(s.PausedQueues, key)
		}
		s.audit(authenticatedPrincipal(r), action, "queue", key, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, result)
	return nil
}
