package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"
)

type Webhook struct {
	Environment string `json:"environment,omitempty"`
	Name        string `json:"name"`
	Event       string `json:"event"`
	Enabled     bool   `json:"enabled"`
	SecretHash  string `json:"secretHash"`
}

func hookClientView(h Webhook) Object {
	return Object{"environment": integrationEnvironment(h.Environment), "name": h.Name, "event": h.Event, "enabled": h.Enabled, "path": "/api/hooks/" + h.Name}
}

func hookSecret(secret string) string {
	hash := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(hash[:])
}

func (s *State) publishEvent(event Event, now time.Time) (Event, bool, error) {
	if !validEnvironment(event.Environment) || !validEventName.MatchString(event.Name) || len(event.Correlation) > 200 {
		return event, false, problem(400, "identificadores do evento inválidos")
	}
	if event.ID != "" && integrationEnvironment(event.Environment) != production {
		event.ID = fingerprint([]string{event.Environment, event.ID})
	}
	if event.ID == "" {
		event.ID = newID()
	}
	if previous, ok := s.Events[event.ID]; ok {
		if integrationEnvironment(previous.Environment) != integrationEnvironment(event.Environment) || previous.Name != event.Name || previous.Correlation != event.Correlation || fingerprint(previous.Payload) != fingerprint(event.Payload) {
			return event, false, problem(409, "ID do evento já foi usado")
		}
		return previous, false, nil
	}
	event.Created = now
	s.Events[event.ID] = event
	origin := s.Runs[event.Origin]
	var matching []Trigger
	for _, trigger := range s.Triggers {
		if trigger.Enabled && trigger.Event == event.Name {
			matching = append(matching, trigger)
		}
	}
	sort.Slice(matching, func(i, j int) bool { return matching[i].Name < matching[j].Name })
	context := Object{"event": Object{"payload": event.Payload, "name": event.Name, "correlationId": event.Correlation}}
	for _, trigger := range matching {
		if !matches(trigger.When, context) {
			continue
		}
		d, ok := s.definition(trigger.Workflow, trigger.Version, false)
		if !ok || integrationEnvironment(d.Environment) != integrationEnvironment(event.Environment) || origin != nil && !s.allowedChild(origin, d) {
			continue
		}
		run := s.start(d, event.Payload, event.Correlation, event.Origin, "", now)
		run.TriggerEvent = event.ID
	}
	s.applyEventHandlers(event, origin, now)
	return event, true, nil
}

func (s *State) publishTaskEvent(r *Run, t *Task, step Step, now time.Time) (Object, error) {
	name := step.Event
	if name == "" {
		name, _ = t.Input["event"].(string)
	}
	if sink, ok := t.Input["sink"].(string); ok {
		switch {
		case sink == "conductor":
			name = r.Definition.Name + ":" + step.ID
		case strings.HasPrefix(sink, "conductor:"):
			name = strings.TrimPrefix(sink, "conductor:")
		default:
			return nil, errors.New("sink do EVENT precisa ser conductor ou conductor:<evento>")
		}
	}
	payload := t.Input
	if body, ok := t.Input["payload"].(Object); ok {
		payload = body
	}
	correlation := r.Correlation
	if input, ok := t.Input["correlationId"].(string); ok {
		correlation = input
	}
	sent, _, err := s.publishEvent(Event{Environment: r.Definition.Environment, ID: t.ID, Source: "workflow", Origin: r.ID, Name: name, Correlation: correlation, Payload: payload}, now)
	if err != nil {
		return nil, err
	}
	return Object{"eventId": sent.ID, "event": sent.Name, "correlationId": sent.Correlation}, nil
}

func (a *api) webhooks(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		items := []Webhook{}
		for _, hook := range s.Webhooks {
			items = append(items, hook)
		}
		sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
		output := make([]Object, 0, len(items))
		for _, hook := range items {
			output = append(output, hookClientView(hook))
		}
		return output
	})
}

func (a *api) putWebhook(w http.ResponseWriter, r *http.Request) error {
	var input struct {
		Environment string `json:"environment,omitempty"`
		Event       string `json:"event"`
		Enabled     bool   `json:"enabled"`
	}
	if err := decode(w, r, &input); err != nil {
		return err
	}
	name := r.PathValue("name")
	if !validEnvironment(input.Environment) || !validName.MatchString(name) || !validEventName.MatchString(input.Event) {
		return problem(400, "nome ou evento do webhook inválido")
	}
	var response Object
	if err := a.store.updateActive(func(s *State) error {
		value, exists := s.Webhooks[name]
		if exists && integrationEnvironment(value.Environment) != integrationEnvironment(input.Environment) {
			return problem(409, "crie outro webhook para este ambiente")
		}
		value.Environment = input.Environment
		value.Name, value.Event, value.Enabled = name, input.Event, input.Enabled
		secret := ""
		if !exists {
			secret = newID() + newID()
			value.SecretHash = hookSecret(secret)
		}
		s.Webhooks[name] = value
		s.audit(authenticatedPrincipal(r), "webhook.save", "webhook", name, "")
		response = hookClientView(value)
		if secret != "" {
			response["secret"] = secret
		}
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, response)
	return nil
}

func (a *api) rotateWebhook(w http.ResponseWriter, r *http.Request) error {
	var response Object
	if err := a.store.updateActive(func(s *State) error {
		name := r.PathValue("name")
		value, ok := s.Webhooks[name]
		if !ok {
			return problem(404, "webhook não encontrado")
		}
		secret := newID() + newID()
		value.SecretHash = hookSecret(secret)
		s.Webhooks[name] = value
		s.audit(authenticatedPrincipal(r), "webhook.rotate", "webhook", name, "")
		response = hookClientView(value)
		response["secret"] = secret
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, response)
	return nil
}

func (a *api) deleteWebhook(w http.ResponseWriter, r *http.Request) error {
	if err := a.store.updateActive(func(s *State) error {
		name := r.PathValue("name")
		if _, exists := s.Webhooks[name]; exists {
			delete(s.Webhooks, name)
			s.audit(authenticatedPrincipal(r), "webhook.delete", "webhook", name, "")
		}
		return nil
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) externalHook(w http.ResponseWriter, r *http.Request) error {
	authorization := r.Header.Get("Authorization")
	if !strings.HasPrefix(authorization, "Bearer ") || len(authorization) != 71 {
		return problem(401, "credencial de webhook inválida")
	}
	hashed := hookSecret(strings.TrimPrefix(authorization, "Bearer "))
	name := r.PathValue("name")
	// Read authorization before parsing payloads from unauthenticated callers.
	authorizationCheck, err := a.store.readActive(func(s *State) any {
		hook := s.Webhooks[name]
		return hook.Enabled && secretEqual(hashed, hook.SecretHash)
	})
	if err != nil {
		return err
	}
	if string(authorizationCheck) != "true" {
		return problem(401, "credencial de webhook inválida")
	}
	var payload Object
	if err = decode(w, r, &payload); err != nil {
		return err
	}
	external := r.Header.Get("Idempotency-Key")
	if len(external) > 200 {
		return problem(400, "idempotency key longa demais")
	}
	eventID := ""
	if external != "" {
		eventID = hookSecret(name + "\x00" + external)
	}
	var event Event
	var created bool
	if err = a.store.updateActive(func(s *State) error {
		hook := s.Webhooks[name]
		if !hook.Enabled || !secretEqual(hashed, hook.SecretHash) {
			return problem(401, "credencial de webhook inválida")
		}
		now := time.Now().UTC()
		var err error
		event, created, err = s.publishEvent(Event{Environment: hook.Environment, ID: eventID, Source: "webhook", Name: hook.Event, Correlation: r.Header.Get("X-Correlation-ID"), Payload: payload}, now)
		if err == nil && created {
			s.tick(now)
		}
		return err
	}); err != nil {
		return err
	}
	status := 202
	if !created {
		status = 200
	}
	respond(w, status, Object{"eventId": event.ID})
	return nil
}
