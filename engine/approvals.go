package main

import (
	"time"

	"trustcode.me/batuta/engine/rpc"
)

type delivery struct {
	Digest string    `json:"digest"`
	Until  time.Time `json:"until"`
	Sent   bool      `json:"sent"`
}
type approvalState struct {
	Votes      map[string]string   `json:"votes,omitempty"`
	Deliveries map[string]delivery `json:"deliveries,omitempty"`
}
type pendingDelivery struct {
	run       *Run
	task      *Task
	binding   *extensionBinding
	recipient string
}

func (s *State) pendingDelivery(id string, now time.Time) *pendingDelivery {
	var oldest *pendingDelivery
	for _, run := range s.Runs {
		if run.Status != "RUNNING" {
			continue
		}
		for _, step := range run.Definition.Steps {
			b := step.Extension
			if b == nil || b.Credential != id || step.Type != "HUMAN" {
				continue
			}
			t := last(run, step.ID)
			if !signalEligible(t, now) || t.Approval == nil || step.totalExpired(run, now) || oldest != nil && !t.Created.Before(oldest.task.Created) {
				continue
			}
			for _, user := range b.Approvers {
				d := t.Approval.Deliveries[user]
				if !d.Sent && !now.Before(d.Until) && t.Approval.Votes[user] == "" {
					oldest = &pendingDelivery{run, t, b, user}
					break
				}
			}
		}
	}
	return oldest
}

func (p *pendingDelivery) claim(s *State, now time.Time, out *rpc.ExtensionResponse) error {
	cfg := &rpc.SettingsResponse{Env: map[string]string{}, Secrets: map[string]string{}}
	if err := s.readSettings(p.binding.Credential, p.run.Definition.Name, p.task.Ref, cfg); err != nil {
		return err
	}
	input, err := rpcObject(p.task.Input)
	if err != nil {
		return err
	}
	out.Task = p.task.ID
	out.Run = p.run.ID
	out.Workflow = p.run.Definition.Name
	out.Version = int32(p.run.Definition.Version)
	out.Step = p.task.Ref
	out.Attempt = int32(p.task.Attempt)
	out.Policy = p.binding.Policy
	out.Participants = int32(len(p.binding.Approvers))
	if p.task.Deadline != nil {
		out.Deadline = p.task.Deadline.UTC().Format(time.RFC3339)
	}
	out.Recipient = p.recipient
	out.Workspace = p.binding.Workspace
	out.Action = p.binding.Action
	out.Settings = cfg
	out.Input = input
	out.Receipt = secretID()
	state := p.task.Approval
	if state.Deliveries == nil {
		state.Deliveries = map[string]delivery{}
	}
	state.Deliveries[p.recipient] = delivery{Digest: cookieDigest(out.Receipt), Until: now.Add(30 * time.Second)}
	return nil
}

func (s *State) vote(run *Run, t *Task, step Step, req *rpc.ExtensionRequest, now time.Time, out *rpc.ExtensionResponse) error {
	b := step.Extension
	state := t.Approval
	user := req.Recipient
	if req.Decision != "approved" && req.Decision != "rejected" {
		return problem(400, "decisão inválida")
	}
	if !secretEqual(cookieDigest(req.Receipt), state.Deliveries[user].Digest) {
		return problem(403, "convite inválido")
	}
	if state.Votes[user] != "" {
		return problem(409, "voto já registrado")
	}
	if state.Votes == nil {
		state.Votes = map[string]string{}
	}
	state.Votes[user] = req.Decision
	actor := b.ID + "/" + b.Workspace + "/" + user
	s.appendAudit(AuditEntry{Actor: actor, AuthMethod: "extension", Action: "approval.vote", Resource: "task", Target: t.ID, RunID: run.ID, Decision: &Decision{Kind: "human", Outcome: req.Decision, Actor: actor}}, now)
	run.note(now, t.Ref+" · "+actor+" · "+req.Decision)
	yes := 0
	for _, v := range state.Votes {
		if v == "approved" {
			yes++
		}
	}
	total := len(b.Approvers)
	required := total
	switch b.Policy {
	case "any":
		required = 1
	case "majority":
		required = total/2 + 1
	}
	if yes < required && yes+total-len(state.Votes) >= required {
		out.Outcome = "pending"
		return nil
	}
	out.Outcome = "approved"
	verb := "task.approve"
	if yes < required {
		out.Outcome = "rejected"
		verb = "task.reject"
	}
	output := Object{"decision": out.Outcome, "actor": actor}
	if out.Outcome == "rejected" && !run.participatesInDecisionJoin(t.Ref, "human") {
		s.fail(run, t, step, "FAILED", "aprovação rejeitada", now)
	} else {
		if err := schemaViolation(step.OutputSchema, output); err != nil {
			return problem(400, err.Error())
		}
		t.finish("COMPLETED", output, "", now)
	}
	t.Decision = &Decision{Kind: "human", Outcome: out.Outcome, Actor: actor}
	s.auditTaskDecision("extension", verb, run, t, now)
	s.advance(run, now)
	return nil
}
