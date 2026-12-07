package main

import (
	"fmt"
	"slices"
	"time"
)

type DecisionJoin struct {
	Agent  string `json:"agent"`
	Human  string `json:"human"`
	Policy string `json:"policy"`
}

func validateDecisionJoin(step Step, steps map[string]Step) error {
	config := step.DecisionJoin
	if step.Type != "DECISION_JOIN" {
		if config != nil {
			return fmt.Errorf("decisionJoin só pode ser usado em DECISION_JOIN: %s", step.ID)
		}
		return nil
	}
	if config == nil || steps[config.Agent].Type != "AGENT" || steps[config.Human].Type != "HUMAN" {
		return fmt.Errorf("DECISION_JOIN %s requer referências a uma etapa AGENT e uma HUMAN", step.ID)
	}
	switch config.Policy {
	case "require_agreement", "human_overrides", "agent_overrides":
	default:
		return fmt.Errorf("DECISION_JOIN %s requer policy: require_agreement, human_overrides ou agent_overrides", step.ID)
	}
	if !slices.Contains(step.After, config.Agent) || !slices.Contains(step.After, config.Human) ||
		len(step.AfterAny) != 0 || step.When != nil || len(step.Require) != 0 || step.Optional {
		return fmt.Errorf("DECISION_JOIN %s precisa esperar ambas as etapas em after, sem condição ou opção de ignorar", step.ID)
	}
	return nil
}

func (r *Run) participatesInDecisionJoin(ref, kind string) bool {
	for _, step := range r.Definition.Steps {
		if step.Type != "DECISION_JOIN" || step.DecisionJoin == nil {
			continue
		}
		config := step.DecisionJoin
		if (kind == "agent" && config.Agent == ref) || (kind == "human" && config.Human == ref) {
			return true
		}
	}
	return false
}

func decisionView(decision Decision) Object {
	view := Object{"kind": decision.Kind, "outcome": decision.Outcome, "actor": decision.Actor}
	if decision.Policy != "" {
		view["policy"] = decision.Policy
	}
	return view
}

func completedDecision(task *Task, kind string) bool {
	if task == nil || task.Status != "COMPLETED" || task.Decision == nil || task.Decision.Kind != kind {
		return false
	}
	return validDecisionOutcome(kind, task.Decision.Outcome)
}

func validDecisionOutcome(kind, outcome string) bool {
	return outcome == "approved" || outcome == "rejected" || (kind == "agent" && outcome == "other")
}

func (s *State) resolveDecisionJoin(run *Run, task *Task, step Step, now time.Time) {
	config := step.DecisionJoin
	if config == nil {
		task.finish("FAILED", nil, "política de decisão conjunta ausente", now)
		return
	}
	agent, human := last(run, config.Agent), last(run, config.Human)
	if !completedDecision(agent, "agent") || !completedDecision(human, "human") {
		task.finish("FAILED", nil, "a decisão conjunta exige dois resultados registrados", now)
		return
	}
	agreement := agent.Decision.Outcome == human.Decision.Outcome
	outcome, status, reason := human.Decision.Outcome, "COMPLETED", ""
	switch config.Policy {
	case "require_agreement":
		if !agreement {
			outcome, status, reason = "conflict", "FAILED", "agente e humano não concordaram"
		}
	case "human_overrides":
	case "agent_overrides":
		outcome = agent.Decision.Outcome
	default:
		task.finish("FAILED", nil, "política de decisão conjunta inválida", now)
		return
	}
	agentVote := decisionView(*agent.Decision)
	agentVote["attemptId"] = agent.ID
	humanVote := decisionView(*human.Decision)
	humanVote["attemptId"] = human.ID
	output := Object{"outcome": outcome, "policy": config.Policy, "agreement": agreement, "agent": agentVote, "human": humanVote}
	if err := schemaViolation(step.OutputSchema, output); err != nil {
		task.finish("FAILED", output, err.Error(), now)
		return
	}
	task.Decision = &Decision{Kind: "joint", Outcome: outcome, Actor: "batuta", Policy: config.Policy}
	task.finish(status, output, reason, now)
	run.note(now, task.Ref+" · decisão conjunta · "+outcome)
	s.auditTaskDecision("system", "task.decision-join", run, task, now)
}
