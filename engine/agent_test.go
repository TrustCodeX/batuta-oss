package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestAgentDecisionUsesDedicatedWorkerAndRecordsProvenance(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	agent := parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin,
		`{"name":"ai-reviewer","grants":[{"queue":"review-agent"}],"expiresInDays":7}`, 201))
	call(t, h, "PUT", "/api/workflows/agent-test/1", testAdmin,
		`{"steps":[{"id":"review","type":"AGENT","queue":"review-agent"},{"id":"human","type":"HUMAN","after":["review"],
			"input":{"outcome":"${tasks.review.decision.outcome}","kind":"${tasks.review.decision.kind}"}}]}`, 201)
	for _, outcome := range []string{"approved", "rejected", "other"} {
		t.Run(outcome, func(t *testing.T) {
			started := parse[Run](t, call(t, h, "POST", "/api/workflows/agent-test/1/start", testAdmin, "{}", 201))
			call(t, h, "POST", "/api/worker/poll/review-agent", testWorker, `{"workerId":"shared"}`, 204)
			call(t, h, "GET", "/api/tasks/poll/review-agent?workerid=compat", agent.Token, "", 204)
			claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/review-agent", agent.Token, `{"workerId":"agent"}`, 200))
			if claim.Task.Type != "AGENT" || claim.RunID != started.ID {
				t.Fatalf("unexpected agent claim: %+v", claim)
			}
			call(t, h, "POST", "/api/tasks/"+claim.Task.ID+"/resolve", testAdmin, "{}", 409)
			complete := "/api/worker/tasks/" + claim.Task.ID + "/complete"
			call(t, h, "POST", complete, agent.Token, fmt.Sprintf(`{"lease":%q,"output":{"decision":"invalid"}}`, claim.Task.Lease), 400)
			result := fmt.Sprintf(`{"lease":%q,"output":{"decision":%q}}`, claim.Task.Lease, outcome)
			call(t, h, "POST", complete, testWorker, result, 403)
			call(t, h, "POST", complete, agent.Token, result, 204)
			call(t, h, "POST", complete, agent.Token, result, 204)
			journal := call(t, h, "GET", "/api/audit?runId="+started.ID+"&action=task.agent-decision&q="+outcome, testAdmin, "", 200)
			entries := parse[struct{ Items []AuditEntry }](t, journal).Items
			if len(entries) != 1 || entries[0].Decision == nil ||
				*entries[0].Decision != (Decision{Kind: "agent", Outcome: outcome, Actor: "ai-reviewer"}) ||
				entries[0].Actor != "ai-reviewer" || entries[0].AuthMethod != "token" ||
				entries[0].Target != claim.Task.ID || strings.Contains(string(journal), agent.Token) {
				t.Fatalf("wrong agent audit: %s", journal)
			}
			run := parse[Run](t, call(t, h, "GET", "/api/runs/"+started.ID, testAdmin, "", 200))
			review := last(&run, "review")
			if review.Decision == nil || *review.Decision != (Decision{Kind: "agent", Outcome: outcome, Actor: "ai-reviewer"}) {
				t.Fatalf("wrong agent provenance: %+v", review.Decision)
			}
			human := last(&run, "human")
			if human == nil || human.Status != "WAITING" || human.Input["outcome"] != outcome || human.Input["kind"] != "agent" {
				t.Fatalf("decision did not reach human step: %+v", human)
			}
			resolved := parse[Run](t, call(t, h, "POST", "/api/tasks/"+human.ID+"/resolve", testAdmin,
				`{"reject":true}`, 200))
			human = last(&resolved, "human")
			if human.Decision == nil || *human.Decision != (Decision{Kind: "human", Outcome: "rejected", Actor: "admin-token"}) {
				t.Fatalf("wrong human provenance: %+v", human.Decision)
			}
		})
	}
}
