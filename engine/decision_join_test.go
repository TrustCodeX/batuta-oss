package main

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"testing"
)

func TestDecisionJoinPolicies(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	checkDecisionJoinPolicies(t, store)
}

func TestPostgresDecisionJoinPolicies(t *testing.T) {
	dsn := os.Getenv("BATUTA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_TEST_DATABASE_URL not set")
	}
	connection, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schema := "batuta_test_" + newID()
	if _, err = db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + schema + " CASCADE")
	query := connection.Query()
	query.Set("search_path", schema)
	connection.RawQuery = query.Encode()
	store, err := openPostgres(connection.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	checkDecisionJoinPolicies(t, store)
}

func checkDecisionJoinPolicies(t *testing.T, store *Store) {
	t.Helper()
	h := (&api{store, testAdmin, testWorker}).router()
	agent := parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin,
		`{"name":"teste-ia","grants":[{"queue":"review-joint"}],"expiresInDays":1}`, 201))
	approval, err := newWorkflowClientAccess("test-joint-approval-token-32", "joint", testAdmin, testWorker, agent.Token)
	if err != nil {
		t.Fatal(err)
	}
	store.approvalClient = approval
	const workflow = "/api/workflows/joint/"
	const definition = `{"steps":[
		{"id":"agent","type":"AGENT","queue":"review-joint"},
		{"id":"human","type":"HUMAN"},
		{"id":"verdict","type":"DECISION_JOIN","after":["agent","human"],
		 "decisionJoin":{"agent":"agent","human":"human","policy":%q}},
		{"id":"proceed","type":"NOOP","after":["verdict"],
		 "when":{"path":"tasks.verdict.decision.outcome","equals":"approved"}}
	]}`
	call(t, h, "PUT", workflow+"1", testAdmin, fmt.Sprintf(definition, ""), 400)
	call(t, h, "PUT", workflow+"1", testAdmin, fmt.Sprintf(definition, "automatic"), 400)

	cases := []struct {
		name       string
		policy     string
		agent      string
		human      string
		outcome    string
		compatible bool
	}{
		{"agreement", "require_agreement", "approved", "approved", "approved", false},
		{"joint-rejection", "require_agreement", "rejected", "rejected", "rejected", false},
		{"disagreement", "require_agreement", "other", "approved", "conflict", false},
		{"human-precedence", "human_overrides", "rejected", "approved", "approved", false},
		{"agent-precedence", "agent_overrides", "approved", "rejected", "approved", true},
	}
	for i, item := range cases {
		t.Run(item.name, func(t *testing.T) {
			path := workflow + fmt.Sprint(i+1)
			call(t, h, "PUT", path, testAdmin, fmt.Sprintf(definition, item.policy), 201)
			start := parse[Run](t, call(t, h, "POST", path+"/start", testAdmin, "{}", 201))
			human := last(&start, "human")
			if item.compatible {
				call(t, h, "POST", "/api/tasks", approval.token, fmt.Sprintf(
					`{"taskId":%q,"workflowInstanceId":%q,"status":"FAILED","outputData":{"decision":"rejected"}}`, human.ID, start.ID), 200)
			} else {
				call(t, h, "POST", "/api/tasks/"+human.ID+"/resolve", testAdmin,
					fmt.Sprintf(`{"reject":%t}`, item.human == "rejected"), 200)
			}
			runPath := "/api/runs/" + start.ID
			r := parse[Run](t, call(t, h, "GET", runPath, testAdmin, "", 200))
			if r.Status != "RUNNING" || last(&r, "verdict") != nil {
				t.Fatalf("joint decision did not wait for the agent: %+v", r)
			}
			claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/review-joint", agent.Token, `{"workerId":"fixture"}`, 200))
			if claim.RunID != r.ID {
				t.Fatalf("unexpected run %s", claim.RunID)
			}
			call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", agent.Token,
				fmt.Sprintf(`{"lease":%q,"output":{"decision":%q}}`, claim.Task.Lease, item.agent), 204)
			r = parse[Run](t, call(t, h, "GET", runPath, testAdmin, "", 200))
			verdict := last(&r, "verdict")
			want := Decision{Kind: "joint", Outcome: item.outcome, Actor: "batuta", Policy: item.policy}
			if verdict == nil || verdict.Decision == nil || *verdict.Decision != want ||
				verdict.Output["agreement"] != (item.agent == item.human) {
				t.Fatalf("wrong verdict: %+v", verdict)
			}
			if verdict.Output["agent"].(Object)["attemptId"] != claim.Task.ID ||
				verdict.Output["human"].(Object)["attemptId"] != human.ID ||
				last(&r, "agent").Decision.Outcome != item.agent || last(&r, "human").Decision.Outcome != item.human {
				t.Fatalf("original votes changed: %+v", verdict.Output)
			}
			next := last(&r, "proceed")
			if item.outcome == "conflict" {
				if r.Status != "FAILED" || next != nil {
					t.Fatalf("disagreement did not block downstream work: %+v", r)
				}
			} else if r.Status != "COMPLETED" || next == nil || (next.Status == "COMPLETED") != (item.outcome == "approved") {
				t.Fatalf("unexpected downstream result: %+v", next)
			}
			audit := parse[struct{ Items []AuditEntry }](t, call(t, h, "GET",
				"/api/audit?runId="+r.ID+"&action=task.decision-join", testAdmin, "", 200))
			if len(audit.Items) != 1 || audit.Items[0].Decision == nil || *audit.Items[0].Decision != want ||
				audit.Items[0].AuthMethod != "system" || audit.Items[0].Target != verdict.ID {
				t.Fatalf("wrong joint audit: %+v", audit.Items)
			}
		})
	}

	t.Run("missing vote cannot be fabricated by skipping a participant", func(t *testing.T) {
		start := parse[Run](t, call(t, h, "POST", workflow+"1/start", testAdmin, "{}", 201))
		runPath := "/api/runs/" + start.ID
		claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/review-joint", agent.Token, `{"workerId":"fixture"}`, 200))
		call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", agent.Token,
			fmt.Sprintf(`{"lease":%q,"output":{"decision":"approved"}}`, claim.Task.Lease), 204)
		waiting := parse[Run](t, call(t, h, "GET", runPath, testAdmin, "", 200))
		if waiting.Status != "RUNNING" || last(&waiting, "verdict") != nil {
			t.Fatal("joint decision did not wait for the human vote")
		}
		call(t, h, "POST", runPath+"/skip/human", testAdmin, `{"taskOutput":{"decision":"approved"}}`, 200)
		result := parse[Run](t, call(t, h, "GET", runPath, testAdmin, "", 200))
		if result.Status != "FAILED" || last(&result, "proceed") != nil || last(&result, "verdict").Decision != nil {
			t.Fatalf("missing vote was accepted: %+v", result)
		}
	})
}
