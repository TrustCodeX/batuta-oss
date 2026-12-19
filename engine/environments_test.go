package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const firstPromotion = `{"tested":true,"confirmName":"orders","expectedProductionVersion":0}`

func TestWorkflowEnvironments(t *testing.T) {
	testRetentionStores(t, func(t *testing.T, store *Store) {
		h := (&api{store, testAdmin, testWorker}).router()
		const root = "/api/workflows/orders/"
		admin := func(method, path, body string, status int) []byte {
			t.Helper()
			return call(t, h, method, root+path, testAdmin, body, status)
		}
		body := `{"environment":"dev","steps":[{"id":"pack","type":"WORKER","queue":"pack","input":{"env":"${workflow.environment}"}}]}`
		admin("PUT", "1", strings.Replace(body, "dev", "production", 1), 400)
		admin("PUT", "1", strings.Replace(body, "dev", "typo", 1), 400)
		admin("PUT", "1", body, 201)
		call(t, h, "POST", "/api/workflow/orders", testAdmin, "{}", 404)
		admin("PUT", "2", strings.Replace(body, "dev", "sandbox", 1), 201)
		for _, bad := range []string{`{}`, `{"tested":false,"confirmName":"orders","expectedProductionVersion":0}`, `{"tested":true,"confirmName":"wrong","expectedProductionVersion":0}`} {
			admin("POST", "1/promote", bad, 400)
		}
		call(t, h, "POST", root+"1/promote", testWorker, firstPromotion, 401)
		admin("PUT", "concurrency", `{"limit":1}`, 200)
		dev := parse[Run](t, admin("POST", "1/start", "{}", 201))
		sandbox := parse[Run](t, admin("POST", "2/start", "{}", 201))
		published := parse[Definition](t, admin("POST", "1/promote", firstPromotion, 200))
		if published.Version != 3 || published.Environment != production || published.PromotedFrom != 1 {
			t.Fatal(published)
		}
		admin("POST", "2/promote", firstPromotion, 409)
		admin("POST", "3/archive", "", 409)
		admin("DELETE", "3", "", 409)
		admin("PUT", "3", body, 409)
		admin("PUT", "concurrency", `{"limit":2}`, 409)
		admin("PUT", "concurrency", `{"limit":2,"confirmProductionVersion":3}`, 200)
		admin("PUT", "project", `{"project":""}`, 409)
		admin("PUT", "4?project=missing", body, 409)
		if d := parse[Definition](t, admin("PUT", "4", `{"steps":[{"type":"NOOP","id":"next"}]}`, 201)); d.Environment != "dev" {
			t.Fatal("old publisher escaped dev")
		}
		raw := `{"name":"orders","version":3,"tasks":[{"type":"NOOP","taskReferenceName":"other"}]}`
		call(t, h, "PUT", "/api/metadata/workflow", testAdmin, "["+strings.Replace(raw, "orders", "newworkflow", 1)+","+raw+"]", 409)
		call(t, h, "GET", "/api/workflows/newworkflow/3", testAdmin, "", 404)
		call(t, h, "POST", "/api/workflow", testAdmin, `{"workflowDef":`+raw+"}", 409)
		prodID := string(call(t, h, "POST", "/api/workflow/orders", testAdmin, "{}", 200))
		if prod := parse[Run](t, call(t, h, "GET", "/api/runs/"+prodID, testAdmin, "", 200)); prod.Definition.Version != 3 {
			t.Fatal(prod.Definition)
		}
		if d := parse[Definition](t, admin("GET", "1", "", 200)); d.Environment != "dev" {
			t.Fatal("source changed")
		}
		poll := func(token string, want int) []byte {
			t.Helper()
			return call(t, h, "POST", "/api/worker/poll/pack", token, `{"workerId":"w"}`, want)
		}
		for _, item := range []struct{ env, id string }{{production, prodID}, {"sandbox", sandbox.ID}, {"dev", dev.ID}} {
			token := testWorker
			if item.env != production {
				cred := parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin, fmt.Sprintf(`{"name":%q,"environment":%q,"grants":[{"queue":"pack"}]}`, item.env, item.env), 201))
				token = cred.Token
			}
			claim := parse[Claim](t, poll(token, 200))
			if claim.RunID != item.id || claim.Task.Input["env"] != item.env {
				t.Fatalf("wrong %s claim: %+v", item.env, claim)
			}
			poll(token, 204)
			call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", token, `{"lease":"`+claim.Task.Lease+`"}`, 204)
		}
		next := strings.Replace(firstPromotion, ":0", ":3", 1)
		admin("POST", "2/promote", next, 200)
		admin("POST", "3/archive", "", 409)
		restored := parse[Definition](t, admin("POST", "3/promote", strings.Replace(firstPromotion, ":0", ":5", 1), 200))
		if restored.PromotedFrom != 3 || restored.Version != 6 {
			t.Fatal(restored)
		}
		admin("POST", "2/archive", "", 204)
		admin("POST", "2/promote", strings.Replace(firstPromotion, ":0", ":6", 1), 409)
		entries := parse[struct{ Items []AuditEntry }](t, call(t, h, "GET", "/api/audit?action=workflow.promote", testAdmin, "", 200))
		if len(entries.Items) != 3 || entries.Items[0].Actor != "admin-token" {
			t.Fatal(entries)
		}
	})
}

func TestConcurrentPromotionAcrossReplicas(t *testing.T) {
	_, dsn := notificationDB(t)
	const path = "/api/workflows/orders/"
	handlers := []http.Handler{}
	for i, env := range []string{"dev", "sandbox"} {
		store, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		defer store.close()
		h := (&api{store, testAdmin, testWorker}).router()
		handlers = append(handlers, h)
		call(t, h, "PUT", fmt.Sprintf("%s%d", path, i+1), testAdmin,
			fmt.Sprintf(`{"environment":%q,"steps":[{"id":"ok","type":"NOOP"}]}`, env), 201)
	}
	ready := make(chan struct{})
	results := make(chan int, 2)
	for i, h := range handlers {
		go func() {
			req := httptest.NewRequest("POST", fmt.Sprintf("%s%d/promote", path, i+1), strings.NewReader(firstPromotion))
			req.Header.Set("Authorization", "Bearer "+testAdmin)
			req.Header.Set("Content-Type", "application/json")
			res := httptest.NewRecorder()
			<-ready
			h.ServeHTTP(res, req)
			results <- res.Code
		}()
	}
	close(ready)
	first, second := <-results, <-results
	if min(first, second) != 200 || max(first, second) != 409 {
		t.Fatalf("concurrent promotions: %d, %d", first, second)
	}
	for _, h := range handlers {
		versions := parse[struct{ ProductionVersion int }](t, call(t, h, "GET", path+"versions", testAdmin, "", 200))
		if versions.ProductionVersion != 3 {
			t.Fatal(versions)
		}
	}
}

func TestEnvironmentRetryRouting(t *testing.T) {
	testRetentionStores(t, func(t *testing.T, store *Store) {
		h := (&api{store, testAdmin, testWorker}).router()
		const root = "/api/workflows/orders/1"
		call(t, h, "PUT", root, testAdmin, `{"environment":"sandbox","steps":[{"id":"pack","type":"WORKER","queue":"pack"}]}`, 201)
		run := parse[Run](t, call(t, h, "POST", root+"/start", testAdmin, `{"priority":7,"taskToDomain":{"pack":"test"}}`, 201))
		cred := parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin, `{"name":"test","environment":"sandbox","grants":[{"queue":"pack","domain":"test"}]}`, 201))
		poll := func(token string, want int) []byte {
			return call(t, h, "POST", "/api/worker/poll/pack", token, `{"workerId":"w","domain":"test"}`, want)
		}
		claim := parse[Claim](t, poll(cred.Token, 200))
		call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/fail", cred.Token, `{"lease":"`+claim.Task.Lease+`","message":"retry"}`, 204)
		retry := parse[Run](t, call(t, h, "POST", "/api/runs/"+run.ID+"/retry", testAdmin, "", 200))
		poll(testWorker, 204)
		again := parse[Claim](t, poll(cred.Token, 200))
		if again.RunID != retry.ID || retry.Definition.Environment != "sandbox" || retry.Priority != 7 {
			t.Fatalf("retry lost environment, domain or priority: %+v", retry)
		}
	})
}

func TestWorkflowEnvironmentResolution(t *testing.T) {
	s := emptyState()
	now := time.Now().UTC()
	s.Definitions["child"] = map[int]Definition{}
	for i, env := range []string{"", "production", "dev", "sandbox", ""} {
		s.Definitions["child"][i+1] = Definition{Name: "child", Version: i + 1, Environment: env, Steps: []Step{{ID: "done", Type: "NOOP"}}}
	}
	if d, _ := s.definition("child", 0, false); d.Version != 2 {
		t.Fatal("unclassified version displaced production")
	}
	if _, ok := s.definitionIn("child", 2, "dev", false); ok {
		t.Fatal("cross-environment subworkflow")
	}
	for i, env := range []string{production, "dev", "sandbox"} {
		parent := s.start(Definition{Name: "parent", Environment: env, Version: 1, Steps: []Step{{ID: "child", Type: "SUB_WORKFLOW", Workflow: "child"}}}, nil, "", "", "", now)
		s.advance(parent, now)
		child := s.Runs[last(parent, "child").Child]
		if child == nil || child.Definition.Version != i+2 {
			t.Fatalf("wrong child in %s: %+v", env, child)
		}
	}
	s.Triggers["prod"] = Trigger{Enabled: true, Name: "prod", Event: "paid", Workflow: "child"}
	s.Triggers["dev"] = Trigger{Enabled: true, Name: "dev", Event: "paid", Workflow: "child", Version: 3}
	for _, env := range []string{production, "dev", "sandbox"} {
		ev, created, err := s.publishEvent(Event{ID: "same", Environment: env, Name: "paid", Correlation: "A"}, now)
		if err != nil || !created {
			t.Fatalf("%s event: %v", env, err)
		}
		count := 0
		for _, run := range s.Runs {
			if run.TriggerEvent == ev.ID {
				count++
				if run.Definition.Environment != env {
					t.Fatal("trigger crossed environments")
				}
			}
		}
		if env == "sandbox" && count != 0 || env != "sandbox" && count != 1 {
			t.Fatal(env, count)
		}
		match := s.matchingEvent(&Run{Definition: Definition{Environment: env}, Correlation: "A"}, &Task{Created: now}, Step{Event: "paid"})
		if match.ID != ev.ID {
			t.Fatal(env, match)
		}
	}
}

func TestEnvironmentIntegrations(t *testing.T) {
	// Real HTTP calls with three distinct allowlists and no external network.
	profiles := environmentIntegrations{}
	defer profiles.close()
	endpoints := map[string]string{}
	var hits atomic.Int32
	for _, env := range []string{"dev", "sandbox", production} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			fmt.Fprintf(w, `{"target":%q}`, env)
		}))
		defer srv.Close()
		prefix := "BATUTA_" + strings.ToUpper(env) + "_"
		key := env
		if env == production {
			prefix = "BATUTA_"
			key = ""
		}
		for _, name := range []string{"HTTP_CREDENTIALS", "KAFKA_BROKERS", "KAFKA_TOPICS", "KAFKA_INGRESS_TOPICS", "KAFKA_INGRESS_GROUP", "NATS_URL", "NATS_CREDS", "NATS_PUBLISH_STREAM", "NATS_PUBLISH_SUBJECTS", "NATS_DURABLE", "NATS_INGRESS_STREAM"} {
			t.Setenv(prefix+name, "")
		}
		t.Setenv(prefix+"HTTP_ORIGINS", srv.URL)
		profile, err := openWorkflowIntegrations(key)
		if err != nil {
			t.Fatal(err)
		}
		profiles[env], endpoints[env] = profile, srv.URL
	}
	for env := range profiles {
		for destination, url := range endpoints {
			s := emptyState()
			now := time.Now().UTC()
			run := s.start(Definition{Name: "orders", Environment: env, Version: 1, Steps: []Step{{ID: "send", Type: "HTTP", Input: Object{"uri": url}}}}, nil, "", "", "", now)
			s.advance(run, now)
			c := s.claimSystem("HTTP", now)
			if c == nil {
				t.Fatal("missing HTTP claim")
			}
			_, err := profiles.execute(t.Context(), c)
			if (err == nil) != (env == destination) {
				t.Fatalf("%s -> %s: %v", env, destination, err)
			}
		}
	}
	if hits.Load() != 3 {
		t.Fatal(hits.Load())
	}
}

func TestEnvironmentLegacyAdoption(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "POST", "/api/meta/import", testAdmin, `{"name":"orders","version":4,"tasks":[{"type":"NOOP","taskReferenceName":"wait"}]}`, 201)
	call(t, h, "POST", "/api/workflows/orders/4/promote", testAdmin, strings.TrimSuffix(firstPromotion, "}")+`,"extensionCredentials":{"a":"b"}}`, 400)
	call(t, h, "POST", "/api/workflows/orders/4/promote", testAdmin, firstPromotion, 200)
	call(t, h, "PUT", "/api/metadata/workflow", testAdmin, `{"name":"orders","version":5,"tasks":[{"type":"NOOP","taskReferenceName":"wait"}]}`, 200)
	if metadata := parse[Object](t, call(t, h, "GET", "/api/metadata/workflow/orders?version=5", testAdmin, "", 200)); metadata["environment"] != "dev" {
		t.Fatal(metadata)
	}
	d := parse[Object](t, call(t, h, "GET", "/api/metadata/workflow/orders", testAdmin, "", 200))
	if d["environment"] != production || d["version"] != float64(4) {
		t.Fatal(d)
	}
	call(t, h, "POST", "/api/workflows/orders/4/archive", testAdmin, "", 409)
}

func TestPromotionIsolatesExtensionCredentials(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	install := func(environment string) issuedWorkerCredential {
		c := parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin, fmt.Sprintf(`{"name":%q,"environment":%q,"grants":[{"queue":"notify"}]}`, environment, environment), 201))
		call(t, h, "POST", "/api/worker/extension", c.Token, `{"op":"register","manifest":{"name":"Chat","id":"chat","version":"1.0.0","actions":[{"id":"send","type":"WORKER","label":"Send","queue":"notify"}]}}`, 200)
		call(t, h, "PUT", "/api/settings/CHANNEL", testAdmin, fmt.Sprintf(`{"workflow":"orders","step":"send","credential":%q,"kind":"env","value":%q}`, c.ID, environment), 200)
		return c
	}
	dev, prod := install("dev"), install(production)
	const root = "/api/workflows/orders/"
	body := `{"environment":"dev","steps":[{"id":"send","type":"WORKER","queue":"notify","extension":{"id":"chat","version":"1.0.0","action":"send","credential":"` + dev.ID + `"}}]}`
	call(t, h, "PUT", root+"1", testAdmin, strings.Replace(body, dev.ID, prod.ID, 1), 400)
	call(t, h, "PUT", root+"1", testAdmin, body, 201)
	call(t, h, "POST", root+"1/promote", testAdmin, firstPromotion, 409)
	mapping := strings.TrimSuffix(firstPromotion, "}") + `,"extensionCredentials":{"` + dev.ID + `":"` + prod.ID + `"}}`
	call(t, h, "POST", root+"1/promote", testAdmin, mapping, 200)
	for i, c := range []issuedWorkerCredential{dev, prod} {
		path := fmt.Sprintf("%s%d/start", root, i+1)
		call(t, h, "POST", path, testAdmin, `{}`, 201)
		claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/notify", c.Token, `{"workerId":"bot"}`, 200))
		data := parse[struct{ Env map[string]string }](t, call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/settings", c.Token, `{"lease":"`+claim.Task.Lease+`"}`, 200))
		if data.Env["CHANNEL"] != c.Environment {
			t.Fatal(data)
		}
	}
}
