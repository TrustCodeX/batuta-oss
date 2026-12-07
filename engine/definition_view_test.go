package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkflowValidationAndImmutableVersionDiff(t *testing.T) {
	store, err := openStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	base := "/api/workflows/compare"
	old := `{"name":"compare","version":1,"description":"first","steps":[{"id":"stock","type":"WORKER","queue":"stock"},
{"id":"other","type":"SET","after":["stock"]}]}`
	next := `{"name":"compare","version":2,"description":"second","steps":[{"id":"stock","type":"WORKER","queue":"retail"},
{"id":"message","type":"WAIT_SIGNAL","signal":"paid","after":["stock"]}]}`
	call(t, h, "POST", "/api/workflows/validate", testWorker, next, 401)
	validate := func(body string, available bool) {
		t.Helper()
		validated := parse[struct {
			Valid      bool
			CanPublish bool
			Warnings   []string
		}](t, call(t, h, "POST", "/api/workflows/validate", testAdmin, body, 200))
		if !validated.Valid || validated.CanPublish != available || len(validated.Warnings) != 0 {
			t.Fatalf("unexpected validation result: %+v", validated)
		}
	}
	validate(old, true)
	call(t, h, "GET", base+"/1", testAdmin, "", 404)
	call(t, h, "PUT", base+"/1", testAdmin, old, 201)
	validate(old, false)
	validate(next, true)
	call(t, h, "PUT", base+"/2", testAdmin, next, 201)
	call(t, h, "POST", base+"/1/archive", testAdmin, "", 204)
	versions := parse[struct{ Items []definitionVersion }](t, call(t, h, "GET", base+"/versions", testAdmin, "", 200))
	if len(versions.Items) != 2 || versions.Items[0].Version != 2 || !versions.Items[1].Archived {
		t.Fatalf("wrong version history: %+v", versions.Items)
	}
	invalid := `{"name":"compare","version":3,"steps":[{"id":"first","type":"SET","after":["second"]},{"id":"second","type":"SET","after":["first"]}]}`
	call(t, h, "POST", "/api/workflows/validate", testAdmin, invalid, 400)
	missing := `{"name":"compare","version":3,"steps":[{"id":"child","type":"SUB_WORKFLOW","workflow":"future"}]}`
	warning := string(call(t, h, "POST", "/api/workflows/validate", testAdmin, missing, 200))
	if !strings.Contains(warning, "Subworkflow ainda indisponível") {
		t.Fatal("validation did not report unavailable subworkflow")
	}
	delta := parse[struct{ Changes []workflowChange }](t, call(t, h, "GET", base+"/diff?from=1&to=2", testAdmin, "", 200))
	found := map[string]workflowChange{}
	for _, change := range delta.Changes {
		found[change.Ref+"/"+change.Field] = change
	}
	if found["/description"].Before != "first" || found["/description"].After != "second" ||
		found["stock/queue"].Before != "stock" || found["stock/queue"].After != "retail" ||
		found["message/"].Kind != "added" || found["other/"].Kind != "removed" || found["/stepOrder"].Kind != "modified" {
		t.Fatalf("wrong workflow comparison: %+v", delta)
	}
	empty := parse[struct{ Changes []workflowChange }](t, call(t, h, "GET", base+"/diff?from=2&to=2", testAdmin, "", 200))
	if len(empty.Changes) != 0 {
		t.Fatalf("definition changed under validation: %+v", empty)
	}
	call(t, h, "GET", base+"/diff?from=2&to=3", testAdmin, "", 404)
	call(t, h, "GET", base+"/diff?from=x&to=3", testAdmin, "", 400)
}
