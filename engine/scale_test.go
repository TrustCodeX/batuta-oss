package main

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func scaleDefinition(size int, shape string) Definition {
	steps := make([]Step, size)
	for i := range steps {
		steps[i] = Step{ID: fmt.Sprintf("step-%04d", i), Type: "SET", Input: Object{"value": "${workflow.input.value}"}}
		if i > 0 && shape != "parallel" {
			steps[i].After = []string{steps[i-1].ID}
			steps[i].Input["value"] = "${" + steps[i-1].ID + ".output.value}"
		}
	}
	if shape == "reverse" {
		slices.Reverse(steps)
	}
	return Definition{Name: "scale", Version: 1, Steps: steps}
}

func BenchmarkWorkflowScale(b *testing.B) {
	for _, size := range []int{200, 1200, 2000} {
		for _, shape := range []string{"chain", "reverse", "parallel"} {
			b.Run(fmt.Sprintf("%s/%d", shape, size), func(b *testing.B) {
				d := scaleDefinition(size, shape)
				b.ReportAllocs()
				var passes int
				for b.Loop() {
					s := emptyState()
					now := time.Now()
					r := s.start(d, Object{"value": "fixture"}, "", "", "", now)
					for count := 0; !final(r.Status) && count <= size; count++ {
						s.advance(r, now)
						passes++
					}
					if r.Status != "COMPLETED" || len(r.Tasks) != size {
						b.Fatalf("%s with %d of %d tasks", r.Status, len(r.Tasks), size)
					}
				}
				b.ReportMetric(float64(passes)/float64(b.N), "advances/op")
			})
		}
	}
}

// TestWorkflowScalePostgres exercises the real store and lease path using an
// isolated schema. Seed the large definition directly so this test can measure
// candidates before the public validation limit is raised.
func TestWorkflowScalePostgres(t *testing.T) {
	dsn := os.Getenv("BATUTA_SCALE_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_SCALE_DATABASE_URL not set")
	}
	database, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	small := Definition{Name: "dispatch", Version: 1, Steps: []Step{{ID: "work", Type: "WORKER", Queue: "benchmark"}}}
	for _, size := range []int{200, 1200, 2000} {
		for _, shape := range []string{"chain", "reverse", "parallel"} {
			t.Run(fmt.Sprintf("%s/%d", shape, size), func(t *testing.T) {
				schema := "batuta_scale_" + newID()
				if _, err := database.Exec("CREATE SCHEMA " + schema); err != nil {
					t.Fatal(err)
				}
				defer database.Exec("DROP SCHEMA " + schema + " CASCADE")
				target, err := url.Parse(dsn)
				if err != nil {
					t.Fatal(err)
				}
				params := target.Query()
				params.Set("search_path", schema)
				target.RawQuery = params.Encode()
				large, err := openPostgres(target.String(), "")
				if err != nil {
					t.Fatal(err)
				}
				defer large.close()
				poller, err := openPostgres(target.String(), "")
				if err != nil {
					t.Fatal(err)
				}
				defer poller.close()
				definition := scaleDefinition(size, shape)
				var completion, dispatch []time.Duration
				for range 12 {
					var smallID, largeID string
					if err := large.update(func(s *State) error {
						for id := range s.Runs {
							delete(s.Runs, id)
						}
						clear(s.Workers)
						now := time.Now()
						smallRun := s.start(small, nil, "", "", "", now)
						s.advance(smallRun, now)
						smallID = smallRun.ID
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					started := make(chan struct{})
					outcome := make(chan error, 1)
					start := time.Now()
					go func() {
						outcome <- large.update(func(s *State) error {
							now := time.Now()
							r := s.start(definition, Object{"value": "fixture"}, "", "", "", now)
							largeID = r.ID
							close(started)
							s.advance(r, now)
							return nil
						})
					}()
					select {
					case <-started:
					case err := <-outcome:
						t.Fatalf("failed to start large run: %v", err)
					case <-time.After(10 * time.Second):
						t.Fatal("timed out waiting for the large transaction")
					}
					pollStart := time.Now()
					err := poller.update(func(s *State) error {
						claim := s.poll("benchmark", "benchmark-worker", time.Now())
						if claim == nil || claim.RunID != smallID {
							return fmt.Errorf("small workflow task was not dispatched")
						}
						return nil
					})
					dispatch = append(dispatch, time.Since(pollStart))
					if err != nil {
						t.Fatal(err)
					}
					if err := <-outcome; err != nil {
						t.Fatal(err)
					}
					for i := 0; !final(large.state.Runs[largeID].Status) && i < size; i++ {
						if err := large.tickIfDue(time.Now()); err != nil {
							t.Fatal(err)
						}
					}
					if run := large.state.Runs[largeID]; run.Status != "COMPLETED" || len(run.Tasks) != size {
						t.Fatalf("run status %s, tasks %d/%d", run.Status, len(run.Tasks), size)
					}
					completion = append(completion, time.Since(start))
				}
				slices.Sort(completion)
				slices.Sort(dispatch)
				t.Logf("samples=%d completion_p50=%s completion_p95=%s competing_claim_p50=%s competing_claim_p95=%s",
					len(completion), completion[5].Round(time.Millisecond), completion[11].Round(time.Millisecond),
					dispatch[5].Round(time.Millisecond), dispatch[11].Round(time.Millisecond))
			})
		}
	}
}

func TestWorkflowScaleLimit(t *testing.T) {
	for _, size := range []int{1200, 2000} {
		if err := validate(scaleDefinition(size, "reverse")); err != nil {
			t.Fatalf("%d steps: %v", size, err)
		}
	}
	for _, size := range []int{2000, 2001} {
		d := scaleDefinition(size-1, "parallel")
		d.Steps = append(d.Steps, Step{ID: "loop", Type: "DO_WHILE", Input: Object{"items": []any{}},
			Loop: &LoopConfig{Body: []Step{{ID: "nested", Type: "NOOP"}}}})
		if err := validate(d); err == nil {
			t.Fatalf("%d outer steps plus an inline step should exceed the shared budget", size)
		}
	}
}

func TestCompactExecutionUsesSavedDefinitionAndOmitsAttemptPayloads(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	var id, attempt string
	err = store.update(func(s *State) error {
		d := Definition{Name: "historic", Version: 3, Steps: []Step{{ID: "read", Type: "SET", Input: Object{"value": "fixture-payload"}}}}
		now := time.Now()
		run := s.start(d, nil, "", "", "", now)
		s.advance(run, now)
		id, attempt = run.ID, run.Tasks["read"][0].ID
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	router := (&api{store, testAdmin, testWorker}).router()
	path := "/api/runs/" + id
	call(t, router, "GET", "/api/workflows/historic/3", testAdmin, "", 404)
	saved := parse[Definition](t, call(t, router, "GET", path+"?view=definition", testAdmin, "", 200))
	if saved.Version != 3 || saved.Steps[0].Input["value"] != "fixture-payload" {
		t.Fatal(saved)
	}
	for _, query := range []string{"?view=compact", "/tasks?view=summary&q=read", "/changes?view=compact&after=2000-01-01T00:00:00Z&wait=0"} {
		got := string(call(t, router, "GET", path+query, testAdmin, "", 200))
		if strings.Contains(got, "fixture-payload") || !strings.Contains(got, attempt) {
			t.Fatalf("unexpected response for %s: %s", query, got)
		}
	}
	got := string(call(t, router, "GET", "/api/task-attempts/"+attempt, testAdmin, "", 200))
	if !strings.Contains(got, "fixture-payload") {
		t.Fatal(got)
	}
}

func TestSelectiveRunContextMatchesFullContext(t *testing.T) {
	run := &Run{ID: "run", Input: Object{"first": "value"},
		Scope: Object{"loop": Object{"index": 2}, "tasks": Object{"external": Object{"output": []any{"parent"}}}},
		Tasks: map[string][]*Task{"local": {{Output: Object{"items": []any{float64(4)}}, Status: "COMPLETED"}}}}
	context := run.context()
	for _, path := range []string{"workflow", "workflow.input.first", "local.output.items[0]", "tasks.local.status",
		"tasks.external.output[0]", "external.output[0]", "tasks", "loop", "loop.index", "event", "unknown.output", "local"} {
		want, present := resolvePath(context, path)
		got, found := run.resolvePath(path)
		if found != present || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s got %v, %t, want %v, %t", path, got, found, want, present)
		}
	}
}
