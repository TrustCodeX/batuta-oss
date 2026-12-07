package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestHTTPReadinessExampleReportsHealthyAndDegraded(t *testing.T) {
	content, err := os.ReadFile("../examples/http-readiness.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			ready := status == http.StatusOK
			db, expected := "up", "COMPLETED"
			if !ready {
				db, expected = "down", "FAILED"
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/readyz" || r.Header.Get("Authorization") != "" {
					http.Error(w, "unexpected probe", http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				_ = json.NewEncoder(w).Encode(Object{"ready": ready, "db": db, "broker": "up"})
			}))
			defer server.Close()
			var definition Definition
			if err := json.Unmarshal([]byte(strings.ReplaceAll(string(content), "https://servico.example", server.URL)), &definition); err != nil {
				t.Fatal(err)
			}
			if err := validate(definition); err != nil {
				t.Fatal(err)
			}
			executor, err := newHTTPExecutor(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			s := emptyState()
			now := time.Now()
			run := s.start(definition, nil, "", "", "", now)
			s.advance(run, now)
			claim := s.claimSystem("HTTP", now)
			if claim == nil {
				t.Fatal("probe not queued")
			}
			output, err := executor.execute(t.Context(), claim)
			if err != nil {
				t.Fatal(err)
			}
			claim.Task.finish("COMPLETED", output, "", now)
			s.advance(run, now)
			if run.Status != expected || run.Output["ready"] != ready || run.Output["db"] != db ||
				run.Output["broker"] != "up" || run.Output["http_status"] != status {
				t.Fatalf("unexpected state %s: %#v", run.Status, run.Output)
			}
		})
	}
}
