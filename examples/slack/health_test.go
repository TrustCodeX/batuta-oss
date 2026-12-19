package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPollHealth(t *testing.T) {
	mark := filepath.Join(t.TempDir(), "progress")
	t.Setenv("BATUTA_HEALTH_FILE", mark)
	if healthy() {
		t.Fatal("no poll yet")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer server.Close()
	worker := worker{base: server.URL, token: "fixture"}
	if worker.once(context.Background(), "") != nil || !healthy() {
		t.Fatal("empty successful poll must count")
	}
	for _, age := range []time.Duration{121 * time.Second, -time.Minute} {
		stamp := time.Now().Add(-age)
		if err := os.Chtimes(mark, stamp, stamp); err != nil {
			t.Fatal(err)
		}
		if healthy() {
			t.Fatal("invalid timestamp")
		}
	}
	server.Close()
	if worker.once(context.Background(), "") == nil || healthy() {
		t.Fatal("failed poll advanced timestamp")
	}
}
