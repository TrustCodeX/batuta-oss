package main

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestErrorReporter(t *testing.T) {
	for _, dsn := range []string{"", "invalid"} {
		t.Setenv("SENTRY_DSN", dsn)
		t.Setenv("SENTRY_ENVIRONMENT", "production")
		send, stop := reporter()
		stop()
		if send != nil {
			t.Fatal("expected reporting disabled")
		}
	}
	events := make(chan string, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			z, err := gzip.NewReader(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			defer z.Close()
			reader = z
		}
		b, err := io.ReadAll(reader)
		if err != nil {
			t.Error(err)
		}
		events <- string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	t.Setenv("SENTRY_DSN", strings.Replace(srv.URL, "http://", "http://public@", 1)+"/42")
	t.Setenv("SENTRY_ENVIRONMENT", "production")
	send, stop := reporter()
	if send == nil {
		t.Fatal("reporter unavailable")
	}
	m := newRequestMetrics(&Store{})
	m.report = send
	mux := http.NewServeMux()
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) { http.Error(w, "SECRET", 500) })
	mux.HandleFunc("GET /boom", func(w http.ResponseWriter, r *http.Request) { panic("SECRET") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
	h := m.instrument(mux)
	for _, path := range []string{"/tasks/SECRET?q=SECRET", "/missing", "/readyz"} {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Authorization", "Bearer SECRET")
		req.Header.Set("Cookie", "token=SECRET")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if strings.HasPrefix(path, "/tasks") && rec.Code != 500 {
			t.Fatal(rec.Code)
		}
	}
	func() {
		defer func() {
			if recover() != "SECRET" {
				t.Error("panic swallowed")
			}
		}()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/boom", nil))
	}()
	stop()
	got := map[string]bool{}
	for len(events) > 0 {
		body := <-events
		if strings.Contains(body, "SECRET") {
			t.Fatal("sensitive value in envelope")
		}
		for _, line := range strings.Split(body, "\n") {
			var event struct {
				Release, Environment string
				Exception            []struct {
					Type       string
					Stacktrace struct{ Frames []any }
				}
			}
			if json.Unmarshal([]byte(line), &event) != nil || len(event.Exception) == 0 {
				continue
			}
			if event.Release != buildVersion || event.Environment != "production" || len(event.Exception[0].Stacktrace.Frames) == 0 {
				t.Fatal("missing release, environment or stack")
			}
			kind := event.Exception[0].Type
			if got[kind] {
				t.Fatal("duplicate event", kind)
			}
			got[kind] = true
		}
	}
	if len(got) != 2 || !got["HTTPError"] || !got["HandlerPanic"] {
		t.Fatalf("events %v", got)
	}
}
