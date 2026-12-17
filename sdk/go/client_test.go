package batuta

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (rt roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return rt(r) }

func TestWorkerHeartbeatsAndRetriesCompletion(t *testing.T) {
	var claimed atomic.Bool
	var heartbeats atomic.Int32
	var completes atomic.Int32
	finished := make(chan struct{}, 1)
	handle := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer example" {
			w.WriteHeader(401)
			return
		}
		switch r.URL.Path {
		case "/api/worker/poll/stock":
			if claimed.Swap(true) {
				select {
				case <-r.Context().Done():
				case <-time.After(30 * time.Millisecond):
				}
				w.WriteHeader(204)
				return
			}
			json.NewEncoder(w).Encode(Claim{RunID: "run", Task: Task{ID: "task", Lease: "lease"}})
		case "/api/worker/tasks/task/heartbeat":
			heartbeats.Add(1)
			w.WriteHeader(204)
		case "/api/worker/tasks/task/complete":
			if completes.Add(1) == 1 {
				w.WriteHeader(503)
				return
			}
			w.WriteHeader(204)
			select {
			case finished <- struct{}{}:
			default:
			}
		default:
			w.WriteHeader(404)
		}
	})
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		response := httptest.NewRecorder()
		handle.ServeHTTP(response, r)
		return response.Result(), nil
	})
	client, err := New("http://batuta.invalid", "example", &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- client.RunWorker(ctx, WorkerConfig{Queue: "stock", WorkerID: "worker", HeartbeatInterval: 100 * time.Millisecond},
			func(_ context.Context, claim Claim) (Object, error) {
				if claim.RunID != "run" {
					return nil, errors.New("invalid run")
				}
				time.Sleep(250 * time.Millisecond)
				return Object{"ok": true}, nil
			})
	}()
	select {
	case <-finished:
		cancel()
	case <-ctx.Done():
		t.Fatal("task did not finish")
	}
	if err := <-workerDone; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if heartbeats.Load() < 1 || completes.Load() != 2 {
		t.Fatalf("heartbeat=%d complete=%d", heartbeats.Load(), completes.Load())
	}
}

func TestExecutionGraphWaitAndSignal(t *testing.T) {
	stamp := time.Date(2026, 12, 5, 6, 0, 0, 123, time.UTC)
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		res := httptest.NewRecorder()
		if r.UserAgent() != "Batuta-Go-SDK/1.0" || r.Header.Get("Authorization") != "Bearer token" {
			res.WriteHeader(401)
			return res.Result(), nil
		}
		switch r.URL.Path {
		case "/api/runs/run-42":
			json.NewEncoder(res).Encode(Execution{ID: "run-42", Status: "RUNNING", UpdatedAt: stamp})
		case "/api/runs/run-42/graph":
			json.NewEncoder(res).Encode(Graph{RunID: "run-42", Nodes: []GraphNode{{Ref: "wait", Signal: "paid", Status: "WAITING"}}})
		case "/api/runs/run-42/changes":
			if r.URL.Query().Get("after") != stamp.Format(time.RFC3339Nano) || r.URL.Query().Get("wait") != "1" {
				res.WriteHeader(400)
			} else {
				res.WriteHeader(204)
			}
		case "/api/runs/run-42/signals":
			var msg struct {
				Name    string
				Payload Object
			}
			if json.NewDecoder(r.Body).Decode(&msg) != nil || msg.Name != "paid" || msg.Payload["id"] != "42" ||
				r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != "payment-42" {
				res.WriteHeader(400)
				return res.Result(), nil
			}
			res.WriteHeader(201)
			json.NewEncoder(res).Encode(Signal{ID: "message-42", Name: msg.Name, Payload: msg.Payload})
		default:
			res.WriteHeader(404)
		}
		return res.Result(), nil
	})
	c, err := New("https://batuta.invalid", "token", &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	run, err := c.GetExecution(ctx, "run-42")
	if err != nil || run.ID != "run-42" || !run.UpdatedAt.Equal(stamp) {
		t.Fatalf("%+v %v", run, err)
	}
	graph, err := c.GetExecutionGraph(ctx, run.ID)
	if err != nil || len(graph.Nodes) != 1 || graph.Nodes[0].Signal != "paid" {
		t.Fatalf("%+v %v", graph, err)
	}
	if next, err := c.WaitExecutionChange(ctx, run.ID, run.UpdatedAt, 1); next != nil || err != nil {
		t.Fatalf("%+v %v", next, err)
	}
	signal, err := c.SendSignal(ctx, run.ID, "paid", Object{"id": "42"}, "payment-42")
	if err != nil || signal.ID != "message-42" {
		t.Fatalf("%+v %v", signal, err)
	}
}

func TestWakeupClaim(t *testing.T) {
	for _, status := range []int{200, 204, 503} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var m map[string]any
			if json.NewDecoder(r.Body).Decode(&m) != nil || m["waitMs"] != float64(0) || m["notified"] != true {
				t.Error("expected immediate claim")
			}
			w.WriteHeader(status)
			if status == 200 {
				w.Write([]byte(`{"task":{"id":"reserved"}}`))
			}
		}))
		c, err := New(srv.URL, "example", srv.Client())
		if err != nil {
			t.Fatal(err)
		}
		settled, reported := false, false
		config := WorkerConfig{Queue: "stock", WorkerID: "test", OnError: func(error) { reported = true }, WaitForWork: func(context.Context) (func(bool) error, error) {
			return func(ack bool) error {
				settled = true
				if ack != (status < 300) {
					t.Error("wrong disposition")
				}
				return errors.New("lost broker ack")
			}, nil
		}}
		claim, err := c.nextClaim(context.Background(), config)
		srv.Close()
		if !settled || !reported || (err != nil) != (status >= 300) || (claim != nil) != (status == 200) {
			t.Fatal(status, claim, err)
		}
	}
}

func TestIdleNotificationWorkerCancelsWithoutHTTP(t *testing.T) {
	c, err := New("http://localhost", "example", &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("unexpected HTTP poll")
		return nil, errors.New("unexpected poll")
	})})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waiting := make(chan struct{}, 2)
	done := make(chan error, 1)
	go func() {
		done <- c.RunWorker(ctx, WorkerConfig{WorkerID: "idle", Queue: "stock", Concurrency: 2, WaitForWork: func(ctx context.Context) (func(bool) error, error) {
			waiting <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}}, func(context.Context, Claim) (Object, error) { return nil, errors.New("unexpected claim") })
	}()
	for range 2 {
		select {
		case <-waiting:
		case <-time.After(3 * time.Second):
			t.Fatal("worker did not wait")
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("worker failed to stop")
	}
}
