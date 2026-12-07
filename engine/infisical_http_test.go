package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
)

func TestCredentialedHTTP(t *testing.T) {
	var mu sync.Mutex
	current := "fixture-original"
	reads, requests := 0, 0
	secretStore := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		reads++
		if r.Method != http.MethodGet || r.URL.Path != "/api/v3/secrets/raw/HTTP_BEARER" ||
			r.URL.Query().Get("environment") != "pilot" || r.URL.Query().Get("workspaceId") != "workspace" ||
			r.URL.Query().Get("secretPath") != "/pilot" || r.Header.Get("Authorization") != "Bearer read-only" {
			t.Error("unexpected credential lookup")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(Object{"secret": Object{"secretValue": current}})
	}))
	defer secretStore.Close()

	status := http.StatusOK
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		requests++
		if r.Header.Get("Authorization") != "Bearer "+current {
			t.Error("wrong request credential")
		}
		w.Header().Set("X-Echo", current)
		if status == http.StatusFound {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(status)
		fmt.Fprint(w, current)
	}))
	defer receiver.Close()

	executor, err := newHTTPExecutor(receiver.URL)
	if err != nil {
		t.Fatal(err)
	}
	executor.credentials, err = newInfisicalHTTP(secretStore.URL, "read-only", fmt.Sprintf(
		`{"pilot":{"workflow":"example","step":"request","method":"GET","url":%q,"workspaceId":"workspace","environment":"pilot","secretPath":"/pilot","secretKey":"HTTP_BEARER"}}`,
		receiver.URL+"/check"), executor.client)
	if err != nil {
		t.Fatal(err)
	}
	input := Object{"uri": receiver.URL + "/check"}
	claim := &Claim{workflowName: "example", credentialRef: "pilot", Task: &Task{Ref: "request", Input: input}}

	for _, attempt := range []struct {
		value  string
		status int
	}{
		{"fixture-original", http.StatusOK},
		{"fixture-rotated", http.StatusOK},
		{"fixture-rotated", http.StatusUnauthorized},
		{"fixture-rotated", http.StatusFound},
	} {
		mu.Lock()
		current, status = attempt.value, attempt.status
		mu.Unlock()
		result, err := executor.execute(context.Background(), claim)
		if (err == nil) != (attempt.status == http.StatusOK) ||
			!reflect.DeepEqual(result, Object{"response": Object{"statusCode": attempt.status}}) {
			t.Fatal("credentialed request must persist only its HTTP status")
		}
	}
	mu.Lock()
	readCount, requestCount := reads, requests
	mu.Unlock()
	if readCount != 4 || requestCount != 4 || !reflect.DeepEqual(input, Object{"uri": receiver.URL + "/check"}) {
		t.Fatal("each attempt must read its own credential without changing input or following redirects")
	}

	for _, rejected := range []*Claim{
		{workflowName: "other", credentialRef: "pilot", Task: claim.Task},
		{workflowName: "example", credentialRef: "pilot", Task: &Task{Ref: "other", Input: input}},
		{workflowName: "example", credentialRef: "pilot", Task: &Task{Ref: "request", Input: Object{"uri": receiver.URL + "/other"}}},
		{workflowName: "example", credentialRef: "pilot", Task: &Task{Ref: "request", Input: Object{"uri": input["uri"], "method": "POST"}}},
		{workflowName: "example", credentialRef: "pilot", Task: &Task{Ref: "request", Input: Object{"uri": input["uri"], "headers": Object{"authorization": "Bearer override"}}}},
	} {
		if _, err := executor.execute(context.Background(), rejected); err == nil {
			t.Fatal("credential binding accepted an unauthorized request")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if reads != 4 || requests != 4 {
		t.Fatal("rejected requests must not consult the secret store or reach the destination")
	}
}
