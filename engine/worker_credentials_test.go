package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"trustcode.me/batuta/engine/rpc"
)

type issuedWorkerCredential struct {
	workerCredentialInfo
	Token string `json:"token"`
}

func TestScopedWorkerCredentialsAreBoundToQueueDomainAndAttempt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	store.payloadDir = filepath.Join(t.TempDir(), "payloads")
	a := &api{store, testAdmin, testWorker}
	h := a.router()
	credentials := "/api/worker-credentials"
	create := func(name, domain string) issuedWorkerCredential {
		t.Helper()
		body, _ := json.Marshal(Object{"name": name, "grants": []workerQueueGrant{{Queue: "stock", Domain: domain}}, "expiresInDays": 7})
		registered := parse[issuedWorkerCredential](t, call(t, h, "POST", credentials, testAdmin, string(body), 201))
		if !strings.HasPrefix(registered.Token, workerTokenPrefix) || registered.Name != name || len(registered.Grants) != 1 {
			t.Fatalf("invalid credential metadata for %s", name)
		}
		return registered
	}
	primary := create("primary", "west")
	parallel := create("parallel", "west")
	east := create("east", "east")
	limited := create("legacy", "")
	for _, result := range [][]byte{
		call(t, h, "GET", credentials, testAdmin, "", 200),
		call(t, h, "GET", credentials+"/"+primary.ID, testAdmin, "", 200),
	} {
		if strings.Contains(string(result), primary.Token) || strings.Contains(string(result), "digest") {
			t.Fatal("credential returned a secret outside its creation response")
		}
	}
	call(t, h, "POST", credentials, testAdmin, `{"name":"primary","grants":[{"queue":"stock"}]}`, 409)
	call(t, h, "POST", credentials, testAdmin, `{"name":"days","grants":[{"queue":"stock"}],"expiresInDays":0}`, 400)
	saved, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(saved), primary.Token) {
		t.Fatal("worker credential secret stored in plaintext", err)
	}
	call(t, h, "POST", credentials, testAdmin, `{"name":"bad","grants":[{"queue":"stock"},{"queue":"stock"}]}`, 400)
	call(t, h, "GET", credentials, primary.Token, "", 401)
	call(t, h, "POST", "/api/worker/poll/stock", primary.Token, `{"workerId":"w"}`, 403)
	call(t, h, "POST", "/api/worker/poll/another", primary.Token, `{"workerId":"w","domain":"west"}`, 403)
	call(t, h, "POST", "/api/worker/poll/stock", east.Token, `{"workerId":"w","domain":"east"}`, 204)

	wf := "/api/workflows/scoped-worker/1"
	call(t, h, "PUT", wf, testAdmin, `{"steps":[{"id":"stock","type":"WORKER","queue":"stock","input":{"document":"${workflow.input.document}"}}]}`, 201)
	uploaded := parse[Object](t, call(t, h, "POST", "/api/payloads", testAdmin, `{"data":"protected"}`, 201))
	doc, _ := json.Marshal(Object{"input": Object{"document": uploaded}, "taskToDomain": Object{"stock": "west"}})
	run := parse[Run](t, call(t, h, "POST", wf+"/start", testAdmin, string(doc), 201))
	claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/stock", primary.Token, `{"workerId":"w","domain":"west"}`, 200))
	if claim.RunID != run.ID {
		t.Fatal("wrong claim")
	}
	update := "/api/worker/tasks/" + claim.Task.ID
	lease := `{"lease":"` + claim.Task.Lease + `"}`
	completion := `{"lease":"` + claim.Task.Lease + `","output":{"worked":true}}`
	call(t, h, "POST", update+"/heartbeat", parallel.Token, lease, 403)
	call(t, h, "POST", update+"/complete", testWorker, completion, 403)
	call(t, h, "POST", update+"/heartbeat", primary.Token, lease, 204)
	for _, attempt := range []struct {
		token string
		want  int
	}{{primary.Token, 200}, {parallel.Token, 403}, {testWorker, 403}} {
		request := httptest.NewRequest("GET", update+"/payload/"+uploaded["$payload"].(string), nil)
		request.Header.Set("Authorization", "Bearer "+attempt.token)
		request.Header.Set("X-Batuta-Lease", claim.Task.Lease)
		response := httptest.NewRecorder()
		h.ServeHTTP(response, request)
		if response.Code != attempt.want {
			t.Fatalf("payload returned %d, expected %d", response.Code, attempt.want)
		}
	}

	rpcService := &grpcAPI{api: a}
	ctx := func(token string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
	}
	if _, err := rpcService.Poll(ctx(primary.Token), &rpc.PollRequest{Queue: "stock", Domain: "east", WorkerId: "bad"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("gRPC allowed an ungranted domain: %v", err)
	}
	rpcUpdate := &rpc.TaskUpdate{TaskId: claim.Task.ID, Lease: claim.Task.Lease, Message: "grpc ok"}
	if _, err := rpcService.AppendLog(ctx(parallel.Token), rpcUpdate); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("gRPC allowed another credential to append logs: %v", err)
	}
	if _, err := rpcService.AppendLog(ctx(primary.Token), rpcUpdate); err != nil {
		t.Fatal(err)
	}

	store, err = openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h = (&api{store, testAdmin, testWorker}).router()
	call(t, h, "POST", update+"/complete", primary.Token, completion, 204)
	call(t, h, "POST", update+"/complete", primary.Token, completion, 204)
	call(t, h, "POST", update+"/complete", parallel.Token, completion, 403)
	call(t, h, "POST", credentials+"/"+primary.ID+"/revoke", testAdmin, "", 204)
	call(t, h, "POST", credentials+"/"+primary.ID+"/revoke", testAdmin, "", 204)
	call(t, h, "POST", update+"/complete", primary.Token, completion, 401)
	call(t, h, "GET", credentials+"?status=revoked", testAdmin, "", 200)
	replacement := create("primary", "west")
	if replacement.Token == primary.Token {
		t.Fatal("rotation reused a token")
	}
	if err := store.update(func(s *State) error {
		value := s.WorkerCredentials[replacement.ID]
		value.ExpiresAt = time.Now().Add(-time.Second)
		s.WorkerCredentials[replacement.ID] = value
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	call(t, h, "POST", "/api/worker/poll/stock", replacement.Token, `{"workerId":"w","domain":"west"}`, 401)

	call(t, h, "POST", wf+"/start", testAdmin, "{}", 201)
	legacy := parse[Object](t, call(t, h, "GET", "/api/tasks/poll/stock?workerid=legacy", limited.Token, "", 200))
	body, _ := json.Marshal(Object{"taskId": legacy["taskId"], "workflowInstanceId": legacy["workflowInstanceId"], "workerId": "legacy", "status": "COMPLETED"})
	call(t, h, "POST", "/api/tasks", testWorker, string(body), 403)
	call(t, h, "POST", "/api/tasks", limited.Token, string(body), 200)
	store.disableSharedWorkerToken = true
	call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"old"}`, 401)
	call(t, h, "POST", "/api/worker/poll/stock", limited.Token, `{"workerId":"new"}`, 204)
}
