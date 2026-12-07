package main

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/structpb"

	"trustcode.me/batuta/engine/rpc"
)

func TestNativeRPCWorkerAndWorkflow(t *testing.T) {
	store, _ := openStore("")
	handlers := &api{store, testAdmin, testWorker}
	call(t, handlers.router(), "PUT", "/api/workflows/rpc/1", testAdmin, `{"steps":[{"id":"job","type":"WORKER","queue":"jobs"}]}`, 201)
	listener := bufconn.Listen(1 << 20)
	server := newRPCServer(handlers)
	defer server.Stop()
	go server.Serve(listener)
	client, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*4)
	defer cancel()
	admin := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+testAdmin)
	worker := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+testWorker)
	workflows, workers := rpc.NewWorkflowsClient(client), rpc.NewWorkersClient(client)
	started, err := workflows.Start(admin, &rpc.StartRequest{Workflow: "rpc", Version: 1, IdempotencyKey: "once"})
	if err != nil {
		t.Fatal(err)
	}
	id := started.Fields["id"].GetStringValue()
	if _, err = workers.Poll(admin, &rpc.PollRequest{Queue: "jobs", WorkerId: "grpc"}); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}
	stream, err := workflows.Watch(admin, &rpc.WorkflowRequest{RunId: id})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := stream.Recv()
	if err != nil || snapshot.Fields["status"].GetStringValue() != "RUNNING" {
		t.Fatalf("%v %v", snapshot, err)
	}
	received, err := workers.Poll(worker, &rpc.PollRequest{Queue: "jobs", WorkerId: "grpc"})
	if err != nil || len(received.Claims) != 1 {
		t.Fatalf("%v %v", received, err)
	}
	claim := received.Claims[0]
	output, _ := structpb.NewStruct(Object{"ok": true})
	update := &rpc.TaskUpdate{TaskId: claim.TaskId, Lease: claim.Lease, Output: output}
	if _, err = workers.Complete(worker, update); err != nil {
		t.Fatal(err)
	}
	if _, err = workers.Complete(worker, update); err != nil {
		t.Fatal(err)
	}
	snapshot, err = stream.Recv()
	if err != nil || snapshot.Fields["status"].GetStringValue() != "COMPLETED" {
		t.Fatalf("%v %v", snapshot, err)
	}
}
