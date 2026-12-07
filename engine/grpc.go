package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"

	"trustcode.me/batuta/engine/rpc"
)

type grpcAPI struct {
	rpc.UnimplementedWorkersServer
	rpc.UnimplementedWorkflowsServer
	api *api
}

func newRPCServer(a *api, options ...grpc.ServerOption) *grpc.Server {
	options = append(options, grpc.MaxRecvMsgSize(dataLimit), grpc.MaxSendMsgSize(4*dataLimit))
	server := grpc.NewServer(options...)
	service := &grpcAPI{api: a}
	rpc.RegisterWorkersServer(server, service)
	rpc.RegisterWorkflowsServer(server, service)
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, healthServer)
	return server
}

func startRPC(ctx context.Context, a *api, addr, certificate, key string, plaintext bool) (<-chan struct{}, error) {
	if addr == "" {
		done := make(chan struct{})
		close(done)
		return done, nil
	}
	var options []grpc.ServerOption
	if certificate != "" || key != "" {
		if certificate == "" || key == "" {
			return nil, errors.New("gRPC exige o arquivo de certificado e a chave TLS")
		}
		cred, err := credentials.NewServerTLSFromFile(certificate, key)
		if err != nil {
			return nil, err
		}
		options = append(options, grpc.Creds(cred))
	} else if !plaintext {
		host, _, err := net.SplitHostPort(addr)
		ip := net.ParseIP(host)
		if err != nil || (host != "localhost" && (ip == nil || !ip.IsLoopback())) {
			return nil, errors.New("gRPC sem TLS exige loopback ou BATUTA_GRPC_ALLOW_PLAINTEXT=true")
		}
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	server := newRPCServer(a, options...)
	go func() {
		if err := server.Serve(listener); err != nil {
			log.Printf("gRPC server: %v", err)
		}
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		stopped := make(chan struct{})
		go func() { server.GracefulStop(); close(stopped) }()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			server.Stop()
		}
	}()
	return done, nil
}

func rpcAuthorize(ctx context.Context, secret string) error {
	values, _ := metadata.FromIncomingContext(ctx)
	for _, authorization := range values.Get("authorization") {
		if strings.HasPrefix(authorization, "Bearer ") && secretEqual(strings.TrimPrefix(authorization, "Bearer "), secret) {
			return nil
		}
	}
	return status.Error(codes.Unauthenticated, "token de acesso inválido")
}

func (rpcAPI *grpcAPI) workerContext(ctx context.Context) (context.Context, error) {
	values, _ := metadata.FromIncomingContext(ctx)
	for _, authorization := range values.Get("authorization") {
		token, ok := strings.CutPrefix(authorization, "Bearer ")
		if !ok {
			continue
		}
		user, err := rpcAPI.api.workerPrincipal(token)
		if err != nil {
			return ctx, status.Error(codes.Unavailable, "credenciais de worker indisponíveis")
		}
		if user.Role != "" {
			return context.WithValue(ctx, principalContextKey{}, user), nil
		}
	}
	return ctx, status.Error(codes.Unauthenticated, "token de acesso inválido")
}

func rpcError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	var problem apiError
	if !errors.As(err, &problem) {
		return status.Error(codes.Internal, "falha interna no motor")
	}
	code := codes.Internal
	switch problem.status {
	case http.StatusBadRequest:
		code = codes.InvalidArgument
	case http.StatusUnauthorized:
		code = codes.Unauthenticated
	case http.StatusForbidden:
		code = codes.PermissionDenied
	case http.StatusNotFound:
		code = codes.NotFound
	case http.StatusConflict:
		code = codes.FailedPrecondition
	}
	return status.Error(code, problem.message)
}

func rpcObject(value any) (*structpb.Struct, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, rpcError(err)
	}
	var decoded Object
	if err = json.Unmarshal(data, &decoded); err != nil {
		return nil, rpcError(err)
	}
	result, err := structpb.NewStruct(decoded)
	return result, rpcError(err)
}

func (rpcAPI *grpcAPI) Poll(ctx context.Context, request *rpc.PollRequest) (*rpc.PollResponse, error) {
	ctx, err := rpcAPI.workerContext(ctx)
	if err != nil {
		return nil, err
	}
	count := max(1, int(request.GetCount()))
	claims, err := rpcAPI.api.waitForClaims(ctx, request.GetQueue(), request.GetDomain(), request.GetWorkerId(), count,
		false, time.Duration(request.GetWaitMs())*time.Millisecond)
	if err != nil {
		return nil, rpcError(err)
	}
	response := &rpc.PollResponse{}
	for _, claim := range claims {
		input, err := rpcObject(claim.Task.Input)
		if err != nil {
			return nil, err
		}
		item := &rpc.Claim{RunId: claim.RunID, TaskId: claim.Task.ID, TaskReference: claim.Task.Ref,
			Lease: claim.Task.Lease, Attempt: uint32(claim.Task.Attempt), Input: input}
		if claim.Task.LeaseUntil != nil {
			item.LeaseUntilUnixMs = claim.Task.LeaseUntil.UnixMilli()
		}
		if claim.Task.Deadline != nil {
			item.DeadlineUnixMs = claim.Task.Deadline.UnixMilli()
		}
		response.Claims = append(response.Claims, item)
	}
	return response, nil
}

func (rpcAPI *grpcAPI) update(ctx context.Context, action string, request *rpc.TaskUpdate) (*emptypb.Empty, error) {
	ctx, err := rpcAPI.workerContext(ctx)
	if err != nil {
		return nil, err
	}
	update := taskUpdate{Lease: request.GetLease(), Message: request.GetMessage()}
	if request.GetOutput() != nil {
		update.Output = request.GetOutput().AsMap()
	}
	if err := rpcAPI.api.settleTask(ctx, request.GetTaskId(), action, update); err != nil {
		return nil, rpcError(err)
	}
	return &emptypb.Empty{}, nil
}

func (rpcAPI *grpcAPI) Heartbeat(ctx context.Context, r *rpc.TaskUpdate) (*emptypb.Empty, error) {
	return rpcAPI.update(ctx, "heartbeat", r)
}

func (rpcAPI *grpcAPI) AppendLog(ctx context.Context, r *rpc.TaskUpdate) (*emptypb.Empty, error) {
	return rpcAPI.update(ctx, "logs", r)
}

func (rpcAPI *grpcAPI) Complete(ctx context.Context, r *rpc.TaskUpdate) (*emptypb.Empty, error) {
	return rpcAPI.update(ctx, "complete", r)
}

func (rpcAPI *grpcAPI) Fail(ctx context.Context, r *rpc.TaskUpdate) (*emptypb.Empty, error) {
	return rpcAPI.update(ctx, "fail", r)
}

func (rpcAPI *grpcAPI) Start(ctx context.Context, request *rpc.StartRequest) (*structpb.Struct, error) {
	if err := rpcAuthorize(ctx, rpcAPI.api.admin); err != nil {
		return nil, err
	}
	input := startRequest{Correlation: request.GetCorrelationId(), Priority: int(request.GetPriority()), Domains: request.GetTaskToDomain()}
	if request.GetInput() != nil {
		input.Input = request.GetInput().AsMap()
	}
	run, _, err := rpcAPI.api.startWorkflow(principal{Role: "admin", Method: "token"}, request.GetWorkflow(), int(request.GetVersion()), request.GetIdempotencyKey(), input)
	if err != nil {
		return nil, rpcError(err)
	}
	return rpcObject(run)
}

func (rpcAPI *grpcAPI) get(id string) (*structpb.Struct, error) {
	raw, err := rpcAPI.api.store.read(func(s *State) any { return s.Runs[id] })
	if err != nil {
		return nil, rpcError(err)
	}
	if string(raw) == "null" {
		return nil, status.Error(codes.NotFound, "execução não encontrada")
	}
	return rpcObject(raw)
}

func (rpcAPI *grpcAPI) Get(ctx context.Context, request *rpc.WorkflowRequest) (*structpb.Struct, error) {
	if err := rpcAuthorize(ctx, rpcAPI.api.admin); err != nil {
		return nil, err
	}
	return rpcAPI.get(request.GetRunId())
}

func (rpcAPI *grpcAPI) Watch(request *rpc.WorkflowRequest, stream grpc.ServerStreamingServer[structpb.Struct]) error {
	ctx := stream.Context()
	if err := rpcAuthorize(ctx, rpcAPI.api.admin); err != nil {
		return err
	}
	lastUpdate := ""
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		snapshot, err := rpcAPI.get(request.GetRunId())
		if err != nil {
			return err
		}
		updated := snapshot.Fields["updatedAt"].GetStringValue()
		if lastUpdate == "" || lastUpdate != updated {
			if err = stream.Send(snapshot); err != nil {
				return err
			}
			lastUpdate = updated
		}
		if final(snapshot.Fields["status"].GetStringValue()) {
			return nil
		}
		select {
		case <-ctx.Done():
			return rpcError(ctx.Err())
		case <-ticker.C:
		}
	}
}
