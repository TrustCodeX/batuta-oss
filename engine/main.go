package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

var buildVersion = "dev"
var buildRevision = "unknown"

func setting(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "import-postgres" || os.Args[1] == "backup-state") {
		if err := storageCommand(os.Args[1]); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		client := &http.Client{Timeout: 2 * time.Second}
		response, err := client.Get("http://127.0.0.1:8080/healthz")
		if err != nil {
			log.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			log.Fatalf("healthcheck: HTTP %d", response.StatusCode)
		}
		return
	}
	admin, worker := os.Getenv("BATUTA_ADMIN_TOKEN"), os.Getenv("BATUTA_WORKER_TOKEN")
	if len(admin) < 24 || len(worker) < 24 || admin == worker {
		log.Fatal("configure tokens distintos com no mínimo 24 caracteres")
	}
	var store *Store
	var err error
	if database := os.Getenv("BATUTA_DATABASE_URL"); database != "" {
		store, err = openPostgres(database, os.Getenv("BATUTA_IMPORT_SNAPSHOT"))
	} else {
		if os.Getenv("BATUTA_REQUIRE_POSTGRES") == "true" {
			log.Fatal("BATUTA_DATABASE_URL obrigatória; fallback para arquivo desativado")
		}
		store, err = openStore(setting("BATUTA_DB", "data/batuta.json"))
	}
	if err != nil {
		log.Fatal(err)
	}
	defer store.close()
	if os.Getenv("BATUTA_LOCAL_AUTH") == "true" {
		if err := store.enableLocalAuth(os.Getenv("BATUTA_PUBLIC_URL"), os.Getenv("BATUTA_LOCAL_ADMIN_PASSWORD")); err != nil {
			log.Fatal(err)
		}
	}
	store.retentionDir = setting("BATUTA_RETENTION_DIR", "data/run-exports")
	keepHistory, err := retentionDuration(os.Getenv("BATUTA_RETENTION_DAYS"))
	if err != nil {
		log.Fatal(err)
	}
	store.disableSharedWorkerToken = os.Getenv("BATUTA_DISABLE_SHARED_WORKER_TOKEN") == "true"
	store.metricsToken = os.Getenv("BATUTA_METRICS_TOKEN")
	if store.metricsToken != "" && (len(store.metricsToken) < 24 || store.metricsToken == admin || store.metricsToken == worker) {
		log.Fatal("configure BATUTA_METRICS_TOKEN com no mínimo 24 caracteres e separado dos demais tokens")
	}
	store.workflowClient, err = newWorkflowClientAccess(os.Getenv("BATUTA_WORKFLOW_CLIENT_TOKEN"),
		os.Getenv("BATUTA_WORKFLOW_CLIENT_WORKFLOWS"), admin, worker, store.metricsToken)
	if err != nil {
		log.Fatal(err)
	}
	store.approvalClient, err = newWorkflowClientAccess(os.Getenv("BATUTA_APPROVAL_CLIENT_TOKEN"),
		os.Getenv("BATUTA_APPROVAL_CLIENT_WORKFLOWS"), admin, worker, store.metricsToken, store.workflowClient.token)
	if err != nil {
		log.Fatal("configuração do cliente de aprovação: ", err)
	}
	store.decisionClient, err = newScopedClientAccess(os.Getenv("BATUTA_DECISION_CLIENT_TOKEN"),
		os.Getenv("BATUTA_DECISION_CLIENT_DECISIONS"), "decisões", admin, worker, store.metricsToken,
		store.workflowClient.token, store.approvalClient.token)
	if err != nil {
		log.Fatal("configuração do cliente de decisões: ", err)
	}
	store.workflowClientStepSkip = os.Getenv("BATUTA_WORKFLOW_CLIENT_ALLOW_STEP_SKIP") == "true"
	store.payloadDir = os.Getenv("BATUTA_PAYLOAD_DIR")
	store.trustLegacyWorkerToken = os.Getenv("BATUTA_LEGACY_TRUST_WORKER_TOKEN") == "true"
	if store.payloadDir == "" && store.path != "" {
		store.payloadDir = filepath.Join(filepath.Dir(store.path), "payloads")
	}
	executor, err := newHTTPExecutor(os.Getenv("BATUTA_HTTP_ORIGINS"))
	if err != nil {
		log.Fatal(err)
	}
	executor.credentials, err = newInfisicalHTTP(
		os.Getenv("BATUTA_INFISICAL_URL"), os.Getenv("BATUTA_INFISICAL_TOKEN"),
		os.Getenv("BATUTA_HTTP_CREDENTIALS"), executor.client,
	)
	if err != nil {
		log.Fatal(err)
	}
	bridge, err := openEventBridge(natsConfig{
		URL: os.Getenv("BATUTA_NATS_URL"), Creds: os.Getenv("BATUTA_NATS_CREDS"),
		SubscribeStream: os.Getenv("BATUTA_NATS_INGRESS_STREAM"), Durable: os.Getenv("BATUTA_NATS_DURABLE"),
		PublishSubjects: os.Getenv("BATUTA_NATS_PUBLISH_SUBJECTS"), PublishStream: os.Getenv("BATUTA_NATS_PUBLISH_STREAM"),
	})
	if err != nil {
		log.Fatal(err)
	}
	if bridge != nil {
		defer bridge.close()
	}
	kafka, kafkaInput, err := kafkaFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	if kafka != nil {
		defer kafka.client.Close()
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	store.identity, err = openConsoleOIDCFromEnv(ctx)
	if err != nil {
		log.Fatal(err)
	}
	handlers := &api{store, admin, worker}
	rpcDone, err := startRPC(ctx, handlers, os.Getenv("BATUTA_GRPC_ADDR"), os.Getenv("BATUTA_GRPC_TLS_CERT"),
		os.Getenv("BATUTA_GRPC_TLS_KEY"), os.Getenv("BATUTA_GRPC_ALLOW_PLAINTEXT") == "true")
	if err != nil {
		log.Fatal(err)
	}
	report, stopReporting := reporter()
	defer stopReporting()
	server := &http.Server{Addr: setting("BATUTA_ADDR", "127.0.0.1:8080"), Handler: handlers.routerWithReporter(report), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 12 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	notificationsDone, err := startWorkerNotifications(ctx, store)
	if err != nil {
		log.Fatal(err)
	}
	outboundDone := make(chan struct{})
	natsDone := make(chan struct{})
	kafkaDone := make(chan struct{})
	kafkaInputDone := make(chan struct{})
	go func() { defer close(outboundDone); runSystemWork(ctx, store, "HTTP", executor.execute) }()
	go func() { defer close(natsDone); runSystemWork(ctx, store, "NATS_PUBLISH", bridge.publishTask) }()
	go func() { defer close(kafkaDone); runSystemWork(ctx, store, "KAFKA_PUBLISH", kafka.publishTask) }()
	go func() { defer close(kafkaInputDone); kafkaInput.consume(ctx, store) }()
	if bridge != nil {
		if err := bridge.subscribe(ctx, store); err != nil {
			log.Fatal(err)
		}
	}
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if err := store.tickIfDue(now.UTC()); err != nil {
					log.Printf("scheduler: %v", err)
				}
			}
		}
	}()
	if store.pg != nil && store.pg.batchedAudit {
		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					op, cancel := context.WithTimeout(ctx, storageTimeout)
					err := store.compactAudit(op)
					cancel()
					if err != nil && ctx.Err() == nil {
						log.Printf("audit cleanup: %v", err)
					}
				}
			}
		}()
	}
	deletionDone := make(chan struct{})
	go func() { defer close(deletionDone); store.runDefinitionDeletions(ctx) }()
	retentionDone := make(chan struct{})
	go func() { defer close(retentionDone); store.runRetention(ctx, keepHistory) }()
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		server.Shutdown(shutdown)
	}()
	log.Printf("Batuta engine listening on %s", server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	cancel()
	<-shutdownDone
	<-deletionDone
	<-retentionDone
	<-notificationsDone
	<-outboundDone
	<-natsDone
	<-kafkaDone
	<-kafkaInputDone
	<-rpcDone
}
