package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const outboundLimit = 4

type httpExecutor struct {
	origins     map[string]bool
	client      *http.Client
	credentials *infisicalHTTP
}

func newHTTPExecutor(config string) (*httpExecutor, error) {
	origins := map[string]bool{}
	for _, raw := range strings.Split(config, ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Hostname() == "" || parsed.User != nil || (parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.Fragment != "" {
			return nil, errors.New("origem HTTP inválida em BATUTA_HTTP_ORIGINS")
		}
		origin, err := originOf(parsed)
		if err != nil {
			return nil, err
		}
		origins[origin] = true
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxConnsPerHost = outboundLimit
	transport.ResponseHeaderTimeout = 15 * time.Second
	executor := &httpExecutor{origins: origins, client: &http.Client{
		Transport: transport, Timeout: 20 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	return executor, nil
}

func originOf(u *url.URL) (string, error) {
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", errors.New("URI precisa usar HTTP ou HTTPS")
	}
	host := u.Hostname()
	if host == "" || u.User != nil {
		return "", errors.New("URI de tarefa HTTP inválida")
	}
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return u.Scheme + "://" + net.JoinHostPort(strings.ToLower(host), port), nil
}

func (executor *httpExecutor) execute(ctx context.Context, claim *Claim) (Object, error) {
	input := claim.Task.Input
	if nested, ok := input["http_request"].(Object); ok {
		input = nested
	}
	raw, _ := input["uri"].(string)
	if raw == "" {
		raw, _ = input["url"].(string)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("URI de tarefa HTTP inválida")
	}
	origin, err := originOf(parsed)
	if err != nil {
		return nil, err
	}
	if !executor.origins[origin] {
		return nil, errors.New("origem HTTP não autorizada para esta instalação")
	}
	method, _ := input["method"].(string)
	method = strings.ToUpper(method)
	if method == "" {
		method = http.MethodGet
	}
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodOptions:
	default:
		return nil, errors.New("método HTTP não suportado")
	}
	var body io.Reader
	if value, ok := input["body"]; ok && value != nil {
		if text, ok := value.(string); ok {
			body = strings.NewReader(text)
		} else {
			encoded, err := json.Marshal(value)
			if err != nil {
				return nil, err
			}
			if len(encoded) > dataLimit {
				return nil, errors.New("corpo HTTP excede 1 MiB")
			}
			body = bytes.NewReader(encoded)
		}
	}
	timeout := 10 * time.Second
	if millis, ok := input["readTimeOut"].(float64); ok && millis > 0 && millis <= 20000 {
		timeout = time.Duration(millis) * time.Millisecond
	}
	if seconds, ok := input["timeoutSeconds"].(float64); ok && seconds > 0 && seconds <= 20 {
		timeout = time.Duration(seconds * float64(time.Second))
	}
	if claim.Task.Deadline != nil {
		timeout = min(timeout, time.Until(*claim.Task.Deadline))
	}
	if timeout <= 0 {
		return nil, errors.New("prazo da tarefa HTTP excedido")
	}
	requestContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestContext, method, parsed.String(), body)
	if err != nil {
		return nil, errors.New("não foi possível construir a requisição HTTP")
	}
	if values, ok := input["headers"].(Object); ok {
		for key, value := range values {
			switch strings.ToLower(key) {
			case "host", "connection", "transfer-encoding", "content-length", "proxy-authorization", "upgrade":
				return nil, fmt.Errorf("cabeçalho HTTP não permitido: %s", key)
			}
			if text, ok := value.(string); ok {
				req.Header.Set(key, text)
			} else if list, ok := value.([]any); ok {
				for _, item := range list {
					if text, ok := item.(string); ok {
						req.Header.Add(key, text)
					}
				}
			}
		}
	}
	if contentType, ok := input["contentType"].(string); ok {
		req.Header.Set("Content-Type", contentType)
	}
	if accept, ok := input["accept"].(string); ok {
		req.Header.Set("Accept", accept)
	}
	if body != nil && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if method != http.MethodHead && method != http.MethodGet && req.Header.Get("Idempotency-Key") == "" {
		req.Header.Set("Idempotency-Key", claim.RunID+":"+claim.Task.Ref)
	}
	if claim.credentialRef != "" {
		if err := executor.credentials.authorize(requestContext, claim, req); err != nil {
			return nil, err
		}
	}
	response, err := executor.client.Do(req)
	if err != nil {
		// Avoid copying a failed request's URL and query parameters into console logs.
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, errors.New("tempo limite da requisição HTTP excedido")
		}
		return nil, errors.New("falha de conexão com o destino HTTP")
	}
	defer response.Body.Close()
	accepted := response.StatusCode >= 200 && response.StatusCode < 300
	if list, ok := input["acceptableStatusCodes"].([]any); ok && len(list) > 0 {
		accepted = false
		for _, value := range list {
			if value == float64(response.StatusCode) {
				accepted = true
				break
			}
		}
	}
	if claim.credentialRef != "" {
		// A remote service can echo Authorization in arbitrary encodings.
		// Credentialed calls persist status only, even on HTTP failure.
		result := Object{"response": Object{"statusCode": response.StatusCode}}
		if !accepted {
			return result, fmt.Errorf("destino HTTP retornou status %d", response.StatusCode)
		}
		return result, nil
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, dataLimit+1))
	if err != nil {
		return nil, errors.New("falha ao ler o corpo da resposta HTTP")
	}
	if len(data) > dataLimit {
		return nil, errors.New("resposta HTTP excede 1 MiB")
	}
	var output any
	if len(data) > 0 {
		if err = json.Unmarshal(data, &output); err != nil {
			output = string(data)
		}
	}
	headers := response.Header.Clone()
	headers.Del("Set-Cookie")
	result := Object{"response": Object{"statusCode": response.StatusCode, "reasonPhrase": http.StatusText(response.StatusCode), "headers": headers, "body": output}}
	if !accepted {
		return result, fmt.Errorf("destino HTTP retornou status %d", response.StatusCode)
	}
	return result, nil
}

func internalWorkerTask(kind string) bool {
	switch kind {
	case "HTTP", "NATS_PUBLISH", "KAFKA_PUBLISH":
		return true
	}
	return false
}

func (s *State) claimSystem(kind string, now time.Time) *Claim {
	var selected candidate
	for _, run := range s.Runs {
		if run.Status != "RUNNING" {
			continue
		}
		for _, step := range run.Definition.Steps {
			task := last(run, step.ID)
			if task == nil || task.Type != kind || task.Status != "QUEUED" || task.Ready.After(now) || step.totalExpired(run, now) {
				continue
			}
			if selected.task == nil || task.Ready.Before(selected.task.Ready) || (task.Ready.Equal(selected.task.Ready) && task.ID < selected.task.ID) {
				selected = candidate{run, task, step}
			}
		}
	}
	if selected.task == nil {
		return nil
	}
	t := selected.task
	t.Status, t.Worker, t.Lease, t.Started = "RUNNING", "batuta-"+strings.ToLower(kind), newID(), newTime(now)
	t.ResponseTimeout = 30
	if selected.step.Timeout > 0 {
		t.Deadline = newTime(now.Add(time.Duration(selected.step.Timeout) * time.Second))
	}
	extend(t, now)
	selected.run.note(now, t.Ref+" · execução interna iniciada")
	return &Claim{Task: t, RunID: selected.run.ID, environment: selected.run.Definition.Environment, workflowName: selected.run.Definition.Name, credentialRef: selected.step.CredentialRef}
}

func runSystemWork(ctx context.Context, store *Store, kind string, execute func(context.Context, *Claim) (Object, error)) {
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, outboundLimit)
	ticker := time.NewTicker(300 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			select {
			case slots <- struct{}{}:
			default:
				continue
			}
			ready, err := store.readExecution(func(s *State) any {
				now := time.Now().UTC()
				for _, run := range s.Runs {
					if run.Status != "RUNNING" {
						continue
					}
					for ref := range run.Tasks {
						if t := last(run, ref); t.Type == kind && t.Status == "QUEUED" && !t.Ready.After(now) {
							return true
						}
					}
				}
				return false
			})
			if err != nil || string(ready) != "true" {
				<-slots
				continue
			}
			var claim *Claim
			if err := store.updateExecution(func(s *State) error { claim = s.claimSystem(kind, time.Now().UTC()); return nil }); err != nil {
				<-slots
				log.Printf("%s dispatch: %v", kind, err)
				continue
			}
			if claim == nil {
				<-slots
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				output, err := execute(ctx, claim)
				if ctx.Err() != nil {
					return
				}
				if commitErr := store.updateExecution(func(s *State) error {
					run, t, step := s.findTask(claim.Task.ID)
					now := time.Now().UTC()
					if t == nil || !leaseActive(t, run, step, now) || !secretEqual(claim.Task.Lease, t.Lease) {
						return nil
					}
					if err != nil {
						s.fail(run, t, step, "FAILED", err.Error(), now)
						t.Output = output
					} else if err := schemaViolation(step.OutputSchema, output); err != nil {
						s.fail(run, t, step, "FAILED", err.Error(), now)
					} else if step.AsyncComplete {
						t.Status, t.Output, t.Lease, t.LeaseUntil = "WAITING", output, "", nil
						run.note(now, t.Ref+" · aguardando sinal")
					} else {
						t.finish("COMPLETED", output, "", now)
						run.note(now, t.Ref+" · execução interna concluída")
					}
					s.advance(run, now)
					return nil
				}); commitErr != nil {
					log.Printf("%s settlement: %v", kind, commitErr)
				}
			}()
		}
	}
}
