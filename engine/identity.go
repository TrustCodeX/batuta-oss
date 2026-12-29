package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

const oidcCallbackPath = "/api/auth/callback"
const oidcFlowLifetime = 10 * time.Minute
const maxConsoleSessions = 4096

type principal struct {
	Worker    workerAuthorization `json:"-"`
	Workflows map[string]bool     `json:"-"`
	Decisions map[string]bool     `json:"-"`
	Role      string              `json:"role"`
	Method    string              `json:"method"`
	Subject   string              `json:"subject,omitempty"`
	Name      string              `json:"name,omitempty"`
	Email     string              `json:"email,omitempty"`
}

type consoleSession struct {
	User      principal `json:"user"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// Only a local fragment can follow the fixed console root after login.
func consoleFragment(value string) string {
	if !strings.HasPrefix(value, "#/") || len(value) > 1024 || strings.ContainsAny(value, "\r\n\t\x00") {
		return ""
	}
	return value
}

type oidcFlow struct {
	Continue  string    `json:"c,omitempty"`
	State     string    `json:"s"`
	Nonce     string    `json:"n"`
	Verifier  string    `json:"v"`
	ExpiresAt time.Time `json:"e"`
}

type oidcSettings struct {
	Issuer          string
	ProviderName    string
	PublicURL       string
	ClientID        string
	ClientSecret    string
	FlowKey         string
	AdminGroups     []string
	AdminSubjects   []string
	DeveloperGroups []string
	ViewerGroups    []string
	Lifetime        time.Duration
}

type consoleProvider struct {
	oauth    oauth2.Config
	verifier *oidc.IDTokenVerifier
}

type consoleOIDC struct {
	provider atomic.Pointer[consoleProvider]
	client   *http.Client
	origin   string
	secure   bool
	flow     cipher.AEAD
	settings oidcSettings
}

type identityTransport struct {
	base http.RoundTripper
}

func (t identityTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.Header.Set("User-Agent", "Batuta-OIDC/1.0")
	return t.base.RoundTrip(request)
}

func envList(value string) []string {
	result := []string{}
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			result = append(result, item)
		}
	}
	return result
}

func openConsoleOIDCFromEnv(ctx context.Context) (*consoleOIDC, error) {
	issuer := os.Getenv("BATUTA_OIDC_ISSUER")
	if issuer == "" {
		return nil, nil
	}
	lifetime, err := time.ParseDuration(setting("BATUTA_OIDC_SESSION_TTL", "1h"))
	if err != nil {
		return nil, errors.New("BATUTA_OIDC_SESSION_TTL precisa ser uma duração Go")
	}
	auth, err := configureConsoleOIDC(oidcSettings{
		Issuer: issuer, PublicURL: os.Getenv("BATUTA_PUBLIC_URL"), ClientID: os.Getenv("BATUTA_OIDC_CLIENT_ID"),
		ClientSecret: os.Getenv("BATUTA_OIDC_CLIENT_SECRET"), FlowKey: os.Getenv("BATUTA_OIDC_FLOW_KEY"),
		ProviderName: strings.TrimSpace(os.Getenv("BATUTA_OIDC_PROVIDER_NAME")),
		AdminGroups:  envList(os.Getenv("BATUTA_OIDC_ADMIN_GROUPS")), AdminSubjects: envList(os.Getenv("BATUTA_OIDC_ADMIN_SUBJECTS")),
		DeveloperGroups: envList(os.Getenv("BATUTA_OIDC_DEVELOPER_GROUPS")),
		ViewerGroups:    envList(os.Getenv("BATUTA_OIDC_VIEWER_GROUPS")), Lifetime: lifetime,
	})
	if err != nil {
		return nil, err
	}
	go auth.waitForProvider(ctx, 20*time.Second)
	return auth, nil
}

func trustedIdentityURL(raw string, originOnly bool) (*url.URL, error) {
	parsed, err := url.Parse(strings.TrimRight(raw, "/"))
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Fragment != "" || parsed.RawQuery != "" ||
		(originOnly && parsed.Path != "") {
		return nil, errors.New("URL OIDC inválida")
	}
	ip := net.ParseIP(parsed.Hostname())
	if parsed.Scheme != "https" && !(parsed.Scheme == "http" && (ip.IsLoopback() || parsed.Hostname() == "localhost")) {
		return nil, errors.New("OIDC exige HTTPS, exceto em loopback")
	}
	return parsed, nil
}

func configureConsoleOIDC(settings oidcSettings) (*consoleOIDC, error) {
	origin, err := trustedIdentityURL(settings.PublicURL, true)
	if err != nil {
		return nil, fmt.Errorf("BATUTA_PUBLIC_URL: %w", err)
	}
	issuer, err := trustedIdentityURL(settings.Issuer, false)
	if err != nil {
		return nil, fmt.Errorf("BATUTA_OIDC_ISSUER: %w", err)
	}
	if settings.ClientID == "" || settings.ClientSecret == "" || (len(settings.AdminGroups) == 0 && len(settings.AdminSubjects) == 0) {
		return nil, errors.New("configure cliente OIDC confidencial e os administradores autorizados")
	}
	if settings.Lifetime < 5*time.Minute || settings.Lifetime > 12*time.Hour {
		return nil, errors.New("a sessão OIDC deve durar entre 5 minutos e 12 horas")
	}
	// A separate key keeps the browser flow independent of the administrative tokens.
	key, err := hex.DecodeString(settings.FlowKey)
	if err != nil || len(key) != 32 {
		return nil, errors.New("BATUTA_OIDC_FLOW_KEY precisa ter 32 bytes em hexadecimal")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	flow, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	client := &http.Client{
		Transport: identityTransport{base: transport}, Timeout: 8 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	settings.Issuer = issuer.String()
	return &consoleOIDC{client: client, origin: origin.String(), secure: origin.Scheme == "https", flow: flow, settings: settings}, nil
}

func (a *consoleOIDC) waitForProvider(ctx context.Context, retry time.Duration) {
	for ctx.Err() == nil {
		if err := a.connect(ctx); err == nil {
			return
		} else if ctx.Err() == nil {
			log.Printf("login OIDC aguardando discovery: %v", err)
		}
		timer := time.NewTimer(retry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (a *consoleOIDC) connect(ctx context.Context) error {
	discover, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	provider, err := oidc.NewProvider(oidc.ClientContext(discover, a.client), a.settings.Issuer)
	if err != nil {
		return fmt.Errorf("discovery do provedor OIDC: %w", err)
	}
	endpoints := provider.Endpoint()
	var metadata struct {
		JWKSURL string `json:"jwks_uri"`
	}
	if err = provider.Claims(&metadata); err != nil {
		return fmt.Errorf("metadata do provedor OIDC: %w", err)
	}
	for _, endpoint := range []struct{ name, target string }{
		{"autorização", endpoints.AuthURL}, {"token", endpoints.TokenURL}, {"JWKS", metadata.JWKSURL},
	} {
		parsed, err := trustedIdentityURL(endpoint.target, false)
		if err != nil || (strings.HasPrefix(a.settings.Issuer, "https://") && parsed.Scheme != "https") {
			return fmt.Errorf("endpoint OIDC de %s inválido", endpoint.name)
		}
	}
	endpoints.AuthStyle = oauth2.AuthStyleInHeader
	a.provider.Store(&consoleProvider{
		oauth: oauth2.Config{ClientID: a.settings.ClientID, ClientSecret: a.settings.ClientSecret, Endpoint: endpoints,
			RedirectURL: a.origin + oidcCallbackPath, Scopes: []string{oidc.ScopeOpenID, "profile", "email"}},
		verifier: provider.VerifierContext(oidc.ClientContext(context.Background(), a.client), &oidc.Config{ClientID: a.settings.ClientID}),
	})
	return nil
}

func secretID() string {
	value := make([]byte, 32)
	rand.Read(value)
	return base64.RawURLEncoding.EncodeToString(value)
}

func consoleCookieName(secure, flow bool) string {
	name := "batuta-session"
	if flow {
		name = "batuta-oidc"
	}
	if secure {
		return "__Host-" + name
	}
	return name
}

func writeConsoleCookie(w http.ResponseWriter, secure, flow bool, value string, lifetime time.Duration) {
	http.SetCookie(w, &http.Cookie{
		Name: consoleCookieName(secure, flow), Value: value, Path: "/", HttpOnly: true, Secure: secure,
		SameSite: http.SameSiteLaxMode, MaxAge: int(lifetime.Seconds()), Expires: time.Now().Add(lifetime),
	})
}

func (a *consoleOIDC) sealFlow(state oidcFlow) (string, error) {
	raw, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, a.flow.NonceSize())
	rand.Read(nonce)
	sealed := a.flow.Seal(nonce, nonce, raw, []byte(a.origin))
	return base64.RawURLEncoding.EncodeToString(sealed), nil
}

func (a *consoleOIDC) openFlow(cookie string) (oidcFlow, error) {
	var state oidcFlow
	raw, err := base64.RawURLEncoding.DecodeString(cookie)
	if err != nil || len(raw) < a.flow.NonceSize()+a.flow.Overhead() {
		return state, errors.New("sessão de login inválida")
	}
	nonce, sealed := raw[:a.flow.NonceSize()], raw[a.flow.NonceSize():]
	opened, err := a.flow.Open(nil, nonce, sealed, []byte(a.origin))
	if err != nil {
		return state, err
	}
	err = json.Unmarshal(opened, &state)
	if err != nil || !time.Now().Before(state.ExpiresAt) {
		return state, errors.New("sessão de login expirada")
	}
	return state, nil
}

func cookieDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (a *api) authConfig(w http.ResponseWriter, _ *http.Request) {
	auth := a.store.identity
	config := Object{"oidcEnabled": auth != nil, "oidcReady": auth != nil && auth.provider.Load() != nil, "localEnabled": a.store.localAuth != nil}
	if auth != nil && auth.settings.ProviderName != "" {
		config["oidcProviderName"] = auth.settings.ProviderName
	}
	respond(w, http.StatusOK, config)
}

func authHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

func (a *api) authLogin(w http.ResponseWriter, r *http.Request) {
	auth := a.store.identity
	if auth == nil {
		respond(w, http.StatusNotFound, Object{"error": "login via OIDC indisponível"})
		return
	}
	authHeaders(w)
	provider := auth.provider.Load()
	if provider == nil {
		authFailure(w, r, "unavailable")
		return
	}
	state := oidcFlow{Continue: consoleFragment(r.URL.Query().Get("continue")), State: secretID(), Nonce: secretID(), Verifier: oauth2.GenerateVerifier(), ExpiresAt: time.Now().Add(oidcFlowLifetime)}
	sealed, err := auth.sealFlow(state)
	if err != nil {
		authFailure(w, r, "unavailable")
		return
	}
	writeConsoleCookie(w, auth.secure, true, sealed, oidcFlowLifetime)
	target := provider.oauth.AuthCodeURL(state.State, oidc.Nonce(state.Nonce), oauth2.S256ChallengeOption(state.Verifier))
	http.Redirect(w, r, target, http.StatusFound)
}

func authFailure(w http.ResponseWriter, r *http.Request, reason string) {
	http.Redirect(w, r, "/?login_error="+reason, http.StatusSeeOther)
}

type identityClaims struct {
	Name            string   `json:"name"`
	Email           string   `json:"email"`
	EmailVerified   bool     `json:"email_verified"`
	Groups          []string `json:"groups"`
	AuthorizedParty string   `json:"azp"`
}

func overlaps(actual, allowed []string) bool {
	for _, candidate := range actual {
		for _, trusted := range allowed {
			if candidate == trusted {
				return true
			}
		}
	}
	return false
}

func (a *consoleOIDC) configuredRole(subject string, groups []string) string {
	if subject == "" {
		return ""
	}
	if overlaps([]string{subject}, a.settings.AdminSubjects) || overlaps(groups, a.settings.AdminGroups) {
		return "admin"
	}
	if overlaps(groups, a.settings.DeveloperGroups) {
		return "developer"
	}
	if overlaps(groups, a.settings.ViewerGroups) {
		return "viewer"
	}
	return ""
}

func (a *api) authCallback(w http.ResponseWriter, r *http.Request) {
	auth := a.store.identity
	if auth == nil {
		respond(w, http.StatusNotFound, Object{"error": "login via OIDC indisponível"})
		return
	}
	authHeaders(w)
	provider := auth.provider.Load()
	if provider == nil {
		authFailure(w, r, "unavailable")
		return
	}
	cookie, err := r.Cookie(consoleCookieName(auth.secure, true))
	writeConsoleCookie(w, auth.secure, true, "", -time.Second)
	if err != nil {
		authFailure(w, r, "expired")
		return
	}
	state, err := auth.openFlow(cookie.Value)
	query := r.URL.Query()
	if err != nil || !secretEqual(query.Get("state"), state.State) {
		authFailure(w, r, "expired")
		return
	}
	if query.Get("error") != "" || query.Get("code") == "" {
		authFailure(w, r, "declined")
		return
	}
	ctx, cancel := context.WithTimeout(oidc.ClientContext(r.Context(), auth.client), 9*time.Second)
	defer cancel()
	tokens, err := provider.oauth.Exchange(ctx, query.Get("code"), oauth2.VerifierOption(state.Verifier))
	if err != nil {
		authFailure(w, r, "provider")
		return
	}
	raw, ok := tokens.Extra("id_token").(string)
	if !ok {
		authFailure(w, r, "provider")
		return
	}
	verified, err := provider.verifier.Verify(ctx, raw)
	if err != nil || !secretEqual(verified.Nonce, state.Nonce) {
		authFailure(w, r, "provider")
		return
	}
	var claims identityClaims
	if err = verified.Claims(&claims); err != nil ||
		(claims.AuthorizedParty != "" && claims.AuthorizedParty != provider.oauth.ClientID) ||
		(len(verified.Audience) > 1 && claims.AuthorizedParty != provider.oauth.ClientID) {
		authFailure(w, r, "provider")
		return
	}
	role := auth.configuredRole(verified.Subject, claims.Groups)
	if role == "" {
		authFailure(w, r, "forbidden")
		return
	}
	person := principal{Role: role, Method: "oidc", Subject: verified.Subject, Name: claims.Name}
	if claims.EmailVerified {
		person.Email = claims.Email
	}
	if err := a.startConsoleSession(w, r, person, auth.settings.Lifetime, nil); err != nil {
		authFailure(w, r, "unavailable")
		return
	}
	http.Redirect(w, r, "/"+consoleFragment(state.Continue), http.StatusSeeOther)
}

func (s *Store) sessionOrigin() string {
	if s.localAuth != nil {
		return s.localAuth.origin
	}
	if s.identity != nil {
		return s.identity.origin
	}
	return ""
}

func (a *api) startConsoleSession(w http.ResponseWriter, r *http.Request, person principal, lifetime time.Duration, check func(*State) error) error {
	secure := strings.HasPrefix(a.store.sessionOrigin(), "https://")
	sessionKey := secretID()
	existing, _ := r.Cookie(consoleCookieName(secure, false))
	now := time.Now()
	session := consoleSession{User: person, ExpiresAt: now.Add(lifetime).UTC()}
	if err := a.store.updateActive(func(s *State) error {
		if check != nil {
			if err := check(s); err != nil {
				return err
			}
		}
		if s.ConsoleSessions == nil {
			s.ConsoleSessions = map[string]consoleSession{}
		}
		for key, current := range s.ConsoleSessions {
			if !now.Before(current.ExpiresAt) {
				delete(s.ConsoleSessions, key)
			}
		}
		if existing != nil {
			delete(s.ConsoleSessions, cookieDigest(existing.Value))
		}
		if len(s.ConsoleSessions) >= maxConsoleSessions {
			return errors.New("limite de sessões administrativas")
		}
		s.ConsoleSessions[cookieDigest(sessionKey)] = session
		return nil
	}); err != nil {
		return err
	}
	writeConsoleCookie(w, secure, false, sessionKey, lifetime)
	return nil
}

func (a *api) sessionPrincipal(r *http.Request) (principal, error) {
	origin := a.store.sessionOrigin()
	if origin == "" {
		return principal{}, nil
	}
	cookie, err := r.Cookie(consoleCookieName(strings.HasPrefix(origin, "https://"), false))
	if err != nil || len(cookie.Value) != 43 {
		return principal{}, nil
	}
	var user principal
	now := time.Now()
	key := cookieDigest(cookie.Value)
	_, err = a.store.readRecords(r.Context(), sessionRecords, key, func(s *State) any {
		session, ok := s.ConsoleSessions[key]
		if !ok || !now.Before(session.ExpiresAt) {
			return nil
		}
		switch session.User.Method {
		case "oidc":
			if a.store.identity != nil {
				user = session.User
			}
		case "local":
			account, exists := s.LocalUsers[session.User.Subject]
			if a.store.localAuth != nil && exists && !account.Disabled {
				user = account.principal()
			}
		}
		return nil
	})
	return user, err
}

func (a *api) authLogout(w http.ResponseWriter, r *http.Request) {
	origin := a.store.sessionOrigin()
	if origin == "" {
		respond(w, http.StatusNoContent, nil)
		return
	}
	if r.Header.Get("Origin") != origin {
		respond(w, http.StatusForbidden, Object{"error": "origem da sessão inválida"})
		return
	}
	secure := strings.HasPrefix(origin, "https://")
	if cookie, err := r.Cookie(consoleCookieName(secure, false)); err == nil && len(cookie.Value) == 43 {
		if err := a.store.updateActive(func(s *State) error {
			delete(s.ConsoleSessions, cookieDigest(cookie.Value))
			return nil
		}); err != nil {
			respond(w, http.StatusServiceUnavailable, Object{"error": "não foi possível revogar a sessão"})
			return
		}
	}
	writeConsoleCookie(w, secure, false, "", -time.Second)
	respond(w, http.StatusNoContent, nil)
}

type principalContextKey struct{}

func authenticatedPrincipal(r *http.Request) principal {
	return principalIn(r.Context())
}

func (p principal) actorLabel() string {
	if p.Role == "worker" {
		return "worker-credential:" + p.Worker.ID
	}
	if p.Role == workflowClientRole || p.Role == approvalClientRole || p.Role == decisionClientRole {
		return p.Role
	}
	if p.Method == "local" {
		return "local:" + p.Subject
	}
	if p.Subject != "" {
		return "oidc:" + p.Subject
	}
	return "admin-token"
}

func principalIn(ctx context.Context) principal {
	user, _ := ctx.Value(principalContextKey{}).(principal)
	return user
}

func (a *api) httpPrincipal(r *http.Request, workerRoute, workerUpdate bool) (principal, error) {
	header := r.Header.Get("Authorization")
	if header != "" {
		if !strings.HasPrefix(header, "Bearer ") {
			return principal{}, nil
		}
		provided := strings.TrimPrefix(header, "Bearer ")
		if !workerRoute && secretEqual(provided, a.admin) {
			return principal{Role: "admin", Method: "token"}, nil
		}
		if !workerRoute && secretEqual(provided, a.store.workflowClient.token) {
			return principal{Role: workflowClientRole, Method: "token", Workflows: a.store.workflowClient.names}, nil
		}
		if !workerRoute && secretEqual(provided, a.store.approvalClient.token) {
			return principal{Role: approvalClientRole, Method: "token", Workflows: a.store.approvalClient.names}, nil
		}
		if !workerRoute && secretEqual(provided, a.store.decisionClient.token) {
			return principal{Role: decisionClientRole, Method: "token", Decisions: a.store.decisionClient.names}, nil
		}
		if workerRoute || workerUpdate {
			return a.workerPrincipal(provided)
		}
		return principal{}, nil
	}
	if workerRoute {
		return principal{}, nil
	}
	return a.sessionPrincipal(r)
}

func developerRoute(pattern string) bool {
	switch pattern {
	case "GET /api/extensions", "POST /api/meta/import", "POST /api/workflows/validate", "POST /api/workflows/test-step",
		"PUT /api/workflows/{name}/{version}", "POST /api/workflows/{name}/{version}/archive",
		"POST /api/workflows/{name}/{version}/start", "POST /api/workflows/{name}/{version}/test":
		return true
	}
	return viewerCanRead(pattern)
}

func (p principal) checkDevelopment(environment string) error {
	if p.Role == "developer" && environment != "dev" && environment != "sandbox" {
		return problem(403, "desenvolvedores só podem alterar ou executar versões de dev e sandbox")
	}
	return nil
}

func viewerCanRead(pattern string) bool {
	switch pattern {
	case "GET /api/workflows/{name}/{version}/graph/mermaid", "GET /api/runs/{id}/diagram",
		"GET /api/decisions", "GET /api/decisions/{name}/{version}",
		"GET /api/runs/{id}/graph/mermaid", "GET /api/runs/{id}/steps/{ref}",
		"GET /api/human-tasks", "GET /api/runs/{id}/signals", "GET /api/runs/{id}/signals/{signal}",
		"GET /api/runs/{id}/changes", "GET /api/runs/{id}/graph", "GET /api/runs/{id}/relations", "GET /api/runs/{id}/tasks", "GET /api/runs/{id}/history", "GET /api/runs/{id}/worker-logs",
		"GET /api/task-attempts/{id}", "GET /api/task-attempts/{id}/logs", "GET /api/task-attempts/failures",
		"GET /api/session", "GET /api/overview", "GET /api/workflow-catalog", "GET /api/project-summaries", "GET /api/projects", "GET /api/workflows", "GET /api/workflows/{name}/{version}",
		"GET /api/workflows/{name}/versions", "GET /api/workflows/{name}/diff", "GET /api/workflows/{name}/concurrency",
		"GET /api/runs", "GET /api/runs/{id}", "GET /api/workers", "GET /api/queues", "GET /api/queues/{queue}", "GET /api/queues/{queue}/tasks",
		"GET /api/events", "GET /api/events/executions", "GET /api/events/executions/search",
		"GET /api/events/search", "GET /api/events/{id}/detail", "GET /api/triggers", "GET /api/schema", "GET /api/schema/{name}",
		"GET /api/schema/{name}/{version}", "GET /api/schedules", "GET /api/schedules/{name}", "GET /api/event", "GET /api/event/{event}",
		"GET /api/webhooks", "GET /api/metadata/taskdefs", "GET /api/openapi.json":
		return true
	}
	return false
}
