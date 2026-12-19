package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"golang.org/x/oauth2"
)

func TestConsoleOIDCAuthorizationAndLogout(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{
		Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: key, KeyID: "test-key"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const clientID, clientSecret = "batuta", "unit-test-secret"
	type pendingLogin struct {
		nonce, challenge, mode string
	}
	var issuer string
	var mu sync.Mutex
	pending := map[string]pendingLogin{}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var out any
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			if r.UserAgent() != "Batuta-OIDC/1.0" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			out = Object{"issuer": issuer, "authorization_endpoint": issuer + "/authorize", "token_endpoint": issuer + "/token",
				"jwks_uri": issuer + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"}}
		case "/keys":
			out = jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test-key", Algorithm: "RS256", Use: "sig"}}}
		case "/token":
			client, secret, ok := r.BasicAuth()
			if err := r.ParseForm(); !ok || err != nil || client != clientID || secret != clientSecret {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			mu.Lock()
			entry, found := pending[r.Form.Get("code")]
			delete(pending, r.Form.Get("code"))
			mu.Unlock()
			digest := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
			if !found || entry.challenge != base64.RawURLEncoding.EncodeToString(digest[:]) ||
				r.Form.Get("grant_type") != "authorization_code" || r.Form.Get("redirect_uri") != "https://batuta.test/api/auth/callback" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			now := time.Now()
			claims := Object{"iss": issuer, "sub": "user-immutable-id", "aud": clientID, "nonce": entry.nonce,
				"iat": now.Unix(), "exp": now.Add(time.Hour).Unix(), "name": "Batuta User", "email": "person@example.test",
				"email_verified": true, "groups": []string{"/batuta-admin"}}
			switch entry.mode {
			case "developer":
				claims["groups"] = []string{"/batuta-developer", "/batuta-viewer"}
			case "viewer":
				claims["groups"] = []string{"/batuta-viewer"}
			case "forbidden":
				claims["groups"] = []string{"/unrelated"}
				claims["email_verified"] = false
			case "bad-nonce":
				claims["nonce"] = "wrong"
			case "bad-audience":
				claims["aud"] = "another"
			case "bad-azp":
				claims["azp"] = "another"
			case "bad-issuer":
				claims["iss"] = "https://other.test"
			}
			raw, _ := json.Marshal(claims)
			signed, signErr := signer.Sign(raw)
			if signErr != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			idToken, compactErr := signed.CompactSerialize()
			if compactErr != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if entry.mode == "bad-signature" {
				parts := strings.Split(idToken, ".")
				parts[2] = base64.RawURLEncoding.EncodeToString(make([]byte, 256))
				idToken = strings.Join(parts, ".")
			}
			out = Object{"id_token": idToken, "access_token": "unused-by-batuta", "token_type": "Bearer"}
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer provider.Close()
	issuer = provider.URL
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	store.identity, err = configureConsoleOIDC(oidcSettings{
		Issuer: issuer, PublicURL: "https://batuta.test", ClientID: clientID, ClientSecret: clientSecret,
		FlowKey: strings.Repeat("ab", 32), AdminGroups: []string{"/batuta-admin"}, DeveloperGroups: []string{"/batuta-developer"}, ViewerGroups: []string{"/batuta-viewer"},
		Lifetime: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.identity.connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	router := (&api{store, testAdmin, testWorker}).router()
	do := func(method, path, origin string, cookie *http.Cookie, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(`{"name":"oidc-test","version":1,"steps":[{"id":"wait","type":"HUMAN"}]}`))
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: got %d want %d: %s", method, path, w.Code, want, w.Body)
		}
		return w
	}
	issue := func(mode, failure string) *http.Cookie {
		t.Helper()
		destination := "#/runs/abc123/step?tab=details&ref=abc%2Fdef"
		login := do("GET", "/api/auth/login?continue="+url.QueryEscape(destination), "", nil, 302)
		authorize, parseErr := url.Parse(login.Header().Get("Location"))
		if parseErr != nil {
			t.Fatal(parseErr)
		}
		q := authorize.Query()
		flow := login.Result().Cookies()[0]
		if authorize.Scheme+"://"+authorize.Host != issuer || q.Get("code_challenge_method") != "S256" ||
			q.Get("response_type") != "code" || q.Get("state") == "" || q.Get("nonce") == "" || q.Get("code_challenge") == "" ||
			flow.Name != "__Host-batuta-oidc" || !flow.HttpOnly || !flow.Secure || flow.Path != "/" || flow.Domain != "" {
			t.Fatal("invalid authorization redirect or flow cookie")
		}
		record, flowErr := store.identity.openFlow(flow.Value)
		if flowErr != nil || oauth2.S256ChallengeFromVerifier(record.Verifier) != q.Get("code_challenge") {
			t.Fatal("verifier does not match public PKCE challenge")
		}
		code := secretID()
		mu.Lock()
		pending[code] = pendingLogin{nonce: q.Get("nonce"), challenge: q.Get("code_challenge"), mode: mode}
		mu.Unlock()
		state := q.Get("state")
		if mode == "bad-state" {
			state = "wrong"
		}
		cb := do("GET", "/api/auth/callback?code="+code+"&state="+state, "", flow, 303)
		if failure != "" {
			if cb.Header().Get("Location") != "/?login_error="+failure || len(cb.Result().Cookies()) != 1 {
				t.Fatalf("callback %s accepted or unexpected outcome: %s", mode, cb.Header().Get("Location"))
			}
			return nil
		}
		if cb.Header().Get("Location") != "/"+destination || len(cb.Result().Cookies()) != 2 {
			t.Fatalf("callback did not establish session: %s", cb.Header().Get("Location"))
		}
		session := cb.Result().Cookies()[1]
		if session.Name != "__Host-batuta-session" || !session.Secure || !session.HttpOnly || session.SameSite != http.SameSiteLaxMode {
			t.Fatal("invalid session cookie")
		}
		return session
	}

	for _, tc := range []struct{ mode, want string }{
		{"bad-state", "expired"}, {"bad-nonce", "provider"}, {"bad-audience", "provider"},
		{"bad-azp", "provider"}, {"bad-issuer", "provider"}, {"bad-signature", "provider"}, {"forbidden", "forbidden"},
	} {
		t.Run(tc.mode, func(t *testing.T) { issue(tc.mode, tc.want) })
	}

	admin := issue("admin", "")
	viewer := issue("viewer", "")
	developer := issue("developer", "")
	if user := parse[principal](t, do("GET", "/api/session", "", developer, 200).Body.Bytes()); user.Role != "developer" {
		t.Fatal(user)
	}
	do("GET", "/api/extensions", "", developer, 200)
	do("POST", "/api/workflows/oidc-test/1/promote", "https://batuta.test", developer, 403)
	user := parse[principal](t, do("GET", "/api/session", "", admin, 200).Body.Bytes())
	if user.Role != "admin" || user.Method != "oidc" || user.Subject != "user-immutable-id" {
		t.Fatalf("session returned %+v", user)
	}
	if user := parse[principal](t, do("GET", "/api/session", "", viewer, 200).Body.Bytes()); user.Role != "viewer" {
		t.Fatalf("viewer session returned %+v", user)
	}
	do("GET", "/api/workflows", "", viewer, 200)
	wf := "/api/workflows/oidc-test/1"
	do("PUT", wf, "https://bad.test", admin, 403)
	do("PUT", wf, "", admin, 403)
	do("PUT", wf, "https://batuta.test", viewer, 403)
	do("PUT", wf, "https://batuta.test", admin, 201)
	audit := parse[struct{ Items []AuditEntry }](t, do("GET", "/api/audit?action=workflow.publish", "", admin, 200).Body.Bytes())
	if len(audit.Items) != 1 || audit.Items[0].Actor != "oidc:user-immutable-id" || audit.Items[0].AuthMethod != "oidc" {
		t.Fatalf("incorrect audit identity: %+v", audit)
	}
	do("GET", "/api/audit", "", viewer, 403)
	do("POST", "/api/worker/poll/stock", "https://batuta.test", admin, 401)
	do("POST", "/api/auth/logout", "https://bad.test", admin, 403)
	do("GET", "/api/session", "", admin, 200)
	do("POST", "/api/auth/logout", "https://batuta.test", admin, 204)
	do("GET", "/api/session", "", admin, 401)
	if err := store.update(func(s *State) error {
		value := s.ConsoleSessions[cookieDigest(viewer.Value)]
		value.ExpiresAt = time.Now().Add(-time.Second)
		s.ConsoleSessions[cookieDigest(viewer.Value)] = value
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	do("GET", "/api/session", "", viewer, 401)
	call(t, router, "GET", "/api/session", testWorker, "", 401)
	call(t, router, "GET", "/api/session", testAdmin, "", 200)
}

func TestConsoleProviderRecoversWithoutStoppingWorkers(t *testing.T) {
	var hits atomic.Int32
	var available atomic.Bool
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if !available.Load() {
			w.WriteHeader(503)
			return
		}
		issuer := "http://" + r.Host
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Object{
			"issuer": issuer, "authorization_endpoint": issuer + "/authorize", "token_endpoint": issuer + "/token",
			"jwks_uri": issuer + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"},
		})
	}))
	defer provider.Close()
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	store.identity, err = configureConsoleOIDC(oidcSettings{
		Issuer: provider.URL, PublicURL: "https://batuta.test", ClientID: "batuta", ClientSecret: "fixture",
		ProviderName: "Example Identity",
		FlowKey:      strings.Repeat("9a", 32), AdminSubjects: []string{"tester"}, Lifetime: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		store.identity.waitForProvider(ctx, 10*time.Millisecond)
	}()
	h := (&api{store, testAdmin, testWorker}).router()
	config := parse[map[string]any](t, call(t, h, "GET", "/api/auth/config", "", "", 200))
	if config["oidcEnabled"] != true || config["oidcReady"] != false || config["oidcProviderName"] != "Example Identity" {
		t.Fatalf("unavailable identity provider advertised as ready: %+v", config)
	}
	call(t, h, "GET", "/readyz", "", "", 200)
	call(t, h, "POST", "/api/worker/poll/orders", testWorker, `{"workerId":"fixture"}`, 204)
	call(t, h, "GET", "/api/auth/login", "", "", 303)
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for hits.Load() < 2 {
		select {
		case <-deadline.C:
			t.Fatal("OIDC discovery was not retried")
		case <-time.After(5 * time.Millisecond):
		}
	}
	available.Store(true)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("OIDC discovery did not recover")
	}
	config = parse[map[string]any](t, call(t, h, "GET", "/api/auth/config", "", "", 200))
	if config["oidcReady"] != true {
		t.Fatal("OIDC discovery was not marked ready")
	}
	call(t, h, "GET", "/api/auth/login", "", "", 302)
}

func TestConsoleFragment(t *testing.T) {
	for _, value := range []string{"https://example.org", "//example.org", "/runs", "#/runs/abc\r\nHeader", "#/" + strings.Repeat("a", 1024)} {
		if consoleFragment(value) != "" {
			t.Fatal("accepted invalid destination")
		}
	}
}
