package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLocalConsoleAccounts(t *testing.T) {
	const (
		origin       = "https://batuta.test"
		otherOrigin  = "https://external.test"
		initial      = "fixture initial passphrase"
		userPassword = "fixture viewer passphrase"
	)
	statePath := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.enableLocalAuth(origin, initial); err != nil {
		t.Fatal(err)
	}
	handler := (&api{store, testAdmin, testWorker}).router()
	do := func(method, path, body, requestOrigin string, cookie *http.Cookie, status int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Origin", requestOrigin)
		if cookie != nil {
			r.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s: got %d want %d: %s", method, path, w.Code, status, w.Body)
		}
		return w
	}
	login := func(username, password, requestOrigin string, status int) *httptest.ResponseRecorder {
		return do("POST", "/api/auth/local/login", `{"username":"`+username+`","password":"`+password+`"}`, requestOrigin, nil, status)
	}
	login("admin", initial, otherOrigin, 403)
	wrong := login("admin", "incorrect", origin, 401)
	unknown := login("missing", "incorrect", origin, 401)
	if !bytes.Equal(wrong.Body.Bytes(), unknown.Body.Bytes()) {
		t.Fatal("login errors must not disclose which accounts exist")
	}
	admin := login("ADMIN", initial, origin, 200).Result().Cookies()[0]
	if !admin.HttpOnly || !admin.Secure || admin.Name != "__Host-batuta-session" || admin.SameSite != http.SameSiteLaxMode {
		t.Fatal("insecure session cookie")
	}
	create := `{"username":"Alice","password":"` + userPassword + `"}`
	do("POST", "/api/users", create, otherOrigin, admin, 403)
	do("POST", "/api/users", create, origin, admin, 201)
	do("POST", "/api/users", create, origin, admin, 409)
	do("PATCH", "/api/users/admin", `{"disabled":true}`, origin, admin, 409)
	viewer := login("alice", userPassword, origin, 200).Result().Cookies()[0]
	do("GET", "/api/workflows", "", "", viewer, 200)
	do("GET", "/api/users", "", "", viewer, 403)
	do("POST", "/api/users", create, origin, viewer, 403)
	devAccount := `{"username":"dev","password":"` + userPassword + `","role":"developer"}`
	do("POST", "/api/users", devAccount, origin, admin, 201)
	dev := login("dev", userPassword, origin, 200).Result().Cookies()[0]
	wf := "/api/workflows/orders/"
	do("GET", "/api/users", "", origin, dev, 403)
	do("PUT", wf+"1", `{"steps":[{"id":"a","type":"NOOP"}]}`, origin, dev, 403)
	do("PUT", wf+"1", `{"environment":"dev","steps":[{"id":"a","type":"NOOP"}]}`, origin, dev, 201)
	do("POST", wf+"1/start", "{}", origin, dev, 201)
	do("POST", wf+"1/promote", firstPromotion, origin, dev, 403)
	do("POST", wf+"1/promote", firstPromotion, origin, admin, 200)
	do("POST", wf+"2/start", "{}", origin, dev, 403)
	do("POST", wf+"2/archive", "", origin, dev, 403)
	do("POST", wf+"1/archive", "", origin, dev, 204)
	do("PUT", "/api/metadata/workflow", "{}", origin, dev, 403)
	do("POST", "/api/workflows/test-step", `{"step":{"id":"a","type":"NOOP"}}`, origin, dev, 403)
	adminCreate := `{"username":"ops","password":"` + userPassword + `","role":"admin"}`
	do("POST", "/api/users", adminCreate, origin, viewer, 403)
	do("PATCH", "/api/users/alice", `{"role":"admin"}`, origin, viewer, 403)
	do("POST", "/api/users", strings.Replace(adminCreate, `"admin"`, `"owner"`, 1), origin, admin, 400)
	do("POST", "/api/users", adminCreate, origin, admin, 201)
	ops := login("ops", userPassword, origin, 200).Result().Cookies()[0]
	do("GET", "/api/users", "", "", ops, 200)
	do("PATCH", "/api/users/admin", `{"role":"viewer"}`, origin, ops, 409)
	do("PATCH", "/api/users/alice", `{"role":"admin"}`, origin, ops, 200)
	do("GET", "/api/session", "", "", viewer, 401)
	promoted := login("alice", userPassword, origin, 200).Result().Cookies()[0]
	do("GET", "/api/users", "", "", promoted, 200)
	do("PATCH", "/api/users/ops", `{"role":"viewer"}`, origin, admin, 200)
	do("GET", "/api/session", "", "", ops, 401)
	ops = login("ops", userPassword, origin, 200).Result().Cookies()[0]
	do("GET", "/api/users", "", "", ops, 403)
	if users := do("GET", "/api/users", "", "", admin, 200).Body.Bytes(); bytes.Contains(users, []byte("password")) {
		t.Fatal("user listing leaked credential material")
	}
	do("PATCH", "/api/users/alice", `{"disabled":true}`, origin, admin, 200)
	do("GET", "/api/session", "", "", promoted, 401)
	login("alice", userPassword, origin, 401)
	do("PATCH", "/api/users/alice", `{"disabled":false,"password":"fixture password reset"}`, origin, admin, 200)
	login("alice", userPassword, origin, 401)

	reopened, err := openStore(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.enableLocalAuth(origin, "fixture different bootstrap secret"); err != nil {
		t.Fatal(err)
	}
	handler = (&api{reopened, testAdmin, testWorker}).router()
	do("GET", "/api/session", "", "", admin, 200)
	login("admin", initial, origin, 200)
	viewer = login("alice", "fixture password reset", origin, 200).Result().Cookies()[0]
	do("POST", "/api/auth/logout", "", origin, viewer, 204)
	do("GET", "/api/session", "", "", viewer, 401)
	snapshot, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(snapshot, []byte(initial)) || bytes.Contains(snapshot, []byte(userPassword)) ||
		!bytes.Contains(snapshot, []byte("local:admin")) {
		t.Fatal("snapshot contains plaintext or lacks actor attribution")
	}
}

func TestLocalLoginThrottling(t *testing.T) {
	auth := &localConsoleAuth{attempts: map[string]localLoginAttempts{}}
	now := time.Now()
	for i := 0; i < localAttemptLimit; i++ {
		if !auth.allowLogin("a", now) {
			t.Fatal("throttled before the limit")
		}
	}
	if auth.allowLogin("a", now) || !auth.allowLogin("b", now) || !auth.allowLogin("a", now.Add(time.Minute)) {
		t.Fatal("login rate limit did not isolate accounts and expire")
	}
}
