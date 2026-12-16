package main

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"trustcode.me/batuta/engine/rpc"
)

func TestRuntimeSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	a := &api{store, testAdmin, testWorker}
	h := a.router()
	cred := func(name string) issuedWorkerCredential {
		return parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin, `{"name":"`+name+`","grants":[{"queue":"slack"}]}`, 201))
	}
	c, other := cred("primary"), cred("other")
	base := "/api/settings"
	put := func(kind, name, value, step string, code int) string {
		return string(call(t, h, "PUT", base+"/"+name, testAdmin, `{"workflow":"demo","step":"`+step+`","credential":"`+c.ID+`","kind":"`+kind+`","value":"`+value+`"}`, code))
	}
	t.Setenv("BATUTA_SETTINGS_KEY", "")
	put("secret", "TOKEN", "hidden-token", "send", 503)
	put("env", "CHANNEL", "general", "send", 200)
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	t.Setenv("BATUTA_SETTINGS_KEY", key)
	saved := put("secret", "TOKEN", "hidden-token", "send", 200)
	info := parse[settingInfo](t, []byte(saved))
	put("secret", "OTHER", "hidden-token", "another", 200)
	put("env", "TOKEN", "public", "send", 409)
	call(t, h, "GET", base, c.Token, "", 401)
	if viewerCanRead("GET /api/settings") {
		t.Fatal("viewer can read settings")
	}
	stored, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(stored)+saved+string(call(t, h, "GET", base, testAdmin, "", 200)), "hidden-token") {
		t.Fatal("secret leaked", err)
	}
	wf := "/api/workflows/demo/1"
	call(t, h, "PUT", wf, testAdmin, `{"steps":[{"id":"send","type":"WORKER","queue":"slack"}]}`, 201)
	call(t, h, "POST", wf+"/start", testAdmin, "{}", 201)
	task := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/slack", c.Token, `{"workerId":"worker"}`, 200)).Task
	route := "/api/worker/tasks/" + task.ID
	body := `{"lease":"` + task.Lease + `"}`
	fetch := func(code int) string { return string(call(t, h, "POST", route+"/settings", c.Token, body, code)) }
	call(t, h, "POST", route+"/settings", other.Token, body, 403)
	call(t, h, "POST", route+"/settings", testWorker, body, 403)
	call(t, h, "POST", route+"/settings", c.Token, "{}", 409)
	if got := fetch(200); !strings.Contains(got, "hidden-token") || !strings.Contains(got, "general") || strings.Contains(got, "OTHER") {
		t.Fatal("incorrect scope")
	}
	t.Setenv("BATUTA_SETTINGS_KEY", base64.StdEncoding.EncodeToString([]byte(strings.Repeat("b", 32))))
	fetch(503)
	t.Setenv("BATUTA_SETTINGS_KEY", key)
	put("secret", "TOKEN", "rotated", "send", 200)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+c.Token))
	response, err := (&grpcAPI{api: a}).ResolveSettings(ctx, &rpc.SettingsRequest{TaskId: task.ID, Lease: task.Lease})
	if err != nil || response.Secrets["TOKEN"] != "rotated" || response.Env["CHANNEL"] != "general" {
		t.Fatal("rpc settings", err)
	}
	call(t, h, "DELETE", base+"/id/"+info.ID, testAdmin, "", 204)
	if strings.Contains(fetch(200), "rotated") {
		t.Fatal("deleted secret returned")
	}
	call(t, h, "POST", route+"/complete", c.Token, body, 204)
	fetch(409)
	call(t, h, "POST", wf+"/start", testAdmin, "{}", 201)
	expired := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/slack", c.Token, `{"workerId":"worker"}`, 200)).Task
	if err := store.update(func(s *State) error {
		_, task, _ := s.findTask(expired.ID)
		task.LeaseUntil = newTime(time.Now().Add(-time.Minute))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	call(t, h, "POST", "/api/worker/tasks/"+expired.ID+"/settings", c.Token, `{"lease":"`+expired.Lease+`"}`, 409)
	call(t, h, "POST", "/api/worker-credentials/"+c.ID+"/revoke", testAdmin, "", 204)
	fetch(401)
}
