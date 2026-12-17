package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/websocket"
)

func TestSlackWorkflow(t *testing.T) {
	t.Setenv("BATUTA_CONSOLE_URL", "https://console.example.org")
	exe := os.Getenv("BATUTA_TEST_ENGINE")
	if exe == "" {
		t.Skip("set BATUTA_TEST_ENGINE to a local engine binary")
	}
	addr := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().String()
	}
	httpAddr, grpcAddr := addr(), addr()
	base := "http://" + httpAddr
	admin := strings.Repeat("a", 32)
	cmd := exec.Command(exe)
	cmd.Env = []string{"BATUTA_ADMIN_TOKEN=" + admin, "BATUTA_WORKER_TOKEN=" + strings.Repeat("w", 32), "BATUTA_DB=" + filepath.Join(t.TempDir(), "state.json"), "BATUTA_ADDR=" + httpAddr, "BATUTA_GRPC_ADDR=" + grpcAddr, "BATUTA_SETTINGS_KEY=" + base64.StdEncoding.EncodeToString(make([]byte, 32))}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cmd.Process.Kill(); cmd.Wait() }()
	for i := 0; i < 100; i++ {
		if r, err := client.Get(base + "/api/health"); err == nil {
			r.Body.Close()
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	api := func(method, path, body string) map[string]any {
		t.Helper()
		req, _ := http.NewRequest(method, base+"/api/"+path, bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+admin)
		req.Header.Set("Content-Type", "application/json")
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, _ := io.ReadAll(res.Body)
		if res.StatusCode/100 != 2 || bytes.Contains(data, []byte("mock-token")) {
			t.Fatalf("%s invalid response (%d)", path, res.StatusCode)
		}
		var result map[string]any
		if err = json.Unmarshal(data, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	cred := api("POST", "worker-credentials", `{"name":"slack","grants":[{"queue":"slack-send"}]}`)
	for _, v := range [][]string{{"SLACK_CHANNEL", "env", "C123"}, {"SLACK_BOT_TOKEN", "secret", "mock-token"}} {
		api("PUT", "settings/"+v[0], `{"workflow":"notify","step":"send","credential":"`+cred["id"].(string)+`","kind":"`+v[1]+`","value":"`+v[2]+`"}`)
	}
	workflow, err := os.ReadFile("workflow.json")
	if err != nil {
		t.Fatal(err)
	}
	api("PUT", "workflows/notify/1", string(workflow))
	var sent atomic.Int32
	slack := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer mock-token" || json.NewDecoder(r.Body).Decode(&payload) != nil || payload["text"] != "hello" || payload["channel"] != "C123" {
			t.Error("unexpected Slack request")
		}
		sent.Add(1)
		io.WriteString(w, `{"ok":true,"ts":"123.456"}`)
	}))
	defer slack.Close()
	for i, address := range []string{base, "grpc://" + grpcAddr} {
		run := api("POST", "workflows/notify/1/start", `{"input":{"text":"hello"}}`)
		w, err := connect(address, cred["token"].(string))
		if err != nil {
			t.Fatal(err)
		}
		if err = w.register(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		if err = w.once(context.Background(), slack.URL); err != nil {
			t.Fatal(err)
		}
		state := api("GET", "runs/"+run["id"].(string), "")
		if state["status"] != "COMPLETED" || sent.Load() != int32(i+1) {
			t.Fatalf("transport %s run %v, sent %d", address, state["status"], sent.Load())
		}
	}

	for i, address := range []string{base, "grpc://" + grpcAddr} {
		w, err := connect(address, cred["token"].(string))
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if err := w.register(ctx, true); err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("approval%d", i)
		version := "workflows/" + name + "/1"
		api("PUT", "settings/SLACK_BOT_TOKEN", `{"workflow":"`+name+`","step":"approve","credential":"`+cred["id"].(string)+`","kind":"secret","value":"mock-token"}`)
		example, err := os.ReadFile("approval.json")
		if err != nil {
			t.Fatal(err)
		}
		definition := strings.NewReplacer("REPLACE_WITH_WORKER_CREDENTIAL_ID", cred["id"].(string), "T012345", "T1", "U012345", "U1", "U067890", "U2").Replace(string(example))
		api("PUT", version, definition)
		run := api("POST", version+"/start", `{"input":{"text":"Confirm?"}}`)
		messages := make(chan map[string]any, 2)
		stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer mock-token" {
				t.Error("missing bot token")
			}
			if r.URL.Path == "/auth.test" {
				io.WriteString(w, `{"ok":true,"team_id":"T1"}`)
				return
			}
			var data map[string]any
			if r.URL.Path != "/chat.postMessage" || json.NewDecoder(r.Body).Decode(&data) != nil || data["text"] != "Confirm?" {
				t.Error("invalid Slack request")
			}
			messages <- data
			io.WriteString(w, `{"ok":true,"ts":"123"}`)
		}))
		defer stub.Close()
		for j := 0; j < 2; j++ {
			if sent, err := w.dispatch(ctx, stub.URL+"/"); err != nil || !sent {
				t.Fatalf("dispatch %v %v", sent, err)
			}
		}
		if again, err := w.dispatch(ctx, stub.URL+"/"); err != nil || again {
			t.Fatal("repeated delivery", err)
		}
		socket := httptest.NewServer(websocket.Handler(func(conn *websocket.Conn) {
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(5 * time.Second))
			for j := 0; j < 2; j++ {
				message := <-messages
				if message["channel"] != fmt.Sprintf("U%d", j+1) {
					t.Error("unexpected DM recipient")
				}
				blocks := message["blocks"].([]any)
				details, _ := json.Marshal(blocks[1])
				for _, expected := range []string{"https://console.example.org/#/runs/" + run["id"].(string), name + " v1", "approve", "tentativa 1", "Prazo", "unanimidade"} {
					if !strings.Contains(string(details), expected) {
						t.Errorf("missing %s", expected)
					}
				}
				buttons := blocks[2].(map[string]any)["elements"].([]any)
				button := buttons[0].(map[string]any)
				payload := map[string]any{"type": "block_actions", "team": map[string]string{"id": "T1"}, "user": map[string]any{"id": message["channel"]}, "actions": []any{button}}
				event := map[string]any{"envelope_id": "ev", "type": "interactive", "payload": payload}
				if err := websocket.JSON.Send(conn, event); err != nil {
					t.Error(err)
					return
				}
				var ack map[string]string
				if err := websocket.JSON.Receive(conn, &ack); err != nil || ack["envelope_id"] != "ev" {
					t.Error("ack", err)
					return
				}
			}
			websocket.JSON.Send(conn, map[string]string{"type": "disconnect"})
		}))
		defer socket.Close()
		conn, err := websocket.Dial("ws"+strings.TrimPrefix(socket.URL, "http"), "", origin)
		if err != nil {
			t.Fatal(err)
		}
		conn.SetDeadline(time.Now().Add(10 * time.Second))
		if err = w.listen(ctx, conn); err != nil {
			t.Fatal(err)
		}
		conn.Close()
		state := api("GET", "runs/"+run["id"].(string), "")
		if state["status"] != "COMPLETED" || state["output"].(map[string]any)["result"] != "approved" {
			t.Fatalf("approval transport %s status %v", address, state["status"])
		}
	}
}
