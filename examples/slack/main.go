// Standalone notification worker. Only generated protocol types are shared.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
	"trustcode.me/batuta/engine/rpc"
)

const queue = "slack-send"
const slackURL = "https://slack.com/api/chat.postMessage"

var client = &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

type worker struct {
	base, token string
	grpc        rpc.WorkersClient
}

func post(ctx context.Context, address, token string, in, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", address, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode == 204 {
		return nil
	}
	if res.StatusCode != 200 {
		return fmt.Errorf("HTTP %d", res.StatusCode)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(res.Body, 16<<20)).Decode(out)
}

type job struct {
	ID, Lease string
	Input     struct{ Text string }
}

func (w worker) poll(ctx context.Context) (job, error) {
	var result struct{ Task job }
	if w.grpc == nil {
		err := post(ctx, w.base+"/api/worker/poll/"+queue, w.token, map[string]any{"workerId": "slack", "waitMs": 3000}, &result)
		return result.Task, err
	}
	resp, err := w.grpc.Poll(ctx, &rpc.PollRequest{Queue: queue, WorkerId: "slack", WaitMs: 3000})
	if err != nil || len(resp.Claims) == 0 {
		return job{}, err
	}
	c := resp.Claims[0]
	result.Task.ID = c.TaskId
	result.Task.Lease = c.Lease
	result.Task.Input.Text = c.Input.GetFields()["text"].GetStringValue()
	return result.Task, nil
}

func (w worker) settings(ctx context.Context, j job) (*rpc.SettingsResponse, error) {
	if w.grpc != nil {
		return w.grpc.ResolveSettings(ctx, &rpc.SettingsRequest{TaskId: j.ID, Lease: j.Lease})
	}
	var data rpc.SettingsResponse
	err := post(ctx, w.base+"/api/worker/tasks/"+j.ID+"/settings", w.token, map[string]string{"lease": j.Lease}, &data)
	return &data, err
}

func (w worker) once(parent context.Context, slack string) error {
	ctx, cancel := context.WithTimeout(parent, 25*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+w.token)
	j, err := w.poll(ctx)
	if err == nil {
		markProgress()
	}
	if err != nil || j.ID == "" {
		return err
	}
	cfg, err := w.settings(ctx, j)
	var ack struct {
		OK bool
		TS string
	}
	if err == nil && cfg.Secrets["SLACK_BOT_TOKEN"] != "" && cfg.Env["SLACK_CHANNEL"] != "" && j.Input.Text != "" {
		err = post(ctx, slack, cfg.Secrets["SLACK_BOT_TOKEN"], map[string]any{"channel": cfg.Env["SLACK_CHANNEL"], "text": j.Input.Text, "mrkdwn": false, "unfurl_links": false, "unfurl_media": false}, &ack)
	}
	update := &rpc.TaskUpdate{TaskId: j.ID, Lease: j.Lease}
	action := "fail"
	if err == nil && ack.OK && ack.TS != "" {
		action = "complete"
		update.Output, _ = structpb.NewStruct(map[string]any{"ts": ack.TS})
	} else {
		update.Message = "Slack notification failed. Check settings, input and Slack permissions."
	}
	if w.grpc == nil {
		return post(ctx, w.base+"/api/worker/tasks/"+j.ID+"/"+action, w.token, map[string]any{"lease": j.Lease, "message": update.Message, "output": update.Output}, nil)
	}
	if action == "complete" {
		_, err = w.grpc.Complete(ctx, update)
	} else {
		_, err = w.grpc.Fail(ctx, update)
	}
	return err
}

func connect(address, token string) (worker, error) {
	u, err := url.Parse(address)
	if err != nil || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || token == "" {
		return worker{}, errors.New("set BATUTA_URL and BATUTA_EXTENSION_TOKEN")
	}
	w := worker{base: address, token: token}
	if (u.Scheme == "http" || u.Scheme == "grpc") && u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost" && os.Getenv("BATUTA_ALLOW_PLAINTEXT") != "true" {
		return worker{}, errors.New("use HTTPS or grpcs")
	}
	switch u.Scheme {
	case "https", "http":
		return w, nil
	case "grpcs", "grpc":
		creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
		if u.Scheme == "grpc" {
			creds = insecure.NewCredentials()
		}
		conn, err := grpc.NewClient("dns:///"+u.Host, grpc.WithTransportCredentials(creds))
		if err != nil {
			return worker{}, err
		}
		w.grpc = rpc.NewWorkersClient(conn)
		return w, nil
	}
	return worker{}, errors.New("expected https or grpcs URL")
}

func markProgress() {
	if path := os.Getenv("BATUTA_HEALTH_FILE"); path != "" {
		if err := os.WriteFile(path, []byte("ok"), 0600); err != nil {
			log.Print("Cannot update worker progress")
		}
	}
}

func healthy() bool {
	info, err := os.Stat(os.Getenv("BATUTA_HEALTH_FILE"))
	if err != nil || !info.Mode().IsRegular() || info.Size() != 2 {
		return false
	}
	age := time.Since(info.ModTime())
	return age >= 0 && age < 120*time.Second
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if !healthy() {
			os.Exit(1)
		}
		return
	}
	w, err := connect(strings.TrimSuffix(os.Getenv("BATUTA_URL"), "/"), os.Getenv("BATUTA_EXTENSION_TOKEN"))
	if err != nil {
		log.Fatal(err)
	}
	w.serve(context.Background(), os.Getenv("SLACK_APP_TOKEN"))
}
