package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"golang.org/x/net/websocket"
	"google.golang.org/grpc/metadata"
	"trustcode.me/batuta/engine/rpc"
)

const slackAPI = "https://slack.com/api/"
const origin = "https://slack.com/"

var slackUser = regexp.MustCompile(`^[UW][A-Z0-9]+$`)

func manifest(approvals bool) *rpc.ExtensionManifest {
	m := &rpc.ExtensionManifest{Id: "slack", Name: "Slack", Version: "1.0.0", Actions: []*rpc.ExtensionAction{
		{Id: "send", Label: "Enviar mensagem", Type: "WORKER", Queue: queue, Fields: []*rpc.ExtensionField{{Key: "text", Label: "Mensagem", Required: true}}},
	}}
	if approvals {
		m.Actions = append(m.Actions, &rpc.ExtensionAction{Id: "approve", Label: "Solicitar aprovação", Type: "HUMAN", Queue: queue, Fields: []*rpc.ExtensionField{{Key: "text", Label: "Solicitação", Required: true}}})
	}
	return m
}
func (w worker) exchange(parent context.Context, req *rpc.ExtensionRequest) (*rpc.ExtensionResponse, error) {
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	if w.grpc != nil {
		return w.grpc.Extension(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+w.token), req)
	}
	var result rpc.ExtensionResponse
	err := post(ctx, w.base+"/api/worker/extension", w.token, req, &result)
	return &result, err
}

func (w worker) register(ctx context.Context, approvals bool) error {
	_, err := w.exchange(ctx, &rpc.ExtensionRequest{Op: "register", Manifest: manifest(approvals)})
	return err
}

type invitation struct {
	Task    string `json:"task"`
	Receipt string `json:"receipt"`
}

func (w worker) consoleLink(run string) string {
	base := strings.TrimSuffix(os.Getenv("BATUTA_CONSOLE_URL"), "/")
	if base == "" {
		base = w.base
	}
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1"))) || run == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host + "/#/runs/" + url.PathEscape(run)
}

func (w worker) approvalContext(c *rpc.ExtensionResponse) map[string]any {
	policy := map[string]string{"any": "uma aprovação", "all": "unanimidade", "majority": "maioria"}[c.Policy]
	details := fmt.Sprintf("%s v%d · %s · tentativa %d\nVotação por %s (%d) · execução %s", c.Workflow, c.Version, c.Step, c.Attempt, policy, c.Participants, c.Run)
	elements := []any{map[string]string{"type": "plain_text", "text": details}}
	if deadline, err := time.Parse(time.RFC3339, c.Deadline); err == nil {
		elements = append(elements, map[string]string{"type": "mrkdwn", "text": fmt.Sprintf("Prazo <!date^%d^{date_short_pretty} às {time}|%s>", deadline.Unix(), deadline.UTC().Format("02/01/2006 15:04 UTC"))})
	}
	if link := w.consoleLink(c.Run); link != "" {
		elements = append(elements, map[string]string{"type": "mrkdwn", "text": "<" + link + "|Abrir execução no Batuta>"})
	}
	return map[string]any{"type": "context", "elements": elements}
}

func (w worker) dispatch(ctx context.Context, api string) (bool, error) {
	claim, err := w.exchange(ctx, &rpc.ExtensionRequest{Op: "claim"})
	if err != nil || claim.Task == "" {
		return false, err
	}
	token := claim.GetSettings().GetSecrets()["SLACK_BOT_TOKEN"]
	text := claim.Input.GetFields()["text"].GetStringValue()
	if token == "" || text == "" || claim.Action != "approve" || !slackUser.MatchString(claim.Recipient) || len([]rune(text)) > 3000 {
		return false, errors.New("missing Slack settings or invalid input")
	}
	var identity struct {
		OK   bool
		Team string `json:"team_id"`
	}
	if post(ctx, api+"auth.test", token, struct{}{}, &identity) != nil || !identity.OK || identity.Team != claim.Workspace {
		return false, errors.New("invalid Slack workspace")
	}
	value, _ := json.Marshal(invitation{claim.Task, claim.Receipt})
	button := func(id, label, style string) map[string]any {
		return map[string]any{"type": "button", "action_id": id, "style": style, "value": string(value), "text": map[string]string{"type": "plain_text", "text": label}}
	}
	blocks := []any{
		map[string]any{"type": "section", "text": map[string]string{"type": "plain_text", "text": text}},
		map[string]any{"type": "actions", "elements": []any{button("approved", "Aprovar", "primary"), button("rejected", "Rejeitar", "danger")}},
	}
	if claim.Run != "" {
		blocks = append(blocks[:1], w.approvalContext(claim), blocks[1])
	}
	var sent struct{ OK bool }
	if err = post(ctx, api+"chat.postMessage", token, map[string]any{"channel": claim.Recipient, "text": text, "mrkdwn": false, "blocks": blocks}, &sent); err != nil || !sent.OK {
		return false, errors.New("delivery failed")
	}
	_, err = w.exchange(ctx, &rpc.ExtensionRequest{Op: "delivered", Task: claim.Task, Recipient: claim.Recipient, Workspace: claim.Workspace, Receipt: claim.Receipt})
	return true, err
}

type envelope struct {
	ID      string `json:"envelope_id"`
	Type    string
	Payload struct {
		Type       string
		Team, User struct{ ID string }
		Message    struct{ Blocks []json.RawMessage }
		URL        string `json:"response_url"`
		Actions    []struct {
			ID    string `json:"action_id"`
			Value string
		}
	}
}

func (w worker) handleClick(ctx context.Context, event envelope) (string, error) {
	p := event.Payload
	if event.Type != "interactive" || p.Type != "block_actions" || len(p.Actions) != 1 || p.User.ID == "" || p.Team.ID == "" {
		return "", errors.New("invalid interaction")
	}
	var invite invitation
	action := p.Actions[0]
	if json.Unmarshal([]byte(action.Value), &invite) != nil || invite.Task == "" || invite.Receipt == "" || (action.ID != "approved" && action.ID != "rejected") {
		return "", errors.New("unknown action")
	}
	response, err := w.exchange(ctx, &rpc.ExtensionRequest{Op: "vote", Task: invite.Task, Receipt: invite.Receipt, Recipient: p.User.ID, Workspace: p.Team.ID, Decision: action.ID})
	if err != nil {
		return "", err
	}
	return response.Outcome, nil
}

func updateMessage(ctx context.Context, address, outcome string, original []json.RawMessage) {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.Host != "hooks.slack.com" || u.User != nil || !strings.HasPrefix(u.Path, "/actions/") {
		return
	}
	msg := map[string]string{"approved": "Solicitação aprovada.", "rejected": "Solicitação rejeitada.", "pending": "Voto registrado. Aguardando os demais votos."}[outcome]
	if msg != "" {
		blocks := []any{}
		for _, raw := range original {
			var block struct{ Type string }
			if json.Unmarshal(raw, &block) == nil && (block.Type == "section" || block.Type == "context") {
				blocks = append(blocks, raw)
			}
		}
		blocks = append(blocks, map[string]any{"type": "section", "text": map[string]string{"type": "plain_text", "text": msg}})
		if err := post(ctx, address, "", map[string]any{"replace_original": true, "text": msg, "blocks": blocks}, nil); err != nil {
			log.Print("Slack message update failed")
		}
	}
}

func (w worker) listen(ctx context.Context, conn *websocket.Conn) error {
	conn.MaxPayloadBytes = 1 << 20
	for {
		var event envelope
		if err := websocket.JSON.Receive(conn, &event); err != nil {
			return err
		}
		if event.Type == "disconnect" {
			return nil
		}
		if event.ID == "" {
			continue
		}
		if err := websocket.JSON.Send(conn, map[string]string{"envelope_id": event.ID}); err != nil {
			return err
		}
		if event.Type != "interactive" {
			continue
		}
		outcome, err := w.handleClick(ctx, event)
		if err != nil {
			log.Print("Slack interaction refused or unavailable")
			continue
		}
		go updateMessage(ctx, event.Payload.URL, outcome, event.Payload.Message.Blocks)
	}
}

func (w worker) socket(ctx context.Context, appToken string) error {
	var reply struct {
		OK  bool
		URL string
	}
	if err := post(ctx, slackAPI+"apps.connections.open", appToken, struct{}{}, &reply); err != nil || !reply.OK || !strings.HasPrefix(reply.URL, "wss://") {
		return errors.New("Slack Socket Mode unavailable")
	}
	cfg, err := websocket.NewConfig(reply.URL, origin)
	if err != nil {
		return err
	}
	dial, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := cfg.DialContext(dial)
	if err != nil {
		return err
	}
	defer conn.Close()
	return w.listen(ctx, conn)
}

func (w worker) serve(ctx context.Context, appToken string) {
	for {
		if err := w.register(ctx, appToken != ""); err == nil {
			break
		} else {
			log.Print("Extension registration failed. Check queue grants and manifest version.")
		}
		time.Sleep(10 * time.Second)
	}
	go func() {
		for range time.Tick(30 * time.Second) {
			if w.register(ctx, appToken != "") != nil {
				log.Print("Registration heartbeat failed")
			}
		}
	}()
	if appToken != "" {
		go func() {
			for {
				if w.socket(ctx, appToken) != nil {
					log.Print("Slack connection failed")
				}
				time.Sleep(3 * time.Second)
			}
		}()
		go func() {
			for {
				sent, err := w.dispatch(ctx, slackAPI)
				if err != nil {
					log.Print("Approval dispatch failed. Check workspace and credentials.")
				}
				if err != nil || !sent {
					time.Sleep(2 * time.Second)
				}
			}
		}()
	}
	for {
		if err := w.once(ctx, slackURL); err != nil {
			log.Print("Batuta request failed, retrying")
			time.Sleep(2 * time.Second)
		}
	}
}
