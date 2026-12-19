package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type Object = map[string]any

type Step struct {
	Extension       *extensionBinding `json:"extension,omitempty"`
	DecisionJoin    *DecisionJoin     `json:"decisionJoin,omitempty"`
	Signal          string            `json:"signal,omitempty"`
	AsyncComplete   bool              `json:"asyncComplete,omitempty"`
	InputSchema     *SchemaSpec       `json:"inputSchema,omitempty"`
	OutputSchema    *SchemaSpec       `json:"outputSchema,omitempty"`
	Domain          string            `json:"domain,omitempty"`
	ResponseTimeout int               `json:"responseTimeoutSeconds,omitempty"`
	PollTimeout     int               `json:"pollTimeoutSeconds,omitempty"`
	TotalTimeout    int               `json:"totalTimeoutSeconds,omitempty"`
	TimeoutPolicy   string            `json:"timeoutPolicy,omitempty"`
	RetryScale      int               `json:"retryScale,omitempty"`
	MaxRetryDelay   int               `json:"maxRetryDelaySeconds,omitempty"`
	Loop            *LoopConfig       `json:"loop,omitempty"`
	Fanout          *FanoutConfig     `json:"fanout,omitempty"`
	AfterAny        []string          `json:"afterAny,omitempty"`
	MergeOutputs    bool              `json:"mergeOutputs,omitempty"`
	ID              string            `json:"id"`
	Type            string            `json:"type"`
	Queue           string            `json:"queue,omitempty"`
	After           []string          `json:"after,omitempty"`
	Input           Object            `json:"input,omitempty"`
	CredentialRef   string            `json:"credentialRef,omitempty"`
	When            *Condition        `json:"when,omitempty"`
	Require         []Condition       `json:"require,omitempty"`
	Selector        *Selector         `json:"selector,omitempty"`
	Priority        int               `json:"priority,omitempty"`
	StartDelay      int               `json:"startDelaySeconds,omitempty"`
	Optional        bool              `json:"optional,omitempty"`
	Retries         int               `json:"retries,omitempty"`
	RetryDelay      int               `json:"retryDelaySeconds,omitempty"`
	RetryBackoff    string            `json:"retryBackoff,omitempty"`
	Timeout         int               `json:"timeoutSeconds,omitempty"`
	Seconds         int               `json:"seconds,omitempty"`
	Event           string            `json:"event,omitempty"`
	Workflow        string            `json:"workflow,omitempty"`
	Version         int               `json:"version,omitempty"`
}

type LoopConfig struct {
	Body          []Step `json:"body"`
	Condition     string `json:"condition,omitempty"`
	MaxIterations int    `json:"maxIterations,omitempty"`
}

type FanoutConfig struct {
	TasksKey  string `json:"tasksKey,omitempty"`
	InputsKey string `json:"inputsKey,omitempty"`
}

type Selector struct {
	Evaluator  string   `json:"evaluator"`
	Expression string   `json:"expression"`
	Cases      []string `json:"cases"`
}

type Condition struct {
	Path   string `json:"path"`
	Equals any    `json:"equals"`
}

type NodePosition struct {
	X int `json:"x"`
	Y int `json:"y"`
}

type Definition struct {
	Environment     string                  `json:"environment,omitempty"`
	PromotedFrom    int                     `json:"promotedFrom,omitempty"`
	Layout          map[string]NodePosition `json:"layout,omitempty"`
	InputSchema     *SchemaSpec             `json:"inputSchema,omitempty"`
	OutputSchema    *SchemaSpec             `json:"outputSchema,omitempty"`
	EnforceSchema   *bool                   `json:"enforceSchema,omitempty"`
	Restartable     *bool                   `json:"restartable,omitempty"`
	FailureWorkflow string                  `json:"failureWorkflow,omitempty"`
	Name            string                  `json:"name"`
	Version         int                     `json:"version"`
	Description     string                  `json:"description,omitempty"`
	Steps           []Step                  `json:"steps"`
	Variables       Object                  `json:"variables,omitempty"`
	Output          Object                  `json:"output,omitempty"`
	Archived        bool                    `json:"archived,omitempty"`
	Timeout         int                     `json:"timeoutSeconds,omitempty"`
}

type Decision struct {
	Kind    string `json:"kind"`
	Outcome string `json:"outcome"`
	Actor   string `json:"actor"`
	Policy  string `json:"policy,omitempty"`
}

type Task struct {
	Approval        *approvalState `json:"approval,omitempty"`
	Decision        *Decision      `json:"decision,omitempty"`
	CredentialID    string         `json:"workerCredentialId,omitempty"`
	Domain          string         `json:"domain,omitempty"`
	ResponseTimeout int            `json:"responseTimeoutSeconds,omitempty"`
	Receipt         string         `json:"receipt,omitempty"`
	Children        []string       `json:"children,omitempty"`
	Branches        []string       `json:"branches,omitempty"`
	Iteration       int            `json:"iteration,omitempty"`
	Legacy          bool           `json:"legacy,omitempty"`
	ID              string         `json:"id"`
	Ref             string         `json:"ref"`
	Type            string         `json:"type"`
	Queue           string         `json:"queue,omitempty"`
	Status          string         `json:"status"`
	Attempt         int            `json:"attempt"`
	Input           Object         `json:"input,omitempty"`
	Output          Object         `json:"output,omitempty"`
	Error           string         `json:"error,omitempty"`
	Worker          string         `json:"worker,omitempty"`
	Child           string         `json:"child,omitempty"`
	Created         time.Time      `json:"createdAt"`
	Ready           time.Time      `json:"readyAt"`
	Started         *time.Time     `json:"startedAt,omitempty"`
	Ended           *time.Time     `json:"endedAt,omitempty"`
	Deadline        *time.Time     `json:"deadline,omitempty"`
	LeaseUntil      *time.Time     `json:"leaseUntil,omitempty"`
	Lease           string         `json:"lease,omitempty"`
	Logs            []Log          `json:"logs,omitempty"`
}

type Log struct {
	At      time.Time `json:"at"`
	Message string    `json:"message"`
}

type Run struct {
	AdmissionOrder   uint64             `json:"admissionOrder,omitempty"`
	Admitted         *time.Time         `json:"startedAt,omitempty"`
	Signals          []RunSignal        `json:"signals,omitempty"`
	Overrides        map[string]Object  `json:"taskInputOverrides,omitempty"`
	InputChecked     bool               `json:"inputChecked,omitempty"`
	Reason           string             `json:"reasonForIncompletion,omitempty"`
	Domains          map[string]string  `json:"taskToDomain,omitempty"`
	StartFingerprint string             `json:"startFingerprint,omitempty"`
	Implicit         bool               `json:"implicit,omitempty"`
	Scope            Object             `json:"scope,omitempty"`
	Variables        Object             `json:"variables,omitempty"`
	Priority         int                `json:"priority,omitempty"`
	ID               string             `json:"id"`
	Definition       Definition         `json:"definition"`
	Status           string             `json:"status"`
	Input            Object             `json:"input"`
	Output           Object             `json:"output,omitempty"`
	Correlation      string             `json:"correlationId,omitempty"`
	Parent           string             `json:"parentId,omitempty"`
	Previous         string             `json:"previousId,omitempty"`
	TriggerEvent     string             `json:"triggerEventId,omitempty"`
	Created          time.Time          `json:"createdAt"`
	Updated          time.Time          `json:"updatedAt"`
	Tasks            map[string][]*Task `json:"tasks"`
	History          []Log              `json:"history"`
}

type Worker struct {
	Domain string    `json:"domain,omitempty"`
	ID     string    `json:"id"`
	Queue  string    `json:"queue"`
	Seen   time.Time `json:"seenAt"`
}

type Event struct {
	Environment string    `json:"environment,omitempty"`
	Source      string    `json:"source,omitempty"`
	Origin      string    `json:"originRunId,omitempty"`
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Correlation string    `json:"correlationId"`
	Payload     Object    `json:"payload"`
	Created     time.Time `json:"createdAt"`
}

type Trigger struct {
	When     *Condition `json:"when,omitempty"`
	Name     string     `json:"name"`
	Event    string     `json:"event"`
	Workflow string     `json:"workflow"`
	Version  int        `json:"version,omitempty"`
	Enabled  bool       `json:"enabled"`
}

var validEventName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$`)
var validName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}$`)
var validTypes = map[string]bool{"WORKER": true, "AGENT": true, "DECISION_JOIN": true, "WAIT": true, "HUMAN": true, "EVENT": true, "SUB_WORKFLOW": true, "JOIN": true, "SET": true, "TERMINATE": true, "SET_VARIABLE": true, "SWITCH": true, "NOOP": true, "START_WORKFLOW": true, "DYNAMIC": true, "INLINE": true, "JSON_JQ_TRANSFORM": true, "JSON_LOGIC": true, "DO_WHILE": true, "FORK_JOIN_DYNAMIC": true, "EXCLUSIVE_JOIN": true, "HTTP": true, "PUBLISH_EVENT": true, "NATS_PUBLISH": true, "YIELD": true, "WAIT_SIGNAL": true, "KAFKA_PUBLISH": true}

const maxWorkflowSteps = 2000
const maxLayoutPosition = 2_000_000

func validate(d Definition) error {
	budget := maxWorkflowSteps
	return validateGraph(d, 0, &budget)
}

func validateGraph(d Definition, depth int, budget *int) error {
	*budget -= len(d.Steps)
	if *budget < 0 || depth > 5 {
		return fmt.Errorf("o grafo excede o limite de %d etapas ou 5 níveis", maxWorkflowSteps)
	}
	if !validName.MatchString(d.Name) || d.Version < 1 || len(d.Steps) < 1 || d.Timeout < 0 || d.Timeout > 31536000 {
		return fmt.Errorf("informe nome válido, versão positiva, 1 a %d etapas e timeout válido", maxWorkflowSteps)
	}
	if d.FailureWorkflow != "" && !validName.MatchString(d.FailureWorkflow) {
		return errors.New("workflow de falha inválido")
	}
	steps := map[string]Step{}
	for _, s := range d.Steps {
		if !validName.MatchString(s.ID) || steps[s.ID].ID != "" || !validTypes[s.Type] {
			return fmt.Errorf("etapa %q tem ID duplicado ou inválido, ou tipo desconhecido: %s", s.ID, s.Type)
		}
		if s.CredentialRef != "" && (s.Type != "HTTP" || !validName.MatchString(s.CredentialRef)) {
			return fmt.Errorf("credentialRef inválida para a etapa %s", s.ID)
		}
		if s.Retries < 0 || s.Retries > 25 || s.RetryDelay < 0 || s.RetryDelay > 86400 || s.Timeout < 0 || s.Timeout > 31536000 || s.Seconds < 0 || s.Seconds > 31536000 || s.Version < 0 {
			return fmt.Errorf("política de tempo ou repetição inválida em %s", s.ID)
		}
		if s.RetryBackoff != "" && s.RetryBackoff != "fixed" && s.RetryBackoff != "exponential" && s.RetryBackoff != "linear" {
			return fmt.Errorf("retryBackoff inválido em %s", s.ID)
		}
		if s.Domain != "" && !validName.MatchString(s.Domain) {
			return fmt.Errorf("domínio de fila inválido em %s", s.ID)
		}
		if s.ResponseTimeout < 0 || s.ResponseTimeout > 86400 || s.PollTimeout < 0 || s.PollTimeout > 31536000 ||
			s.TotalTimeout < 0 || s.TotalTimeout > 31536000 || s.RetryScale < 0 || s.RetryScale > 1000 || s.MaxRetryDelay < 0 || s.MaxRetryDelay > 31536000 {
			return fmt.Errorf("política de fila inválida em %s", s.ID)
		}
		switch s.TimeoutPolicy {
		case "", "RETRY", "TIME_OUT_WF", "ALERT_ONLY":
		default:
			return fmt.Errorf("timeoutPolicy inválida em %s", s.ID)
		}
		if s.StartDelay < 0 || s.StartDelay > 31536000 || s.Priority < -99 || s.Priority > 99 {
			return fmt.Errorf("atraso ou prioridade inválidos em %s", s.ID)
		}
		if s.Type == "DO_WHILE" {
			if s.Loop == nil || s.Loop.MaxIterations < 0 || s.Loop.MaxIterations > 1000 || len(s.Loop.Condition) > expressionLimit {
				return fmt.Errorf("loop inválido em %s", s.ID)
			}
			if _, usesItems := s.Input["items"]; !usesItems && s.Loop.Condition == "" {
				return fmt.Errorf("%s requer items ou condição", s.ID)
			}
			if err := validateGraph(Definition{Name: d.Name, Version: 1, Steps: s.Loop.Body}, depth+1, budget); err != nil {
				return fmt.Errorf("corpo de %s: %w", s.ID, err)
			}
		}
		if s.Type == "FORK_JOIN_DYNAMIC" && s.Fanout == nil {
			return fmt.Errorf("fork dinâmico sem configuração em %s", s.ID)
		}
		if s.Type == "EXCLUSIVE_JOIN" && len(s.AfterAny) == 0 {
			return fmt.Errorf("exclusive join sem referências em %s", s.ID)
		}
		if s.Type == "SWITCH" {
			if s.Selector == nil || len(s.Selector.Expression) > 8192 || (s.Selector.Evaluator != "value-param" && s.Selector.Evaluator != "javascript") {
				return fmt.Errorf("seletor inválido em %s", s.ID)
			}
		}
		if s.Type == "JSON_LOGIC" {
			if _, _, err := validateJSONLogicRule(s.Input); err != nil {
				return fmt.Errorf("%s: %w", s.ID, err)
			}
		}
		if s.Type == "WAIT_SIGNAL" && !validEventName.MatchString(s.Signal) {
			return fmt.Errorf("nome de sinal obrigatório em %s", s.ID)
		}
		if (externalWorkerTask(s.Type) && !validName.MatchString(s.Queue)) || (s.Type == "EVENT" && !validEventName.MatchString(s.Event)) || ((s.Type == "SUB_WORKFLOW" || s.Type == "START_WORKFLOW") && !validName.MatchString(s.Workflow) && s.Input["name"] == nil) {
			return fmt.Errorf("referência obrigatória inválida em %s", s.ID)
		}
		steps[s.ID] = s
	}
	for _, step := range d.Steps {
		if err := validateDecisionJoin(step, steps); err != nil {
			return err
		}
	}
	for ref, position := range d.Layout {
		if _, exists := steps[ref]; !exists || position.X < 0 || position.Y < 0 || position.X > maxLayoutPosition || position.Y > maxLayoutPosition {
			return fmt.Errorf("posição inválida para a etapa %q", ref)
		}
	}
	colors := map[string]int{}
	var visit func(string) error
	visit = func(id string) error {
		if colors[id] == 1 {
			return fmt.Errorf("dependência circular em %s", id)
		}
		if colors[id] == 2 {
			return nil
		}
		s, ok := steps[id]
		if !ok {
			return fmt.Errorf("dependência desconhecida %s", id)
		}
		colors[id] = 1
		for _, deps := range [][]string{s.After, s.AfterAny} {
			for _, dep := range deps {
				if err := visit(dep); err != nil {
					return err
				}
			}
		}
		colors[id] = 2
		return nil
	}
	for _, s := range d.Steps {
		if err := visit(s.ID); err != nil {
			return err
		}
	}
	return nil
}

func newID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func last(r *Run, ref string) *Task {
	tasks := r.Tasks[ref]
	if len(tasks) == 0 {
		return nil
	}
	return tasks[len(tasks)-1]
}

func (s Step) retryDelay(attempt int) time.Duration {
	seconds := float64(s.RetryDelay)
	switch s.RetryBackoff {
	case "exponential":
		seconds *= math.Pow(2, float64(attempt-1))
	case "linear":
		seconds *= float64(max(1, s.RetryScale) * attempt)
	}
	limit := max(86400, s.MaxRetryDelay)
	if s.MaxRetryDelay > 0 {
		limit = s.MaxRetryDelay
	}
	return time.Duration(math.Min(seconds, float64(limit))) * time.Second
}

func final(status string) bool {
	switch status {
	case "COMPLETED", "FAILED", "CANCELED", "TIMED_OUT", "SKIPPED":
		return true
	}
	return false
}

func (r *Run) context() Object {
	tasks := Object{}
	if external, ok := r.Scope["tasks"].(Object); ok {
		for ref, value := range external {
			tasks[ref] = value
		}
	}
	for ref := range r.Tasks {
		t := last(r, ref)
		tasks[ref] = taskContext(t)
	}
	return Object{"loop": r.Scope["loop"], "workflow": r.workflowContext(), "tasks": tasks}
}

func taskContext(t *Task) Object {
	context := Object{"output": t.Output, "input": t.Input, "status": t.Status}
	if t.Decision != nil {
		context["decision"] = decisionView(*t.Decision)
	}
	return context
}

func (r *Run) workflowContext() Object {
	return Object{"input": r.Input, "id": r.ID, "workflowId": r.ID, "correlationId": r.Correlation,
		"environment": integrationEnvironment(r.Definition.Environment), "variables": r.Variables, "version": r.Definition.Version, "name": r.Definition.Name}
}

// Resolve a single reference without copying every attempted task into the context.
func (r *Run) resolvePath(path string) (any, bool) {
	bits := pathParts(path)
	switch bits[0] {
	case "workflow":
		return lookupPath(r.workflowContext(), bits[1:])
	case "loop":
		return lookupPath(r.Scope["loop"], bits[1:])
	case "event":
		return nil, false
	case "tasks":
		bits = bits[1:]
		if len(bits) == 0 {
			return r.context()["tasks"], true
		}
	default:
		if len(bits) == 1 {
			return nil, false
		}
	}
	if task := last(r, bits[0]); task != nil {
		return lookupPath(taskContext(task), bits[1:])
	}
	external, _ := r.Scope["tasks"].(Object)
	return lookupPath(external, bits)
}

var arrayIndex = regexp.MustCompile(`\[(\d+)\]`)
var inputReference = regexp.MustCompile(`\$\{([^}]+)\}`)

func pathParts(path string) []string {
	return strings.Split(arrayIndex.ReplaceAllString(strings.TrimSpace(path), ".$1"), ".")
}

func resolvePath(ctx Object, path string) (any, bool) {
	bits := pathParts(path)
	if len(bits) > 1 && bits[0] != "workflow" && bits[0] != "tasks" && bits[0] != "loop" && bits[0] != "event" && ctx[bits[0]] == nil {
		bits = append([]string{"tasks"}, bits...)
	}
	return lookupPath(ctx, bits)
}

func lookupPath(value any, bits []string) (any, bool) {
	for _, bit := range bits {
		switch item := value.(type) {
		case Object:
			var ok bool
			value, ok = item[bit]
			if !ok {
				return nil, false
			}
		case []any:
			i, err := strconv.Atoi(bit)
			if err != nil || i < 0 || i >= len(item) {
				return nil, false
			}
			value = item[i]
		default:
			return nil, false
		}
	}
	return value, true
}

func resolve(value any, ctx Object) any {
	return resolveWith(value, func(path string) (any, bool) { return resolvePath(ctx, path) })
}

func resolveWith(value any, lookup func(string) (any, bool)) any {
	switch v := value.(type) {
	case string:
		if match := inputReference.FindStringSubmatch(v); len(match) > 1 && match[0] == v {
			out, _ := lookup(match[1])
			return copyJSONValue(out)
		}
		return inputReference.ReplaceAllStringFunc(v, func(match string) string {
			value, ok := lookup(match[2 : len(match)-1])
			if !ok || value == nil {
				return ""
			}
			if str, ok := value.(string); ok {
				return str
			}
			data, _ := json.Marshal(value)
			return string(data)
		})
	case Object:
		out := Object{}
		for k, x := range v {
			out[k] = resolveWith(x, lookup)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, x := range v {
			out[i] = resolveWith(x, lookup)
		}
		return out
	}
	return value
}

func matches(c *Condition, ctx Object) bool {
	return matchesWith(c, func(path string) (any, bool) { return resolvePath(ctx, path) })
}

func matchesWith(c *Condition, lookup func(string) (any, bool)) bool {
	if c == nil {
		return true
	}
	value, ok := lookup(c.Path)
	if !ok {
		return false
	}
	a, _ := json.Marshal(value)
	b, _ := json.Marshal(c.Equals)
	return string(a) == string(b)
}

func (s Step) enabled(lookup func(string) (any, bool)) bool {
	if !matchesWith(s.When, lookup) {
		return false
	}
	for _, condition := range s.Require {
		if !matchesWith(&condition, lookup) {
			return false
		}
	}
	return true
}

func (r *Run) setVariables(values Object) {
	if r.Variables == nil {
		r.Variables = Object{}
	}
	for k, v := range values {
		r.Variables[k] = v
	}
}

func copyJSONValue(value any) any {
	switch v := value.(type) {
	case Object:
		result := Object{}
		for k, item := range v {
			result[k] = copyJSONValue(item)
		}
		return result
	case []any:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = copyJSONValue(item)
		}
		return result
	default:
		return value
	}
}
