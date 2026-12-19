package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type State struct {
	DefinitionDeletions  map[string]definitionDeletion      `json:"definitionDeletions,omitempty"`
	Extensions           map[string]installation            `json:"extensions,omitempty"`
	Settings             map[string]runtimeSetting          `json:"settings,omitempty"`
	DeletedDefinitions   map[string]map[int]bool            `json:"deletedDefinitions,omitempty"`
	WorkflowConcurrency  map[string]workflowConcurrency     `json:"workflowConcurrency,omitempty"`
	Projects             map[string]Project                 `json:"projects,omitempty"`
	WorkflowProjects     map[string]string                  `json:"workflowProjects,omitempty"`
	Audit                map[string]AuditEntry              `json:"audit,omitempty"`
	WorkerCredentials    map[string]workerCredential        `json:"workerCredentials,omitempty"`
	ConsoleSessions      map[string]consoleSession          `json:"consoleSessions,omitempty"`
	LocalUsers           map[string]localAccount            `json:"localUsers,omitempty"`
	ScheduleExecutions   map[string]ScheduleExecution       `json:"scheduleExecutions"`
	EventHandlers        map[string]EventHandler            `json:"eventHandlers"`
	EventExecutions      map[string]EventExecution          `json:"eventExecutions"`
	Webhooks             map[string]Webhook                 `json:"webhooks"`
	Schedules            map[string]Schedule                `json:"schedules"`
	Schemas              map[string]map[int]SchemaSpec      `json:"schemas"`
	RunOperationReceipts map[string]replayReceipt           `json:"runOperationReceipts,omitempty"`
	QueueTransports      map[string]queueTransport          `json:"queueTransports,omitempty"`
	PausedQueues         map[string]queuePause              `json:"pausedQueues,omitempty"`
	Dispatches           map[string][]time.Time             `json:"dispatches,omitempty"`
	Conductor            map[string]map[int]json.RawMessage `json:"conductor"`
	TaskDefinitions      map[string]taskDefinition          `json:"taskDefinitions"`
	Definitions          map[string]map[int]Definition      `json:"definitions"`
	Runs                 map[string]*Run                    `json:"runs"`
	Workers              map[string]Worker                  `json:"workers"`
	Events               map[string]Event                   `json:"events"`
	Triggers             map[string]Trigger                 `json:"triggers"`
	Idempotency          map[string]string                  `json:"idempotency"`

	Decisions map[string]map[int]decisionDefinition `json:"decisions,omitempty"`
}

type Store struct {
	notificationMu           sync.RWMutex
	notifications            map[string]*notificationStats
	transportDefaults        map[string]queueTransport
	appliedTransports        map[string]queueTransport
	watchMu                  sync.Mutex
	queueWatches             map[string]*queueWatch
	watchSignal              chan struct{}
	disableSharedWorkerToken bool
	metricsToken             string
	workflowClient           scopedClientAccess
	workflowClientStepSkip   bool
	approvalClient           scopedClientAccess
	decisionClient           scopedClientAccess
	identity                 *consoleOIDC
	localAuth                *localConsoleAuth
	trustLegacyWorkerToken   bool
	payloadDir               string
	retentionDir             string
	mu                       sync.Mutex
	path                     string
	state                    State
	pg                       *postgresStore
}

func emptyState() State {
	return State{WorkflowConcurrency: map[string]workflowConcurrency{}, Projects: map[string]Project{}, WorkflowProjects: map[string]string{}, ScheduleExecutions: map[string]ScheduleExecution{}, EventHandlers: map[string]EventHandler{}, EventExecutions: map[string]EventExecution{}, Webhooks: map[string]Webhook{}, Schedules: map[string]Schedule{}, Schemas: map[string]map[int]SchemaSpec{},
		Conductor: map[string]map[int]json.RawMessage{}, TaskDefinitions: map[string]taskDefinition{},
		Definitions: map[string]map[int]Definition{}, Runs: map[string]*Run{}, Workers: map[string]Worker{},
		PausedQueues: map[string]queuePause{}, Events: map[string]Event{}, Triggers: map[string]Trigger{}, Idempotency: map[string]string{},
		Decisions: map[string]map[int]decisionDefinition{},
	}
}

func decodeState(data []byte) (State, error) {
	next := emptyState()
	if len(data) == 0 || string(data) == "null" {
		return next, nil
	}
	if err := json.Unmarshal(data, &next); err != nil {
		return State{}, err
	}
	return next, nil
}

func openStore(path string) (*Store, error) {
	s := &Store{path: path, state: emptyState()}
	if path == "" {
		return s, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	s.state, err = decodeState(data)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) update(fn func(*State) error) error {
	return s.updateState("", fn, false)
}

func (s *Store) updateActive(fn func(*State) error) error {
	return s.updateState("", fn, true)
}

func (s *Store) updateState(operation string, fn func(*State) error, activeOnly bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pg != nil {
		if operation == "" {
			operation = revisionCaller(fn)
		}
		return s.updatePostgres(operation, fn, activeOnly)
	}
	before, after, next, err := stateChange(s.state, fn)
	if err != nil {
		return err
	}
	changed := !bytes.Equal(before, after)
	if s.path != "" && changed {
		if err = save(s.path, after); err != nil {
			return err
		}
	}
	previous := s.state
	s.state = next
	if changed {
		s.notifyWatchers()
		s.notifyQueues(previous, next)
	}
	return nil
}

func stateChange(current State, fn func(*State) error) ([]byte, []byte, State, error) {
	before, err := json.Marshal(current)
	if err != nil {
		return nil, nil, State{}, err
	}
	next, err := decodeState(before)
	if err != nil {
		return nil, nil, State{}, err
	}
	if err = fn(&next); err != nil {
		return nil, nil, State{}, err
	}
	after, err := json.Marshal(next)
	return before, after, next, err
}

func save(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".batuta-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	if directory, err := os.Open(dir); err == nil {
		// Some local filesystems do not implement directory sync.
		_ = directory.Sync()
		_ = directory.Close()
	}
	return nil
}

func (s *Store) read(fn func(*State) any) (json.RawMessage, error) {
	if s.pg == nil {
		return s.readActive(fn)
	}
	current, err := s.postgresSnapshot()
	if err != nil {
		return nil, err
	}
	return json.Marshal(fn(&current))
}

type projectionKind uint8

const (
	activeProjection projectionKind = iota
	executionProjection
	presenceProjection
)

func (s *Store) readActive(fn func(*State) any) (json.RawMessage, error) {
	return s.readProjection(activeProjection, fn)
}

func (s *Store) readExecution(fn func(*State) any) (json.RawMessage, error) {
	return s.readProjection(executionProjection, fn)
}

func (s *Store) readProjection(kind projectionKind, fn func(*State) any) (json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pg != nil {
		if err := s.refreshProjection(kind); err != nil {
			return nil, err
		}
	}
	return json.Marshal(fn(&s.state))
}

func (s *State) definition(name string, version int, archived bool) (Definition, bool) {
	versions := s.Definitions[name]
	if version > 0 {
		d, ok := versions[version]
		return d, ok && (archived || !d.Archived)
	}
	var latest Definition
	for _, d := range versions {
		if d.Version > latest.Version && (archived || !d.Archived) {
			latest = d
		}
	}
	return latest, latest.Version > 0
}
