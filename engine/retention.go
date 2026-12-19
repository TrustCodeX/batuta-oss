package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"time"
)

const maxRunRemoval = 100

type runRemoval struct {
	Busy      bool          `json:"-"`
	WriteTime time.Duration `json:"-"`
	Lag       time.Duration `json:"-"`

	IDs     []string `json:"ids"`
	Archive string   `json:"archive,omitempty"`
}

type deletionExport struct {
	Version    int             `json:"formatVersion"`
	ExportedAt time.Time       `json:"exportedAt"`
	Runs       []*Run          `json:"runs,omitempty"`
	Definition *Definition     `json:"definition,omitempty"`
	Conductor  json.RawMessage `json:"conductor,omitempty"`
}

func writeDeletionExport(dir string, archive deletionExport) (string, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	file, err := os.CreateTemp(dir, ".batuta-export-")
	if err != nil {
		return "", err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	writer := gzip.NewWriter(file)
	if err := json.NewEncoder(writer).Encode(archive); err != nil {
		writer.Close()
		return "", err
	}
	if err := writer.Close(); err != nil {
		return "", err
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	name := fmt.Sprintf("batuta-%s-%s.json.gz", archive.ExportedAt.UTC().Format("20060102T150405Z"), newID())
	if err := os.Rename(file.Name(), filepath.Join(dir, name)); err != nil {
		return "", err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return "", err
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return "", err
	}
	return name, nil
}

func (s *State) runRemovalIndex() (map[string][]string, map[string]bool) {
	related := map[string][]string{}
	link := func(left, right string) {
		if left == right || s.Runs[right] == nil {
			return
		}
		related[left] = append(related[left], right)
		related[right] = append(related[right], left)
	}
	for id, run := range s.Runs {
		link(id, run.Parent)
		link(id, run.Previous)
		for _, attempts := range run.Tasks {
			for _, task := range attempts {
				link(id, task.Child)
				for _, child := range task.Children {
					link(id, child)
				}
			}
		}
	}
	protected := map[string]bool{}
	for _, schedule := range s.Schedules {
		if !schedule.Enabled {
			continue
		}
		protected[schedule.LastRun] = true
		if schedule.Last != nil {
			key := fingerprint([]any{schedule.Name, schedule.Last.UnixNano()})
			protected[s.ScheduleExecutions[key].Run] = true
		}
	}
	return related, protected
}

// The console offers independent deletions. The deletion API can also remove
// a complete group of related executions in one request.
func deletionStatus(status string, protected, related bool) string {
	switch {
	case !final(status):
		return "active"
	case protected:
		return "scheduled"
	case related:
		return "related"
	default:
		return "eligible"
	}
}

func (s *State) removableRuns(ids []string, related map[string][]string, protected map[string]bool) ([]*Run, error) {
	selected := map[string]bool{}
	result := []*Run{}
	for _, id := range ids {
		if selected[id] {
			continue
		}
		run := s.Runs[id]
		if run == nil {
			return nil, problem(404, "execução não encontrada: "+id)
		}
		if !final(run.Status) || protected[id] {
			return nil, problem(409, "execução ativa ou protegida pelo agendamento: "+id)
		}
		selected[id] = true
		result = append(result, run)
	}
	for _, run := range result {
		for _, id := range related[run.ID] {
			if !selected[id] {
				return nil, problem(409, "inclua as execuções relacionadas na seleção: "+id)
			}
		}
	}
	return result, nil
}

func (s *State) expiredRuns(cutoff time.Time, related map[string][]string, protected map[string]bool) []*Run {
	expired := func(run *Run) bool {
		return !protected[run.ID] && final(run.Status) && !run.Updated.After(cutoff)
	}
	candidates := []*Run{}
	for _, run := range s.Runs {
		if expired(run) {
			candidates = append(candidates, run)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Updated.Equal(candidates[j].Updated) {
			return candidates[i].ID < candidates[j].ID
		}
		return candidates[i].Updated.Before(candidates[j].Updated)
	})
	seen := map[string]bool{}
	batch := []*Run{}
	for _, candidate := range candidates {
		if seen[candidate.ID] {
			continue
		}
		group := []*Run{candidate}
		seen[candidate.ID] = true
		eligible := true
		for i := 0; i < len(group); i++ {
			run := group[i]
			eligible = eligible && expired(run)
			for _, id := range related[run.ID] {
				if !seen[id] {
					seen[id] = true
					group = append(group, s.Runs[id])
				}
			}
		}
		if eligible && len(batch)+len(group) <= maxRunRemoval {
			batch = append(batch, group...)
		}
		if len(batch) == maxRunRemoval {
			break
		}
	}
	return batch
}

func removeExportedRuns(s *State, dir string, actor principal, runs []*Run, now time.Time) (runRemoval, error) {
	result := runRemoval{IDs: []string{}}
	if len(runs) == 0 {
		return result, nil
	}
	if dir == "" {
		return result, problem(503, "diretório de exportação não configurado")
	}
	archive, err := writeDeletionExport(dir, deletionExport{Version: 1, ExportedAt: now, Runs: runs})
	if err != nil {
		return result, err
	}
	for _, run := range runs {
		delete(s.Runs, run.ID)
		result.IDs = append(result.IDs, run.ID)
		s.audit(actor, "run.delete", "run", archive, run.ID)
	}
	result.Archive = archive
	return result, nil
}

func (a *api) deleteRuns(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	request := struct {
		IDs []string `json:"ids"`
	}{}
	if id != "" {
		request.IDs = []string{id}
	} else if err := decode(w, r, &request); err != nil {
		return err
	}
	if len(request.IDs) == 0 || len(request.IDs) > maxRunRemoval {
		return problem(400, "envie entre 1 e 100 IDs")
	}
	for _, id := range request.IDs {
		if !validName.MatchString(id) {
			return problem(400, "ID da execução inválido")
		}
	}
	actor := authenticatedPrincipal(r)
	if a.store.pg != nil {
		result, err := a.store.removePostgresRuns(r.Context(), request.IDs, nil, actor, time.Now().UTC())
		if err != nil {
			return err
		}
		respond(w, 200, result)
		return nil
	}
	var result runRemoval
	if err := a.store.update(func(s *State) error {
		related, protected := s.runRemovalIndex()
		runs, err := s.removableRuns(request.IDs, related, protected)
		if err != nil {
			return err
		}
		result, err = removeExportedRuns(s, a.store.retentionDir, actor, runs, time.Now().UTC())
		return err
	}); err != nil {
		return err
	}
	respond(w, 200, result)
	return nil
}

func (store *Store) pruneRuns(cutoff, now time.Time) (runRemoval, error) {
	if store.pg != nil {
		return store.removePostgresRuns(context.Background(), nil, &cutoff, principal{Role: "admin", Method: "retention"}, now)
	}
	var result runRemoval
	err := store.update(func(s *State) error {
		related, protected := s.runRemovalIndex()
		var err error
		result, err = removeExportedRuns(s, store.retentionDir, principal{Role: "admin", Method: "retention"},
			s.expiredRuns(cutoff, related, protected), now)
		return err
	})
	return result, err
}

// Revisit a full batch after yielding to normal traffic. Bound each burst
// to five transactions and back off early when the writer fence is slow.
func retentionDelay(batch int, result runRemoval, err error) time.Duration {
	if err == nil && len(result.IDs) == maxRunRemoval && batch < 5 && result.WriteTime < 250*time.Millisecond {
		return 5 * time.Second
	}
	return time.Hour
}

func (store *Store) runRetention(ctx context.Context, keep time.Duration) {
	if keep <= 0 {
		return
	}
	batch := 0
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			started := time.Now()
			batch++
			result, err := store.pruneRuns(now.UTC().Add(-keep), now.UTC())
			elapsed := time.Since(started)
			backlog := "n/a"
			delay := time.Hour
			if store.pg != nil {
				delay = retentionDelay(batch, result, err)
				if !result.Busy {
					sample, sampleErr := store.retentionBacklog(ctx, now.UTC().Add(-keep))
					if sampleErr != nil {
						log.Printf("falha ao consultar execuções vencidas: %v", sampleErr)
					} else {
						backlog = sample.String()
						if sample.count == 0 {
							delay = time.Hour
						}
					}
				}
			}
			removed := len(result.IDs)
			if err != nil {
				removed = 0
			}
			log.Printf("retenção de execuções: lote=%d removidas=%d duração=%s escrita=%s atraso=%s ocupada=%t vencidas=%s arquivo=%s erro=%v", batch, removed, elapsed, result.WriteTime, result.Lag, result.Busy, backlog, result.Archive, err)
			if delay == time.Hour {
				batch = 0
			}
			timer.Reset(delay)
		}
	}
}

func retentionDuration(raw string) (time.Duration, error) {
	if raw == "" || raw == "0" {
		return 0, nil
	}
	var days int
	if err := json.Unmarshal([]byte(raw), &days); err != nil || days < 1 || days > 3650 {
		return 0, errors.New("BATUTA_RETENTION_DAYS exige um inteiro entre 0 e 3650")
	}
	return time.Duration(days) * 24 * time.Hour, nil
}

func (s *State) checkDefinitionRemoval(name string, v int) error {
	definition, ok := s.Definitions[name][v]
	if !ok {
		return problem(404, "workflow não encontrado")
	}
	if definition.Environment == production {
		return protectedWorkflow()
	}
	if !definition.Archived {
		return problem(409, "arquive a versão do workflow antes de excluir")
	}
	for _, schedule := range s.Schedules {
		if schedule.Workflow == name && (schedule.Version == v || len(s.Definitions[name]) == 1) {
			return problem(409, "remova ou reconfigure o agendamento "+schedule.Name)
		}
	}
	for _, trigger := range s.Triggers {
		if trigger.Workflow == name && (trigger.Version == v || len(s.Definitions[name]) == 1) {
			return problem(409, "remova ou reconfigure o gatilho "+trigger.Name)
		}
	}
	return nil
}

func (s *State) removeDefinition(name string, v int) {
	delete(s.Definitions[name], v)
	delete(s.Conductor[name], v)
	if len(s.Definitions[name]) == 0 {
		delete(s.Definitions, name)
		delete(s.WorkflowProjects, name)
		delete(s.WorkflowConcurrency, name)
	}
	if len(s.Conductor[name]) == 0 {
		delete(s.Conductor, name)
	}
	if s.DeletedDefinitions == nil {
		s.DeletedDefinitions = map[string]map[int]bool{}
	}
	if s.DeletedDefinitions[name] == nil {
		s.DeletedDefinitions[name] = map[int]bool{}
	}
	s.DeletedDefinitions[name][v] = true
}

func (a *api) deleteDefinition(w http.ResponseWriter, r *http.Request) error {
	v, err := version(r)
	if err != nil {
		return err
	}
	name := r.PathValue("name")
	var archive string
	// Schedules, triggers and the version registry are in the registry
	// projection. Existing runs retain their own immutable definitions.
	err = a.store.updateDefinitionRegistry(func(s *State) error {
		if err := s.checkDefinitionRemoval(name, v); err != nil {
			return err
		}
		key := definitionTarget{name, v}.key()
		if s.DefinitionDeletions[key].Status == "DELETING" {
			return problem(409, "exclusão em andamento")
		}
		definition := s.Definitions[name][v]
		if a.store.retentionDir == "" {
			return problem(503, "diretório de exportação não configurado")
		}
		var err error
		archive, err = writeDeletionExport(a.store.retentionDir, deletionExport{
			Version: 1, ExportedAt: time.Now().UTC(), Definition: &definition, Conductor: s.Conductor[name][v],
		})
		if err != nil {
			return err
		}
		s.removeDefinition(name, v)
		delete(s.DefinitionDeletions, key)
		s.audit(authenticatedPrincipal(r), "workflow.delete", "workflow", fmt.Sprintf("%s/%d", name, v), "")
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, Object{"archive": archive})
	return nil
}

var deletionExportName = regexp.MustCompile(`^batuta-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{32}\.json\.gz$`)

func (a *api) deletionExport(w http.ResponseWriter, r *http.Request) error {
	name := r.PathValue("file")
	if a.store.retentionDir == "" || !deletionExportName.MatchString(name) {
		return problem(404, "exportação não encontrada")
	}
	file, err := os.Open(filepath.Join(a.store.retentionDir, name))
	if errors.Is(err, os.ErrNotExist) {
		return problem(404, "exportação não encontrada")
	}
	if err != nil {
		return err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	if !stat.Mode().IsRegular() {
		return problem(404, "exportação não encontrada")
	}
	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
	w.Header().Set("Cache-Control", "no-store")
	http.ServeContent(w, r, name, stat.ModTime(), file)
	return nil
}
