package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"time"
)

type definitionTarget struct {
	Name    string `json:"name"`
	Version int    `json:"version"`
}

func (t definitionTarget) key() string { return fmt.Sprintf("%s/%d", t.Name, t.Version) }

type deletionProgress struct {
	definitionTarget
	ID      string    `json:"id"`
	Status  string    `json:"status"`
	Updated time.Time `json:"updatedAt"`
	Archive string    `json:"archive,omitempty"`
	Error   string    `json:"error,omitempty"`
}

type definitionDeletion struct {
	deletionProgress
	Actor  string `json:"actor,omitempty"`
	Method string `json:"method,omitempty"`
	Lease  string `json:"lease,omitempty"`
}

// Retain a bounded receipt history for downloads after navigation. Pending
// work and failed attempts on still-archived definitions remain visible.
func (s *State) trimDeletionReceipts() {
	var done []deletionProgress
	for _, j := range s.DefinitionDeletions {
		if j.Status == "COMPLETED" {
			done = append(done, j.deletionProgress)
		}
	}
	sort.Slice(done, func(i, j int) bool { return done[i].Updated.After(done[j].Updated) })
	for _, j := range done[min(200, len(done)):] {
		delete(s.DefinitionDeletions, j.key())
	}
}

// Deleting a registry entry never needs to read, decode or rewrite runs.
// All version metadata, protections and receipts share the revision fence.
const aggregateDefinitionRegistry = `(
 WITH scheduling AS (
 SELECT bucket,record_key,payload FROM batuta_record
 WHERE bucket IN ('definitions','conductor','schedules','triggers','workflowProjects',
                  'workflowConcurrency','deletedDefinitions','definitionDeletions')` + activeSuffix

func (s *Store) updateDefinitionRegistry(fn func(*State) error) error {
	if s.pg == nil {
		return s.update(fn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updatePostgresTransaction(revisionCaller(fn), storageTimeout, aggregateDefinitionRegistry, func(_ context.Context, _ *sql.Tx, state *State) error { return fn(state) })
}

func (a *api) definitionDeletions(w http.ResponseWriter, r *http.Request) error {
	items := []deletionProgress{}
	s := a.store
	if s.pg != nil {
		ctx, cancel := context.WithTimeout(r.Context(), storageTimeout)
		defer cancel()
		rows, err := s.pg.db.QueryContext(ctx, "SELECT payload FROM batuta_record WHERE bucket='definitionDeletions'")
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			var j deletionProgress
			if err = rows.Scan(&raw); err != nil {
				return err
			}
			if err = json.Unmarshal(raw, &j); err != nil {
				return err
			}
			items = append(items, j)
		}
		if err = rows.Err(); err != nil {
			return err
		}
	} else {
		s.mu.Lock()
		for _, j := range s.state.DefinitionDeletions {
			items = append(items, j.deletionProgress)
		}
		s.mu.Unlock()
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Updated.After(items[j].Updated) })
	respond(w, 200, Object{"items": items})
	return nil
}

func (a *api) enqueueDefinitionDeletions(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		Items []definitionTarget `json:"items"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if len(request.Items) < 1 || len(request.Items) > 100 {
		return problem(400, "selecione entre 1 e 100 versões")
	}
	if a.store.retentionDir == "" {
		return problem(503, "diretório de exportação não configurado")
	}
	actor := authenticatedPrincipal(r)
	var items []deletionProgress
	err := a.store.updateDefinitionRegistry(func(s *State) error {
		if s.DefinitionDeletions == nil {
			s.DefinitionDeletions = map[string]definitionDeletion{}
		}
		seen := map[string]bool{}
		for _, target := range request.Items {
			key := target.key()
			if !validName.MatchString(target.Name) || target.Version < 1 || seen[key] {
				return problem(400, "versão inválida ou repetida")
			}
			seen[key] = true
			job := s.DefinitionDeletions[key]
			if job.Status != "DELETING" && job.Status != "COMPLETED" {
				if err := s.checkDefinitionRemoval(target.Name, target.Version); err != nil {
					e, ok := err.(apiError)
					if !ok {
						return err
					}
					return problem(e.status, key+" · "+e.message)
				}
				job = definitionDeletion{deletionProgress: deletionProgress{definitionTarget: target, ID: newID(), Status: "DELETING", Updated: time.Now().UTC()}, Actor: actor.actorLabel(), Method: actor.Method}
				s.DefinitionDeletions[key] = job
				s.audit(actor, "workflow.delete.request", "workflow", key, "")
			}
			items = append(items, job.deletionProgress)
		}
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, http.StatusAccepted, Object{"items": items})
	return nil
}

func (s *Store) runDefinitionDeletions(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.processDefinitionDeletions(ctx); err != nil && ctx.Err() == nil {
				log.Printf("workflow deletion: %v", err)
			}
		}
	}
}

func (j definitionDeletion) ready(now time.Time) bool {
	return j.Status == "DELETING" && (j.Lease == "" || now.Sub(j.Updated) >= time.Minute)
}

// Avoid refreshing the engine's run cache on idle ticks. The actual claim
// below always rechecks eligibility under the cross-replica revision lock.
func (s *Store) deletionPending(ctx context.Context) (bool, error) {
	if s.pg != nil {
		var pending bool
		err := s.pg.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM batuta_record
 WHERE bucket='definitionDeletions' AND payload->>'status'='DELETING'
 AND (NOT payload ? 'lease' OR (payload->>'updatedAt')::timestamptz<=now()-interval '1 minute'))`).Scan(&pending)
		return pending, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.state.DefinitionDeletions {
		if j.ready(time.Now()) {
			return true, nil
		}
	}
	return false, nil
}

func (s *Store) processDefinitionDeletions(ctx context.Context) error {
	pending, err := s.deletionPending(ctx)
	if err != nil || !pending {
		return err
	}
	type work struct {
		job  definitionDeletion
		data deletionExport
	}
	var batch []work
	lease := newID()
	err = s.updateDefinitionRegistry(func(state *State) error {
		now := time.Now().UTC()
		for key, j := range state.DefinitionDeletions {
			if !j.ready(now) {
				continue
			}
			if err := state.checkDefinitionRemoval(j.Name, j.Version); err != nil {
				j.Status, j.Error, j.Updated = "FAILED", err.Error(), now
				state.DefinitionDeletions[key] = j
				continue
			}
			d := state.Definitions[j.Name][j.Version]
			j.Lease, j.Updated = lease, now
			state.DefinitionDeletions[key] = j
			batch = append(batch, work{j, deletionExport{Version: 1, ExportedAt: now, Definition: &d, Conductor: state.Conductor[j.Name][j.Version]}})
			if len(batch) == 20 {
				break
			}
		}
		return nil
	})
	if err != nil || len(batch) == 0 {
		return err
	}
	// Compress and fsync immutable archived versions outside the write fence.
	for i, item := range batch {
		if err := ctx.Err(); err != nil {
			return err
		}
		archive, err := writeDeletionExport(s.retentionDir, item.data)
		if err != nil {
			batch[i].job.Error = "Falha ao exportar. A versão continua arquivada."
			log.Printf("workflow export %s: %v", item.job.ID, err)
		} else {
			batch[i].job.Archive = archive
		}
	}
	return s.updateDefinitionRegistry(func(state *State) error {
		for _, item := range batch {
			j := item.job
			key := j.key()
			if current := state.DefinitionDeletions[key]; current.ID != j.ID || current.Lease != lease {
				continue
			}
			if err := state.checkDefinitionRemoval(j.Name, j.Version); err != nil {
				j.Error = err.Error()
			}
			action := "workflow.delete.failed"
			j.Status = "FAILED"
			if j.Error == "" && j.Archive != "" {
				state.removeDefinition(j.Name, j.Version)
				j.Status = "COMPLETED"
				action = "workflow.delete"
			}
			j.Updated, j.Lease = time.Now().UTC(), ""
			state.appendAudit(AuditEntry{Actor: j.Actor, AuthMethod: j.Method, Action: action, Resource: "workflow", Target: key}, j.Updated)
			j.Actor, j.Method = "", ""
			state.DefinitionDeletions[key] = j
		}
		state.trimDeletionReceipts()
		return nil
	})
}

// A batch can add 100 jobs and 100 audit entries. Write only changed
// registry keys, with one round trip regardless of the number of targets.
// The registry projection never includes run or idempotency rows.
func writeRegistryDelta(ctx context.Context, tx *sql.Tx, before, after []byte) error {
	var old, next recordsByBucket
	if err := json.Unmarshal(before, &old); err != nil {
		return err
	}
	if err := json.Unmarshal(after, &next); err != nil {
		return err
	}
	type change struct {
		Bucket string          `json:"bucket"`
		Key    string          `json:"key"`
		Value  json.RawMessage `json:"value,omitempty"`
	}
	changes := []change{}
	for bucket, records := range next {
		for k, v := range records {
			if !bytes.Equal(old[bucket][k], v) {
				changes = append(changes, change{bucket, k, v})
			}
		}
	}
	for bucket, records := range old {
		for k := range records {
			if _, ok := next[bucket][k]; !ok {
				changes = append(changes, change{Bucket: bucket, Key: k})
			}
		}
	}
	data, err := json.Marshal(changes)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `WITH delta AS MATERIALIZED (
 SELECT item->>'bucket' bucket,item->>'key' record_key,item->'value' payload
 FROM jsonb_array_elements($1::jsonb) AS item
 ), removed AS (
 DELETE FROM batuta_record r USING delta d WHERE d.payload IS NULL
 AND r.bucket=d.bucket AND r.record_key=d.record_key
 )
 INSERT INTO batuta_record(bucket,record_key,payload)
 SELECT bucket,record_key,payload FROM delta WHERE payload IS NOT NULL
 ON CONFLICT (bucket,record_key) DO UPDATE SET payload=excluded.payload`, data)
	return err
}
