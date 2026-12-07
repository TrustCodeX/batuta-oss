package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const payloadLimit = 16 << 20

var payloadID = regexp.MustCompile(`^[a-f0-9]{64}$`)

func (a *api) payloadPath(id string) (string, error) {
	if a.store.payloadDir == "" {
		return "", problem(503, "armazenamento de payloads não configurado")
	}
	if !payloadID.MatchString(id) {
		return "", problem(404, "payload não encontrado")
	}
	return filepath.Join(a.store.payloadDir, id[:2], id+".json"), nil
}

func (a *api) payloadWrite(w http.ResponseWriter, r *http.Request) error {
	if a.store.payloadDir == "" && a.store.pg == nil {
		return problem(503, "armazenamento de payloads não configurado")
	}
	if id := r.PathValue("task"); id != "" {
		if err := a.payloadLease(r, ""); err != nil {
			return err
		}
	}
	r.Body = http.MaxBytesReader(w, r.Body, payloadLimit)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			return problem(http.StatusRequestEntityTooLarge, "payload excede 16 MiB")
		}
		return problem(400, "não foi possível ler o payload")
	}
	if !json.Valid(data) {
		return problem(400, "payload deve conter JSON válido")
	}
	sum := sha256.Sum256(data)
	id := hex.EncodeToString(sum[:])
	// A lease may have expired while a worker was streaming the body.
	if r.PathValue("task") != "" {
		if err = a.payloadLease(r, ""); err != nil {
			return err
		}
	}
	if a.store.usesPostgresPayloads() {
		ctx, cancel := context.WithTimeout(r.Context(), storageTimeout)
		defer cancel()
		if err = writePayload(ctx, a.store.pg.db, id, data); err != nil {
			return err
		}
	} else {
		path, err := a.payloadPath(id)
		if err != nil {
			return err
		}
		if _, err = os.Stat(path); errors.Is(err, os.ErrNotExist) {
			if err = save(path, data); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
	}
	respond(w, 201, Object{"$payload": id, "bytes": len(data)})
	return nil
}

func (a *api) payloadRead(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	if !payloadID.MatchString(id) {
		return problem(404, "payload não encontrado")
	}
	if r.PathValue("task") != "" {
		if err := a.payloadLease(r, id); err != nil {
			return err
		}
	}
	var content io.ReadSeeker
	if a.store.usesPostgresPayloads() {
		ctx, cancel := context.WithTimeout(r.Context(), storageTimeout)
		defer cancel()
		var data []byte
		err := a.store.pg.db.QueryRowContext(ctx, `SELECT body FROM batuta_payload WHERE id=$1`, id).Scan(&data)
		if errors.Is(err, sql.ErrNoRows) {
			return problem(404, "payload não encontrado")
		}
		if err != nil {
			return err
		}
		content = bytes.NewReader(data)
	} else {
		path, err := a.payloadPath(id)
		if err != nil {
			return err
		}
		f, err := os.Open(path)
		if errors.Is(err, os.ErrNotExist) {
			return problem(404, "payload não encontrado")
		}
		if err != nil {
			return err
		}
		defer f.Close()
		content = f
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("ETag", `"`+id+`"`)
	http.ServeContent(w, r, id+".json", time.Time{}, content)
	return nil
}

func (a *api) payloadLease(r *http.Request, id string) error {
	taskID := r.PathValue("task")
	lease := r.Header.Get("X-Batuta-Lease")
	result, err := a.store.read(func(s *State) any {
		run, t, step := s.findTask(taskID)
		now := time.Now().UTC()
		return t != nil && externalWorkerTask(t.Type) && s.permitWorkerAttempt(actingWorker(r.Context()), t, now) == nil &&
			leaseActive(t, run, step, now) && secretEqual(lease, t.Lease) && (id == "" || hasPayloadRef(t.Input, id))
	})
	if err != nil {
		return err
	}
	if string(result) != "true" {
		return problem(403, "tarefa, lease ou referência de payload inválidos")
	}
	return nil
}

func hasPayloadRef(value any, id string) bool {
	switch object := value.(type) {
	case Object:
		if key, ok := object["$payload"].(string); ok && key == id {
			return true
		}
		for _, nested := range object {
			if hasPayloadRef(nested, id) {
				return true
			}
		}
	case []any:
		for _, nested := range object {
			if hasPayloadRef(nested, id) {
				return true
			}
		}
	}
	return false
}

func (a *api) externalPayload(id string) (Object, error) {
	if len(id) > 100 {
		return nil, problem(400, "referência de payload inválida")
	}
	if a.store.usesPostgresPayloads() {
		if !payloadID.MatchString(id) {
			return nil, problem(404, "payload externo não encontrado")
		}
		ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
		defer cancel()
		var exists bool
		if err := a.store.pg.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM batuta_payload WHERE id=$1)`, id).Scan(&exists); err != nil {
			return nil, err
		}
		if !exists {
			return nil, problem(404, "payload externo não encontrado")
		}
		return Object{"$payload": id}, nil
	}
	path, err := a.payloadPath(id)
	if err != nil {
		return nil, err
	}
	if _, err = os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil, problem(404, "payload externo não encontrado")
	}
	if err != nil {
		return nil, err
	}
	return Object{"$payload": id}, nil
}

func (s *Store) usesPostgresPayloads() bool { return s.pg != nil && s.payloadDir == "" }

type payloadExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func writePayload(ctx context.Context, storage payloadExecer, id string, body []byte) error {
	_, err := storage.ExecContext(ctx, `INSERT INTO batuta_payload (id, body) VALUES ($1,$2) ON CONFLICT (id) DO NOTHING`, id, body)
	return err
}

func importPayloads(ctx context.Context, tx *sql.Tx, snapshot string) error {
	return snapshotPayloads(snapshot, func(id string, body []byte) error {
		return writePayload(ctx, tx, id, body)
	})
}

func (s *Store) verifyImportedPayloads(snapshot string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	expected := 0
	if err := snapshotPayloads(snapshot, func(id string, body []byte) error {
		expected++
		var stored []byte
		err := s.pg.db.QueryRowContext(ctx, `SELECT body FROM batuta_payload WHERE id=$1`, id).Scan(&stored)
		if err != nil {
			return err
		}
		if !bytes.Equal(body, stored) {
			return errors.New("payload importado diverge do arquivo original")
		}
		return nil
	}); err != nil {
		return err
	}
	var actual int
	if err := s.pg.db.QueryRowContext(ctx, `SELECT count(*) FROM batuta_payload`).Scan(&actual); err != nil {
		return err
	}
	if actual != expected {
		return errors.New("a quantidade de payloads no banco diverge do snapshot")
	}
	return nil
}

func snapshotPayloads(snapshot string, handler func(string, []byte) error) error {
	dir := filepath.Join(filepath.Dir(snapshot), "payloads")
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) && path == dir {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			return nil
		}
		id := strings.TrimSuffix(entry.Name(), ".json")
		if !payloadID.MatchString(id) || filepath.Dir(path) != filepath.Join(dir, id[:2]) || !entry.Type().IsRegular() {
			return fmt.Errorf("arquivo inválido no diretório de payloads do snapshot")
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.Size() > payloadLimit {
			return fmt.Errorf("payload do snapshot excede 16 MiB")
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		hash := sha256.Sum256(body)
		if hex.EncodeToString(hash[:]) != id || !json.Valid(body) {
			return fmt.Errorf("hash ou JSON do payload do snapshot é inválido")
		}
		return handler(id, body)
	})
}
