package main

import (
	"context"
	"database/sql"
	"log"
	"reflect"
	"runtime"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Use the compiled callback's enclosing operation, never a request path,
// workflow name, worker ID or user payload. Keep the closure suffix in logs
// only so two mutations in the same handler can be distinguished.
func revisionCaller(fn any) string {
	name := runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name()
	_, operation, _ := strings.Cut(name[strings.LastIndexByte(name, '/')+1:], ".")
	return operation
}

type revisionMetrics struct {
	presence     prometheus.Histogram
	seconds      *prometheus.HistogramVec
	transactions *prometheus.CounterVec
	reloads      *prometheus.CounterVec
}

func newRevisionMetrics() *revisionMetrics {
	labels := []string{"operation", "scope", "mode"}
	return &revisionMetrics{
		presence: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "batuta_worker_presence_seconds", Help: "PostgreSQL worker presence renewal attempts, including conflicts and errors.", Buckets: prometheus.ExponentialBuckets(.0005, 2, 14)}),
		seconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "batuta_revision_phase_seconds", Help: "Client-side revision transaction phase durations. Hold includes finalization and overlaps work phases.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5},
		}, append(labels, "phase")),
		transactions: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "batuta_revision_transactions_total", Help: "Revision transactions by outcome, including failed snapshot preparation."}, append(labels, "outcome")),
		reloads:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "batuta_revision_reloads_total", Help: "Snapshots reloaded after a concurrent revision change."}, labels),
	}
}

const slowRevision = 100 * time.Millisecond

type revisionTrace struct {
	metrics                                *revisionMetrics
	tx                                     *sql.Tx
	caller, scope, mode                    string
	pid                                    int
	publishStart                           time.Time
	started, requested, acquired, finished time.Time
	reload, apply, finalize                time.Duration
	outcome                                string
	fallback                               bool
}

func (m *revisionMetrics) trace(tx *sql.Tx, caller, scope string) *revisionTrace {
	return &revisionTrace{metrics: m, tx: tx, caller: caller, scope: scope, started: time.Now()}
}

// Fetch the backend PID in the locking statement itself. Wait includes the
// round trip. Hold starts on receipt and ends when commit/rollback returns.
func (r *revisionTrace) lock(ctx context.Context, shared bool) (int64, error) {
	const query = "SELECT revision, pg_backend_pid() FROM batuta_revision WHERE id=1 FOR "
	statement := query + "UPDATE"
	r.mode = "update"
	if shared {
		statement = query + "KEY SHARE"
		r.mode = "key_share"
	}
	var revision int64
	r.requested = time.Now()
	err := r.tx.QueryRowContext(ctx, statement).Scan(&revision, &r.pid)
	if err == nil && !shared {
		_, err = r.tx.ExecContext(ctx, "LOCK TABLE batuta_run_epoch IN SHARE MODE")
	}
	if err == nil {
		r.acquired = time.Now()
	}
	return revision, err
}

func (r *revisionTrace) publishing() {
	r.publishStart = time.Now()
}

func (r *revisionTrace) commit() error {
	start := time.Now()
	err := r.tx.Commit()
	r.finished = time.Now()
	r.finalize = r.finished.Sub(start)
	r.outcome = "committed"
	if err != nil {
		r.outcome = "commit_error"
	}
	return err
}

func (r *revisionTrace) finish() {
	if r.finished.IsZero() {
		start := time.Now()
		err := r.tx.Rollback()
		r.finished = time.Now()
		r.finalize = r.finished.Sub(start)
		r.outcome = "rolled_back"
		if r.fallback {
			r.outcome = "fallback"
		}
		if err != nil {
			r.outcome = "rollback_error"
			if err == sql.ErrTxDone {
				r.outcome = "already_closed"
			}
		}
	}
	op, _, _ := strings.Cut(r.caller, ".func")
	if r.requested.IsZero() {
		// Empty retention sweeps intentionally skip acquisition. Snapshot
		// mutations only return before lock acquisition if preparation failed.
		if r.scope == "retention" {
			return
		}
		prepare := r.finished.Sub(r.started) - r.finalize
		r.metrics.transactions.WithLabelValues(op, r.scope, "none", "prepare_error").Inc()
		r.metrics.seconds.WithLabelValues(op, r.scope, "none", "prepare").Observe(prepare.Seconds())
		if prepare >= slowRevision {
			log.Printf("postgres revision operation=%s scope=%s mode=none outcome=prepare_error prepare=%s finalize=%s", r.caller, r.scope, prepare, r.finalize)
		}
		return
	}
	r.metrics.transactions.WithLabelValues(op, r.scope, r.mode, r.outcome).Inc()
	observe := func(phase string, elapsed time.Duration) {
		r.metrics.seconds.WithLabelValues(op, r.scope, r.mode, phase).Observe(elapsed.Seconds())
	}
	prepare := r.requested.Sub(r.started)
	observe("prepare", prepare)
	observe("finalize", r.finalize)
	if r.outcome == "committed" {
		observe("commit", r.finalize)
	}
	var hold, work, persist, publish time.Duration
	wait := r.finished.Add(-r.finalize).Sub(r.requested)
	if !r.acquired.IsZero() {
		wait = r.acquired.Sub(r.requested)
		hold = r.finished.Sub(r.acquired)
		observe("hold", hold)
		if r.reload > 0 {
			r.metrics.reloads.WithLabelValues(op, r.scope, r.mode).Inc()
			observe("reload", r.reload)
		}
		if !r.publishStart.IsZero() {
			publish = r.finished.Sub(r.publishStart) - r.finalize
			observe("publish", publish)
		}
		work = hold - r.finalize - r.reload - publish
		observe("work", work)
		if r.apply > 0 {
			observe("callback", r.apply)
			persist = work - r.apply
			observe("persist", persist)
		}
	}
	observe("wait", wait)
	if hold >= slowRevision || wait >= slowRevision || prepare >= slowRevision {
		log.Printf("postgres revision operation=%s scope=%s mode=%s pid=%d outcome=%s prepare=%s wait=%s hold=%s reload=%s work=%s callback=%s persist=%s publish=%s finalize=%s", r.caller, r.scope, r.mode, r.pid, r.outcome, prepare, wait, hold, r.reload, work, r.apply, persist, publish, r.finalize)
	}
}
