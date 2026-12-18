package main

import (
	"context"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type overview struct {
	ActiveDefinitions int                       `json:"activeDefinitions"`
	Runs              map[string]int            `json:"runs"`
	Recent            map[string]int            `json:"last24h"`
	Queues            map[string]map[string]int `json:"queues"`
	ActiveWorkers     int                       `json:"activeWorkers"`
	EnabledSchedules  int                       `json:"enabledSchedules"`
	CompletionSeconds float64                   `json:"completionSecondsSum"`
	CompletedCount    int                       `json:"completionCount"`
}

func currentOverview(s *State, now time.Time) overview {
	metrics := overview{Runs: map[string]int{}, Recent: map[string]int{}, Queues: queueDetails(s)}
	for _, versions := range s.Definitions {
		for _, d := range versions {
			if !d.Archived {
				metrics.ActiveDefinitions++
				break
			}
		}
	}
	yesterday := now.Add(-24 * time.Hour)
	for _, run := range s.Runs {
		if run.Implicit {
			continue
		}
		metrics.Runs[run.Status]++
		if run.Created.After(yesterday) {
			metrics.Recent[run.Status]++
		}
		if run.Status == "COMPLETED" {
			metrics.CompletedCount++
			metrics.CompletionSeconds += max(0, run.Updated.Sub(run.Created).Seconds())
		}
	}
	for _, worker := range s.Workers {
		if worker.Seen.After(now.Add(-time.Minute)) {
			metrics.ActiveWorkers++
		}
	}
	for _, schedule := range s.Schedules {
		if schedule.Enabled {
			metrics.EnabledSchedules++
		}
	}
	return metrics
}

func (a *api) overview(w http.ResponseWriter, r *http.Request) error {
	now := time.Now().UTC()
	if a.store.pg == nil {
		return a.show(w, func(s *State) any { return currentOverview(s, now) })
	}
	var result overview
	if _, err := a.store.readPresence(func(s *State) any {
		result = currentOverview(s, now)
		return nil
	}); err != nil {
		return err
	}
	history, err := a.store.postgresMetrics(r.Context(), now, false)
	if err != nil {
		return err
	}
	history.apply(&result)
	respond(w, 200, result)
	return nil
}

const maxMetricQueues = 100
const maxMetricSchedules = 100

var workflowStatuses = []string{"RUNNING", "PAUSED", "COMPLETED", "FAILED", "CANCELED", "TIMED_OUT"}
var taskStatuses = []string{"QUEUED", "RUNNING", "WAITING", "COMPLETED", "FAILED", "CANCELED", "TIMED_OUT", "SKIPPED"}
var workflowBuckets = []float64{0.1, 0.5, 1, 5, 15, 30, 60, 300, 900, 3600, 14400, 86400}

var (
	runsMetric         = prometheus.NewDesc("batuta_workflow_runs", "Retained user workflow executions by current status.", []string{"status"}, nil)
	taskMetric         = prometheus.NewDesc("batuta_task_attempts", "Retained task attempts by current status.", []string{"status"}, nil)
	notificationMetric = prometheus.NewDesc("batuta_worker_notifications_total", "Queue notification events on this engine since startup.", []string{"queue", "event"}, nil)
	queueMetric        = prometheus.NewDesc("batuta_worker_queue_tasks", "Worker tasks per queue; delayed tasks are a subset of queued.", []string{"queue", "status"}, nil)
	queuePausedMetric  = prometheus.NewDesc("batuta_worker_queue_paused", "Whether dispatch is paused for a worker queue and domain.", []string{"queue"}, nil)
	queueAgeMetric     = prometheus.NewDesc("batuta_worker_queue_oldest_ready_seconds", "Age of the oldest task eligible for a worker, in seconds.", []string{"queue"}, nil)
	queueSizeMetric    = prometheus.NewDesc("batuta_worker_queues", "Number of known worker queues.", nil, nil)
	activeMetric       = prometheus.NewDesc("batuta_active_workers", "Worker registrations that polled during the last minute.", nil, nil)
	defMetric          = prometheus.NewDesc("batuta_active_workflow_definitions", "Names with at least one unarchived workflow version.", nil, nil)
	scheduleMetric     = prometheus.NewDesc("batuta_enabled_schedules", "Number of enabled workflow schedules.", nil, nil)
	lastSlotMetric     = prometheus.NewDesc("batuta_schedule_last_automatic_slot_timestamp_seconds", "Unix timestamp of the last automatic slot of an enabled schedule, or zero before its first slot.", []string{"schedule"}, nil)
	slotFailedMetric   = prometheus.NewDesc("batuta_schedule_last_automatic_slot_failed", "Whether the last automatic slot failed to start or ended unsuccessfully.", []string{"schedule"}, nil)
	legacyMetric       = prometheus.NewDesc("batuta_workflow_elapsed_seconds", "Sum and count of execution duration of retained completed workflows.", nil, nil)
	durationMetric     = prometheus.NewDesc("batuta_workflow_duration_seconds", "Execution durations of retained completed workflows.", nil, nil)
	goroutineMetric    = prometheus.NewDesc("batuta_go_goroutines", "Number of goroutines.", nil, nil)
	buildMetric        = prometheus.NewDesc("batuta_build_info", "Batuta release and source revision.", []string{"version", "revision"}, nil)
)

type engineCollector struct {
	store *Store
}

func (c engineCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, descriptor := range []*prometheus.Desc{runsMetric, taskMetric, notificationMetric, queueMetric, queuePausedMetric, queueAgeMetric, queueSizeMetric,
		activeMetric, defMetric, scheduleMetric, lastSlotMetric, slotFailedMetric, legacyMetric, durationMetric, goroutineMetric, buildMetric} {
		ch <- descriptor
	}
}

type scheduleObservation struct {
	name   string
	runID  string
	slot   float64
	failed float64
}

func observeAutomaticSlot(s *State, value Schedule) scheduleObservation {
	obs := scheduleObservation{name: value.Name}
	if value.Last == nil {
		return obs
	}
	obs.slot = float64(value.Last.Unix())
	id := fingerprint([]any{value.Name, value.Last.UnixNano()})
	record := s.ScheduleExecutions[id]
	obs.runID = record.Run
	run := s.Runs[record.Run]
	if record.Status == "FAILED" || (run != nil && final(run.Status) && run.Status != "COMPLETED") {
		obs.failed = 1
	}
	return obs
}

func (c engineCollector) Collect(ch chan<- prometheus.Metric) {
	for key, n := range c.store.notificationSnapshot() {
		for event, total := range n.snapshot() {
			ch <- prometheus.MustNewConstMetric(notificationMetric, prometheus.CounterValue, float64(total), key, event)
		}
	}
	now := time.Now().UTC()
	var current overview
	var schedules []scheduleObservation
	attempts := map[string]int{}
	oldest := map[string]float64{}
	buckets := map[float64]uint64{}
	for _, bound := range workflowBuckets {
		buckets[bound] = 0
	}
	if _, err := c.store.readPresence(func(s *State) any {
		current = currentOverview(s, now)
		for _, schedule := range s.Schedules {
			if schedule.Enabled {
				schedules = append(schedules, observeAutomaticSlot(s, schedule))
			}
		}
		for _, run := range s.Runs {
			if !run.Implicit && run.Status == "COMPLETED" {
				elapsed := max(0, run.Updated.Sub(run.Created).Seconds())
				for _, boundary := range workflowBuckets {
					if elapsed <= boundary {
						buckets[boundary]++
					}
				}
			}
			for _, records := range run.Tasks {
				for _, task := range records {
					attempts[task.Status]++
				}
				if !final(run.Status) && len(records) > 0 {
					task := records[len(records)-1]
					if run.Status == "RUNNING" && externalWorkerTask(task.Type) && task.Status == "QUEUED" && !task.Ready.After(now) {
						key := queueKey(task.Queue, task.Domain)
						oldest[key] = max(oldest[key], now.Sub(task.Ready).Seconds())
					}
				}
			}
		}
		return nil
	}); err != nil {
		ch <- prometheus.NewInvalidMetric(runsMetric, err)
		return
	}
	if c.store.pg != nil {
		history, err := c.store.postgresMetrics(context.Background(), now, true)
		if err != nil {
			ch <- prometheus.NewInvalidMetric(runsMetric, err)
			return
		}
		history.apply(&current)
		attempts, buckets = history.attempts, history.buckets
	}
	gauge := func(desc *prometheus.Desc, value float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...)
	}
	for _, status := range workflowStatuses {
		gauge(runsMetric, float64(current.Runs[status]), status)
	}
	for _, status := range taskStatuses {
		gauge(taskMetric, float64(attempts[status]), status)
	}
	keys := make([]string, 0, len(current.Queues))
	for key := range current.Queues {
		keys = append(keys, key)
	}
	// Give priority to queues with unfinished work. Bound series reported per scrape.
	sort.Slice(keys, func(i, j int) bool {
		li, lj := current.Queues[keys[i]], current.Queues[keys[j]]
		activeI, activeJ := li["queued"]+li["running"] > 0, lj["queued"]+lj["running"] > 0
		if activeI != activeJ {
			return activeI
		}
		return keys[i] < keys[j]
	})
	overflow := map[string]int{}
	var overflowAge float64
	for i, key := range keys {
		if i >= maxMetricQueues {
			for status, count := range current.Queues[key] {
				overflow[status] += count
			}
			overflowAge = max(overflowAge, oldest[key])
			continue
		}
		for _, status := range []string{"queued", "running", "delayed"} {
			gauge(queueMetric, float64(current.Queues[key][status]), key, status)
		}
		gauge(queueAgeMetric, oldest[key], key)
		gauge(queuePausedMetric, float64(current.Queues[key]["paused"]), key)
	}
	if len(keys) > maxMetricQueues {
		for _, status := range []string{"queued", "running", "delayed"} {
			gauge(queueMetric, float64(overflow[status]), "~other", status)
		}
		gauge(queueAgeMetric, overflowAge, "~other")
	}
	gauge(queueSizeMetric, float64(len(keys)))
	gauge(activeMetric, float64(current.ActiveWorkers))
	gauge(defMetric, float64(current.ActiveDefinitions))
	gauge(scheduleMetric, float64(current.EnabledSchedules))
	sort.Slice(schedules, func(i, j int) bool { return schedules[i].name < schedules[j].name })
	schedules = schedules[:min(maxMetricSchedules, len(schedules))]
	if c.store.pg != nil {
		if err := c.store.postgresScheduleFailures(schedules); err != nil {
			ch <- prometheus.NewInvalidMetric(slotFailedMetric, err)
			return
		}
	}
	for _, schedule := range schedules {
		gauge(lastSlotMetric, schedule.slot, schedule.name)
		gauge(slotFailedMetric, schedule.failed, schedule.name)
	}
	gauge(goroutineMetric, float64(runtime.NumGoroutine()))
	gauge(buildMetric, 1, buildVersion, buildRevision)
	ch <- prometheus.MustNewConstSummary(legacyMetric, uint64(current.CompletedCount), current.CompletionSeconds, nil)
	ch <- prometheus.MustNewConstHistogram(durationMetric, uint64(current.CompletedCount), current.CompletionSeconds, buckets)
}

type requestMetrics struct {
	report   errorReporter
	scrape   http.Handler
	requests *prometheus.CounterVec
	latency  *prometheus.HistogramVec
	active   prometheus.Gauge
}

func newRequestMetrics(store *Store) requestMetrics {
	m := requestMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "batuta_http_requests_total", Help: "HTTP requests by route template, method and status code.",
		}, []string{"route", "method", "code"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "batuta_http_request_duration_seconds", Help: "HTTP response time by route template and method.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15},
		}, []string{"route", "method"}),
		active: prometheus.NewGauge(prometheus.GaugeOpts{Name: "batuta_http_in_flight", Help: "HTTP requests being handled."}),
	}
	registry := prometheus.NewRegistry()
	transactions := prometheus.NewRegistry()
	if store.pg != nil {
		m := store.pg.revisionMetrics
		registry.MustRegister(m.seconds, m.transactions, m.reloads, m.presence)
		transactions.MustRegister(m.seconds, m.transactions, m.reloads, m.presence)
	}
	registry.MustRegister(engineCollector{store}, m.requests, m.latency, m.active,
		prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	opts := promhttp.HandlerOpts{
		EnableOpenMetrics: true, MaxRequestsInFlight: 2, Timeout: 8 * time.Second,
	}
	all := promhttp.HandlerFor(registry, opts)
	tx := promhttp.HandlerFor(transactions, opts)
	// Keep commit histograms accessible when a history aggregation times out.
	m.scrape = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("scope") == "transactions" {
			tx.ServeHTTP(w, r)
			return
		}
		all.ServeHTTP(w, r)
	})
	return m
}

type metricResponse struct {
	http.ResponseWriter
	status int
}

func (w *metricResponse) WriteHeader(code int) {
	if w.status == 0 && code >= 200 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *metricResponse) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (m requestMetrics) instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		response := &metricResponse{ResponseWriter: w}
		m.active.Inc()
		defer m.active.Dec()
		if m.report != nil {
			defer m.report.catchPanic(r)
		}
		next.ServeHTTP(response, r)
		path := "unmatched"
		if _, route, ok := strings.Cut(r.Pattern, " "); ok {
			path = route
		}
		method := r.Method
		switch method {
		case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS":
		default:
			method = "OTHER"
		}
		code := response.status
		if code == 0 {
			code = http.StatusOK
		}
		if m.report != nil && code >= 500 && path != "/readyz" && path != "/api/health" {
			m.report(method+" "+path, code)
		}
		m.requests.WithLabelValues(path, method, strconv.Itoa(code)).Inc()
		m.latency.WithLabelValues(path, method).Observe(time.Since(start).Seconds())
	})
}

func (a *api) serveMetrics(scraper http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		expected := a.store.metricsToken
		if expected == "" {
			expected = a.admin
		}
		legacyAdmin := r.URL.Path == "/api/metrics" && secretEqual(token, a.admin)
		if !ok || (!secretEqual(token, expected) && !legacyAdmin) {
			respond(w, http.StatusUnauthorized, Object{"error": "credencial de métricas inválida"})
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		scraper.ServeHTTP(w, r)
	}
}
