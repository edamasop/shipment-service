package http

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/edamasop/messaging"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

// Pinger is the small part of pgxpool.Pool the readiness check needs.
type Pinger interface {
	Ping(ctx context.Context) error
}

// DBStats exposes the pgxpool connection-pool counters.
type DBStats interface {
	Stat() *pgxpool.Stat
}

// OutboxStats reports the outbox backlog (pending and parked rows) and the
// lifetime counters of the publisher.
type OutboxStats interface {
	Snapshot(ctx context.Context) (pending int64, parked int64, err error)
	PublishStats() (published int64, failed int64, parked int64)
}

// MonitoringDeps is everything the probe and metrics endpoints need. Every
// field except Service and Log is optional, which keeps a partially configured
// service observable instead of panicking on a nil dependency.
type MonitoringDeps struct {
	Service  string
	DB       Pinger
	DBStats  DBStats
	Consumer messaging.Consumer
	Producer messaging.Producer
	Outbox   OutboxStats
	Log      *logrus.Entry
	Started  time.Time
}

type monitoringHandler struct {
	deps MonitoringDeps
	http *httpMetrics
}

type readinessCheck struct {
	OK      bool   `json:"ok"`
	Details string `json:"details,omitempty"`
}

type readinessResponse struct {
	Service       string                    `json:"service"`
	Status        string                    `json:"status"`
	UptimeSeconds float64                   `json:"uptime_seconds"`
	Checks        map[string]readinessCheck `json:"checks"`
}

// registerMonitoring wires the liveness, readiness and metrics endpoints.
func registerMonitoring(mux *http.ServeMux, deps MonitoringDeps, httpStats *httpMetrics) {
	handler := &monitoringHandler{deps: deps, http: httpStats}

	mux.HandleFunc("GET /health", handler.health)
	mux.HandleFunc("GET /ready", handler.ready)
	mux.HandleFunc("GET /metrics", handler.metrics)
}

// health is a liveness probe: if the process can answer, it is alive. It
// deliberately does not touch the database or Kafka, otherwise a dependency
// outage would restart a perfectly healthy process.
func (h *monitoringHandler) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"service":        h.deps.Service,
		"status":         "ok",
		"uptime_seconds": time.Since(h.deps.Started).Seconds(),
	})
}

// ready is a readiness probe: the service only takes traffic when it can
// actually do its job, i.e. the database is reachable and the consumer has no
// sustained failure rate. Kafka producer health is reported but does not fail
// the probe: orders are buffered in the outbox while the broker is away.
func (h *monitoringHandler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	checks := make(map[string]readinessCheck, 4)
	ready := true

	if h.deps.DB != nil {
		if err := h.deps.DB.Ping(ctx); err != nil {
			checks["database"] = readinessCheck{OK: false, Details: err.Error()}
			ready = false
		} else {
			checks["database"] = readinessCheck{OK: true}
		}
	}

	if h.deps.Consumer != nil {
		health := h.deps.Consumer.GetHealth()
		checks["kafka_consumer"] = readinessCheck{
			OK:      health.IsHealthy,
			Details: brokerDetails(health.IsHealthy, health.LastError),
		}
		if !health.IsHealthy {
			ready = false
		}
	}

	if h.deps.Producer != nil {
		health := h.deps.Producer.Health()
		// Informational only: the outbox survives a producer outage.
		checks["kafka_producer"] = readinessCheck{
			OK:      true,
			Details: brokerDetails(health.IsHealthy, health.LastError),
		}
	}

	if h.deps.Outbox != nil {
		pending, parked, err := h.deps.Outbox.Snapshot(ctx)
		switch {
		case err != nil:
			checks["outbox"] = readinessCheck{OK: false, Details: err.Error()}
			ready = false
		default:
			checks["outbox"] = readinessCheck{
				OK:      true,
				Details: fmt.Sprintf("pending=%d parked=%d", pending, parked),
			}
		}
	}

	status := http.StatusOK
	label := "ready"
	if !ready {
		status = http.StatusServiceUnavailable
		label = "not_ready"
	}

	writeJSON(w, status, readinessResponse{
		Service:       h.deps.Service,
		Status:        label,
		UptimeSeconds: time.Since(h.deps.Started).Seconds(),
		Checks:        checks,
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func brokerDetails(healthy bool, lastErr string) string {
	if healthy {
		return "ok"
	}
	if lastErr == "" {
		return "unhealthy"
	}

	return "unhealthy: " + lastErr
}

// metrics renders the Prometheus text exposition format. The client library is
// intentionally not used: the counters we need already live in the messaging
// package, and a hand-written exposition keeps the dependency set small.
func (h *monitoringHandler) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

	buf := bufio.NewWriter(w)
	defer buf.Flush()

	service := labelValue(h.deps.Service)

	fmt.Fprintf(buf, "# HELP edamsop_service_up Always 1 while the process is running.\n")
	fmt.Fprintf(buf, "# TYPE edamsop_service_up gauge\n")
	fmt.Fprintf(buf, "edamsop_service_up{service=\"%s\"} 1\n", service)

	fmt.Fprintf(buf, "# HELP edamsop_uptime_seconds Seconds since the process started.\n")
	fmt.Fprintf(buf, "# TYPE edamsop_uptime_seconds gauge\n")
	fmt.Fprintf(buf, "edamsop_uptime_seconds{service=\"%s\"} %s\n", service, formatFloat(time.Since(h.deps.Started).Seconds()))

	if h.deps.DBStats != nil {
		stat := h.deps.DBStats.Stat()

		fmt.Fprintf(buf, "# HELP edamsop_db_pool_connections Current pgxpool connections by state.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_db_pool_connections gauge\n")
		fmt.Fprintf(buf, "edamsop_db_pool_connections{service=\"%s\",state=\"total\"} %d\n", service, stat.TotalConns())
		fmt.Fprintf(buf, "edamsop_db_pool_connections{service=\"%s\",state=\"idle\"} %d\n", service, stat.IdleConns())
		fmt.Fprintf(buf, "edamsop_db_pool_connections{service=\"%s\",state=\"acquired\"} %d\n", service, stat.AcquiredConns())
		fmt.Fprintf(buf, "edamsop_db_pool_connections{service=\"%s\",state=\"max\"} %d\n", service, stat.MaxConns())

		fmt.Fprintf(buf, "# HELP edamsop_db_pool_acquires_total Successful connection acquisitions.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_db_pool_acquires_total counter\n")
		fmt.Fprintf(buf, "edamsop_db_pool_acquires_total{service=\"%s\"} %d\n", service, stat.AcquireCount())

		fmt.Fprintf(buf, "# HELP edamsop_db_pool_acquire_duration_seconds_total Total time spent acquiring connections.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_db_pool_acquire_duration_seconds_total counter\n")
		fmt.Fprintf(buf, "edamsop_db_pool_acquire_duration_seconds_total{service=\"%s\"} %s\n", service, formatFloat(stat.AcquireDuration().Seconds()))

		fmt.Fprintf(buf, "# HELP edamsop_db_pool_new_connections_total Connections opened since start.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_db_pool_new_connections_total counter\n")
		fmt.Fprintf(buf, "edamsop_db_pool_new_connections_total{service=\"%s\"} %d\n", service, stat.NewConnsCount())

		fmt.Fprintf(buf, "# HELP edamsop_db_pool_empty_acquires_total Acquisitions that had to wait for a connection.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_db_pool_empty_acquires_total counter\n")
		fmt.Fprintf(buf, "edamsop_db_pool_empty_acquires_total{service=\"%s\"} %d\n", service, stat.EmptyAcquireCount())

		fmt.Fprintf(buf, "# HELP edamsop_db_pool_canceled_acquires_total Acquisitions canceled by context.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_db_pool_canceled_acquires_total counter\n")
		fmt.Fprintf(buf, "edamsop_db_pool_canceled_acquires_total{service=\"%s\"} %d\n", service, stat.CanceledAcquireCount())
	}

	if h.deps.Consumer != nil {
		health := h.deps.Consumer.GetHealth()

		fmt.Fprintf(buf, "# TYPE edamsop_kafka_consumer_healthy gauge\n")
		fmt.Fprintf(buf, "edamsop_kafka_consumer_healthy{service=\"%s\"} %d\n", service, boolToInt(health.IsHealthy))

		fmt.Fprintf(buf, "# TYPE edamsop_kafka_consumer_messages_total counter\n")
		fmt.Fprintf(buf, "edamsop_kafka_consumer_messages_total{service=\"%s\",result=\"processed\"} %d\n", service, health.MessagesProcessed)
		fmt.Fprintf(buf, "edamsop_kafka_consumer_messages_total{service=\"%s\",result=\"failed\"} %d\n", service, health.MessagesFailed)
		fmt.Fprintf(buf, "edamsop_kafka_consumer_messages_total{service=\"%s\",result=\"retried\"} %d\n", service, health.MessagesRetried)
		fmt.Fprintf(buf, "edamsop_kafka_consumer_messages_total{service=\"%s\",result=\"dlq\"} %d\n", service, health.MessagesDLQ)
	}

	if h.deps.Producer != nil {
		health := h.deps.Producer.Health()

		fmt.Fprintf(buf, "# TYPE edamsop_kafka_producer_healthy gauge\n")
		fmt.Fprintf(buf, "edamsop_kafka_producer_healthy{service=\"%s\"} %d\n", service, boolToInt(health.IsHealthy))

		fmt.Fprintf(buf, "# TYPE edamsop_kafka_producer_messages_total counter\n")
		fmt.Fprintf(buf, "edamsop_kafka_producer_messages_total{service=\"%s\",result=\"sent\"} %d\n", service, health.MessagesSent)
		fmt.Fprintf(buf, "edamsop_kafka_producer_messages_total{service=\"%s\",result=\"failed\"} %d\n", service, health.MessagesFailed)

		fmt.Fprintf(buf, "# TYPE edamsop_kafka_producer_async_queue gauge\n")
		fmt.Fprintf(buf, "edamsop_kafka_producer_async_queue{service=\"%s\"} %d\n", service, health.AsyncQueueLength)
	}

	if h.deps.Outbox != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		pending, parked, err := h.deps.Outbox.Snapshot(ctx)
		cancel()

		if err != nil {
			h.deps.Log.WithError(err).Warn("failed to read outbox backlog for metrics")
		} else {
			fmt.Fprintf(buf, "# HELP edamsop_outbox_pending Events waiting to be published.\n")
			fmt.Fprintf(buf, "# TYPE edamsop_outbox_pending gauge\n")
			fmt.Fprintf(buf, "edamsop_outbox_pending{service=\"%s\"} %d\n", service, pending)

			fmt.Fprintf(buf, "# HELP edamsop_outbox_parked Events that exhausted their publish attempts.\n")
			fmt.Fprintf(buf, "# TYPE edamsop_outbox_parked gauge\n")
			fmt.Fprintf(buf, "edamsop_outbox_parked{service=\"%s\"} %d\n", service, parked)
		}

		published, failed, parkedTotal := h.deps.Outbox.PublishStats()

		fmt.Fprintf(buf, "# HELP edamsop_outbox_published_total Outbox events published successfully.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_outbox_published_total counter\n")
		fmt.Fprintf(buf, "edamsop_outbox_published_total{service=\"%s\"} %d\n", service, published)

		fmt.Fprintf(buf, "# HELP edamsop_outbox_publish_failures_total Publish attempts that failed.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_outbox_publish_failures_total counter\n")
		fmt.Fprintf(buf, "edamsop_outbox_publish_failures_total{service=\"%s\"} %d\n", service, failed)

		fmt.Fprintf(buf, "# HELP edamsop_outbox_parked_total Events parked after exhausting attempts.\n")
		fmt.Fprintf(buf, "# TYPE edamsop_outbox_parked_total counter\n")
		fmt.Fprintf(buf, "edamsop_outbox_parked_total{service=\"%s\"} %d\n", service, parkedTotal)
	}

	h.http.write(buf, service)
}

// httpDurationBuckets are the histogram boundaries for HTTP latency. They are
// exported as a real Prometheus histogram, so p95/p99 can be computed with
// histogram_quantile() in Prometheus.
var httpDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// httpMetrics aggregates request counters per method/route/status. The route is
// the matched mux pattern (for example "/v1/orders/{id}"), not the raw path, so
// the cardinality stays bounded.
type httpMetrics struct {
	mu       sync.Mutex
	requests map[httpKey]int64
	duration map[httpKey]float64
	buckets  map[httpKey][]int64
}

type httpKey struct {
	method string
	route  string
	status int
}

func newHTTPMetrics() *httpMetrics {
	return &httpMetrics{
		requests: make(map[httpKey]int64),
		duration: make(map[httpKey]float64),
		buckets:  make(map[httpKey][]int64),
	}
}

func (m *httpMetrics) observe(method, route string, status int, duration time.Duration) {
	key := httpKey{method: method, route: route, status: status}
	seconds := duration.Seconds()

	m.mu.Lock()
	m.requests[key]++
	m.duration[key] += seconds

	counts := m.buckets[key]
	if counts == nil {
		counts = make([]int64, len(httpDurationBuckets)+1)
	}
	for i, le := range httpDurationBuckets {
		if seconds <= le {
			counts[i]++
		}
	}
	counts[len(httpDurationBuckets)]++ // +Inf
	m.buckets[key] = counts
	m.mu.Unlock()
}

func (m *httpMetrics) write(buf *bufio.Writer, service string) {
	m.mu.Lock()
	keys := make([]httpKey, 0, len(m.requests))
	for key := range m.requests {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].route != keys[j].route {
			return keys[i].route < keys[j].route
		}
		if keys[i].method != keys[j].method {
			return keys[i].method < keys[j].method
		}
		return keys[i].status < keys[j].status
	})

	type snapshot struct {
		key      httpKey
		count    int64
		duration float64
		buckets  []int64
	}
	rows := make([]snapshot, 0, len(keys))
	for _, key := range keys {
		counts := make([]int64, len(m.buckets[key]))
		copy(counts, m.buckets[key])
		rows = append(rows, snapshot{
			key:      key,
			count:    m.requests[key],
			duration: m.duration[key],
			buckets:  counts,
		})
	}
	m.mu.Unlock()

	fmt.Fprintf(buf, "# HELP edamsop_http_requests_total Requests handled by the HTTP server.\n")
	fmt.Fprintf(buf, "# TYPE edamsop_http_requests_total counter\n")
	for _, row := range rows {
		fmt.Fprintf(buf, "edamsop_http_requests_total{service=\"%s\",method=\"%s\",route=\"%s\",status=\"%d\"} %d\n",
			service, labelValue(row.key.method), labelValue(row.key.route), row.key.status, row.count)
	}

	fmt.Fprintf(buf, "# HELP edamsop_http_request_duration_seconds HTTP request latency.\n")
	fmt.Fprintf(buf, "# TYPE edamsop_http_request_duration_seconds histogram\n")
	for _, row := range rows {
		labels := fmt.Sprintf("service=\"%s\",method=\"%s\",route=\"%s\",status=\"%d\"",
			service, labelValue(row.key.method), labelValue(row.key.route), row.key.status)

		for i, le := range httpDurationBuckets {
			fmt.Fprintf(buf, "edamsop_http_request_duration_seconds_bucket{%s,le=\"%s\"} %d\n",
				labels, formatFloat(le), row.buckets[i])
		}
		fmt.Fprintf(buf, "edamsop_http_request_duration_seconds_bucket{%s,le=\"+Inf\"} %d\n",
			labels, row.buckets[len(httpDurationBuckets)])
		fmt.Fprintf(buf, "edamsop_http_request_duration_seconds_sum{%s} %s\n", labels, formatFloat(row.duration))
		fmt.Fprintf(buf, "edamsop_http_request_duration_seconds_count{%s} %d\n", labels, row.count)
	}
}

// withMetrics feeds the HTTP counters. It runs inside the access-log
// middleware, so a panicking handler is still counted when recovery answers.
func withMetrics(metrics *httpMetrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			recorder := &statusRecorder{ResponseWriter: w}

			next.ServeHTTP(recorder, r)

			status := recorder.status
			if status == 0 {
				status = http.StatusOK
			}

			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}

			metrics.observe(r.Method, route, status, time.Since(start))
		})
	}
}

func boolToInt(value bool) int {
	if value {
		return 1
	}

	return 0
}

func formatFloat(value float64) string {
	return strconv.FormatFloat(value, 'f', -1, 64)
}

// labelValue escapes the characters that would otherwise break the exposition
// format.
func labelValue(value string) string {
	escaped := make([]rune, 0, len(value))
	for _, char := range value {
		switch char {
		case '\\':
			escaped = append(escaped, '\\', '\\')
		case '"':
			escaped = append(escaped, '\\', '"')
		case '\n':
			escaped = append(escaped, '\\', 'n')
		default:
			escaped = append(escaped, char)
		}
	}

	return string(escaped)
}
