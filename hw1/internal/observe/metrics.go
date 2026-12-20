package observe

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Config struct{ Deployment, DC, Pod string }

type Routes struct {
	Deployment string   `json:"deployment"`
	Handlers   []string `json:"handlers"`
}

type Metrics struct {
	mux      *http.ServeMux
	routes   Routes
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

func New(mux *http.ServeMux, cfg Config) *Metrics {
	registry := prometheus.NewRegistry()
	labels := prometheus.Labels{"deployment": cfg.Deployment, "dc": cfg.DC, "pod": cfg.Pod}
	m := &Metrics{
		mux: mux, routes: Routes{Deployment: cfg.Deployment},
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total", Help: "Completed HTTP requests.", ConstLabels: labels,
		}, []string{"handler", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "http_request_duration_seconds", Help: "HTTP handler latency.", ConstLabels: labels,
			Buckets: []float64{.01, .05, .1, .11, .2, .21, .3, .31, .4, .41, .5, .51, .75, 1, 3},
		}, []string{"handler"}),
	}
	registry.MustRegister(m.requests, m.duration)
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /routes", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(m.routes)
	})
	return m
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(code int) {
	if r.status != 0 {
		return
	}
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(b)
}

func (m *Metrics) Handle(pattern string, handler http.HandlerFunc) {
	m.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		rec := &recorder{ResponseWriter: w}
		start := time.Now()
		handler(rec, r)
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		m.duration.WithLabelValues(pattern).Observe(time.Since(start).Seconds())
		m.requests.WithLabelValues(pattern, strconv.Itoa(rec.status)).Inc()
	})
	m.routes.Handlers = append(m.routes.Handlers, pattern)
	sort.Strings(m.routes.Handlers)
}
