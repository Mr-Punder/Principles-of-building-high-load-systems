package observe

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestInstrumentedRoutes(t *testing.T) {
	mux := http.NewServeMux()
	m := New(mux, Config{Deployment: "notes", DC: "east", Pod: "1"})
	m.Handle("GET /notes/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "0" {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte("ok"))
	})
	call := func(path string) string {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		return rec.Body.String()
	}
	call("/notes/42")
	call("/notes/0")
	var routes Routes
	if err := json.Unmarshal([]byte(call("/routes")), &routes); err != nil || len(routes.Handlers) != 1 || routes.Handlers[0] != "GET /notes/{id}" {
		t.Fatalf("unexpected catalog: %+v (%v)", routes, err)
	}
	output := call("/metrics")
	for _, line := range []string{
		`http_requests_total{dc="east",deployment="notes",handler="GET /notes/{id}",pod="1",status="200"} 1`,
		`http_requests_total{dc="east",deployment="notes",handler="GET /notes/{id}",pod="1",status="404"} 1`,
		`http_request_duration_seconds_count{dc="east",deployment="notes",handler="GET /notes/{id}",pod="1"} 2`,
	} {
		if !strings.Contains(output, line) {
			t.Errorf("missing metric %s", line)
		}
	}
}
