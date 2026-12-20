package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"ddia/hw1/internal/observe"
)

type service struct {
	active atomic.Int64
	latest atomic.Pointer[string]
}

func (s *service) handle(w http.ResponseWriter, r *http.Request) {
	n := s.active.Add(1)
	defer s.active.Add(-1)
	select {
	case <-time.After(time.Duration(min(n, 5)) * 100 * time.Millisecond):
	case <-r.Context().Done():
		return
	}

	if r.Method == http.MethodGet {
		text := s.latest.Load()
		if r.PathValue("name") != "latest" || text == nil {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, *text)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256))
	text := strings.TrimSpace(string(body))
	if err != nil || text == "" {
		http.Error(w, "invalid text", http.StatusBadRequest)
		return
	}
	if r.Method == http.MethodPut && s.latest.Load() == nil {
		http.NotFound(w, r)
		return
	}
	s.latest.Store(&text)
	if r.Method == http.MethodPost {
		w.WriteHeader(http.StatusCreated)
	} else {
		w.WriteHeader(http.StatusNoContent)
	}
}

func main() {
	mux := http.NewServeMux()
	metrics := observe.New(mux, observe.Config{Deployment: os.Getenv("DEPLOYMENT"), DC: os.Getenv("DC"), Pod: os.Getenv("POD")})
	s := new(service)
	for _, route := range []string{"POST /notes", "GET /notes/{name}", "PUT /notes/latest"} {
		metrics.Handle(route, s.handle)
	}
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") })
	server := http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}
