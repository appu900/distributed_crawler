package prospect

import (
	"crypto/sha256"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// maxRequestBody bounds a request body; an exclusion list of 10,000 entries
// fits.
const maxRequestBody = 1 << 20

// eventInterval is how often a live stream checks its job for changes.
var eventInterval = time.Second

//go:embed web/index.html
var indexHTML []byte

// Handler serves the prospecting API and its web page:
//
//	GET  /                                the web app
//	POST /v1/prospects                    start a job -> 202 job
//	GET  /v1/prospects/{id}               job with scored targets and their graph data
//	POST /v1/prospects/{id}/confirm       confirm (and edit) the plan -> 202 job
//	GET  /v1/prospects/{id}/events        server-sent events: the job each time it changes
//	GET  /v1/prospects/{id}/leads.xlsx    qualified leads as a spreadsheet (also leads.csv)
//	GET  /v1/prospects/{id}/operators.xlsx  qualified leads grouped by operator (also operators.csv)
//	GET  /v1/companies/{domain}           what the graph holds for a domain
//	GET  /healthz
//
// With an API key, every /v1 request needs it as a Bearer token or as the
// key query parameter (browsers cannot set headers on downloads and event
// streams).
func Handler(s *Service, apiKey string, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(indexHTML)
	})
	mux.HandleFunc("POST /v1/prospects", func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if !decode(w, r, &req) {
			return
		}
		job, err := s.Submit(r.Context(), req)
		if err != nil {
			fail(w, log, err)
			return
		}
		w.Header().Set("Location", "/v1/prospects/"+job.ID)
		writeJSON(w, http.StatusAccepted, job)
	})
	mux.HandleFunc("GET /v1/prospects/{id}", func(w http.ResponseWriter, r *http.Request) {
		job, err := s.Get(r.Context(), r.PathValue("id"))
		if err != nil {
			fail(w, log, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	})
	mux.HandleFunc("POST /v1/prospects/{id}/confirm", func(w http.ResponseWriter, r *http.Request) {
		var e Edits
		if r.ContentLength != 0 && !decode(w, r, &e) {
			return
		}
		job, err := s.Confirm(r.Context(), r.PathValue("id"), e)
		if err != nil {
			fail(w, log, err)
			return
		}
		writeJSON(w, http.StatusAccepted, job)
	})
	mux.HandleFunc("GET /v1/prospects/{id}/events", func(w http.ResponseWriter, r *http.Request) {
		events(w, r, s, log)
	})
	mux.HandleFunc("GET /v1/prospects/{id}/{file}", func(w http.ResponseWriter, r *http.Request) {
		format, export := "", s.Export
		switch r.PathValue("file") {
		case "leads.xlsx":
			format = FormatXLSX
		case "leads.csv":
			format = FormatCSV
		case "operators.xlsx":
			format, export = FormatXLSX, s.ExportOperators
		case "operators.csv":
			format, export = FormatCSV, s.ExportOperators
		default:
			writeError(w, http.StatusNotFound, "not found")
			return
		}
		data, name, err := export(r.Context(), r.PathValue("id"), format)
		if err != nil {
			fail(w, log, err)
			return
		}
		ct := "text/csv; charset=utf-8"
		if format == FormatXLSX {
			ct = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
		}
		w.Header().Set("Content-Type", ct)
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", name))
		_, _ = w.Write(data)
	})
	mux.HandleFunc("GET /v1/companies/{domain}", func(w http.ResponseWriter, r *http.Request) {
		c, fresh, err := s.Company(r.Context(), r.PathValue("domain"))
		if err != nil {
			fail(w, log, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"fresh": fresh, "company": c})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	if apiKey == "" {
		return mux
	}
	want := []byte(apiKey)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/") {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if got == "" {
				got = r.URL.Query().Get("key")
			}
			if subtle.ConstantTimeCompare([]byte(got), want) != 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeError(w, http.StatusUnauthorized, "missing or wrong API key")
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

// events streams the job as server-sent events: one "job" event each time
// it changes, until it finishes, waits for confirmation, or the client
// leaves.
func events(w http.ResponseWriter, r *http.Request, s *Service, log *slog.Logger) {
	id := r.PathValue("id")
	job, err := s.Get(r.Context(), id)
	if err != nil {
		fail(w, log, err)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	tick := time.NewTicker(eventInterval)
	defer tick.Stop()
	var last [32]byte
	quiet := time.Now()
	for {
		data, err := json.Marshal(job)
		if err != nil {
			return
		}
		if sum := sha256.Sum256(data); sum != last {
			last = sum
			fmt.Fprintf(w, "event: job\ndata: %s\n\n", data)
			flusher.Flush()
			quiet = time.Now()
		} else if time.Since(quiet) > 15*time.Second {
			fmt.Fprint(w, ": keep-alive\n\n")
			flusher.Flush()
			quiet = time.Now()
		}
		if job.Finished() || job.Status == JobAwaitingConfirm {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-tick.C:
		}
		if job, err = s.Get(r.Context(), id); err != nil {
			if r.Context().Err() == nil {
				fmt.Fprintf(w, "event: error\ndata: %q\n\n", err.Error())
				flusher.Flush()
			}
			return
		}
	}
}

func fail(w http.ResponseWriter, log *slog.Logger, err error) {
	trim := func(prefix error) string { return strings.TrimPrefix(err.Error(), prefix.Error()+": ") }
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, ErrBadRequest):
		writeError(w, http.StatusBadRequest, trim(ErrBadRequest))
	case errors.Is(err, ErrConflict):
		writeError(w, http.StatusConflict, trim(ErrConflict))
	default:
		log.Error("prospect API request failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
