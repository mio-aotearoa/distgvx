package coord

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gfire-sigs/distgvx/internal/api"
)

// maxBodyBytes caps every inbound JSON body.
const maxBodyBytes = 4 << 20

// Handler returns the coordinator HTTP API.
func Handler(st *Store, coordinator string) http.Handler {
	h := &handler{st: st, coordinator: coordinator}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.health)
	mux.HandleFunc("POST /v1/nodes", h.register)
	// Node IDs contain a slash (name/container), so the heartbeat names its
	// node in the query string instead of the path.
	mux.HandleFunc("POST /v1/nodes/heartbeat", h.heartbeat)
	mux.HandleFunc("GET /v1/jobs", h.jobs)
	mux.HandleFunc("POST /v1/processes", h.start)
	mux.HandleFunc("GET /v1/processes", h.list)
	mux.HandleFunc("GET /v1/processes/{pid}", h.get)
	mux.HandleFunc("POST /v1/processes/{pid}/started", h.started)
	mux.HandleFunc("POST /v1/processes/{pid}/exit", h.exit)
	mux.HandleFunc("POST /v1/processes/{pid}/logs", h.postLogs)
	mux.HandleFunc("GET /v1/processes/{pid}/logs", h.getLogs)
	mux.HandleFunc("POST /v1/processes/{pid}/signal", h.signal)
	mux.HandleFunc("GET /v1/cluster", h.cluster)
	return h.auth(mux)
}

type handler struct {
	st          *Store
	coordinator string
}

func (h *handler) auth(next http.Handler) http.Handler {
	token := h.st.Token()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || token == "" {
			next.ServeHTTP(w, r)
			return
		}
		got := r.Header.Get(api.TokenHeader)
		if subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
			writeJSON(w, http.StatusUnauthorized, api.Error{Error: "bad or missing cluster token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *handler) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, api.Health{OK: true, APIVersion: api.APIVersion, Role: "coordinator"})
}

func (h *handler) register(w http.ResponseWriter, r *http.Request) {
	var n api.Node
	if !decode(w, r, &n) {
		return
	}
	if strings.TrimSpace(n.Name) == "" {
		writeJSON(w, http.StatusBadRequest, api.Error{Error: "node name is required"})
		return
	}
	writeJSON(w, http.StatusOK, h.st.Register(n))
}

func (h *handler) heartbeat(w http.ResponseWriter, r *http.Request) {
	var hb api.Heartbeat
	if !decode(w, r, &hb) {
		return
	}
	id := r.URL.Query().Get("node")
	if id == "" {
		writeJSON(w, http.StatusBadRequest, api.Error{Error: "node is required"})
		return
	}
	if !h.st.Heartbeat(id, hb) {
		writeJSON(w, http.StatusNotFound, api.Error{Error: "unknown node"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) jobs(w http.ResponseWriter, r *http.Request) {
	nodeID := r.URL.Query().Get("node")
	if nodeID == "" {
		writeJSON(w, http.StatusBadRequest, api.Error{Error: "node is required"})
		return
	}
	wait := 25 * time.Second
	if raw := r.URL.Query().Get("wait"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 && d <= time.Minute {
			wait = d
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), wait)
	defer cancel()
	job, err := h.st.WaitJob(ctx, nodeID)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeJSON(w, http.StatusNotFound, api.Error{Error: err.Error()})
		return
	}
	// The node may have gone away while the job was taken from the queue. Put
	// the job back then, or its process stays pending for ever.
	if r.Context().Err() != nil {
		h.st.Requeue(nodeID, job)
		return
	}
	writeJSON(w, http.StatusOK, job)
	if err := http.NewResponseController(w).Flush(); err != nil {
		h.st.Requeue(nodeID, job)
	}
}

func (h *handler) start(w http.ResponseWriter, r *http.Request) {
	var req api.StartRequest
	if !decode(w, r, &req) {
		return
	}
	p, err := h.st.Start(req)
	if err != nil {
		writeJSON(w, http.StatusConflict, api.Error{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, p)
}

func (h *handler) list(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.st.Processes())
}

func (h *handler) get(w http.ResponseWriter, r *http.Request) {
	pid, ok := pidOf(w, r)
	if !ok {
		return
	}
	p, found := h.st.Process(pid)
	if !found {
		writeJSON(w, http.StatusNotFound, api.Error{Error: "unknown pid"})
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (h *handler) started(w http.ResponseWriter, r *http.Request) {
	pid, ok := pidOf(w, r)
	if !ok {
		return
	}
	var rep api.StartedReport
	if !decode(w, r, &rep) {
		return
	}
	if !h.st.Started(pid, rep.GuestPID) {
		writeJSON(w, http.StatusNotFound, api.Error{Error: "unknown pid"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) exit(w http.ResponseWriter, r *http.Request) {
	pid, ok := pidOf(w, r)
	if !ok {
		return
	}
	var rep api.ExitReport
	if !decode(w, r, &rep) {
		return
	}
	if !h.st.Exit(pid, rep) {
		writeJSON(w, http.StatusNotFound, api.Error{Error: "unknown pid"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) postLogs(w http.ResponseWriter, r *http.Request) {
	pid, ok := pidOf(w, r)
	if !ok {
		return
	}
	var recs []api.LogRecord
	if !decode(w, r, &recs) {
		return
	}
	h.st.AppendLog(pid, recs)
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) getLogs(w http.ResponseWriter, r *http.Request) {
	pid, ok := pidOf(w, r)
	if !ok {
		return
	}
	from := 0
	if raw := r.URL.Query().Get("from"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeJSON(w, http.StatusBadRequest, api.Error{Error: "bad from index"})
			return
		}
		from = n
	}
	if r.URL.Query().Get("wait") != "1" {
		page, err := h.st.Logs(r.Context(), pid, from, false)
		if err != nil {
			writeJSON(w, http.StatusNotFound, api.Error{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, page)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	page, err := h.st.Logs(ctx, pid, from, true)
	if err != nil {
		writeJSON(w, http.StatusNotFound, api.Error{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (h *handler) signal(w http.ResponseWriter, r *http.Request) {
	pid, ok := pidOf(w, r)
	if !ok {
		return
	}
	var req api.SignalRequest
	if !decode(w, r, &req) {
		return
	}
	if err := h.st.Signal(pid, req.Signal); err != nil {
		writeJSON(w, http.StatusConflict, api.Error{Error: err.Error()})
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (h *handler) cluster(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.st.Cluster(h.coordinator))
}

func pidOf(w http.ResponseWriter, r *http.Request) (int32, bool) {
	n, err := strconv.ParseInt(r.PathValue("pid"), 10, 32)
	if err != nil || n <= 0 {
		writeJSON(w, http.StatusBadRequest, api.Error{Error: "bad pid"})
		return 0, false
	}
	return int32(n), true
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	body := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(body)
	if err := dec.Decode(v); err != nil {
		if errors.Is(err, io.EOF) {
			writeJSON(w, http.StatusBadRequest, api.Error{Error: "empty body"})
			return false
		}
		writeJSON(w, http.StatusBadRequest, api.Error{Error: "bad json: " + err.Error()})
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
