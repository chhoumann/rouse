package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/source"
	"github.com/chhoumann/rouse/internal/store"
	"github.com/chhoumann/rouse/internal/trace"
	"github.com/chhoumann/rouse/internal/transition"
)

// Over TCP the API needs the bearer token and is off without one. Over the
// Unix socket, file permissions are the access control.
func (d *Daemon) handler(tcp bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, api.HealthStatus{OK: true})
	})
	mux.Handle("POST /hooks/{route}", d.traced(http.HandlerFunc(d.hook)))

	apiMux := http.NewServeMux()
	apiMux.HandleFunc("POST /api/v1/watches", d.apiAddWatch)
	apiMux.HandleFunc("GET /api/v1/watches", d.apiWatches)
	apiMux.HandleFunc("DELETE /api/v1/watches", d.apiDeleteWatchesByRef)
	apiMux.HandleFunc("GET /api/v1/watches/{id}", d.apiWatch)
	apiMux.HandleFunc("DELETE /api/v1/watches/{id}", d.apiDeleteWatch)
	apiMux.HandleFunc("GET /api/v1/events", d.apiEvents)
	apiMux.HandleFunc("GET /api/v1/routes", d.apiRoutes)
	apiMux.HandleFunc("GET /api/v1/outbox", d.apiOutbox)
	apiMux.HandleFunc("POST /api/v1/outbox/{id}/retry", d.apiRetry)
	apiMux.HandleFunc("GET /api/v1/status", d.apiStatus)

	var apiHandler http.Handler = apiMux
	if tcp {
		apiHandler = d.requireToken(apiMux)
	}
	mux.Handle("/api/", d.traced(apiHandler))
	return mux
}

// ingress is the span of a request that may queue wakes.
type ingress struct {
	trace.Context
	// outcome is set when the request succeeds: what became of the change it
	// carried, or "" when it carried none.
	outcome string
}

const (
	outcomeEnqueued   = "enqueued"
	outcomeFolded     = "folded"     // left for a watch to report
	outcomeDuplicate  = "duplicate"  // a delivery ID seen before
	outcomeSuppressed = "suppressed" // no change, or one the policy keeps silent
)

type ingressKey struct{}

// ingressOf is the span of the request with this context. Outside one, it is
// no trace.
func ingressOf(ctx context.Context) *ingress {
	if in, ok := ctx.Value(ingressKey{}).(*ingress); ok {
		return in
	}
	return &ingress{}
}

// traced logs a span for every request but reads, whether or not next accepts
// it, continuing the trace the request came with.
func (d *Daemon) traced(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			next.ServeHTTP(w, r)
			return
		}
		started := time.Now()
		parent := trace.FromHeader(r.Header)
		in := &ingress{Context: parent.Child()}
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r.WithContext(context.WithValue(r.Context(), ingressKey{}, in)))
		d.spans.Log(trace.Span{
			Context: in.Context, Parent: parent.SpanID, Op: trace.OpIngress, Failed: sw.status >= 400,
			Duration: time.Since(started), HTTPStatus: sw.status, Outcome: in.outcome,
		})
	})
}

func (d *Daemon) requireToken(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !d.tokens.configured() {
			d.log.Warn("api auth rejected", "reason", authReasonAPIDisabled, "method", r.Method, "path", r.URL.Path)
			writeError(w, http.StatusForbidden, fmt.Errorf("the API over HTTP is off: configure api_tokens or set $%s on the daemon", d.cfg.APITokenEnv))
			return
		}
		res := d.tokens.authenticate(r.Header.Values("Authorization"))
		if !res.ok {
			if res.principal != "" {
				d.log.Warn("api auth rejected", "reason", res.reason, "principal", res.principal, "method", r.Method, "path", r.URL.Path)
			} else {
				d.log.Warn("api auth rejected", "reason", res.reason, "method", r.Method, "path", r.URL.Path)
			}
			writeError(w, http.StatusUnauthorized, errors.New("bad or missing bearer token"))
			return
		}
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		req := r.WithContext(withPrincipal(r.Context(), res.principal))
		defer func() {
			d.log.Info("api request", "principal", res.principal, "method", r.Method, "path", r.URL.Path, "status", sw.status)
		}()
		next.ServeHTTP(sw, req)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// serverWriter is the writer the server made. http.MaxBytesReader needs it to
// have the server close the connection of a body over the limit, and unlike
// http.ResponseController it does not look for it through Unwrap.
func serverWriter(w http.ResponseWriter) http.ResponseWriter {
	for {
		sw, ok := w.(*statusWriter)
		if !ok {
			return w
		}
		w = sw.ResponseWriter
	}
}

func (d *Daemon) hook(w http.ResponseWriter, r *http.Request) {
	rt := d.routes[r.PathValue("route")]
	if rt == nil {
		writeError(w, http.StatusNotFound, errors.New("no such route"))
		return
	}
	del, err := rt.route.ParseRequest(serverWriter(w), r)
	if err != nil {
		code := http.StatusBadRequest
		switch {
		case errors.Is(err, source.ErrUnauthorized):
			code = http.StatusUnauthorized
		case errors.Is(err, source.ErrPayloadTooLarge):
			code = http.StatusRequestEntityTooLarge
		case errors.Is(err, source.ErrInvalidItems):
			code = http.StatusUnprocessableEntity
		}
		writeError(w, code, err)
		return
	}

	in := ingressOf(r.Context())
	now := d.now()
	batch := store.Batch{Route: rt.cfg.Name, DeliveryID: del.ID}
	for _, item := range del.Items {
		u := d.routeUpdate(rt.cfg.Name, item.Subject, item.Observation, now)
		u.Fold, u.Trace = rt.cfg.Fold, in.Context
		batch.Updates = append(batch.Updates, u)
	}
	res, err := d.store.Apply(r.Context(), now, batch)
	if errors.Is(err, store.ErrDuplicate) {
		in.outcome = outcomeDuplicate
		writeJSON(w, http.StatusOK, api.HookDuplicate{Duplicate: true})
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	switch {
	case res.Transitions > 0:
		in.outcome = outcomeEnqueued
	case res.Nudged > 0:
		in.outcome = outcomeFolded
	default:
		in.outcome = outcomeSuppressed
	}
	if res.Transitions > 0 || rt.cfg.Fold { // A delivery that falls back also releases those folded before it.
		d.outbox.Notify()
	}
	if res.Nudged > 0 {
		signal(d.pollWake)
	}
	writeJSON(w, http.StatusAccepted, api.HookResult{Items: len(del.Items), Transitions: res.Transitions, Nudged: res.Nudged})
}

// routeUpdate is the update a delivery on route makes at the given time.
func (d *Daemon) routeUpdate(name, subject string, obs transition.Observation, at time.Time) store.Update {
	rt := d.routes[name]
	return store.Update{
		Stream: store.RouteStream(name, subject), Subject: subject, Route: name,
		Observation: obs, Targets: rt.cfg.Targets, Args: rt.cfg.Args,
		Eval: func(prev transition.Snapshot) (transition.Snapshot, *transition.Transition, error) {
			return transition.Evaluate(prev, obs, rt.policy, at)
		},
	}
}

const (
	maxAPIBody = 1 << 20
	maxLimit   = 1000
)

// writeTimeout bounds how long a response may take to write. The rouse client
// gives up on a request after 30 seconds, so a response still being written
// after that has no reader.
const writeTimeout = 30 * time.Second

func (d *Daemon) apiAddWatch(w http.ResponseWriter, r *http.Request) {
	noVerify, err := boolParam(r, "no_verify")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	var spec api.WatchSpec
	r.Body = http.MaxBytesReader(serverWriter(w), r.Body, maxAPIBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		code := http.StatusBadRequest
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			code = http.StatusRequestEntityTooLarge
		}
		writeError(w, code, err)
		return
	}
	if spec.ID != "" {
		writeError(w, http.StatusBadRequest, errors.New("id is assigned by the daemon"))
		return
	}
	prepared, err := d.prepareWatch(&spec, d.now(), true)
	if err != nil {
		var pe *policyError
		if errors.As(err, &pe) {
			writeError(w, pe.code, pe)
			return
		}
		writeError(w, http.StatusBadRequest, err)
		return
	}
	// The server's write deadline runs from the request, and once past it cannot
	// be extended. Verifying polls the source, which may take longer, so the
	// deadline waits until there is a response to write.
	rc := http.NewResponseController(w)
	rc.SetWriteDeadline(time.Time{})
	watch, err := d.addWatch(r.Context(), spec, prepared, noVerify)
	rc.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err != nil {
		var ve *verifyError
		if errors.As(err, &ve) {
			writeError(w, ve.code, ve)
			return
		}
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusCreated, watch)
}

func (d *Daemon) apiWatches(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	switch status {
	case "", store.Active, store.Completed, store.Expired:
	default:
		writeError(w, http.StatusBadRequest, fmt.Errorf("unknown status %q (want %s, %s, %s)",
			status, store.Active, store.Completed, store.Expired))
		return
	}
	watches, err := d.store.WatchesFiltered(r.Context(), r.URL.Query().Get("ref"), status)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	out := []api.Watch{}
	for _, wt := range watches {
		aw, err := d.toAPIWatch(wt)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		out = append(out, aw)
	}
	writeJSON(w, http.StatusOK, out)
}

func (d *Daemon) apiWatch(w http.ResponseWriter, r *http.Request) {
	wt, err := d.store.Watch(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	aw, err := d.toAPIWatch(wt)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, aw)
}

func (d *Daemon) apiDeleteWatch(w http.ResponseWriter, r *http.Request) {
	ifExists, err := boolParam(r, "if_exists")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	id := r.PathValue("id")
	if err := d.store.DeleteWatch(r.Context(), id); err != nil {
		if ifExists && errors.Is(err, store.ErrNotFound) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeStoreError(w, err)
		return
	}
	d.mu.Lock()
	d.dropPollerLocked(id)
	d.mu.Unlock()
	d.outbox.Notify()
	w.WriteHeader(http.StatusNoContent)
}

func (d *Daemon) apiDeleteWatchesByRef(w http.ResponseWriter, r *http.Request) {
	ref := r.URL.Query().Get("ref")
	if ref == "" {
		writeError(w, http.StatusBadRequest, errors.New("ref query parameter is required"))
		return
	}
	ids, err := d.store.DeleteWatchesByRef(r.Context(), ref)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if len(ids) > 0 {
		d.mu.Lock()
		for _, id := range ids {
			d.dropPollerLocked(id)
		}
		d.mu.Unlock()
		d.outbox.Notify()
	}
	writeJSON(w, http.StatusOK, api.CancelByRefResult{Ref: ref, Cancelled: len(ids), IDs: ids})
}

func (d *Daemon) apiEvents(w http.ResponseWriter, r *http.Request) {
	limit, err := limitParam(r, 20)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	events, err := d.store.Events(r.Context(), r.URL.Query().Get("subject"), limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	out := []api.Event{}
	for _, e := range events {
		out = append(out, api.Event{ID: e.ID, Subject: e.Subject, WatchID: e.WatchID, Ref: e.WatchRef, Route: e.Route, Kind: e.Kind,
			Summary: e.Summary, Transition: e.Transition, CreatedAt: e.CreatedAt})
	}
	writeJSON(w, http.StatusOK, out)
}

func (d *Daemon) apiRoutes(w http.ResponseWriter, r *http.Request) {
	stats, err := d.store.Routes(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	out := []api.Route{}
	for _, s := range stats {
		rt := d.routes[s.Name]
		if rt == nil {
			continue
		}
		out = append(out, api.Route{Name: s.Name, Path: "/hooks/" + s.Name, Targets: rt.cfg.Targets, Fold: rt.cfg.Fold,
			Deliveries: s.Deliveries, Duplicates: s.Duplicates, LastDeliveryAt: s.LastDeliveryAt})
	}
	writeJSON(w, http.StatusOK, out)
}

func (d *Daemon) apiOutbox(w http.ResponseWriter, r *http.Request) {
	limit, err := limitParam(r, 50)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	status := r.URL.Query().Get("status")
	switch status {
	case "", store.Pending, store.Delivering, store.Delivered, store.Dead:
	default:
		writeError(w, http.StatusBadRequest, fmt.Errorf("unknown status %q (want %s, %s, %s, %s)",
			status, store.Pending, store.Delivering, store.Delivered, store.Dead))
		return
	}
	rows, err := d.store.Outbox(r.Context(), status, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	out := []api.OutboxRow{}
	for _, o := range rows {
		out = append(out, api.OutboxRow{ID: o.ID, EventID: o.EventID, Subject: o.Subject, Target: o.Target, Status: o.Status,
			Attempts: o.Attempts, NextAttemptAt: o.NextAttemptAt, LastError: o.LastError, Summary: o.Summary,
			CreatedAt: o.CreatedAt, DeliveredAt: o.DeliveredAt})
	}
	writeJSON(w, http.StatusOK, out)
}

func (d *Daemon) apiRetry(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, errors.New("id must be a number"))
		return
	}
	if err := d.store.Retry(r.Context(), id, d.now()); err != nil {
		writeStoreError(w, err)
		return
	}
	d.outbox.Notify()
	w.WriteHeader(http.StatusNoContent)
}

func (d *Daemon) apiStatus(w http.ResponseWriter, r *http.Request) {
	counts, err := d.store.Counts(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, api.Status{
		Version: d.opts.Version, StartedAt: d.started, DB: d.cfg.DB, Listen: d.HTTPAddr(), Socket: d.cfg.UnixSocket,
		Targets: d.targetNames(), Routes: len(d.routes), Watches: counts.Watches, Outbox: counts.Outbox, Events: counts.Events, Folded: counts.Folds,
	})
}

// toAPIWatch decodes a stored watch for API responses, masking http.json URL
// credentials and header values and redacting inline webhook URLs while leaving
// the stored SQLite spec untouched.
func (d *Daemon) toAPIWatch(w store.Watch) (api.Watch, error) {
	var spec api.WatchSpec
	if err := json.Unmarshal(w.Spec, &spec); err != nil {
		d.log.Error("corrupt watch spec", "watch", w.ID, "err", err)
		return api.Watch{}, fmt.Errorf("watch %s: corrupt spec: %w", w.ID, err)
	}
	if spec.Kind == "http.json" {
		spec.Ref = redact.URL(spec.Ref)
		if len(spec.Headers) > 0 {
			masked := make(map[string]string, len(spec.Headers))
			for k := range spec.Headers {
				masked[k] = "[redacted]"
			}
			spec.Headers = masked
		}
	}
	if spec.Webhook != nil {
		wb := *spec.Webhook
		if wb.URL != "" {
			wb.URL = redact.URL(wb.URL)
		}
		spec.Webhook = &wb
	}
	return api.Watch{ID: w.ID, Subject: w.Subject, Ref: w.Ref, Status: w.Status, Origin: w.Origin, Spec: spec,
		ExpiresAt: w.ExpiresAt, NextPollAt: w.NextPollAt, LastPollAt: w.LastPollAt, LastError: w.LastError, CreatedAt: w.CreatedAt}, nil
}

func boolParam(r *http.Request, name string) (bool, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(s)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean", name)
	}
	return v, nil
}

func limitParam(r *http.Request, fallback int) (int, error) {
	s := r.URL.Query().Get("limit")
	if s == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return 0, errors.New("limit must be a positive integer")
	}
	return min(n, maxLimit), nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, api.Error{Error: err.Error()})
}

func writeStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, err)
		return
	}
	writeError(w, http.StatusInternalServerError, err)
}
