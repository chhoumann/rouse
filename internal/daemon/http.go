package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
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
	apiMux.HandleFunc("PATCH /api/v1/watches/{id}", d.apiUpdateWatch)
	apiMux.HandleFunc("DELETE /api/v1/watches/{id}", d.apiDeleteWatch)
	apiMux.HandleFunc("GET /api/v1/events", d.apiEvents)
	apiMux.HandleFunc("GET /api/v1/routes", d.apiRoutes)
	apiMux.HandleFunc("GET /api/v1/outbox", d.apiOutbox)
	apiMux.HandleFunc("POST /api/v1/outbox/{id}/retry", d.apiRetry)
	apiMux.HandleFunc("GET /api/v1/status", d.apiStatus)

	apiHandler := pacedBody(apiMux)
	if tcp {
		apiHandler = d.requireToken(apiHandler)
	}
	mux.Handle("/api/", d.traced(apiHandler))
	return paced(mux)
}

const (
	// headerTimeout is how long a request's header may take to arrive, and a body
	// that nobody has vouched for yet. A connection may idle as long. No
	// credentials are needed to open one.
	headerTimeout = 10 * time.Second
	// stallTimeout is how long a client may take over the next piece of a body or
	// a response before it counts as gone. How long all of it takes, and the work
	// in between, is up to the request's context.
	stallTimeout = 30 * time.Second
	// stallPiece is how much of a response one stallTimeout is for.
	stallPiece = 32 << 10
)

// paced gives a client stallTimeout for each piece of the response, and
// headerTimeout for a body, until the handler sets a deadline that suits it.
func paced(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		rc.SetWriteDeadline(time.Time{}) // The last one was for the request before.
		if r.Body != http.NoBody {
			rc.SetReadDeadline(time.Now().Add(headerTimeout))
		}
		next.ServeHTTP(&pacedWriter{w, rc}, r)
	})
}

type pacedWriter struct {
	http.ResponseWriter
	rc *http.ResponseController
}

func (w *pacedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *pacedWriter) WriteHeader(code int) {
	w.rc.SetWriteDeadline(time.Now().Add(stallTimeout))
	w.ResponseWriter.WriteHeader(code)
}

func (w *pacedWriter) Write(p []byte) (n int, err error) {
	for piece := range slices.Chunk(p, stallPiece) {
		w.rc.SetWriteDeadline(time.Now().Add(stallTimeout))
		m, err := w.ResponseWriter.Write(piece)
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// pacedBody gives a client stallTimeout for each piece of the body.
func pacedBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != http.NoBody {
			r.Body = &pacedReader{r.Body, http.NewResponseController(w)}
		}
		next.ServeHTTP(w, r)
	})
}

type pacedReader struct {
	io.ReadCloser
	rc *http.ResponseController
}

func (r *pacedReader) Read(p []byte) (int, error) {
	r.rc.SetReadDeadline(time.Now().Add(stallTimeout))
	n, err := r.ReadCloser.Read(p)
	if err == io.EOF {
		// The server now reads on to learn whether the client leaves.
		r.rc.SetReadDeadline(time.Time{})
	}
	return n, err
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
		defer func() {
			d.log.Info("api request", "principal", res.principal, "method", r.Method, "path", r.URL.Path, "status", sw.status)
		}()
		next.ServeHTTP(sw, r)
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
		wrapped, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return w
		}
		w = wrapped.Unwrap()
	}
}

func (d *Daemon) hook(w http.ResponseWriter, r *http.Request) {
	rt := d.routes[r.PathValue("route")]
	if rt == nil {
		writeError(w, http.StatusNotFound, errors.New("no such route"))
		return
	}
	rc := http.NewResponseController(w)
	rc.SetReadDeadline(time.Now().Add(d.hookReadTimeout))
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
	rc.SetReadDeadline(time.Time{}) // It is for the body, not for the work below.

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

func (d *Daemon) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if limit := d.cfg.MaxBodyBytes; limit != nil {
		r.Body = http.MaxBytesReader(serverWriter(w), r.Body, *limit)
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(dst)
	if err == nil {
		// The limit is for all of the body, so read it to its end.
		if _, err = dec.Token(); err == nil {
			err = errors.New("the body holds more than one JSON value")
		} else if err == io.EOF {
			err = nil
		}
	}
	if err != nil {
		code := http.StatusBadRequest
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			code = http.StatusRequestEntityTooLarge
		}
		writeError(w, code, err)
		return false
	}
	return true
}

func (d *Daemon) apiAddWatch(w http.ResponseWriter, r *http.Request) {
	noVerify, err := boolParam(r, "no_verify")
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	var spec api.WatchSpec
	if !d.decodeJSON(w, r, &spec) {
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
	watch, err := d.addWatch(r.Context(), spec, prepared, noVerify)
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

func (d *Daemon) apiUpdateWatch(w http.ResponseWriter, r *http.Request) {
	var patch api.WatchPatch
	if !d.decodeJSON(w, r, &patch) {
		return
	}
	interval, err := parseInterval(patch.Interval)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	updated, err := d.store.UpdateWatchInterval(r.Context(), r.PathValue("id"), interval, func(raw json.RawMessage) (json.RawMessage, error) {
		var spec api.WatchSpec
		if err := json.Unmarshal(raw, &spec); err != nil {
			return nil, err
		}
		spec.Interval = patch.Interval
		return json.Marshal(spec)
	})
	if err != nil {
		writeStoreError(w, err)
		return
	}
	signal(d.pollWake)
	aw, err := d.toAPIWatch(updated)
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
	d.unwatched(id)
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
		d.unwatched(ids...)
	}
	writeJSON(w, http.StatusOK, api.CancelByRefResult{Ref: ref, Cancelled: len(ids), IDs: ids})
}

func (d *Daemon) apiEvents(w http.ResponseWriter, r *http.Request) {
	page, err := pageParam(r, defaultEvents)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	events, more, err := d.store.EventsPage(r.Context(), r.URL.Query().Get("subject"), page)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	out := []api.Event{}
	for _, e := range events {
		out = append(out, api.Event{ID: e.ID, Subject: e.Subject, WatchID: e.WatchID, Ref: e.WatchRef, Route: e.Route, Kind: e.Kind,
			Summary: e.Summary, Transition: e.Transition, CreatedAt: e.CreatedAt})
	}
	if more {
		setNext(w, page, out[len(out)-1].ID)
	}
	writeRows(w, out)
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
	page, err := pageParam(r, defaultOutbox)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	status := r.URL.Query().Get("status")
	switch status {
	case "", store.Pending, store.Delivering, store.Delivered, store.Dead, store.Dropped:
	default:
		writeError(w, http.StatusBadRequest, fmt.Errorf("unknown status %q (want %s, %s, %s, %s, %s)",
			status, store.Pending, store.Delivering, store.Delivered, store.Dead, store.Dropped))
		return
	}
	rows, more, err := d.store.OutboxPage(r.Context(), status, page)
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
	if more {
		setNext(w, page, out[len(out)-1].ID)
	}
	writeRows(w, out)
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
		Delivery: api.DeliveryHealth(counts.Delivery), RateLimit: d.rateLimitHealth(),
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

// Rows in a page whose request names no limit. The response says when there are
// more.
const (
	defaultEvents = 20
	defaultOutbox = 50
)

// pageParam reads limit, before_id and after_id. A limit of 0 asks for every row.
func pageParam(r *http.Request, limit int) (store.Page, error) {
	q := r.URL.Query()
	page := store.Page{Limit: limit}
	if q.Has("limit") && q.Get("limit") != "" {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 0 {
			return page, errors.New("limit must be a positive integer, or 0 for no limit")
		}
		page.Limit = n
	}
	if q.Has("before_id") {
		id, err := strconv.ParseInt(q.Get("before_id"), 10, 64)
		if err != nil || id < 1 {
			return page, errors.New("before_id must be a positive integer")
		}
		page.Before = id
	}
	if q.Has("after_id") {
		id, err := strconv.ParseInt(q.Get("after_id"), 10, 64)
		if err != nil || id < 0 {
			return page, errors.New("after_id must be a non-negative integer")
		}
		page.After = &id
	}
	return page, nil
}

// setNext says that page left rows out after the one with the ID last. It goes in
// headers, since the body is an array that clients already read.
func setNext(w http.ResponseWriter, page store.Page, last int64) {
	name := api.HeaderNextBeforeID
	if page.After != nil {
		name = api.HeaderNextAfterID
	}
	w.Header().Set(api.HeaderHasMore, "true")
	w.Header().Set(name, strconv.FormatInt(last, 10))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

// writeRows is writeJSON for a page of rows, which may be the whole history. An
// Encoder holds each value in memory until all of it is encoded, so it gets one
// row at a time.
func writeRows[T any](w http.ResponseWriter, rows []T) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	io.WriteString(w, "[")
	for i, row := range rows {
		if i > 0 {
			io.WriteString(w, ",")
		}
		if err := enc.Encode(row); err != nil {
			return
		}
	}
	io.WriteString(w, "]\n")
}

func writeError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, api.Error{Error: err.Error()})
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, store.ErrConfigWatch), errors.Is(err, store.ErrNotActive):
		writeError(w, http.StatusConflict, err)
	default:
		writeError(w, http.StatusInternalServerError, err)
	}
}
