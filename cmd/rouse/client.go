package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/chhoumann/rouse/internal/api"
	"github.com/chhoumann/rouse/internal/daemon"
	"github.com/chhoumann/rouse/internal/target"
	"github.com/chhoumann/rouse/internal/transition"
)

type clientCommand func(ctx context.Context, c *api.Client, args []string, out io.Writer) error

var clientCommands = map[string]clientCommand{
	"watch":   watch,
	"list":    list,
	"show":    show,
	"update":  update,
	"unwatch": unwatch,
	"status":  status,
	"events":  events,
	"routes":  routes,
	"outbox":  outbox,
}

func newClient() *api.Client {
	return api.NewClient(os.Getenv("ROUSE_URL"), os.Getenv("ROUSE_TOKEN"), daemon.DefaultSocket())
}

var kindAliases = map[string]string{"pr": "github.pr", "issue": "github.issue", "run": "github.run", "repo": "github.repo", "http": "http.json"}

type stringSliceFlag []string

func (m *stringSliceFlag) String() string     { return strings.Join(*m, ",") }
func (m *stringSliceFlag) Set(v string) error { *m = append(*m, v); return nil }

// commaList splits comma-separated flag values, trimming spaces and dropping
// empty items. It never returns nil, so a given "" means "none".
func commaList(values []string) []string {
	out := []string{}
	for _, v := range values {
		for item := range strings.SplitSeq(v, ",") {
			if item = strings.TrimSpace(item); item != "" {
				out = append(out, item)
			}
		}
	}
	return out
}

func watch(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	if len(args) == 0 {
		return usagef("watch: want a kind: pr, issue, run, repo or http")
	}
	switch args[0] {
	case "-h", "-help", "--help":
		return errHelp
	}
	kind, ok := kindAliases[args[0]]
	if !ok {
		return usagef("watch: unknown kind %q (want pr, issue, run, repo or http)", args[0])
	}
	fs := flag.NewFlagSet("watch "+args[0], flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var argFlags, noisy, quiet, ignore, completeWhen, fields, headers, webhookHeaders stringSliceFlag
	targetName := fs.String("target", "", "")
	extRef := fs.String("ref", "", "")
	ttl := fs.String("ttl", "", "")
	expiresAt := fs.String("expires-at", "", "")
	interval := fs.String("interval", "", "")
	maxNoisy := fs.Int("max-noisy-wakes", 0, "")
	cooldown := fs.String("cooldown", "", "")
	emitInitial := fs.Bool("emit-initial", false, "")
	onceDone := fs.Bool("once-done", false, "")
	outageAfter := fs.String("outage-after", "", "")
	pollBackoffMax := fs.String("poll-backoff-max", "", "")
	noVerify := fs.Bool("no-verify", false, "")
	webhookTarget := fs.String("webhook-target", "", "")
	webhookURL := fs.String("webhook-url", "", "")
	webhookMethod := fs.String("webhook-method", "", "")
	webhookBody := fs.String("webhook-body", "", "")
	webhookExpireBody := fs.String("webhook-expire-body", "", "")
	asJSON := fs.Bool("json", false, "")
	fs.Var(&argFlags, "arg", "")
	fs.Var(&noisy, "noisy", "")
	fs.Var(&quiet, "quiet", "")
	fs.Var(&ignore, "ignore", "")
	fs.Var(&completeWhen, "complete-when", "")
	fs.Var(&fields, "field", "")
	fs.Var(&headers, "header", "")
	fs.Var(&webhookHeaders, "webhook-header", "")
	pos, err := parseFlags(fs, args[1:], 1)
	if err != nil {
		return err
	}
	hasWebhookSink := *webhookTarget != "" || *webhookURL != ""
	if *targetName == "" && !hasWebhookSink {
		return usagef("watch: --target, --webhook-target, or --webhook-url is required")
	}
	hasWebhookOpt := *webhookMethod != "" || len(webhookHeaders) > 0 || *webhookBody != "" || *webhookExpireBody != ""
	if !hasWebhookSink && hasWebhookOpt {
		return usagef("watch: --webhook-* options require --webhook-target or --webhook-url")
	}
	if *targetName != "" && *targetName == *webhookTarget {
		return usagef("watch: --target and --webhook-target cannot both be %q", *targetName)
	}
	if *ttl != "" && *expiresAt != "" {
		return usagef("watch: set --ttl or --expires-at, not both")
	}
	if *ttl != "" {
		if d, err := time.ParseDuration(*ttl); err != nil || d <= 0 {
			return usagef("--ttl: want a positive duration, got %q", *ttl)
		}
	}
	if *expiresAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, *expiresAt); err != nil {
			return usagef("--expires-at: want an RFC3339 timestamp, got %q", *expiresAt)
		}
	}
	if kind != "http.json" && (len(fields) > 0 || len(headers) > 0) {
		return usagef("watch %s: --field and --header apply only to watch http", args[0])
	}

	spec := api.WatchSpec{
		Kind:        kind,
		Ref:         pos[0],
		ExternalRef: *extRef,
		Target:      *targetName,
		Interval:    *interval,
		TTL:         *ttl,
		ExpiresAt:   *expiresAt,
		OnceDone:    *onceDone,

		PollBackoffMax: *pollBackoffMax,
	}
	if *outageAfter != "" {
		after, err := api.ParseOutageAfter(*outageAfter)
		if err != nil {
			return usagef("--outage-after: want a number of failures or a duration, got %q", *outageAfter)
		}
		spec.OutageAfter = &after
	}
	if hasWebhookSink {
		wb := &target.WebhookSpec{
			Target: *webhookTarget,
			URL:    *webhookURL,
			Method: *webhookMethod,
		}
		if wb.Headers, err = pairs(webhookHeaders, ":"); err != nil {
			return usagef("--webhook-header: %v", err)
		}
		if *webhookBody != "" {
			if !json.Valid([]byte(*webhookBody)) {
				return usagef("--webhook-body: must be valid JSON")
			}
			wb.Body = json.RawMessage(*webhookBody)
		}
		if *webhookExpireBody != "" {
			if !json.Valid([]byte(*webhookExpireBody)) {
				return usagef("--webhook-expire-body: must be valid JSON")
			}
			wb.ExpireBody = json.RawMessage(*webhookExpireBody)
		}
		spec.Webhook = wb
	}
	if spec.Args, err = pairs(argFlags, "="); err != nil {
		return usagef("--arg: %v", err)
	}
	if spec.Headers, err = pairs(headers, ":"); err != nil {
		return usagef("--header: %v", err)
	}
	for _, f := range fields {
		name, path, found := strings.Cut(f, "=")
		if !found {
			path = name
		}
		name, path = strings.TrimSpace(name), strings.TrimSpace(path)
		if name == "" || path == "" {
			return usagef("--field: want name=path, got %q", f)
		}
		if spec.Fields == nil {
			spec.Fields = map[string]string{}
		}
		spec.Fields[name] = path
	}
	if len(noisy) > 0 {
		spec.Policy.Noisy = commaList(noisy)
	}
	if len(quiet) > 0 {
		spec.Policy.Quiet = commaList(quiet)
	}
	for _, ig := range ignore {
		f, ok := parseIgnore(ig)
		if !ok {
			return usagef("--ignore: want field.path~regex or field.path=value, got %q", ig)
		}
		spec.Policy.Ignore = append(spec.Policy.Ignore, f)
	}
	for _, cw := range completeWhen {
		field, values, found := strings.Cut(cw, "=")
		field, in := strings.TrimSpace(field), commaList([]string{values})
		if !found || field == "" || len(in) == 0 {
			return usagef("--complete-when: want field=a,b, got %q", cw)
		}
		if spec.Policy.AutoComplete == nil {
			spec.Policy.AutoComplete = transition.Match{}
		}
		spec.Policy.AutoComplete[field] = transition.Cond{In: in}
	}
	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	if visited["max-noisy-wakes"] {
		spec.Policy.MaxNoisyWakes = maxNoisy
	}
	if visited["emit-initial"] {
		spec.Policy.EmitInitial = emitInitial
	}
	spec.Policy.Cooldown = *cooldown

	w, err := c.AddWatch(ctx, spec, api.AddWatchOptions{NoVerify: *noVerify})
	if err != nil {
		var apiErr *api.APIError
		if !*noVerify && errors.As(err, &apiErr) && (apiErr.Code == http.StatusUnprocessableEntity || apiErr.Code == http.StatusBadGateway) {
			return fmt.Errorf("%w (use --no-verify to register without checking the source)", err)
		}
		return err
	}
	if *asJSON {
		return printJSON(out, w)
	}
	every := w.Spec.Interval
	if every == "" {
		every = formatInterval(api.DefaultInterval)
	}
	fmt.Fprintf(out, "%s watching %s -> %s every %s", w.ID, w.Subject, watchTargetLabel(w.Spec), every)
	if w.Ref != "" {
		fmt.Fprintf(out, " ref=%s", transition.OneLine(w.Ref))
	}
	if !w.ExpiresAt.IsZero() {
		fmt.Fprintf(out, " expires=%s", w.ExpiresAt.UTC().Format(time.RFC3339))
	}
	fmt.Fprintln(out)
	return nil
}

func watchTargetLabel(spec api.WatchSpec) string {
	var parts []string
	if spec.Target != "" {
		parts = append(parts, spec.Target)
	}
	if spec.Webhook != nil {
		switch {
		case spec.Webhook.Target != "" && spec.Webhook.URL != "":
			parts = append(parts, spec.Webhook.Target+"("+spec.Webhook.URL+")")
		case spec.Webhook.Target != "":
			parts = append(parts, spec.Webhook.Target)
		default:
			parts = append(parts, "webhook("+spec.Webhook.URL+")")
		}
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, ",")
}

func pairs(list []string, sep string) (map[string]string, error) {
	if len(list) == 0 {
		return nil, nil
	}
	m := map[string]string{}
	for _, kv := range list {
		k, v, found := strings.Cut(kv, sep)
		if !found || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("want key%svalue, got %q", sep, kv)
		}
		m[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return m, nil
}

func jsonFlag(name string) (*flag.FlagSet, *bool) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs, fs.Bool("json", false, "")
}

func list(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	fs, asJSON := jsonFlag("list")
	ref := fs.String("ref", "", "")
	statusFilter := fs.String("status", "", "")
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	watches, err := c.WatchesFiltered(ctx, api.WatchListOptions{Ref: *ref, Status: *statusFilter})
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, watches)
	}
	if len(watches) == 0 {
		fmt.Fprintln(out, "no watches")
		return nil
	}
	tw := table(out, "ID", "STATUS", "SUBJECT", "TARGET", "REF", "EXPIRES", "LAST POLL", "ERROR")
	for _, w := range watches {
		refCell := transition.OneLine(w.Ref)
		if refCell == "" {
			refCell = "-"
		}
		expCell := "-"
		if !w.ExpiresAt.IsZero() {
			expCell = w.ExpiresAt.UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			w.ID, w.Status, w.Subject, watchTargetLabel(w.Spec), refCell, expCell, ago(w.LastPollAt), transition.OneLine(w.LastError))
	}
	return tw.Flush()
}

func show(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	fs, asJSON := jsonFlag("show")
	pos, err := parseFlags(fs, args, 1)
	if err != nil {
		return err
	}
	w, err := c.Watch(ctx, pos[0])
	if err != nil {
		if api.IsNotFound(err) {
			return fmt.Errorf("no watch %s", pos[0])
		}
		return err
	}
	if *asJSON {
		return printJSON(out, w)
	}
	fmt.Fprintf(out, "id          %s\n", w.ID)
	fmt.Fprintf(out, "status      %s\n", w.Status)
	fmt.Fprintf(out, "subject     %s\n", w.Subject)
	fmt.Fprintf(out, "origin      %s\n", w.Origin)
	if w.Ref != "" {
		fmt.Fprintf(out, "ref         %s\n", transition.OneLine(w.Ref))
	}
	if w.Spec.Target != "" {
		fmt.Fprintf(out, "target      %s\n", w.Spec.Target)
	}
	if w.Spec.Webhook != nil {
		switch {
		case w.Spec.Webhook.Target != "" && w.Spec.Webhook.URL != "":
			if w.Spec.Webhook.Method != "" {
				fmt.Fprintf(out, "webhook     %s %s %s\n", w.Spec.Webhook.Target, w.Spec.Webhook.Method, w.Spec.Webhook.URL)
			} else {
				fmt.Fprintf(out, "webhook     %s %s\n", w.Spec.Webhook.Target, w.Spec.Webhook.URL)
			}
		case w.Spec.Webhook.Target != "":
			if w.Spec.Webhook.Method != "" {
				fmt.Fprintf(out, "webhook     %s %s\n", w.Spec.Webhook.Target, w.Spec.Webhook.Method)
			} else {
				fmt.Fprintf(out, "webhook     %s\n", w.Spec.Webhook.Target)
			}
		default:
			method := w.Spec.Webhook.Method
			if method == "" {
				method = http.MethodPost
			}
			fmt.Fprintf(out, "webhook     %s %s\n", method, w.Spec.Webhook.URL)
		}
	}
	if !w.ExpiresAt.IsZero() {
		fmt.Fprintf(out, "expires_at  %s\n", w.ExpiresAt.UTC().Format(time.RFC3339))
	}
	every := w.Spec.Interval
	if every == "" {
		every = formatInterval(api.DefaultInterval)
	}
	fmt.Fprintf(out, "interval    %s\n", every)
	fmt.Fprintf(out, "last_poll   %s\n", ago(w.LastPollAt))
	if w.LastError != "" {
		fmt.Fprintf(out, "last_error  %s\n", transition.OneLine(w.LastError))
	}
	fmt.Fprintf(out, "created_at  %s\n", w.CreatedAt.UTC().Format(time.RFC3339))
	return nil
}

func update(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	fs, asJSON := jsonFlag("update")
	interval := fs.String("interval", "", "")
	pos, err := parseFlags(fs, args, 1)
	if err != nil {
		return err
	}
	if *interval == "" {
		return usagef("update: --interval is required")
	}
	if d, err := time.ParseDuration(*interval); err != nil || d < time.Millisecond {
		return usagef("--interval: want a positive duration of at least 1ms, got %q", *interval)
	}
	w, err := c.UpdateWatch(ctx, pos[0], api.WatchPatch{Interval: *interval})
	if err != nil {
		if api.IsNotFound(err) {
			return fmt.Errorf("no watch %s", pos[0])
		}
		return err
	}
	if *asJSON {
		return printJSON(out, w)
	}
	every := w.Spec.Interval
	if every == "" {
		every = formatInterval(api.DefaultInterval)
	}
	fmt.Fprintf(out, "updated %s (%s) interval=%s", w.ID, w.Subject, every)
	if !w.NextPollAt.IsZero() {
		fmt.Fprintf(out, " next_poll=%s", w.NextPollAt.UTC().Format(time.RFC3339))
	}
	fmt.Fprintln(out)
	return nil
}

type deleteWatchResult struct {
	ID      string `json:"id"`
	Removed bool   `json:"removed"`
}

type retryOutboxResult struct {
	ID       string `json:"id"`
	Retrying bool   `json:"retrying"`
}

func unwatch(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	fs, asJSON := jsonFlag("unwatch")
	ref := fs.String("ref", "", "")
	ifExists := fs.Bool("if-exists", false, "")
	pos, err := parseFlagsRange(fs, args, 0, 1)
	if err != nil {
		return err
	}
	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	if visited["ref"] {
		if len(pos) > 0 {
			return usagef("unwatch: cannot combine --ref with a watch id")
		}
		if *ref == "" {
			return usagef("unwatch: --ref must not be empty")
		}
		res, err := c.DeleteWatchByRef(ctx, *ref)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(out, res)
		}
		switch res.Cancelled {
		case 0:
			fmt.Fprintf(out, "no active watches for ref %s\n", res.Ref)
		case 1:
			fmt.Fprintf(out, "cancelled 1 watch for ref %s (%s)\n", res.Ref, res.IDs[0])
		default:
			fmt.Fprintf(out, "cancelled %d watches for ref %s (%s)\n", res.Cancelled, res.Ref, strings.Join(res.IDs, ", "))
		}
		return nil
	}
	if len(pos) != 1 {
		return usagef("unwatch: want <id> or --ref <key>")
	}
	if err := c.DeleteWatch(ctx, pos[0]); err != nil {
		if api.IsNotFound(err) {
			if *ifExists {
				if *asJSON {
					return printJSON(out, deleteWatchResult{ID: pos[0], Removed: false})
				}
				fmt.Fprintf(out, "already absent %s\n", pos[0])
				return nil
			}
			return fmt.Errorf("no watch %s", pos[0])
		}
		return err
	}
	if *asJSON {
		return printJSON(out, deleteWatchResult{ID: pos[0], Removed: true})
	}
	fmt.Fprintf(out, "removed %s\n", pos[0])
	return nil
}

func status(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	fs, asJSON := jsonFlag("status")
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	s, err := c.Status(ctx)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, s)
	}
	fmt.Fprintf(out, "rouse %s, up %s\n", s.Version, time.Since(s.StartedAt).Round(time.Second))
	fmt.Fprintf(out, "db       %s\n", s.DB)
	if s.Socket != "" {
		fmt.Fprintf(out, "socket   %s\n", s.Socket)
	}
	if s.Listen != "" {
		fmt.Fprintf(out, "listen   %s\n", s.Listen)
	}
	fmt.Fprintf(out, "targets  %s\n", strings.Join(s.Targets, ", "))
	fmt.Fprintf(out, "routes   %d\n", s.Routes)
	fmt.Fprintf(out, "watches  %d active, %d completed, %d expired\n", s.Watches["active"], s.Watches["completed"], s.Watches["expired"])
	fmt.Fprintf(out, "outbox   %d pending, %d delivering, %d delivered, %d dead, %d dropped\n",
		s.Outbox["pending"], s.Outbox["delivering"], s.Outbox["delivered"], s.Outbox["dead"], s.Outbox["dropped"])
	if d := s.Delivery; d.Retrying > 0 {
		fmt.Fprintf(out, "retrying %d, up to %d attempts, oldest queued %s\n", d.Retrying, d.MaxRetryingAttempts, ago(d.OldestRetryingAt))
	}
	if d := s.Delivery; !d.LastDeadAt.IsZero() {
		fmt.Fprintf(out, "dead     last one %s\n", ago(d.LastDeadAt))
	}
	if rl := s.RateLimit; rl.Paused {
		fmt.Fprintf(out, "github   rate limited until %s", rl.RateLimitedUntil.UTC().Format(time.RFC3339))
		if rl.Remaining != nil && rl.Limit > 0 {
			fmt.Fprintf(out, " (%d/%d remaining)", *rl.Remaining, rl.Limit)
		}
		fmt.Fprintln(out)
	} else if rl := s.RateLimit; rl.Remaining != nil && rl.Limit > 0 {
		fmt.Fprintf(out, "github   %d/%d remaining", *rl.Remaining, rl.Limit)
		if !rl.ResetAt.IsZero() {
			fmt.Fprintf(out, " (resets %s)", rl.ResetAt.UTC().Format(time.RFC3339))
		}
		fmt.Fprintln(out)
	}
	fmt.Fprintf(out, "events   %d\n", s.Events)
	fmt.Fprintf(out, "folded   %d waiting for a poll\n", s.Folded)
	return nil
}

// pageFlags adds the flags that page through a list, and returns what reads them.
func pageFlags(fs *flag.FlagSet, limit int) func() (api.Page, error) {
	n := fs.Int("limit", limit, "")
	all := fs.Bool("all", false, "")
	before := fs.Int64("before", 0, "")
	after := fs.Int64("after", 0, "")
	return func() (api.Page, error) {
		page := api.Page{Limit: *n, All: *all, Before: *before}
		visited := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })
		switch {
		case *n < 1:
			return page, errors.New("limit must be a positive integer")
		case *all && visited["limit"]:
			return page, usagef("%s: set --limit or --all, not both", fs.Name())
		case visited["before"] && *before < 1:
			return page, errors.New("before must be a positive id")
		case *after < 0:
			return page, errors.New("after must not be negative")
		}
		if visited["after"] {
			page.After = after
		}
		return page, nil
	}
}

// printNext says how to list the rows that a page left out.
func printNext(out io.Writer, next api.Next) {
	switch {
	case next.Before != 0:
		fmt.Fprintf(out, "more with --before %d, or --all\n", next.Before)
	case next.HasMore:
		fmt.Fprintf(out, "more with --after %d, or --all\n", next.After)
	}
}

func events(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	fs, asJSON := jsonFlag("events")
	subject := fs.String("subject", "", "")
	readPage := pageFlags(fs, 20)
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	page, err := readPage()
	if err != nil {
		return err
	}
	evs, next, err := c.EventsPage(ctx, *subject, page)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, evs)
	}
	if len(evs) == 0 {
		fmt.Fprintln(out, "no events")
		return nil
	}
	tw := table(out, "ID", "WHEN", "KIND", "SUMMARY")
	for _, e := range evs {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\n", e.ID, ago(e.CreatedAt), e.Kind, e.Summary)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	printNext(out, next)
	return nil
}

func routes(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	fs, asJSON := jsonFlag("routes")
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	rs, err := c.Routes(ctx)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, rs)
	}
	if len(rs) == 0 {
		fmt.Fprintln(out, "no routes")
		return nil
	}
	tw := table(out, "NAME", "PATH", "TARGETS", "DELIVERIES", "DUPLICATES", "LAST")
	for _, r := range rs {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%s\n", r.Name, r.Path, strings.Join(r.Targets, ","), r.Deliveries, r.Duplicates, ago(r.LastDeliveryAt))
	}
	return tw.Flush()
}

func outbox(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	if len(args) > 0 && args[0] == "retry" {
		fs, asJSON := jsonFlag("outbox retry")
		pos, err := parseFlags(fs, args[1:], 1)
		if err != nil {
			return err
		}
		id, err := strconv.ParseInt(pos[0], 10, 64)
		if err != nil {
			return errors.New("id must be a number")
		}
		if err := c.RetryOutbox(ctx, id); err != nil {
			if api.IsNotFound(err) {
				return fmt.Errorf("no dead, dropped or pending outbox row %s", pos[0])
			}
			return err
		}
		if *asJSON {
			return printJSON(out, retryOutboxResult{ID: pos[0], Retrying: true})
		}
		fmt.Fprintf(out, "retrying %s\n", pos[0])
		return nil
	}
	if len(args) > 0 && args[0] == "list" {
		args = args[1:]
	}
	fs, asJSON := jsonFlag("outbox")
	statusFilter := fs.String("status", "", "")
	readPage := pageFlags(fs, 50)
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	page, err := readPage()
	if err != nil {
		return err
	}
	rows, next, err := c.OutboxPage(ctx, *statusFilter, page)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out, rows)
	}
	if len(rows) == 0 {
		fmt.Fprintln(out, "outbox empty")
		return nil
	}
	tw := table(out, "ID", "STATUS", "ATTEMPTS", "TARGET", "SUMMARY", "ERROR")
	for _, r := range rows {
		fmt.Fprintf(tw, "%d\t%s\t%d\t%s\t%s\t%s\n", r.ID, r.Status, r.Attempts, r.Target, r.Summary, transition.OneLine(firstLine(r.LastError)))
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	printNext(out, next)
	return nil
}

func table(out io.Writer, headers ...string) *tabwriter.Writer {
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, strings.Join(headers, "\t"))
	return tw
}

func printJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func ago(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return time.Since(t).Round(time.Second).String() + " ago"
}

func formatInterval(d time.Duration) string {
	if d%time.Second == 0 {
		return fmt.Sprintf("%ds", int64(d/time.Second))
	}
	return d.String()
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

func parseIgnore(ig string) (transition.Filter, bool) {
	// A ~ wins over =, so a regex rule's path may hold = and its regex may
	// hold either. Without a ~, the first = ends the path.
	op := strings.Index(ig, "~")
	if op < 0 {
		op = strings.Index(ig, "=")
	}
	lhs, want := ig, ""
	if op >= 0 {
		lhs, want = ig[:op], ig[op+1:]
	}
	field, path, _ := strings.Cut(lhs, ".")
	field, path = strings.TrimSpace(field), strings.TrimSpace(path)
	if op < 0 || field == "" || path == "" || want == "" {
		return transition.Filter{}, false
	}
	cond := transition.Cond{Regex: want}
	if ig[op] == '=' {
		cond = transition.Cond{Equals: &want}
	}
	return transition.Filter{Field: field, Match: transition.Match{path: cond}}, true
}
