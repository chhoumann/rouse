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
	"github.com/chhoumann/rouse/internal/transition"
)

type clientCommand func(ctx context.Context, c *api.Client, args []string, out io.Writer) error

var clientCommands = map[string]clientCommand{
	"watch":   watch,
	"list":    list,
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
	var argFlags, noisy, quiet, ignore, completeWhen, fields, headers stringSliceFlag
	targetName := fs.String("target", "", "")
	interval := fs.String("interval", "", "")
	maxNoisy := fs.Int("max-noisy-wakes", 0, "")
	cooldown := fs.String("cooldown", "", "")
	emitInitial := fs.Bool("emit-initial", false, "")
	onceDone := fs.Bool("once-done", false, "")
	noVerify := fs.Bool("no-verify", false, "")
	asJSON := fs.Bool("json", false, "")
	fs.Var(&argFlags, "arg", "")
	fs.Var(&noisy, "noisy", "")
	fs.Var(&quiet, "quiet", "")
	fs.Var(&ignore, "ignore", "")
	fs.Var(&completeWhen, "complete-when", "")
	fs.Var(&fields, "field", "")
	fs.Var(&headers, "header", "")
	pos, err := parseFlags(fs, args[1:], 1)
	if err != nil {
		return err
	}
	if *targetName == "" {
		return usagef("watch: --target is required")
	}
	if kind != "http.json" && (len(fields) > 0 || len(headers) > 0) {
		return usagef("watch %s: --field and --header apply only to watch http", args[0])
	}

	spec := api.WatchSpec{Kind: kind, Ref: pos[0], Target: *targetName, Interval: *interval, OnceDone: *onceDone}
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

	w, err := c.AddWatchWithOptions(ctx, spec, api.AddWatchOptions{NoVerify: *noVerify})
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
	fmt.Fprintf(out, "%s watching %s -> %s every %s\n", w.ID, w.Subject, w.Spec.Target, every)
	return nil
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
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	watches, err := c.Watches(ctx)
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
	tw := table(out, "ID", "STATUS", "SUBJECT", "TARGET", "LAST POLL", "ERROR")
	for _, w := range watches {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", w.ID, w.Status, w.Subject, w.Spec.Target, ago(w.LastPollAt), w.LastError)
	}
	return tw.Flush()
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
	pos, err := parseFlags(fs, args, 1)
	if err != nil {
		return err
	}
	if err := c.DeleteWatch(ctx, pos[0]); err != nil {
		if api.IsNotFound(err) {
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
	fmt.Fprintf(out, "watches  %d active, %d completed\n", s.Watches["active"], s.Watches["completed"])
	fmt.Fprintf(out, "outbox   %d pending, %d delivering, %d delivered, %d dead\n",
		s.Outbox["pending"], s.Outbox["delivering"], s.Outbox["delivered"], s.Outbox["dead"])
	fmt.Fprintf(out, "events   %d\n", s.Events)
	return nil
}

func events(ctx context.Context, c *api.Client, args []string, out io.Writer) error {
	fs, asJSON := jsonFlag("events")
	subject := fs.String("subject", "", "")
	limit := fs.Int("limit", 20, "")
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	if *limit < 1 {
		return errors.New("limit must be a positive integer")
	}
	evs, err := c.Events(ctx, *subject, *limit)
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
	return tw.Flush()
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
				return fmt.Errorf("no dead or pending outbox row %s", pos[0])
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
	limit := fs.Int("limit", 50, "")
	if _, err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	if *limit < 1 {
		return errors.New("limit must be a positive integer")
	}
	rows, err := c.Outbox(ctx, *statusFilter, *limit)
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
		fmt.Fprintf(tw, "%d\t%s\t%d\t%s\t%s\t%s\n", r.ID, r.Status, r.Attempts, r.Target, r.Summary, firstLine(r.LastError))
	}
	return tw.Flush()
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
