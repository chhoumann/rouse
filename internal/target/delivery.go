package target

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// DeliveryConfig says how long, how often and how many at once to deliver. Every
// limit is off unless it is set.
type DeliveryConfig struct {
	// Timeout bounds one attempt. Without it, an attempt lasts until the receiver
	// answers, the command exits, or rouse shuts down.
	Timeout string `json:"timeout"`
	// MaxAttempts is how many attempts a wake gets before it is marked dead.
	MaxAttempts int `json:"max_attempts"`
	// RetryDeadline marks a failed wake dead when its next attempt would come
	// longer than this after the wake was queued.
	RetryDeadline string `json:"retry_deadline"`
	// BackoffBase is the wait after the first failure. It doubles with each further
	// one up to BackoffMax. Default 1s and 5m.
	BackoffBase string `json:"backoff_base"`
	BackoffMax  string `json:"backoff_max"`
	// Concurrency caps the deliveries in flight. Each watch or route subject has
	// at most one in flight with or without it.
	Concurrency int `json:"concurrency"`
}

// Delivery is a parsed DeliveryConfig. Zero means not set.
type Delivery struct {
	Timeout                 time.Duration
	MaxAttempts             int
	RetryDeadline           time.Duration
	BackoffBase, BackoffMax time.Duration
	Concurrency             int
}

func NewDelivery(cfg DeliveryConfig) (Delivery, error) {
	d := Delivery{MaxAttempts: cfg.MaxAttempts, Concurrency: cfg.Concurrency}
	if d.MaxAttempts < 0 {
		return d, errors.New("max_attempts must be positive")
	}
	if d.Concurrency < 0 {
		return d, errors.New("concurrency must be positive")
	}
	for _, f := range []struct {
		name, raw string
		to        *time.Duration
	}{
		{"timeout", cfg.Timeout, &d.Timeout},
		{"retry_deadline", cfg.RetryDeadline, &d.RetryDeadline},
		{"backoff_base", cfg.BackoffBase, &d.BackoffBase},
		{"backoff_max", cfg.BackoffMax, &d.BackoffMax},
	} {
		if f.raw == "" {
			continue
		}
		v, err := time.ParseDuration(f.raw)
		if err != nil || v <= 0 {
			return d, fmt.Errorf("%s: want a positive duration, got %q", f.name, f.raw)
		}
		*f.to = v
	}
	if d.BackoffBase > 0 && d.BackoffMax > 0 && d.BackoffBase > d.BackoffMax {
		return d, fmt.Errorf("backoff_base %s is longer than backoff_max %s", d.BackoffBase, d.BackoffMax)
	}
	return d, nil
}

// WithTimeout bounds ctx by the timeout, if there is one.
func (d Delivery) WithTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if d.Timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d.Timeout)
}

// RetryAfter is a Retry-After header (RFC 9110, section 10.2.3): a delay from
// when the answer arrived, or a date.
type RetryAfter struct {
	delay time.Duration
	date  time.Time
}

// parseRetryAfter reports false for a value that is neither. A delay too long for
// a time.Duration becomes the longest one, about 292 years.
func parseRetryAfter(v string) (RetryAfter, bool) {
	v = strings.Trim(v, " \t")
	if v != "" && strings.Trim(v, "0123456789") == "" {
		secs, err := strconv.ParseInt(v, 10, 64)
		if err != nil || secs > math.MaxInt64/int64(time.Second) {
			return RetryAfter{delay: math.MaxInt64}, true
		}
		return RetryAfter{delay: time.Duration(secs) * time.Second}, true
	}
	date, err := http.ParseTime(v)
	return RetryAfter{date: date}, err == nil
}

// Time is when the receiver wants the next attempt, for an answer that arrived at now.
func (r RetryAfter) Time(now time.Time) time.Time {
	if !r.date.IsZero() {
		return r.date
	}
	return now.Add(r.delay)
}
