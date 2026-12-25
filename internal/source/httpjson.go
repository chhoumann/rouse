package source

import (
	"context"
	"fmt"
	"net/http"

	"github.com/chhoumann/rouse/internal/redact"
	"github.com/chhoumann/rouse/internal/transition"
)

// PollJSON fetches a JSON document and extracts fields (name -> dot path).
// changed is false when the server answered 304 Not Modified.
func PollJSON(ctx context.Context, f *Fetcher, cache *Cache, url string, header http.Header, fields map[string]string) (obs transition.Observation, changed bool, err error) {
	body, fresh, err := f.Get(ctx, cache, url, header)
	if err != nil || !fresh {
		return nil, false, err
	}
	var doc any
	if err := transition.Decode(body, &doc); err != nil {
		cache.drop(url)
		return nil, false, fmt.Errorf("GET %s: %w", redact.URL(url), err)
	}
	return Extract(doc, fields), true, nil
}

// Extract builds an observation from a JSON value: each field is the value at
// its dot path, or null when the path is missing.
func Extract(doc any, fields map[string]string) transition.Observation {
	obs := make(transition.Observation, len(fields))
	for name, path := range fields {
		obs[name], _ = transition.Lookup(doc, path)
	}
	return obs
}
