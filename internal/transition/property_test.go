package transition

import (
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestEngineProperties(t *testing.T) {
	for seed := range uint64(200) {
		rng := rand.New(rand.NewPCG(seed, 99))
		maxNoisy := rng.IntN(4)
		p := mustCompile(t, PolicyConfig{
			Noisy:         []string{"comments", "n", "checks"},
			MaxNoisyWakes: &maxNoisy,
			Ignore: []Filter{
				{Field: "comments", Match: Match{"body": {Regex: "^ack"}}},
				{Field: "checks", Match: Match{"key": {Regex: "^skip:"}}},
			},
		})
		var snap Snapshot
		var model struct {
			state      map[string]any
			noisyWakes int
		}
		now := t0
		for i := range 60 {
			now = now.Add(time.Minute)
			obs, kept := randomObservation(rng)

			next, tr, err := Evaluate(snap, obs, p, now)
			if err != nil {
				t.Fatal(err)
			}

			switch {
			case model.state == nil:
				if tr != nil {
					t.Fatalf("seed %d step %d: baseline woke", seed, i)
				}
			case reflect.DeepEqual(model.state, kept):
				if tr != nil || !reflect.DeepEqual(next, snap) {
					t.Fatalf("seed %d step %d: unchanged state woke or moved the snapshot", seed, i)
				}
			case model.state["s"] != kept["s"]:
				if tr == nil || tr.Kind != Substantive || next.NoisyWakes != 0 {
					t.Fatalf("seed %d step %d: substantive change gave %+v, noisy_wakes=%d", seed, i, tr, next.NoisyWakes)
				}
				model.noisyWakes = 0
			default:
				wantWake := model.noisyWakes < maxNoisy
				if (tr != nil) != wantWake {
					t.Fatalf("seed %d step %d: noisy change woke=%v, want %v (wakes so far %d, cap %d)",
						seed, i, tr != nil, wantWake, model.noisyWakes, maxNoisy)
				}
				if wantWake {
					model.noisyWakes++
				}
			}
			if model.noisyWakes > maxNoisy || next.NoisyWakes > maxNoisy {
				t.Fatalf("seed %d step %d: noisy wakes %d exceed cap %d", seed, i, next.NoisyWakes, maxNoisy)
			}
			if next.Fingerprint != fingerprint(t, kept) {
				t.Fatalf("seed %d step %d: ignored items changed the fingerprint", seed, i)
			}
			if again, tr, _ := Evaluate(next, obs, p, now); tr != nil || !reflect.DeepEqual(again, next) {
				t.Fatalf("seed %d step %d: re-evaluating the same observation was not a no-op", seed, i)
			}
			model.state = kept
			snap = next
		}
	}
}

func randomObservation(rng *rand.Rand) (Observation, map[string]any) {
	s := []string{"open", "closed"}[rng.IntN(2)]
	n := rng.IntN(3)
	var all, kept []any
	for i := range rng.IntN(4) {
		body := []string{"ack: review triggered", "real comment"}[rng.IntN(2)]
		c := map[string]any{"id": i, "body": body}
		all = append(all, c)
		if body != "ack: review triggered" {
			kept = append(kept, c)
		}
	}
	if all == nil {
		all = []any{}
	}
	if kept == nil {
		kept = []any{}
	}
	checks, keptChecks := map[string]any{}, map[string]any{}
	for i := range rng.IntN(4) {
		name := []string{"skip:", ""}[rng.IntN(2)] + itoa(i)
		state := []string{"pending", "success"}[rng.IntN(2)]
		checks[name] = state
		if !strings.HasPrefix(name, "skip:") {
			keptChecks[name] = state
		}
	}
	return Observation{"s": s, "n": n, "comments": all, "checks": checks},
		map[string]any{"s": s, "n": n, "comments": kept, "checks": keptChecks}
}
