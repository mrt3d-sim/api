// Package replay plays a recorded NDJSON stream as live simulator events.
package replay

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mrt3d-sim/api/internal/events"
)

const maxLine = 4 << 20

// Options configures Run. Speed <= 0 disables pacing; a nil Sleep waits on a timer.
type Options struct {
	Path  string
	Speed float64
	Sleep func(context.Context, time.Duration) error
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func emittedAt(ev events.Event) time.Time {
	if ev.Snapshot != nil {
		return ev.Snapshot.EmittedAt
	}
	return ev.Delta.EmittedAt
}

func load(path string) ([]events.Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open replay fixture: %w", err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), maxLine)
	var evs []events.Event
	for line := 1; sc.Scan(); line++ {
		raw := sc.Bytes()
		if len(raw) == 0 {
			continue
		}
		ev, err := events.Decode(raw)
		if err != nil {
			return nil, fmt.Errorf("replay fixture line %d: %w", line, err)
		}
		evs = append(evs, ev)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read replay fixture: %w", err)
	}
	return evs, addHistory(path, evs)
}

// addHistory gives the first snapshot the time before the recording, which the simulator writes
// beside it as <name>.history.json (SIM-31). A recording without one plays as it is.
func addHistory(path string, evs []events.Event) error {
	raw, err := os.ReadFile(strings.TrimSuffix(path, filepath.Ext(path)) + ".history.json")
	if errors.Is(err, fs.ErrNotExist) || len(evs) == 0 || evs[0].Snapshot == nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read replay history: %w", err)
	}
	if err := json.Unmarshal(raw, &evs[0].Snapshot.History); err != nil {
		return fmt.Errorf("decode replay history: %w", err)
	}
	return nil
}

// Run validates every line of opts.Path, then streams the events to apply, waiting the
// emitted_at gap divided by Speed between events. It returns nil at EOF or on ctx cancel;
// it never loops, so seq never decreases.
func Run(ctx context.Context, opts Options, apply func(events.Event)) error {
	evs, err := load(opts.Path)
	if err != nil {
		return err
	}
	sleep := opts.Sleep
	if sleep == nil {
		sleep = defaultSleep
	}
	for i, ev := range evs {
		if ctx.Err() != nil {
			return nil
		}
		if i > 0 && opts.Speed > 0 {
			if gap := emittedAt(ev).Sub(emittedAt(evs[i-1])); gap > 0 {
				if err := sleep(ctx, time.Duration(float64(gap)/opts.Speed)); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return err
				}
			}
		}
		apply(ev)
	}
	return nil
}
