// Package history derives alert and incident history events from the applied stream and
// persists them off the stream path.
package history

import (
	"context"
	"log/slog"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/refdata"
)

const (
	queueSize = 4096
	batchMax  = 256

	defaultRetryInterval = time.Second
	writeTimeout         = 5 * time.Second
	kindRaise            = "raised"
	kindClear            = "cleared"
)

// Recorder turns applied events into raised/cleared history records. Observe is safe to call
// from a state.Store hook; all derivation and repository writes happen in Run.
type Recorder struct {
	repo refdata.Repository
	now  func() time.Time
	log  *slog.Logger
	in   chan events.Event

	retryEvery time.Duration

	seen      map[string]struct{}
	alerts    []refdata.AlertEventRecord
	incidents []refdata.IncidentEventRecord
}

// Option configures a Recorder.
type Option func(*Recorder)

// WithRetryInterval sets how often pending records are retried after a failed write.
func WithRetryInterval(d time.Duration) Option {
	return func(r *Recorder) { r.retryEvery = d }
}

func New(repo refdata.Repository, now func() time.Time, log *slog.Logger, opts ...Option) *Recorder {
	r := &Recorder{
		repo: repo, now: now, log: log,
		in:         make(chan events.Event, queueSize),
		seen:       map[string]struct{}{},
		retryEvery: defaultRetryInterval,
	}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Observe enqueues ev without blocking; when the queue is full the event is dropped with a warning.
func (r *Recorder) Observe(ev events.Event) {
	select {
	case r.in <- ev:
	default:
		r.log.Warn("history queue full, dropping event", "seq", ev.Seq, "kind", string(ev.Kind))
	}
}

// Run writes batches until ctx is cancelled, then drains the queue, makes a final write
// attempt and returns. Write errors are logged and retried with the next batch.
func (r *Recorder) Run(ctx context.Context) error {
	tick := time.NewTicker(r.retryEvery)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			if len(r.alerts) > 0 || len(r.incidents) > 0 {
				r.flush(ctx)
			}
		case <-ctx.Done():
			for {
				select {
				case ev := <-r.in:
					r.derive(ev)
				default:
					r.flush(context.WithoutCancel(ctx))
					return nil
				}
			}
		case ev := <-r.in:
			r.derive(ev)
			for n := 1; n < batchMax; n++ {
				select {
				case ev := <-r.in:
					r.derive(ev)
					continue
				default:
				}
				break
			}
			r.flush(ctx)
		}
	}
}

func (r *Recorder) derive(ev events.Event) {
	switch {
	case ev.Snapshot != nil:
		r.deriveAlerts(ev.Snapshot.Alerts)
		r.deriveIncidents(ev.Snapshot.Incidents)
	case ev.Delta != nil:
		if ev.Delta.Alerts != nil {
			r.deriveAlerts(*ev.Delta.Alerts)
		}
		if ev.Delta.Incidents != nil {
			r.deriveIncidents(*ev.Delta.Incidents)
		}
	}
}

func (r *Recorder) first(kind, id, at string) bool {
	key := kind + "|" + id + "|" + at
	if _, ok := r.seen[key]; ok {
		return false
	}
	r.seen[key] = struct{}{}
	return true
}

func (r *Recorder) deriveAlerts(list []contracts.Alert) {
	for _, a := range list {
		if r.first("alert|"+kindRaise, a.Id, a.RaisedAt) {
			raised := a
			raised.ClearedAt = nil
			r.alerts = append(r.alerts, refdata.AlertEventRecord{Kind: kindRaise, Alert: raised, RecordedAt: r.now().UTC()})
		}
		if a.ClearedAt != nil && r.first("alert|"+kindClear, a.Id, a.RaisedAt) {
			r.alerts = append(r.alerts, refdata.AlertEventRecord{Kind: kindClear, Alert: a, RecordedAt: r.now().UTC()})
		}
	}
}

func (r *Recorder) deriveIncidents(list []contracts.Incident) {
	for _, inc := range list {
		if r.first("incident|"+kindRaise, inc.Id, inc.StartedAt) {
			raised := inc
			raised.ClearedAt = nil
			r.incidents = append(r.incidents, refdata.IncidentEventRecord{Kind: kindRaise, Incident: raised, RecordedAt: r.now().UTC()})
		}
		if inc.ClearedAt != nil && r.first("incident|"+kindClear, inc.Id, inc.StartedAt) {
			r.incidents = append(r.incidents, refdata.IncidentEventRecord{Kind: kindClear, Incident: inc, RecordedAt: r.now().UTC()})
		}
	}
}

// flush writes pending records; on error they stay pending for the next batch.
func (r *Recorder) flush(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, writeTimeout)
	defer cancel()
	if len(r.alerts) > 0 {
		if err := r.repo.RecordAlertEvents(ctx, r.alerts); err != nil {
			r.log.Warn("record alert events failed, will retry", "pending", len(r.alerts), "error", err)
		} else {
			r.alerts = nil
		}
	}
	if len(r.incidents) > 0 {
		if err := r.repo.RecordIncidentEvents(ctx, r.incidents); err != nil {
			r.log.Warn("record incident events failed, will retry", "pending", len(r.incidents), "error", err)
		} else {
			r.incidents = nil
		}
	}
}
