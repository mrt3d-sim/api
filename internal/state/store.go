package state

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/events"
)

// Outcome is what Store.Apply did with an event.
type Outcome int

const (
	// Initialized: first snapshot after startup or a gap; cached and sent to waiting subscribers.
	Initialized Outcome = iota + 1
	// Applied: contiguous delta applied and forwarded.
	Applied
	// Replaced: periodic snapshot equal to the cache; cached, not forwarded.
	Replaced
	// Forwarded: snapshot that differs from the cache or is a rebuild snapshot; cached and forwarded.
	Forwarded
	// Restarted: snapshot seq below the cached seq; cache replaced, subscribers closed.
	Restarted
	// Gap: delta seq skipped; cache dropped, subscribers closed.
	Gap
	// Dropped: stale delta, or a delta while no snapshot is cached.
	Dropped
)

func (o Outcome) String() string {
	switch o {
	case Initialized:
		return "initialized"
	case Applied:
		return "applied"
	case Replaced:
		return "replaced"
	case Forwarded:
		return "forwarded"
	case Restarted:
		return "restarted"
	case Gap:
		return "gap"
	case Dropped:
		return "dropped"
	}
	return fmt.Sprintf("outcome(%d)", int(o))
}

// Message is one stream message for a subscriber; Data is the JSON body.
type Message struct {
	Kind events.Kind
	Seq  int64
	Data []byte
}

// Subscription receives messages on C, starting with a snapshot. Done is closed when the
// subscription ends (unsubscribe, full buffer, gap or simulator restart).
type Subscription struct {
	C    <-chan Message
	Done <-chan struct{}

	c       chan Message
	done    chan struct{}
	waiting bool
}

// Option configures a Store.
type Option func(*Store)

// WithClock sets the time source used for UnavailableSince.
func WithClock(now func() time.Time) Option {
	return func(s *Store) { s.now = now }
}

// Store keeps the latest snapshot plus applied deltas and fans messages out to subscribers.
type Store struct {
	mu               sync.Mutex
	now              func() time.Time
	cur              contracts.Snapshot
	past             *contracts.History // of cur; nil while the simulator sends none
	has              bool
	unavailableSince time.Time
	subs             map[*Subscription]struct{}
	rebuild          map[int64]struct{}
	lastSnapSeq      int64
	lastSentSnapSeq  int64
	hooks            []func(events.Event)
}

// NewStore returns an empty store; it is unavailable until the first snapshot.
func NewStore(opts ...Option) *Store {
	s := &Store{
		now:             time.Now,
		subs:            map[*Subscription]struct{}{},
		rebuild:         map[int64]struct{}{},
		lastSnapSeq:     -1,
		lastSentSnapSeq: -1,
	}
	for _, o := range opts {
		o(s)
	}
	s.unavailableSince = s.now()
	return s
}

// OnApplied registers fn to run after every event that changed the cache. Hooks run after the
// store lock is released, on the caller of Apply; they must not block.
func (s *Store) OnApplied(fn func(events.Event)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hooks = append(s.hooks, fn)
}

// Apply processes one stream event.
func (s *Store) Apply(ev events.Event) Outcome {
	s.mu.Lock()
	var out Outcome
	switch ev.Kind {
	case events.KindSnapshot:
		out = s.applySnapshot(*ev.Snapshot)
	case events.KindDelta:
		out = s.applyDelta(ev)
	default:
		out = Dropped
	}
	hooks := s.hooks
	s.mu.Unlock()
	if out != Gap && out != Dropped {
		for _, h := range hooks {
			h(ev)
		}
	}
	return out
}

func (s *Store) applySnapshot(snap contracts.Snapshot) Outcome {
	past := snap.History
	snap.History = nil // kept apart, so that no subscriber ever gets it
	snap = Normalize(snap)
	_, rebuild := s.rebuild[snap.Seq]
	for seq := range s.rebuild {
		if seq <= snap.Seq {
			delete(s.rebuild, seq)
		}
	}
	prev, had, counted := s.cur, s.has, s.past
	s.cur, s.past, s.has, s.unavailableSince = snap, past, true, time.Time{}
	s.lastSnapSeq = snap.Seq
	switch {
	case !had:
		s.broadcastSnapshot()
		return Initialized
	case snap.Seq < prev.Seq:
		s.closeSubscribers(func(sub *Subscription) bool { return !sub.waiting })
		s.rebuild = map[int64]struct{}{}
		s.broadcastSnapshot()
		return Restarted
	case rebuild || !Equal(prev, snap):
		s.broadcastSnapshot()
		return Forwarded
	default:
		if past == nil {
			s.past = counted // a recording has it on the first snapshot only
		}
		return Replaced
	}
}

func (s *Store) applyDelta(ev events.Event) Outcome {
	d := *ev.Delta
	switch {
	case !s.has || d.Seq <= s.cur.Seq:
		return Dropped
	case d.Seq > s.cur.Seq+1:
		s.cur, s.past, s.has, s.unavailableSince = contracts.Snapshot{}, nil, false, s.now()
		s.lastSnapSeq, s.lastSentSnapSeq = -1, -1
		s.closeSubscribers(func(*Subscription) bool { return true })
		return Gap
	}
	if isRebuildDelta(s.cur, d) {
		s.rebuild[d.Seq] = struct{}{}
	}
	prev := s.cur
	s.cur = ApplyDelta(prev, d)
	s.past = countOn(s.past, prev, s.cur, d)
	s.send(Message{Kind: events.KindDelta, Seq: d.Seq, Data: ev.Raw}, false)
	return Applied
}

func isRebuildDelta(cur contracts.Snapshot, d contracts.Delta) bool {
	if d.Clock != nil && (d.Clock.Seed != cur.Clock.Seed || d.Clock.DayType != cur.Clock.DayType) {
		return true
	}
	step := seconds(d.SimTime) - seconds(cur.SimTime) // a second in a running clock, none after a command
	return step < 0 || step > 1
}

// MarkRebuild flags seq as a rebuild (the seq of the delta a jump, reset or set_day_type
// produced). The snapshot with that seq is forwarded even when it equals the cache. If that
// snapshot was already applied without being forwarded, the cached state is sent now.
func (s *Store) MarkRebuild(seq int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.has || s.lastSnapSeq < seq {
		s.rebuild[seq] = struct{}{}
		return
	}
	if s.lastSentSnapSeq >= seq {
		return
	}
	s.broadcastSnapshot()
}

// Current returns the cached snapshot. Callers must treat its slices as read-only.
func (s *Store) Current() (contracts.Snapshot, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cur, s.has
}

// CurrentWithHistory is Current with its History, when the simulator sends one (API-18).
func (s *Store) CurrentWithHistory() (contracts.Snapshot, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.cur
	snap.History = s.past
	return snap, s.has
}

// Available reports whether a snapshot is cached.
func (s *Store) Available() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.has
}

// UnavailableSince returns when the cache became unavailable (startup or gap), or zero.
func (s *Store) UnavailableSince() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unavailableSince
}

// Subscribe registers a subscriber with a buffer of buf messages. Its first message is the
// cached snapshot, or the next snapshot when none is cached. The returned func unsubscribes.
func (s *Store) Subscribe(buf int) (*Subscription, func()) {
	if buf < 1 {
		buf = 1
	}
	c := make(chan Message, buf)
	done := make(chan struct{})
	sub := &Subscription{C: c, Done: done, c: c, done: done, waiting: true}
	s.mu.Lock()
	s.subs[sub] = struct{}{}
	if s.has {
		if msg, err := s.snapshotMessage(); err == nil {
			sub.c <- msg
			sub.waiting = false
		}
	}
	s.mu.Unlock()
	return sub, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.remove(sub)
	}
}

func (s *Store) snapshotMessage() (Message, error) {
	data, err := json.Marshal(s.cur)
	if err != nil {
		return Message{}, err
	}
	return Message{Kind: events.KindSnapshot, Seq: s.cur.Seq, Data: data}, nil
}

func (s *Store) broadcastSnapshot() {
	msg, err := s.snapshotMessage()
	if err != nil {
		s.closeSubscribers(func(*Subscription) bool { return true })
		return
	}
	s.lastSentSnapSeq = s.cur.Seq
	s.send(msg, true)
}

// send queues msg without blocking; a subscriber whose buffer is full is closed. Waiting
// subscribers only receive snapshots.
func (s *Store) send(msg Message, snapshot bool) {
	for sub := range s.subs {
		if sub.waiting && !snapshot {
			continue
		}
		select {
		case sub.c <- msg:
			sub.waiting = false
		default:
			s.remove(sub)
		}
	}
}

func (s *Store) closeSubscribers(match func(*Subscription) bool) {
	for sub := range s.subs {
		if match(sub) {
			s.remove(sub)
		}
	}
}

func (s *Store) remove(sub *Subscription) {
	if _, ok := s.subs[sub]; !ok {
		return
	}
	delete(s.subs, sub)
	close(sub.done)
}
