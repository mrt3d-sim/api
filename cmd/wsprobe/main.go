// Command wsprobe connects to the api WebSocket stream and prints the type and seq of the first
// N messages. It exits non-zero when the first message is not a snapshot or a delta seq does
// not increase. Concept/demo — not an official MRT Jakarta product. All operational data is
// simulated.
//
//	go run ./cmd/wsprobe --url ws://localhost:8080/api/v1/stream --n 10 --origin http://localhost:5173
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/coder/websocket"

	"github.com/mrt3d-sim/api/internal/events"
)

const readLimit = 4 << 20

type options struct {
	url     string
	origin  string
	n       int
	timeout time.Duration
}

func main() {
	o, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "wsprobe: %v\n", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	err = probe(ctx, o, os.Stdout)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintf(os.Stderr, "wsprobe: %v\n", err)
		os.Exit(1)
	}
}

func parseOptions(args []string) (options, error) {
	fs := flag.NewFlagSet("wsprobe", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var o options
	fs.StringVar(&o.url, "url", "", "WebSocket URL, e.g. ws://localhost:8080/api/v1/stream")
	fs.StringVar(&o.origin, "origin", "http://localhost:5173", "Origin header (must be an allowed origin)")
	fs.IntVar(&o.n, "n", 10, "number of messages to read")
	fs.DurationVar(&o.timeout, "timeout", time.Minute, "overall deadline")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(os.Stdout)
			fs.Usage()
		}
		return o, err
	}
	switch {
	case fs.NArg() > 0:
		return o, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case o.url == "":
		return o, errors.New("--url is required")
	case o.n < 1:
		return o, errors.New("--n must be at least 1")
	case o.timeout <= 0:
		return o, errors.New("--timeout must be positive")
	}
	return o, nil
}

// probe reads o.n messages and prints "<i> type=<kind> seq=<seq> sim_time=<t>" for each.
func probe(ctx context.Context, o options, out io.Writer) error {
	conn, _, err := websocket.Dial(ctx, o.url, &websocket.DialOptions{HTTPHeader: http.Header{"Origin": {o.origin}}})
	if err != nil {
		return fmt.Errorf("dial %s: %w", o.url, err)
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(readLimit)

	var prev int64
	for i := 1; i <= o.n; i++ {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return fmt.Errorf("message %d: %w", i, err)
		}
		ev, err := events.Decode(data)
		if err != nil {
			return fmt.Errorf("message %d: %w", i, err)
		}
		simTime := ""
		switch {
		case ev.Snapshot != nil:
			simTime = ev.Snapshot.SimTime
		case ev.Delta != nil:
			simTime = ev.Delta.SimTime
		}
		if _, err := fmt.Fprintf(out, "%d type=%s seq=%d sim_time=%s\n", i, ev.Kind, ev.Seq, simTime); err != nil {
			return err
		}
		switch {
		case i == 1 && ev.Kind != events.KindSnapshot:
			return fmt.Errorf("message 1 is %s, want snapshot", ev.Kind)
		case i > 1 && ev.Kind == events.KindDelta && ev.Seq <= prev:
			return fmt.Errorf("message %d: delta seq %d not after %d", i, ev.Seq, prev)
		case i > 1 && ev.Seq < prev:
			return fmt.Errorf("message %d: %s seq %d before %d", i, ev.Kind, ev.Seq, prev)
		}
		prev = ev.Seq
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")
	return nil
}
