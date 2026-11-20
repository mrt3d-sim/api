// Package control forwards demo control commands to the simulator and reports its reply.
package control

import (
	"context"
	"errors"
	"fmt"

	"github.com/mrt3d-sim/api/internal/contracts"
)

var (
	// ErrReplayMode: the api replays a fixture; control is disabled (API-11).
	ErrReplayMode = errors.New("control disabled in replay mode")
	// ErrBrokerUnavailable: the command could not be published.
	ErrBrokerUnavailable = errors.New("message broker unavailable")
	// ErrTimeout: no simulator reply within the deadline (API-07).
	ErrTimeout = errors.New("no simulator reply within deadline")
)

// RejectError carries the simulator's reject reply.
type RejectError struct {
	Reject contracts.CommandReject
}

func (e *RejectError) Error() string {
	return fmt.Sprintf("simulator rejected %s: %s", e.Reject.Command, e.Reject.Reason)
}

// Controller sends one command and waits for its ack. A reject is returned as *RejectError.
// The live implementation is amqpio.RPC (RabbitMQ request-reply, 2 s timeout); Replay serves
// replay mode.
type Controller interface {
	Send(ctx context.Context, cmd contracts.Command) (contracts.CommandAck, error)
}

// Replay is the controller of replay mode; every command fails with ErrReplayMode.
type Replay struct{}

func (Replay) Send(context.Context, contracts.Command) (contracts.CommandAck, error) {
	return contracts.CommandAck{}, ErrReplayMode
}
