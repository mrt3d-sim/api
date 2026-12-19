package amqpio

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
)

// respondFunc decides the reply to one command: an ack, a reject, or neither (no reply), sent
// after delay. CorrelationId and Command of the reply default to the command's own.
type respondFunc func(cmd contracts.Command) (ack *contracts.CommandAck, reject *contracts.CommandReject, delay time.Duration)

type fakeSim struct {
	mu       sync.Mutex
	received []contracts.Command
	headers  []amqp.Table
}

func (f *fakeSim) commands() []contracts.Command {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]contracts.Command(nil), f.received...)
}

// fakeSimulator consumes the command queue like the simulator does and replies to reply_to with
// the same correlation id. Every body must validate as Command and carry the AMQP correlation id.
func fakeSimulator(t *testing.T, url, queue string, respond respondFunc) *fakeSim {
	t.Helper()
	contracttest.ContractsDir(t)
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeSim{}
	var wg sync.WaitGroup
	done := make(chan struct{})
	go func() {
		defer close(done)
		for d := range deliveries {
			f.handle(t, ch, d, respond, &wg)
		}
	}()
	t.Cleanup(func() {
		wg.Wait()
		if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
			t.Logf("delete queue %s: %v", queue, err)
		}
		_ = conn.Close()
		<-done
	})
	return f
}

func (f *fakeSim) handle(t *testing.T, ch *amqp.Channel, d amqp.Delivery, respond respondFunc, wg *sync.WaitGroup) {
	if err := contracttest.Check(t, "Command", d.Body); err != nil {
		t.Errorf("published body is not a Command: %v\nbody: %s", err, d.Body)
		return
	}
	var head struct {
		Command       contracts.CommandName   `json:"command"`
		CorrelationID contracts.CorrelationId `json:"correlation_id"`
	}
	if err := json.Unmarshal(d.Body, &head); err != nil {
		t.Errorf("decode command head: %v", err)
		return
	}
	if d.CorrelationId != head.CorrelationID.String() {
		t.Errorf("AMQP correlation_id %q != payload %q", d.CorrelationId, head.CorrelationID)
	}
	if d.ReplyTo == "" {
		t.Errorf("command %s without reply_to", head.Command)
	}
	if d.ContentType != "application/json" {
		t.Errorf("content type %q", d.ContentType)
	}
	var cmd contracts.Command
	if err := json.Unmarshal(d.Body, &cmd); err != nil {
		t.Errorf("decode command: %v", err)
		return
	}
	f.mu.Lock()
	f.received = append(f.received, cmd)
	f.headers = append(f.headers, d.Headers)
	f.mu.Unlock()

	ack, reject, delay := respond(cmd)
	var reply any
	switch {
	case ack != nil:
		a := *ack
		if a.Status == "" {
			a.Status = contracts.CommandAckStatusAck
		}
		if a.Command == "" {
			a.Command = head.Command
		}
		if a.CorrelationId == (contracts.CorrelationId{}) {
			a.CorrelationId = head.CorrelationID
		}
		reply = a
	case reject != nil:
		r := *reject
		if r.Status == "" {
			r.Status = contracts.Reject
		}
		if r.Command == "" {
			r.Command = head.Command
		}
		if r.CorrelationId == (contracts.CorrelationId{}) {
			r.CorrelationId = head.CorrelationID
		}
		reply = r
	default:
		return
	}
	body, err := json.Marshal(reply)
	if err != nil {
		t.Errorf("marshal reply: %v", err)
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(delay)
		err := ch.PublishWithContext(context.Background(), "", d.ReplyTo, false, false, amqp.Publishing{
			ContentType:   "application/json",
			CorrelationId: d.CorrelationId,
			Body:          body,
		})
		if err != nil {
			t.Logf("publish reply: %v", err)
		}
	}()
}
