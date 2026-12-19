package httpapi

import (
	"context"
	"net/url"
	"time"

	"github.com/coder/websocket"
	"github.com/gin-gonic/gin"

	"github.com/mrt3d-sim/api/internal/contracts"
)

const (
	// streamBuffer is the per-client send buffer; a full buffer drops the client (decision 8).
	streamBuffer = 1024
	writeTimeout = 5 * time.Second
	resyncReason = "resync"
)

// originHosts returns the host[:port] of each allowed origin for the WebSocket handshake.
func originHosts(origins []string) []string {
	hosts := make([]string, 0, len(origins))
	for _, o := range origins {
		if u, err := url.Parse(o); err == nil && u.Host != "" {
			hosts = append(hosts, u.Host)
		}
	}
	return hosts
}

// stream sends the cached snapshot (or the next one, held up to StreamHoldTimeout) and then
// every forwarded message in store order.
func (s *server) stream(c *gin.Context) {
	sub, unsubscribe := s.d.Store.Subscribe(streamBuffer)
	defer unsubscribe()
	conn, err := websocket.Accept(c.Writer, c.Request, &websocket.AcceptOptions{OriginPatterns: s.originHosts})
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	ctx := conn.CloseRead(c.Request.Context())

	hold := time.NewTimer(s.d.StreamHoldTimeout)
	defer hold.Stop()
	holdC := hold.C
	for {
		// Done has priority over buffered messages: once the store dropped this client it gets
		// nothing more and reconnects for a fresh snapshot.
		select {
		case <-sub.Done:
			_ = conn.Close(websocket.StatusTryAgainLater, resyncReason)
			return
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-sub.Done:
			_ = conn.Close(websocket.StatusTryAgainLater, resyncReason)
			return
		case <-holdC:
			_ = conn.Close(websocket.StatusTryAgainLater, string(contracts.ReasonKeyStateUnavailable))
			return
		case msg := <-sub.C:
			select {
			case <-sub.Done:
				_ = conn.Close(websocket.StatusTryAgainLater, resyncReason)
				return
			default:
			}
			if holdC != nil {
				hold.Stop()
				holdC = nil
			}
			if err := s.write(ctx, conn, msg.Data); err != nil {
				s.d.Log.DebugContext(ctx, "stream write failed", "err", err)
				return
			}
		}
	}
}

func (s *server) write(ctx context.Context, conn *websocket.Conn, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, data)
}
