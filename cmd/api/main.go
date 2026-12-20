// Command api serves the MRT Jakarta Bundaran HI simulation state over REST and WebSocket.
// Concept/demo — not an official MRT Jakarta product. All operational data is simulated.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mrt3d-sim/api/internal/amqpio"
	"github.com/mrt3d-sim/api/internal/auth"
	"github.com/mrt3d-sim/api/internal/config"
	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/control"
	"github.com/mrt3d-sim/api/internal/db"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/history"
	"github.com/mrt3d-sim/api/internal/httpapi"
	"github.com/mrt3d-sim/api/internal/logging"
	"github.com/mrt3d-sim/api/internal/refdata"
	"github.com/mrt3d-sim/api/internal/replay"
	"github.com/mrt3d-sim/api/internal/state"
)

const (
	shutdownTimeout = 5 * time.Second
	// readTimeout covers headers and body; net/http lifts it when the body is read and for the WebSocket.
	readTimeout = 5 * time.Second
	// idleTimeout is for keep-alive; without it readTimeout would count there too.
	idleTimeout      = 2 * time.Minute
	checkTimeout     = 2 * time.Second
	dbStartTimeout   = 30 * time.Second
	gapWarnAfter     = 5 * time.Second
	gapWatchInterval = time.Second
	// userEventsExchange is fixed by the contract of auth.
	userEventsExchange = "mrt3d.auth"
)

func main() {
	log := logging.New(os.Stdout)
	cfg, err := config.Load(os.Args[1:], os.Getenv)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Error("invalid configuration", "err", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err = run(ctx, cfg, log)
	stop()
	if err != nil {
		log.Error("api stopped", "err", err)
		os.Exit(1)
	}
}

// run serves until ctx ends, then shuts down gracefully. Live mode consumes RabbitMQ events and
// forwards control commands; replay mode (cfg.ReplayFixture) plays the fixture once and keeps
// serving the last state.
func run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	gin.SetMode(gin.ReleaseMode)
	replayMode := cfg.ReplayFixture != ""

	seed, err := refdata.LoadSeed()
	if err != nil {
		return fmt.Errorf("load reference seed: %w", err)
	}

	store := state.NewStore()
	checks := map[string]func(context.Context) contracts.ReadinessCheck{
		"snapshot": httpapi.SnapshotCheck(store),
	}

	var repo refdata.Repository
	if !replayMode || cfg.PostgresDSN != "" {
		pool, err := openDB(ctx, cfg.PostgresDSN, seed)
		if err != nil {
			return err
		}
		defer pool.Close()
		dbRepo := db.NewRepo(pool)
		repo = dbRepo
		checks["postgres"] = func(ctx context.Context) contracts.ReadinessCheck {
			ctx, cancel := context.WithTimeout(ctx, checkTimeout)
			defer cancel()
			if dbRepo.Ping(ctx) != nil {
				return contracts.ReadinessCheckFail
			}
			return contracts.ReadinessCheckOk
		}
	} else {
		repo = refdata.NewMemory(seed)
	}

	recCtx, stopRec := context.WithCancel(context.Background())
	defer stopRec()
	rec := history.New(repo, time.Now, log)
	store.OnApplied(rec.Observe)
	recDone := make(chan struct{})
	go func() {
		defer close(recDone)
		_ = rec.Run(recCtx)
	}()
	defer func() {
		stopRec()
		<-recDone
	}()

	workCtx, stopWork := context.WithCancel(ctx)
	defer stopWork()
	var workers sync.WaitGroup
	fatal := make(chan error, 1)
	apply := func(ev events.Event) {
		switch out := store.Apply(ev); out {
		case state.Gap, state.Restarted:
			log.Warn("stream cache reset", "outcome", out.String(), "seq", ev.Seq)
		}
	}

	var ctrl control.Controller
	var verifier *auth.Verifier
	if replayMode {
		ctrl = control.Replay{}
		log.Info("replay mode", "fixture", cfg.ReplayFixture, "speed", cfg.ReplaySpeed)
		workers.Go(func() {
			err := replay.Run(workCtx, replay.Options{Path: cfg.ReplayFixture, Speed: cfg.ReplaySpeed}, apply)
			if err != nil {
				fatal <- fmt.Errorf("replay: %w", err)
				return
			}
			if workCtx.Err() == nil {
				log.Info("replay reached end of fixture; serving last state")
			}
		})
	} else {
		if cfg.AuthIssuer == "" || cfg.AuthJWKSURL == "" {
			log.Warn("AUTH_ISSUER or AUTH_JWKS_URL is empty; every control answers 503")
		} else if verifier, err = auth.New(workCtx, cfg.AuthIssuer, cfg.AuthJWKSURL, log); err != nil {
			return err
		}
		conn := amqpio.Dial(workCtx, cfg.AMQPURL, log)
		rpc := amqpio.NewRPC(conn, cfg.CommandQueue, 0, log)
		defer func() {
			rpc.Close()
			_ = conn.Close()
		}()
		ctrl = rpc
		checks["rabbitmq"] = func(context.Context) contracts.ReadinessCheck {
			if conn.Healthy() {
				return contracts.ReadinessCheckOk
			}
			return contracts.ReadinessCheckFail
		}
		workers.Go(func() {
			if err := amqpio.ConsumeEvents(workCtx, conn, cfg.EventsExchange, apply); err != nil {
				fatal <- fmt.Errorf("consume events: %w", err)
			}
		})
		if verifier != nil {
			workers.Go(func() {
				if err := amqpio.ConsumeUserEvents(workCtx, conn, userEventsExchange, verifier.ApplyEvent); err != nil {
					log.Error("account events stopped", "err", err)
				}
			})
		}
	}

	// Registered after the broker defers, so workers stop before the RPC and connection close.
	defer func() {
		stopWork()
		workers.Wait()
	}()

	watch := newGapWatch(store, log, time.Now)
	workers.Go(func() {
		t := time.NewTicker(gapWatchInterval)
		defer t.Stop()
		for {
			select {
			case <-workCtx.Done():
				return
			case <-t.C:
				watch.check()
			}
		}
	})

	router, err := httpapi.NewRouter(httpapi.Deps{
		Store: store, Repo: repo, Control: ctrl, Auth: verifier,
		Ready:          httpapi.Readiness(checks),
		AllowedOrigins: cfg.AllowedOrigins,
		ControlOrigins: cfg.ControlOrigins,
		Log:            log,
	})
	if err != nil {
		return err
	}
	return serve(ctx, cfg.Port, router, fatal, log)
}

// serve runs the HTTP server until ctx ends or a worker fails. Hijacked WebSocket connections
// are not tracked by Shutdown; their request contexts derive from a base context that is
// cancelled after Shutdown, so stream handlers return.
func serve(ctx context.Context, port int, h http.Handler, fatal <-chan error, log *slog.Logger) error {
	ln, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(port)))
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	srv := &http.Server{
		Handler:     h,
		ErrorLog:    slog.NewLogLogger(log.Handler(), slog.LevelError),
		ReadTimeout: readTimeout,
		IdleTimeout: idleTimeout,
		BaseContext: func(net.Listener) context.Context { return baseCtx },
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	log.Info("api listening", "port", ln.Addr().(*net.TCPAddr).Port)

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-fatal:
	case err := <-served:
		return fmt.Errorf("serve: %w", err)
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		log.Warn("graceful shutdown incomplete", "err", err)
		_ = srv.Close()
	}
	cancelBase()
	if err := <-served; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return errors.Join(runErr, fmt.Errorf("serve: %w", err))
	}
	return runErr
}

// openDB connects, migrates and upserts the cited reference seed.
func openDB(ctx context.Context, dsn string, seed refdata.Seed) (*pgxpool.Pool, error) {
	ctx, cancel := context.WithTimeout(ctx, dbStartTimeout)
	defer cancel()
	pool, err := db.Open(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	if err := db.Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate postgres: %w", err)
	}
	if err := db.SeedReference(ctx, pool, seed); err != nil {
		pool.Close()
		return nil, fmt.Errorf("seed postgres: %w", err)
	}
	return pool, nil
}

// gapWatch logs once per unavailable period when no snapshot arrived within gapWarnAfter
// (owner decision 2); readiness stays 503 meanwhile.
type gapWatch struct {
	store   *state.Store
	log     *slog.Logger
	now     func() time.Time
	startup time.Time
	warned  time.Time
}

func newGapWatch(store *state.Store, log *slog.Logger, now func() time.Time) *gapWatch {
	return &gapWatch{store: store, log: log, now: now, startup: store.UnavailableSince()}
}

func (w *gapWatch) check() {
	since := w.store.UnavailableSince()
	if since.IsZero() || since.Equal(w.warned) || w.now().Sub(since) <= gapWarnAfter {
		return
	}
	w.warned = since
	if since.Equal(w.startup) {
		w.log.Warn("no snapshot within 5s after startup")
		return
	}
	w.log.Warn("no snapshot within 5s after seq gap", "unavailable_since", since)
}
