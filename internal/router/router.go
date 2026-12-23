package router

import (
	"context"
	"net/http"
	"time"

	"github.com/mostlygeek/llama-swap/internal/logmon"
	"github.com/mostlygeek/llama-swap/internal/process"
	"github.com/mostlygeek/llama-swap/internal/router/scheduler"
	"github.com/mostlygeek/llama-swap/internal/swaputil"
)

// Eviction describes what starting a model would stop right now. It is an
// alias for scheduler.Eviction so callers need not import the scheduler.
type Eviction = scheduler.Eviction

var (
	ErrNoRouterFound     = swaputil.ErrNoRouterFound
	ErrNoPeerModelFound  = swaputil.ErrNoPeerModelFound
	ErrNoLocalModelFound = swaputil.ErrNoLocalModelFound
)

type Router interface {
	// Shutdown blocks until the router has shutdown returning nil
	// when the router has shutdown successfully.
	//
	// timeout controls how long to wait for inflight requests to finish. After
	// the timeout all inflight requests will be cancelled.
	Shutdown(timeout time.Duration) error

	// ServeHTTP implements the http.Handler and requests coming in will
	// trigger any model swapping and routing logic.
	ServeHTTP(http.ResponseWriter, *http.Request)

	// Handles reports whether this router can serve requests for the given model.
	Handles(model string) bool
}

// PeerRouter is a Router that forwards to remote peers and reports the state
// of model discovery from their catalogs.
type PeerRouter interface {
	Router

	// CatalogStatus returns the discovery status of each peer with a
	// catalog, sorted by peer ID.
	CatalogStatus() []PeerCatalogStatus

	// RefreshCatalog fetches a peer's catalog now and waits for the result.
	// It reports false without fetching when the peer has no model
	// discovery, and returns ErrPeerNotFound for an unknown peer.
	RefreshCatalog(ctx context.Context, peerID string) (bool, error)

	// PeerStatus returns the last known running-state of every configured
	// peer model, keyed by FQN (e.g. "box2/qwen-image-2.1"). A missing key
	// means the probe has not yet observed that model; callers treat absence
	// as "stopped". The map is a copy, safe to retain.
	PeerStatus() map[string]string

	// RefreshPeerStatus probes each peer box's /running endpoint and updates
	// the cached state for every configured peer model. It returns true when
	// at least one model's state changed since the last probe. A peer that is
	// unreachable keeps its last known state rather than being reported as
	// stopped, so a transient network blip does not flicker the panel.
	RefreshPeerStatus() bool

	// RemoteUnload asks the remote box that serves model to stop it, hitting
	// the peer's /api/models/unload endpoint. Unloading a model that is not
	// loaded is a no-op upstream.
	RemoteUnload(model string) error
}

// LocalRouter is a Router backed by local processes whose state can be
// inspected and which can be individually stopped. Peer routers, which only
// forward to remote hosts, do not implement it.
type LocalRouter interface {
	Router

	// RunningModels returns the current state of every process that is not
	// stopped or shut down, keyed by model ID.
	RunningModels() map[string]process.ProcessState

	// RunningStatus is RunningModels with each model's ready time, read
	// together with its state so the two never disagree.
	RunningStatus() map[string]process.Status

	// Unload stops the named models, or every running model when none are
	// named. It blocks until each targeted process has stopped. A timeout <= 0
	// gives each process its configured unloadTimeout to stop gracefully:
	// models sharing a timeout stop in parallel, smaller timeouts before
	// larger ones. A positive timeout overrides the configured values for
	// every target.
	Unload(timeout time.Duration, models ...string)

	// ProcessLogger returns the log monitor for the named model's process.
	// modelID must be a real (non-alias) config key. Returns false when the
	// model is not known to this router.
	ProcessLogger(modelID string) (*logmon.Monitor, bool)

	// SetPeerProvider wires the peer router's status, refresh, and unload
	// callbacks into this router so peer models participate in the matrix as
	// first-class citizens: their running state is folded into RunningModels,
	// an empty status cache triggers a synchronous probe (so eviction decisions
	// never run on a stale/empty 5-second-poll cache), and evicting one unloads
	// it on the remote box. Pass nil for a no-op (no peers).
	SetPeerProvider(status func() map[string]string, refresh func() bool, unload func(fqn string) error, fqnSet map[string]bool)

	// EvictForPeer runs this router's eviction logic for a peer model FQN,
	// stopping the local models it conflicts with. A peer model is served by
	// the peer router, but requesting it must still drive the local router's
	// matrix eviction (e.g. a peer image model unloads a 2-node cluster that
	// shares the peer box's GPU). The peer model itself is never stopped here.
	// Implementations that do not model peer conflicts (group router) are no-ops.
	EvictForPeer(fqn string)

	// Evictions reports, for each target, the models that would be stopped
	// to start it, their total evict_cost, and the target's state, using the
	// scheduler's live view including swaps it has committed to. Targets this
	// router does not handle are omitted. It never starts or stops anything.
	// ctx bounds the wait for the router's run loop.
	Evictions(ctx context.Context, targets ...string) (map[string]Eviction, error)

	// SetStartGate installs a check that runs before the router starts any
	// process. While it returns an error for a model that model does not start,
	// and the requests that needed it get that error.
	SetStartGate(gate func(modelID string) error)
}
