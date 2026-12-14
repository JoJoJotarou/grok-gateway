package quota

import (
	"context"
	"math"
	"sync"
	"time"
)

const (
	maxTokens          = 2.0
	refillIntervalSec  = 300.0 // 1.0 token per 300 seconds (5 minutes)
	cacheTTL           = 60 * time.Second
	penaltyResetWindow = 10 * time.Minute
	maxPenaltyLevel    = 3
)

var penaltyCooldowns = [...]time.Duration{
	0,
	60 * time.Second,  // Level 1: 1 min
	180 * time.Second, // Level 2: 3 min
	600 * time.Second, // Level 3: 10 min cap
}

// FetchFunc fetches fresh sanitized quota windows from upstream.
type FetchFunc func(ctx context.Context) ([]Window, error)

// Result describes the outcome of a quota lookup via the rate-limited cache.
type Result struct {
	Windows       []Window
	Source        string // "live" | "cache"
	FetchedAt     int64
	Locked        bool
	RetryAfterSec int64
	UpstreamError string
}

// LimiterState exposes a sanitized operational snapshot for /api/admin/status.
type LimiterState struct {
	Tokens        float64 `json:"tokens"`
	Locked        bool    `json:"locked"`
	RetryAfterSec int64   `json:"retry_after_sec"`
	PenaltyLevel  int     `json:"penalty_level"`
	FetchedAt     int64   `json:"fetched_at"`
	LastError     string  `json:"last_error,omitempty"`
}

type inFlightCall struct {
	done    chan struct{}
	windows []Window
	err     error
}

// Limiter implements the global "loose-then-tight" anti-abuse state machine with
// unlock token replenishment and singleflight deduplication.
type Limiter struct {
	fetch FetchFunc
	now   func() time.Time

	mu             sync.Mutex
	tokens         float64
	lastRefillAt   time.Time
	lockedUntil    time.Time
	lastUnlockAt   time.Time
	penaltyLevel   int
	cachedSnapshot []Window
	fetchedAt      time.Time
	lastError      string
	inFlight       *inFlightCall
}

// NewLimiter constructs a Limiter with full initial tokens (2.0).
func NewLimiter(fetch FetchFunc, clock func() time.Time) *Limiter {
	if clock == nil {
		clock = time.Now
	}
	return &Limiter{
		fetch:        fetch,
		now:          clock,
		tokens:       maxTokens,
		lastRefillAt: clock(),
	}
}

// Get retrieves quota windows respecting the 60s normal cache, token bucket,
// escalating lockouts, unlock replenishment, and singleflight upstream protection.
func (l *Limiter) Get(ctx context.Context, refresh bool) Result {
	now := l.now()

	l.mu.Lock()

	// 1. Normal page load (refresh=false): serve fresh cache (<60s) without spending tokens.
	if !refresh && !l.fetchedAt.IsZero() && now.Sub(l.fetchedAt) < cacheTTL {
		res := l.snapshotResultLocked(now, "cache", "")
		l.mu.Unlock()
		return res
	}

	// 2. Currently inside cooldown lock: NEVER touch upstream.
	if !l.lockedUntil.IsZero() && now.Before(l.lockedUntil) {
		if refresh {
			if l.penaltyLevel < maxPenaltyLevel {
				l.penaltyLevel++
			}
			l.lockedUntil = now.Add(penaltyCooldowns[l.penaltyLevel])
		}
		res := l.snapshotResultLocked(now, "cache", "")
		l.mu.Unlock()
		return res
	}

	// 3. Not locked: settle unlock transition, penalty decay, and natural token refill.
	l.settleUnlockedLocked(now)

	// Attach to an already running upstream fetch (singleflight) to prevent thundering herds.
	if call := l.inFlight; call != nil {
		l.mu.Unlock()
		return l.awaitInFlight(ctx, call)
	}

	// 4. Token check: "loose" when tokens >= 1.0, "tight" when exhausted.
	if l.tokens < 1.0 {
		if l.penaltyLevel < maxPenaltyLevel {
			l.penaltyLevel++
		}
		l.lockedUntil = now.Add(penaltyCooldowns[l.penaltyLevel])
		res := l.snapshotResultLocked(now, "cache", "")
		l.mu.Unlock()
		return res
	}

	// Deduct token, start singleflight, and release mutex before network I/O.
	l.tokens = math.Max(0, l.tokens-1.0)
	l.lastRefillAt = now
	call := &inFlightCall{done: make(chan struct{})}
	l.inFlight = call
	l.mu.Unlock()

	windows, err := l.fetch(ctx)

	finishNow := l.now()
	l.mu.Lock()
	call.windows = cloneWindows(windows)
	call.err = err
	if err == nil {
		l.cachedSnapshot = cloneWindows(windows)
		l.fetchedAt = finishNow
		l.lastError = ""
	} else {
		l.lastError = err.Error()
	}
	l.inFlight = nil
	close(call.done)

	var res Result
	if err == nil {
		res = l.snapshotResultLocked(finishNow, "live", "")
	} else {
		res = l.snapshotResultLocked(finishNow, "cache", err.Error())
	}
	l.mu.Unlock()
	return res
}

func (l *Limiter) awaitInFlight(ctx context.Context, call *inFlightCall) Result {
	select {
	case <-call.done:
		l.mu.Lock()
		defer l.mu.Unlock()
		now := l.now()
		if call.err != nil {
			return l.snapshotResultLocked(now, "cache", call.err.Error())
		}
		return l.snapshotResultLocked(now, "live", "")
	case <-ctx.Done():
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.snapshotResultLocked(l.now(), "cache", ctx.Err().Error())
	}
}

func (l *Limiter) settleUnlockedLocked(now time.Time) {
	if !l.lockedUntil.IsZero() && !now.Before(l.lockedUntil) {
		// Transition from locked -> unlocked: replenish 1.0 token so waiting out cooldown
		// grants one clean refresh instead of triggering an immediate second lockout.
		l.lastUnlockAt = l.lockedUntil
		l.lockedUntil = time.Time{}
		if l.tokens < 1.0 {
			l.tokens = 1.0
		}
		l.lastRefillAt = now
	}

	if l.penaltyLevel > 0 && !l.lastUnlockAt.IsZero() && now.Sub(l.lastUnlockAt) >= penaltyResetWindow {
		l.penaltyLevel = 0
		l.lastUnlockAt = time.Time{}
	}

	if elapsed := now.Sub(l.lastRefillAt).Seconds(); elapsed > 0 {
		l.tokens = math.Min(maxTokens, l.tokens+elapsed/refillIntervalSec)
		l.lastRefillAt = now
	}
}

func (l *Limiter) snapshotResultLocked(now time.Time, source, upstreamErr string) Result {
	locked := !l.lockedUntil.IsZero() && now.Before(l.lockedUntil)
	var retryAfter int64
	if locked {
		retryAfter = int64(math.Ceil(l.lockedUntil.Sub(now).Seconds()))
		if retryAfter < 1 {
			retryAfter = 1
		}
	}
	var fetchedUnix int64
	if !l.fetchedAt.IsZero() {
		fetchedUnix = l.fetchedAt.Unix()
	}
	if upstreamErr == "" && len(l.cachedSnapshot) == 0 && l.lastError != "" {
		upstreamErr = l.lastError
	}
	return Result{
		Windows:       cloneWindows(l.cachedSnapshot),
		Source:        source,
		FetchedAt:     fetchedUnix,
		Locked:        locked,
		RetryAfterSec: retryAfter,
		UpstreamError: upstreamErr,
	}
}

// ForceRefresh performs an admin-initiated live quota fetch bypassing cooldown locks and
// token bucket consumption, while keeping singleflight deduplication intact.
func (l *Limiter) ForceRefresh(ctx context.Context) Result {
	l.mu.Lock()
	if call := l.inFlight; call != nil {
		l.mu.Unlock()
		return l.awaitInFlight(ctx, call)
	}
	call := &inFlightCall{done: make(chan struct{})}
	l.inFlight = call
	l.mu.Unlock()

	windows, err := l.fetch(ctx)

	finishNow := l.now()
	l.mu.Lock()
	call.windows = cloneWindows(windows)
	call.err = err
	if err == nil {
		l.cachedSnapshot = cloneWindows(windows)
		l.fetchedAt = finishNow
		l.lastError = ""
	} else {
		l.lastError = err.Error()
	}
	l.inFlight = nil
	close(call.done)

	var res Result
	if err == nil {
		res = l.snapshotResultLocked(finishNow, "live", "")
	} else {
		res = l.snapshotResultLocked(finishNow, "cache", err.Error())
	}
	l.mu.Unlock()
	return res
}

// ResetCooldown clears any active anti-abuse lockout, resets penalty level to 0,
// and restores tokens to full capacity (admin recovery action).
func (l *Limiter) ResetCooldown() {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.lockedUntil = time.Time{}
	l.lastUnlockAt = time.Time{}
	l.penaltyLevel = 0
	l.tokens = maxTokens
	l.lastRefillAt = now
}

// Snapshot returns the currently cached quota windows without touching upstream or tokens.
func (l *Limiter) Snapshot() Result {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.snapshotResultLocked(l.now(), "cache", "")
}

// State returns current limiter diagnostics for /api/admin/status.
func (l *Limiter) State() LimiterState {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if l.lockedUntil.IsZero() || !now.Before(l.lockedUntil) {
		l.settleUnlockedLocked(now)
	}
	locked := !l.lockedUntil.IsZero() && now.Before(l.lockedUntil)
	var retryAfter int64
	if locked {
		retryAfter = int64(math.Ceil(l.lockedUntil.Sub(now).Seconds()))
		if retryAfter < 1 {
			retryAfter = 1
		}
	}
	var fetchedUnix int64
	if !l.fetchedAt.IsZero() {
		fetchedUnix = l.fetchedAt.Unix()
	}
	return LimiterState{
		Tokens:        math.Round(l.tokens*100) / 100,
		Locked:        locked,
		RetryAfterSec: retryAfter,
		PenaltyLevel:  l.penaltyLevel,
		FetchedAt:     fetchedUnix,
		LastError:     l.lastError,
	}
}

func cloneWindows(src []Window) []Window {
	if len(src) == 0 {
		return []Window{}
	}
	dst := make([]Window, len(src))
	copy(dst, src)
	return dst
}
