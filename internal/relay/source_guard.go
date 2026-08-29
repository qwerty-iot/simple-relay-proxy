package relay

import (
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"time"
)

var (
	ErrSourceRateLimit  = errors.New("session creation rate limit reached")
	ErrSourceBlocked    = errors.New("source is temporarily blocked")
	ErrSourceGuardLimit = errors.New("source admission table is full")
)

type sourceAdmissionError struct {
	kind       error
	retryAfter time.Duration
}

func (e *sourceAdmissionError) Error() string {
	return e.kind.Error()
}

func (e *sourceAdmissionError) Unwrap() error {
	return e.kind
}

func (e *sourceAdmissionError) RetryAfter() time.Duration {
	return e.retryAfter
}

type sourceRecord struct {
	attempts     []time.Time
	blockedUntil time.Time
	lastSeen     time.Time
}

type sourceGuard struct {
	mu             sync.Mutex
	createLimit    int
	createWindow   time.Duration
	blockDuration  time.Duration
	maxRecords     int
	now            func() time.Time
	records        map[netip.Addr]*sourceRecord
	checks         uint64
	saturatedUntil time.Time
}

func newSourceGuard(createLimit int, createWindow, blockDuration time.Duration, maxRecords int) (*sourceGuard, error) {
	if createLimit < 0 || createWindow < 0 || blockDuration < 0 || maxRecords <= 0 {
		return nil, errors.New("source admission settings are invalid")
	}
	if createLimit > 0 && createWindow == 0 {
		return nil, errors.New("session creation window must be positive when rate limiting is enabled")
	}
	return &sourceGuard{
		createLimit:   createLimit,
		createWindow:  createWindow,
		blockDuration: blockDuration,
		maxRecords:    maxRecords,
		now:           time.Now,
		records:       make(map[netip.Addr]*sourceRecord),
	}, nil
}

func canonicalSourceIP(value string) (netip.Addr, error) {
	address, err := netip.ParseAddr(value)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("invalid source IP %q: %w", value, err)
	}
	if address.Zone() != "" {
		return netip.Addr{}, fmt.Errorf("invalid source IP %q: IPv6 zones are not allowed", value)
	}
	return address.Unmap(), nil
}

func (g *sourceGuard) allowCreate(value string) error {
	if value == "" || (g.createLimit == 0 && g.blockDuration == 0) {
		return nil
	}
	address, err := canonicalSourceIP(value)
	if err != nil {
		return err
	}

	now := g.now().UTC()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checks++
	if g.checks%256 == 0 {
		g.cleanupLocked(now)
	}

	record := g.records[address]
	if record == nil {
		if now.Before(g.saturatedUntil) {
			return &sourceAdmissionError{kind: ErrSourceGuardLimit, retryAfter: g.saturatedUntil.Sub(now)}
		}
		if len(g.records) >= g.maxRecords {
			g.cleanupLocked(now)
		}
		if len(g.records) >= g.maxRecords {
			retryAfter := g.createWindow
			if retryAfter == 0 {
				retryAfter = g.blockDuration
			}
			return &sourceAdmissionError{kind: ErrSourceGuardLimit, retryAfter: retryAfter}
		}
		if g.createLimit == 0 {
			return nil
		}
		record = &sourceRecord{}
		g.records[address] = record
	}
	record.lastSeen = now
	if now.Before(record.blockedUntil) {
		return &sourceAdmissionError{kind: ErrSourceBlocked, retryAfter: record.blockedUntil.Sub(now)}
	}
	record.blockedUntil = time.Time{}
	if g.createLimit == 0 {
		if len(record.attempts) == 0 {
			delete(g.records, address)
		}
		return nil
	}
	record.attempts = trimAttempts(record.attempts, now.Add(-g.createWindow))
	if len(record.attempts) >= g.createLimit {
		retryAfter := record.attempts[0].Add(g.createWindow).Sub(now)
		if retryAfter < 0 {
			retryAfter = 0
		}
		return &sourceAdmissionError{kind: ErrSourceRateLimit, retryAfter: retryAfter}
	}
	record.attempts = append(record.attempts, now)
	return nil
}

func (g *sourceGuard) block(value string) (time.Time, bool) {
	if value == "" || g.blockDuration == 0 {
		return time.Time{}, false
	}
	address, err := canonicalSourceIP(value)
	if err != nil {
		return time.Time{}, false
	}
	now := g.now().UTC()
	until := now.Add(g.blockDuration)

	g.mu.Lock()
	defer g.mu.Unlock()
	record := g.records[address]
	if record == nil {
		if len(g.records) >= g.maxRecords {
			g.cleanupLocked(now)
		}
		if len(g.records) >= g.maxRecords {
			// Preserve every live admission history and cooldown. An unknown
			// source remains fail-closed through allowCreate while the table is
			// saturated instead of gaining a bypass by evicting another source.
			if until.After(g.saturatedUntil) {
				g.saturatedUntil = until
			}
			return until, false
		}
		record = &sourceRecord{}
		g.records[address] = record
	}
	if until.After(record.blockedUntil) {
		record.blockedUntil = until
	}
	record.lastSeen = now
	return record.blockedUntil, true
}

func (g *sourceGuard) cleanupLocked(now time.Time) {
	if !now.Before(g.saturatedUntil) {
		g.saturatedUntil = time.Time{}
	}
	cutoff := now.Add(-g.createWindow)
	for address, record := range g.records {
		record.attempts = trimAttempts(record.attempts, cutoff)
		if !now.Before(record.blockedUntil) && len(record.attempts) == 0 {
			delete(g.records, address)
		}
	}
}

func trimAttempts(attempts []time.Time, cutoff time.Time) []time.Time {
	first := 0
	for first < len(attempts) && !attempts[first].After(cutoff) {
		first++
	}
	if first == len(attempts) {
		return nil
	}
	return attempts[first:]
}
