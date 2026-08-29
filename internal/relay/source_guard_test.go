package relay

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSourceGuardRollingWindowAndCanonicalAddresses(t *testing.T) {
	guard, err := newSourceGuard(2, time.Minute, time.Hour, 8)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 8, 29, 12, 0, 0, 0, time.UTC)
	guard.now = func() time.Time { return now }

	if err := guard.allowCreate("::ffff:192.0.2.10"); err != nil {
		t.Fatal(err)
	}
	if err := guard.allowCreate("192.0.2.10"); err != nil {
		t.Fatal(err)
	}
	if err := guard.allowCreate("192.0.2.10"); !errors.Is(err, ErrSourceRateLimit) {
		t.Fatalf("third attempt error = %v, want rate limit", err)
	}
	if err := guard.allowCreate("192.0.2.11"); err != nil {
		t.Fatalf("independent source error = %v", err)
	}

	now = now.Add(time.Minute)
	if err := guard.allowCreate("192.0.2.10"); err != nil {
		t.Fatalf("attempt at window boundary = %v", err)
	}
}

func TestSourceGuardConcurrentBurstAdmitsExactLimit(t *testing.T) {
	guard, err := newSourceGuard(5, time.Minute, time.Hour, 32)
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int32
	var group sync.WaitGroup
	errorsFound := make(chan error, 20)
	for range 20 {
		group.Add(1)
		go func() {
			defer group.Done()
			if allowErr := guard.allowCreate("192.0.2.50"); allowErr == nil {
				accepted.Add(1)
			} else if !errors.Is(allowErr, ErrSourceRateLimit) {
				errorsFound <- allowErr
			}
		}()
	}
	group.Wait()
	close(errorsFound)
	for allowErr := range errorsFound {
		t.Fatalf("unexpected admission error: %v", allowErr)
	}
	if got := accepted.Load(); got != 5 {
		t.Fatalf("concurrent accepted count = %d, want 5", got)
	}
}

func TestSourceGuardBlockExpiryAndBoundedRecords(t *testing.T) {
	guard, err := newSourceGuard(1, time.Minute, time.Hour, 2)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 8, 29, 12, 0, 0, 0, time.UTC)
	guard.now = func() time.Time { return now }

	if err := guard.allowCreate("192.0.2.1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := guard.block("192.0.2.1"); !ok {
		t.Fatal("block was not recorded")
	}
	if err := guard.allowCreate("192.0.2.1"); !errors.Is(err, ErrSourceBlocked) {
		t.Fatalf("blocked source error = %v", err)
	}
	if err := guard.allowCreate("192.0.2.2"); err != nil {
		t.Fatal(err)
	}
	if err := guard.allowCreate("192.0.2.3"); !errors.Is(err, ErrSourceGuardLimit) {
		t.Fatalf("full guard error = %v", err)
	}

	now = now.Add(time.Hour)
	if err := guard.allowCreate("192.0.2.1"); err != nil {
		t.Fatalf("source remained blocked after expiry: %v", err)
	}
	if err := guard.allowCreate("192.0.2.3"); err != nil {
		t.Fatalf("expired source records were not cleaned: %v", err)
	}
}

func TestSourceGuardSaturationPreservesLiveRecords(t *testing.T) {
	guard, err := newSourceGuard(1, time.Minute, time.Hour, 2)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 8, 29, 12, 0, 0, 0, time.UTC)
	guard.now = func() time.Time { return now }

	for _, source := range []string{"192.0.2.1", "192.0.2.2"} {
		if err := guard.allowCreate(source); err != nil {
			t.Fatal(err)
		}
	}
	if until, stored := guard.block("192.0.2.3"); stored || !until.Equal(now.Add(time.Hour)) {
		t.Fatalf("saturated block = %v, %t; want fail-closed deadline without eviction", until, stored)
	}
	for _, source := range []string{"192.0.2.1", "192.0.2.2"} {
		if err := guard.allowCreate(source); !errors.Is(err, ErrSourceRateLimit) {
			t.Fatalf("live history for %s was evicted: %v", source, err)
		}
	}
	if err := guard.allowCreate("192.0.2.3"); !errors.Is(err, ErrSourceGuardLimit) {
		t.Fatalf("unknown source on saturated table error = %v, want fail closed", err)
	}
	now = now.Add(2 * time.Minute)
	if err := guard.allowCreate("192.0.2.3"); !errors.Is(err, ErrSourceGuardLimit) {
		t.Fatalf("overflow cooldown did not remain fail closed after histories expired: %v", err)
	}
	now = now.Add(time.Hour)
	if err := guard.allowCreate("192.0.2.3"); err != nil {
		t.Fatalf("overflow cooldown did not expire: %v", err)
	}
}

func TestSourceGuardValidationAndDisabledLimit(t *testing.T) {
	if _, err := newSourceGuard(1, 0, time.Hour, 8); err == nil {
		t.Fatal("enabled rate limit accepted a zero window")
	}
	guard, err := newSourceGuard(0, 0, 0, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.allowCreate("not-an-ip"); err != nil {
		t.Fatalf("disabled guard parsed source IP: %v", err)
	}
	if _, ok := guard.block("192.0.2.9"); ok {
		t.Fatal("zero block duration unexpectedly recorded a block")
	}

	blockedGuard, err := newSourceGuard(0, 0, time.Hour, 8)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := blockedGuard.block("192.0.2.9"); !ok {
		t.Fatal("disabled rate limit prevented source cooldown")
	}
	if err := blockedGuard.allowCreate("192.0.2.9"); !errors.Is(err, ErrSourceBlocked) {
		t.Fatalf("blocked source with rate limit disabled error = %v", err)
	}
	saturatedGuard, err := newSourceGuard(0, 0, time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := saturatedGuard.block("192.0.2.20"); !ok {
		t.Fatal("block-only guard did not fill its bounded table")
	}
	if _, ok := saturatedGuard.block("192.0.2.21"); ok {
		t.Fatal("saturated block-only guard evicted a live cooldown")
	}
	if err := saturatedGuard.allowCreate("192.0.2.21"); !errors.Is(err, ErrSourceGuardLimit) {
		t.Fatalf("saturated block-only guard did not fail closed: %v", err)
	}
	if _, err := canonicalSourceIP("fe80::1%attacker-controlled-zone"); err == nil {
		t.Fatal("zone-scoped source identity was accepted")
	}
}
