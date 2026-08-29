package relay

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestDenialLogSuppressionAndSummary(t *testing.T) {
	var output lockedBuffer
	logger := slog.New(slog.NewTextHandler(&output, nil))
	suppressor := newDenialLogSuppressor(logger, 20*time.Millisecond, 2)

	suppressor.Warn("authentication.failed", "192.0.2.1", "invalid credential", "rpc", "Listen")
	suppressor.Warn("authentication.failed", "192.0.2.1", "invalid credential", "rpc", "Listen")
	suppressor.Warn("authentication.failed", "192.0.2.1", "invalid credential", "rpc", "Listen")

	eventually(t, time.Second, func() bool {
		return strings.Contains(output.String(), "suppressed_count=2")
	})
	text := output.String()
	if count := strings.Count(text, "event=authentication.failed"); count != 1 {
		t.Fatalf("authentication denial log count = %d, output = %q", count, text)
	}
	if !strings.Contains(text, "event=security.denials.suppressed") {
		t.Fatalf("missing suppression summary: %q", text)
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	bytes.Buffer
}

func (b *lockedBuffer) Write(value []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.Write(value)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.String()
}
