package relay

import (
	"log/slog"
	"sync"
	"time"
)

type denialLogKey struct {
	source string
	reason string
}

type denialLogRecord struct {
	lastLog    time.Time
	lastSeen   time.Time
	suppressed uint64
	timer      *time.Timer
}

type denialLogSuppressor struct {
	mu         sync.Mutex
	logger     *slog.Logger
	window     time.Duration
	maxRecords int
	now        func() time.Time
	records    map[denialLogKey]*denialLogRecord
}

func newDenialLogSuppressor(logger *slog.Logger, window time.Duration, maxRecords int) *denialLogSuppressor {
	return &denialLogSuppressor{
		logger:     logger,
		window:     window,
		maxRecords: maxRecords,
		now:        time.Now,
		records:    make(map[denialLogKey]*denialLogRecord),
	}
}

func (s *denialLogSuppressor) Warn(event, source, reason string, attributes ...any) {
	if source == "" {
		source = "unknown"
	}
	key := denialLogKey{source: source, reason: reason}
	now := s.now().UTC()

	s.mu.Lock()
	record := s.records[key]
	if record != nil && now.Sub(record.lastLog) < s.window {
		record.suppressed++
		record.lastSeen = now
		if record.timer == nil {
			lastLog := record.lastLog
			record.timer = time.AfterFunc(time.Until(record.lastLog.Add(s.window)), func() {
				s.flush(key, lastLog)
			})
		}
		s.mu.Unlock()
		return
	}
	if record == nil {
		if len(s.records) >= s.maxRecords {
			s.evictOldestLocked()
		}
		record = &denialLogRecord{}
		s.records[key] = record
	} else if record.timer != nil {
		record.timer.Stop()
		record.timer = nil
	}
	record.lastLog = now
	record.lastSeen = now
	record.suppressed = 0
	s.mu.Unlock()

	fields := []any{"event", event, "client_ip", source, "reason", reason}
	fields = append(fields, attributes...)
	s.logger.Warn("security request denied", fields...)
}

func (s *denialLogSuppressor) flush(key denialLogKey, lastLog time.Time) {
	s.mu.Lock()
	record := s.records[key]
	if record == nil || !record.lastLog.Equal(lastLog) {
		s.mu.Unlock()
		return
	}
	count := record.suppressed
	delete(s.records, key)
	s.mu.Unlock()
	if count == 0 {
		return
	}
	s.logger.Warn("repetitive security denials suppressed",
		"event", "security.denials.suppressed",
		"client_ip", key.source,
		"reason", key.reason,
		"suppressed_count", count,
	)
}

func (s *denialLogSuppressor) evictOldestLocked() {
	var oldestKey denialLogKey
	var oldestRecord *denialLogRecord
	for key, record := range s.records {
		if oldestRecord == nil || record.lastSeen.Before(oldestRecord.lastSeen) {
			oldestKey = key
			oldestRecord = record
		}
	}
	if oldestRecord != nil {
		if oldestRecord.timer != nil {
			oldestRecord.timer.Stop()
		}
		delete(s.records, oldestKey)
	}
}
