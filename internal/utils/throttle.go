// Package utils provides rate-limited logging and generic throttling.
// Mirrors rpcstream/utils/throttle.py ThrottledLogger (token-bucket style).
package utils

import (
	"sync"
	"time"

	"github.com/chainlake/rpcstream/internal/logger"
)

// ThrottledLogger wraps a Logger and rate-limits repetitive log lines by
// (level, message). Mirrors Python's ThrottledLogger.
type ThrottledLogger struct {
	wrapped         *logger.Logger
	minSpacing      time.Duration
	summaryInterval time.Duration
	mu              sync.Mutex
	buckets         map[string]*bucket
}

type bucket struct {
	lastEmit    time.Time
	suppressed  int
	lastSummary time.Time
}

// NewThrottledLogger creates a ThrottledLogger.
func NewThrottledLogger(wrapped *logger.Logger, maxPerSec float64, summaryIntervalSec float64) *ThrottledLogger {
	if maxPerSec < 0.1 {
		maxPerSec = 0.1
	}
	minSpacing := time.Duration(float64(time.Second) / maxPerSec)
	if summaryIntervalSec <= 0 {
		summaryIntervalSec = 10
	}
	return &ThrottledLogger{
		wrapped:         wrapped,
		minSpacing:      minSpacing,
		summaryInterval: time.Duration(summaryIntervalSec * float64(time.Second)),
		buckets:         make(map[string]*bucket),
	}
}

func bucketKey(level, message string) string { return level + "\x00" + message }

func (t *ThrottledLogger) check(level, message string) bool {
	now := time.Now()
	key := bucketKey(level, message)
	t.mu.Lock()
	defer t.mu.Unlock()
	b, ok := t.buckets[key]
	if !ok {
		t.buckets[key] = &bucket{lastEmit: now, lastSummary: now}
		return true
	}
	// Emit summary if suppressed and interval elapsed.
	if b.suppressed > 0 && now.Sub(b.lastSummary) >= t.summaryInterval {
		// Emit at debug level to avoid polluting info logs (mirrors Python).
		t.wrapped.Debug("log.throttled_summary",
			"throttled_level", level,
			"throttled_message", message,
			"suppressed", b.suppressed,
		)
		b.suppressed = 0
		b.lastSummary = now
	}
	if now.Sub(b.lastEmit) >= t.minSpacing {
		b.lastEmit = now
		return true
	}
	b.suppressed++
	return false
}

// Debug logs at debug level with throttling.
func (t *ThrottledLogger) Debug(message string, kv ...any) {
	if t.check("debug", message) {
		t.wrapped.Debug(message, kv...)
	}
}

// Info logs at info level with throttling.
func (t *ThrottledLogger) Info(message string, kv ...any) {
	if t.check("info", message) {
		t.wrapped.Info(message, kv...)
	}
}

// Warn logs at warn level with throttling.
func (t *ThrottledLogger) Warn(message string, kv ...any) {
	if t.check("warn", message) {
		t.wrapped.Warn(message, kv...)
	}
}

// Error logs at error level with throttling.
func (t *ThrottledLogger) Error(message string, kv ...any) {
	if t.check("error", message) {
		t.wrapped.Error(message, kv...)
	}
}

// Suppressed returns the count of currently suppressed messages for a key (for testing).
func (t *ThrottledLogger) Suppressed(level, message string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if b, ok := t.buckets[bucketKey(level, message)]; ok {
		return b.suppressed
	}
	return 0
}

// Limiter is a simple token-bucket rate limiter.
type Limiter struct {
	mu       sync.Mutex
	rate     float64 // tokens per second
	burst    int
	tokens   float64
	lastFill time.Time
}

// NewLimiter creates a token-bucket limiter. rate is tokens/sec, burst is max bucket size.
func NewLimiter(rate float64, burst int) *Limiter {
	if rate <= 0 {
		rate = 1
	}
	if burst <= 0 {
		burst = 1
	}
	return &Limiter{rate: rate, burst: burst, tokens: float64(burst), lastFill: time.Now()}
}

// Allow reports whether a token is available and consumes it if so.
func (l *Limiter) Allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(l.lastFill).Seconds()
	l.tokens += elapsed * l.rate
	if l.tokens > float64(l.burst) {
		l.tokens = float64(l.burst)
	}
	l.lastFill = now
	if l.tokens >= 1 {
		l.tokens--
		return true
	}
	return false
}

// AllowN reports whether n tokens are available.
func (l *Limiter) AllowN(n int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(l.lastFill).Seconds()
	l.tokens += elapsed * l.rate
	if l.tokens > float64(l.burst) {
		l.tokens = float64(l.burst)
	}
	l.lastFill = now
	if l.tokens >= float64(n) {
		l.tokens -= float64(n)
		return true
	}
	return false
}
