// Package logger provides the JSON logger compatible with
// rpcstream/utils/logger.py JsonLogger output format.
package logger

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

type Level int

const (
	Debug Level = 10
	Info  Level = 20
	Warn  Level = 30
	Error Level = 40
)

func ParseLevel(s string) Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return Debug
	case "warn", "warning":
		return Warn
	case "error":
		return Error
	default:
		return Info
	}
}

// Logger mirrors JsonLogger: {"level","time","message",...kwargs}.
type Logger struct {
	mu    sync.Mutex
	out   io.Writer
	name  string
	level Level
}

func New(name, level string) *Logger {
	return &Logger{out: os.Stdout, name: name, level: ParseLevel(level)}
}

func (l *Logger) log(level Level, levelName, msg string, fields map[string]any) {
	if level < l.level {
		return
	}
	rec := map[string]any{
		"level":   levelName,
		"time":    time.Now().UnixMilli(),
		"message": msg,
		"logger":  l.name,
	}
	for k, v := range fields {
		if _, exists := rec[k]; !exists {
			rec[k] = v
		} else {
			rec["extra_"+k] = v
		}
	}
	buf, err := json.Marshal(rec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "logger marshal error: %v\n", err)
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = l.out.Write(append(buf, '\n'))
}

func fieldsOf(kv []any) map[string]any {
	m := map[string]any{}
	for i := 0; i+1 < len(kv); i += 2 {
		k, ok := kv[i].(string)
		if !ok {
			k = fmt.Sprintf("arg%d", i/2)
		}
		m[k] = kv[i+1]
	}
	return m
}

func (l *Logger) Debug(msg string, kv ...any) { l.log(Debug, "debug", msg, fieldsOf(kv)) }
func (l *Logger) Info(msg string, kv ...any)  { l.log(Info, "info", msg, fieldsOf(kv)) }
func (l *Logger) Warn(msg string, kv ...any)  { l.log(Warn, "warn", msg, fieldsOf(kv)) }
func (l *Logger) Error(msg string, kv ...any) { l.log(Error, "error", msg, fieldsOf(kv)) }
