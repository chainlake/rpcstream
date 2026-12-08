package main

import "github.com/chainlake/rpcstream/internal/logger"

func nilLogger(l interface {
	Info(string, ...any)
	Warn(string, ...any)
}) *logger.Logger {
	// runner takes *logger.Logger; cmd currently holds the same concrete type.
	if ll, ok := l.(*logger.Logger); ok {
		return ll
	}
	return logger.New("rpcstream", "info")
}
