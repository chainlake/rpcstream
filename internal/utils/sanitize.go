package utils

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

var (
	reURLUserInfo = regexp.MustCompile(`(?i)(https?|wss?|s3)://[^/@\s]+@`)
	reURLQuery    = regexp.MustCompile(`(?i)((?:https?|wss?)://[^\s?#]+)\?[^\s]+`)
	reSecretKV    = regexp.MustCompile(`(?i)\b(password|passwd|secret|token|pat|access_key|secret_key|sasl\.password|authorization)\s*[=:]\s*[^\s,;]+`)
	reBearer      = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+`)
)

// SanitizeMessage strips credentials and query parameters from a textual error
// or log message and bounds its length. It is intended for exposing diagnostic
// text through read-only HTTP endpoints (never for raw secret values).
func SanitizeMessage(s string, max int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = reURLUserInfo.ReplaceAllString(s, "$1://***@")
	s = reURLQuery.ReplaceAllString(s, "$1?***")
	s = reBearer.ReplaceAllString(s, "Bearer ***")
	s = reSecretKV.ReplaceAllString(s, "$1=***")
	if max > 0 && utf8.RuneCountInString(s) > max {
		runes := []rune(s)
		if max <= 3 {
			s = string(runes[:max])
		} else {
			s = string(runes[:max-3]) + "..."
		}
	}
	return s
}
