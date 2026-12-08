package checkpoint

import (
	"sort"
	"strings"
)

// Key mirrors CheckpointIdentity.key.
func Key(id Identity) string {
	cp := append([]string{}, id.Entities...)
	sort.Strings(cp)
	return "pipeline=" + id.Pipeline + "|entities=" + strings.Join(cp, ",")
}

// CursorStateKey mirrors build_watermark_state_key.
func CursorStateKey(id Identity, cursor int64) string {
	return Key(id) + "|cursor=" + itoa(cursor)
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	buf := make([]byte, 0, 20)
	for n > 0 {
		buf = append([]byte{byte('0' + n%10)}, buf...)
		n /= 10
	}
	if neg {
		buf = append([]byte{'-'}, buf...)
	}
	return string(buf)
}
