package storage

import (
	"testing"
	"time"
)

func TestUploadTimeoutDefaultOverrideAndUploaderClient(t *testing.T) {
	t.Setenv("RPCSTREAM_UPLOAD_TIMEOUT", "")
	if got := UploadTimeout(); got != time.Hour {
		t.Fatalf("default UploadTimeout = %s, want 1h", got)
	}
	t.Setenv("RPCSTREAM_UPLOAD_TIMEOUT", "90m")
	if got := UploadTimeout(); got != 90*time.Minute {
		t.Fatalf("override UploadTimeout = %s, want 90m", got)
	}
	u := NewDatabricksUploader("http://example.test", "tok", "raw", "blockchain", "v", "")
	if u.http.Timeout != 90*time.Minute {
		t.Fatalf("databricks client timeout = %s, want 90m", u.http.Timeout)
	}
	for _, bad := range []string{"bogus", "0s", "-5s"} {
		t.Setenv("RPCSTREAM_UPLOAD_TIMEOUT", bad)
		if got := UploadTimeout(); got != time.Hour {
			t.Fatalf("invalid env %q UploadTimeout = %s, want default 1h", bad, got)
		}
	}
}
