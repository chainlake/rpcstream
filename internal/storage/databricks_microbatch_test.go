package storage

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/chainlake/rpcstream/internal/checkpoint"
)

// fakeDatabricksVolume is a minimal in-memory Unity Catalog Files API.
type fakeDatabricksVolume struct {
	mu              sync.Mutex
	files           map[string][]byte
	putCount        map[string]int
	stagingRequests int
}

func newFakeDatabricksVolume() *fakeDatabricksVolume {
	return &fakeDatabricksVolume{files: map[string][]byte{}, putCount: map[string]int{}}
}

func (v *fakeDatabricksVolume) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const prefix = "/api/2.0/fs/files/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.Error(w, "bad path", http.StatusNotFound)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, prefix)
	v.mu.Lock()
	defer v.mu.Unlock()
	if strings.Contains(path, "_staging/") {
		v.stagingRequests++
	}
	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		v.files[path] = body
		v.putCount[path]++
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		body, ok := v.files[path]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body)
	case http.MethodHead:
		body, ok := v.files[path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		if _, ok := v.files[path]; !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		delete(v.files, path)
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func TestDatabricksUploaderStageCommitAndRecovery(t *testing.T) {
	vol := newFakeDatabricksVolume()
	srv := httptest.NewServer(vol)
	defer srv.Close()
	u := NewDatabricksUploader(srv.URL, "dapi-test", "raw", "ethereum", "landing", "")
	stagingDir := filepath.Join(t.TempDir(), "staging")
	u.SetStagingDir(stagingDir)
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	cur := int64(2)
	mk := func() *Sink {
		s := NewSink(SinkConfig{
			Name: "databricks", Uploader: u, ChainSlug: "ethereum-mainnet", Prefix: "",
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: "_checkpoint/checkpoint.json",
		})
		s.SetTopics(map[string]string{"t.block": "block"})
		s.SetWatermarkSource(func() *int64 { return &cur })
		return s
	}
	s1 := mk()
	// Checkpoint failure after the object was atomically committed leaves the
	// journal for restart recovery.
	s1.checkpointSaveHook = func(int64) error { return errors.New("checkpoint write interrupted") }
	if _, err := s1.Send(context.Background(), "t.block", []map[string]any{blockRow(1), blockRow(2)}); err != nil {
		t.Fatal(err)
	}
	if err := s1.FlushAll(context.Background()); err == nil {
		t.Fatal("expected checkpoint failure")
	}
	if rec, _ := store.Load(id); rec != nil {
		t.Fatalf("checkpoint advanced despite failure: %+v", rec)
	}
	if _, err := os.Stat(s1.journalPath); err != nil {
		t.Fatalf("journal missing after checkpoint failure: %v", err)
	}
	finalKey := "chain=ethereum-mainnet/entity=block/event_date=2025-12-29/part-0000000001-0000000002.parquet"
	apiPath := u.objectPath(finalKey)
	vol.mu.Lock()
	if _, ok := vol.files[apiPath]; !ok {
		t.Fatalf("final volume object missing: %v", keysOfMap(vol.files))
	}
	putsBefore := vol.putCount[apiPath]
	for k := range vol.files {
		if strings.Contains(k, "_staging/") {
			t.Fatalf("staging object leaked: %s", k)
		}
	}
	vol.mu.Unlock()

	// Restart: recovery checks Stat+checksum of the final object and finishes
	// the checkpoint without re-uploading the Parquet file.
	s2 := mk()
	if err := s2.Start(context.Background()); err != nil {
		t.Fatalf("recovery start: %v", err)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 2 {
		t.Fatalf("recovered checkpoint = %+v, want 2", rec)
	}
	vol.mu.Lock()
	putsAfter := vol.putCount[apiPath]
	mirror := vol.files["/Volumes/raw/ethereum/landing/_checkpoint/checkpoint.json"]
	vol.mu.Unlock()
	if putsAfter != putsBefore {
		t.Fatalf("recovery re-uploaded parquet object: %d -> %d", putsBefore, putsAfter)
	}
	if len(mirror) == 0 {
		t.Fatal("checkpoint mirror missing from volume")
	}

	// Stage writes a local temp file under the staging dir (never into the
	// Databricks Volume); CommitStaged publishes it and removes the local file.
	tempKey := "_staging/b-reorg/" + finalKey
	localPath := filepath.Join(stagingDir, filepath.FromSlash(tempKey))
	if err := u.Stage(context.Background(), tempKey, []byte("new-reorg-body")); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(localPath); err != nil || string(got) != "new-reorg-body" {
		t.Fatalf("local staging file missing/wrong: %q err=%v", got, err)
	}
	if exists, _, err := u.Stat(context.Background(), tempKey); err != nil || !exists {
		t.Fatalf("local staging Stat = exists=%v err=%v", exists, err)
	}
	if err := u.Put(context.Background(), finalKey, []byte("stale-old-body")); err != nil {
		t.Fatal(err)
	}
	if err := u.CommitStaged(context.Background(), tempKey, finalKey); err != nil {
		t.Fatal(err)
	}
	got, err := u.Get(context.Background(), finalKey)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "new-reorg-body" {
		t.Fatalf("CommitStaged did not overwrite final: %q", got)
	}
	if exists, _, err := u.Stat(context.Background(), tempKey); err != nil || exists {
		t.Fatalf("local staging file still present: exists=%v err=%v", exists, err)
	}
	if _, err := os.Stat(localPath); !os.IsNotExist(err) {
		t.Fatalf("local staging file not removed: %v", err)
	}
	if exists, _, err := u.Stat(context.Background(), "_staging/does-not-exist"); err != nil || exists {
		t.Fatalf("missing object Stat = exists=%v err=%v", exists, err)
	}
	vol.mu.Lock()
	defer vol.mu.Unlock()
	if vol.stagingRequests != 0 {
		t.Fatalf("Databricks volume received %d staging requests; temp files must stay local", vol.stagingRequests)
	}
	for k := range vol.files {
		if strings.Contains(k, "_staging/") {
			t.Fatalf("remote staging object leaked into Databricks volume: %s", k)
		}
	}
}

func keysOfMap(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
