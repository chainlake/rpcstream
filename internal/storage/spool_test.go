package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/checkpoint"
)

type spoolFake struct {
	mu       sync.Mutex
	staging  string
	final    map[string][]byte
	commits  int
	aborts   int
	failNext error
}

func newSpoolFake(stagingDir string) *spoolFake {
	return &spoolFake{staging: stagingDir, final: map[string][]byte{}}
}

func (f *spoolFake) StagingPath(key string) string {
	return filepath.Join(f.staging, filepath.FromSlash(strings.TrimLeft(key, "/")))
}

func (f *spoolFake) Put(_ context.Context, key string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.final[key] = append([]byte(nil), body...)
	return nil
}

func (f *spoolFake) Stage(_ context.Context, key string, body []byte) error {
	return writeLocalStagingFile(f.StagingPath(key), body)
}

func (f *spoolFake) Commit(ctx context.Context, tempKey, finalKey string, body []byte) error {
	if body == nil {
		return f.CommitStaged(ctx, tempKey, finalKey)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commits++
	f.final[finalKey] = append([]byte(nil), body...)
	return nil
}

func (f *spoolFake) CommitStaged(_ context.Context, tempKey, finalKey string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNext != nil {
		err := f.failNext
		f.failNext = nil
		return err
	}
	body, err := os.ReadFile(f.StagingPath(tempKey))
	if err != nil {
		return err
	}
	f.commits++
	f.final[finalKey] = body
	_ = os.Remove(f.StagingPath(tempKey))
	return nil
}

func (f *spoolFake) Abort(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.aborts++
	_ = os.Remove(f.StagingPath(key))
	return nil
}

func (f *spoolFake) Stat(_ context.Context, key string) (bool, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if b, ok := f.final[key]; ok {
		return true, int64(len(b)), nil
	}
	info, err := os.Stat(f.StagingPath(key))
	if err != nil {
		if os.IsNotExist(err) {
			return false, 0, nil
		}
		return false, 0, err
	}
	return true, info.Size(), nil
}

func (f *spoolFake) Get(_ context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if b, ok := f.final[key]; ok {
		return append([]byte(nil), b...), nil
	}
	body, err := os.ReadFile(f.StagingPath(key))
	if err != nil {
		return nil, err
	}
	return body, nil
}

func (f *spoolFake) dataKeys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for k := range f.final {
		if strings.Contains(k, "_checkpoint/") || strings.Contains(k, "_staging/") {
			continue
		}
		out = append(out, k)
	}
	return out
}

func newSpoolTestSink(t *testing.T, dir string, up *spoolFake, wm *int64) (*Sink, *checkpoint.FileStore) {
	t.Helper()
	store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
	s := NewSink(SinkConfig{
		Name: "databricks", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "",
		Checkpoint: store, CheckpointID: testID(),
		JournalPath:   filepath.Join(dir, "checkpoint.json.journal"),
		SpoolDir:      filepath.Join(dir, "spool"),
		FlushInterval: 0, TargetFileBytes: 1 << 30, MaxFileBytes: 512 << 20, MaxBufferBytes: 1 << 30,
		FlushOnShutdown: true, FlushOnShutdownSet: true,
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})
	s.SetSystemTopics("cp", "st")
	s.SetWatermarkSource(func() *int64 { return wm })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := s.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	return s, store
}

func TestSpoolDiskBufferAndWatermarkFlush(t *testing.T) {
	dir := t.TempDir()
	up := newSpoolFake(filepath.Join(dir, "staging"))
	var wm int64 = 10
	s, _ := newSpoolTestSink(t, dir, up, &wm)

	// Cursor 10 has enough rows to cross spoolFlushRows twice (exercises
	// periodic parquet row-group Flush during the streaming merge).
	rows10 := make([]map[string]any, 0, 5000)
	for i := 0; i < 5000; i++ {
		rows10 = append(rows10, logRow(10, fmt.Sprintf("salt-%05d", i)))
	}
	if _, err := s.Send(context.Background(), "t.log", rows10); err != nil {
		t.Fatalf("send 10: %v", err)
	}
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(9, "a"), logRow(11, "b")}); err != nil {
		t.Fatalf("send 9/11: %v", err)
	}

	snap := s.Snapshot()
	if snap.Buffer.TotalBufferedRows == 0 || snap.Buffer.EstimatedBufferedBytes == 0 {
		t.Fatalf("expected spooled buffer stats, got %+v", snap.Buffer)
	}
	if snap.Buffer.EntityCount != 1 || snap.Buffer.Entities[0].Entity != "log" {
		t.Fatalf("buffer entities = %+v", snap.Buffer.Entities)
	}
	// Spool files must exist on disk before flush.
	matches, _ := filepath.Glob(filepath.Join(dir, "spool", "in", "log", "*.parquet"))
	if len(matches) != 3 {
		t.Fatalf("spool files = %d, want 3", len(matches))
	}

	// Flush at watermark 10: only cursor 9 and 10 are published; cursor 11
	// stays spooled.
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	keys := up.dataKeys()
	if len(keys) != 1 {
		t.Fatalf("data keys = %v, want 1", keys)
	}
	if n := decodeRowCount(t, up.final[keys[0]]); n != 5001 {
		t.Fatalf("first batch rows = %d, want 5001", n)
	}
	if !parquetContainsString(t, up.final[keys[0]], "salt-04999") {
		t.Fatalf("first batch lost row payload")
	}
	if parquetContainsString(t, up.final[keys[0]], "0xt11") {
		t.Fatalf("cursor 11 leaked into first batch")
	}
	snap = s.Snapshot()
	if snap.Buffer.TotalBufferedRows != 1 || snap.Buffer.Entities[0].FirstCursor == nil || *snap.Buffer.Entities[0].FirstCursor != 11 {
		t.Fatalf("cursor 11 should stay spooled: %+v", snap.Buffer)
	}
	// Committed spool files are removed; only cursor 11 remains.
	matches, _ = filepath.Glob(filepath.Join(dir, "spool", "in", "log", "*.parquet"))
	if len(matches) != 1 {
		t.Fatalf("spool files after flush = %d, want 1", len(matches))
	}

	wm = 11
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatalf("flush 2: %v", err)
	}
	if keys := up.dataKeys(); len(keys) != 2 {
		t.Fatalf("data keys after second flush = %v", keys)
	}
	if snap := s.Snapshot(); snap.Buffer.TotalBufferedRows != 0 {
		t.Fatalf("buffer not drained: %+v", snap.Buffer)
	}
	matches, _ = filepath.Glob(filepath.Join(dir, "spool", "in", "log", "*.parquet"))
	if len(matches) != 0 {
		t.Fatalf("spool files left after drain: %v", matches)
	}
}

func TestSpoolCommitRetryAndCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	staging := filepath.Join(dir, "staging")
	up := newSpoolFake(staging)
	var wm int64 = 1
	s, store := newSpoolTestSink(t, dir, up, &wm)
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(1, "retry")}); err != nil {
		t.Fatalf("send: %v", err)
	}
	up.failNext = errors.New("databricks unavailable")
	if err := s.FlushAll(context.Background()); err == nil {
		t.Fatalf("expected commit failure")
	}
	if s.pending == nil {
		t.Fatalf("pending batch should be retained")
	}
	// Retry succeeds and releases spool files.
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatalf("retry flush: %v", err)
	}
	if keys := up.dataKeys(); len(keys) != 1 || decodeRowCount(t, up.final[keys[0]]) != 1 {
		t.Fatalf("retry data = %v", keys)
	}
	rec, err := store.Load(testID())
	if err != nil || rec == nil || rec.Cursor != 1 {
		t.Fatalf("checkpoint = %+v err=%v", rec, err)
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "spool", "in", "log", "*.parquet"))
	if len(matches) != 0 {
		t.Fatalf("spool files left: %v", matches)
	}

	// Simulated crash with a journal + locally staged object: a fresh Sink
	// must promote the staged object, save the checkpoint, and clear orphan
	// spool data on Start.
	dir2 := t.TempDir()
	staging2 := filepath.Join(dir2, "staging")
	up2 := newSpoolFake(staging2)
	var wm2 int64 = 2
	s2, _ := newSpoolTestSink(t, dir2, up2, &wm2)
	if _, err := s2.Send(context.Background(), "t.log", []map[string]any{logRow(2, "recover")}); err != nil {
		t.Fatalf("send2: %v", err)
	}
	up2.failNext = errors.New("crash before promote")
	if err := s2.FlushAll(context.Background()); err == nil {
		t.Fatalf("expected failure")
	}
	if _, err := os.Stat(filepath.Join(dir2, "checkpoint.json.journal")); err != nil {
		t.Fatalf("journal missing: %v", err)
	}
	// The spool file is intentionally still present (crash without cleanup).
	spoolGlob, _ := filepath.Glob(filepath.Join(dir2, "spool", "in", "log", "*.parquet"))
	if len(spoolGlob) == 0 {
		t.Fatalf("expected spool file retained on commit failure")
	}

	// New process over the same volume/journal/staging directory.
	up3 := newSpoolFake(staging2)
	s3, store3 := newSpoolTestSink(t, dir2, up3, &wm2)
	_ = s3
	if keys := up3.dataKeys(); len(keys) != 1 || decodeRowCount(t, up3.final[keys[0]]) != 1 {
		t.Fatalf("recovered data = %v", keys)
	}
	rec2, err := store3.Load(testID())
	if err != nil || rec2 == nil || rec2.Cursor != 2 {
		t.Fatalf("recovered checkpoint = %+v err=%v", rec2, err)
	}
	if _, err := os.Stat(filepath.Join(dir2, "checkpoint.json.journal")); !os.IsNotExist(err) {
		t.Fatalf("journal should be removed after recovery")
	}
	spoolGlob, _ = filepath.Glob(filepath.Join(dir2, "spool", "in", "log", "*.parquet"))
	if len(spoolGlob) != 0 {
		t.Fatalf("orphan spool files should be cleared on Start: %v", spoolGlob)
	}
}

func TestSpoolMultipleEntitiesAndEventDates(t *testing.T) {
	dir := t.TempDir()
	up := newSpoolFake(filepath.Join(dir, "staging"))
	var wm int64 = 2
	s, _ := newSpoolTestSink(t, dir, up, &wm)

	blk := blockRow(1)
	if _, err := s.Send(context.Background(), "t.block", []map[string]any{blk}); err != nil {
		t.Fatalf("send block: %v", err)
	}
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(1, "d1"), logRow(2, "d2")}); err != nil {
		t.Fatalf("send log: %v", err)
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	keys := up.dataKeys()
	if len(keys) != 2 {
		t.Fatalf("keys = %v, want block+log", keys)
	}
	for _, k := range keys {
		if !strings.Contains(k, "chain=ethereum-mainnet/entity=") {
			t.Fatalf("unexpected key %q", k)
		}
	}
	if !parquetContainsString(t, up.final[mustKey(t, keys, "entity=block")], "0x1") {
		t.Fatalf("block payload missing")
	}
	logBody := up.final[mustKey(t, keys, "entity=log")]
	if !parquetContainsString(t, logBody, "d1") || !parquetContainsString(t, logBody, "d2") {
		t.Fatalf("log payload missing")
	}
}

func mustKey(t *testing.T, keys []string, substr string) string {
	t.Helper()
	for _, k := range keys {
		if strings.Contains(k, substr) {
			return k
		}
	}
	t.Fatalf("no key matching %q in %v", substr, keys)
	return ""
}

func TestDatabricksCommitStagedStreamsFile(t *testing.T) {
	var gotBody []byte
	var gotMethod, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotQuery = r.URL.RawQuery
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	dir := t.TempDir()
	up := NewDatabricksUploader(srv.URL, "tok", "raw", "ethereum", "landing", "")
	up.SetStagingDir(filepath.Join(dir, "staging"))
	tempKey := "_staging/b1/chain=x/entity=block/part-1-1.parquet"
	finalKey := "chain=x/entity=block/part-1-1.parquet"
	body := []byte("streamed-parquet-body")
	if err := writeLocalStagingFile(up.StagingPath(tempKey), body); err != nil {
		t.Fatal(err)
	}
	if err := up.CommitStaged(context.Background(), tempKey, finalKey); err != nil {
		t.Fatalf("commit staged: %v", err)
	}
	if gotMethod != http.MethodPut || !strings.Contains(gotQuery, "overwrite=true") {
		t.Fatalf("request = %s?%s", gotMethod, gotQuery)
	}
	if string(gotBody) != string(body) {
		t.Fatalf("uploaded body = %q, want %q", gotBody, body)
	}
	if _, err := os.Stat(up.StagingPath(tempKey)); !os.IsNotExist(err) {
		t.Fatalf("staging file should be removed after commit")
	}
}

func TestSpoolOmitsChainPartitionForNetworkVolume(t *testing.T) {
	dir := t.TempDir()
	up := newSpoolFake(filepath.Join(dir, "staging"))
	store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
	s := NewSink(SinkConfig{
		Name: "databricks", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "",
		OmitChainPartition: true,
		Checkpoint:         store, CheckpointID: testID(),
		CheckpointKey: "_checkpoint/checkpoint.json",
		JournalPath:   filepath.Join(dir, "checkpoint.json.journal"),
		SpoolDir:      filepath.Join(dir, "spool"),
		FlushInterval: 0, TargetFileBytes: 1 << 30, MaxFileBytes: 512 << 20, MaxBufferBytes: 1 << 30,
		FlushOnShutdown: true, FlushOnShutdownSet: true,
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})
	s.SetSystemTopics("cp", "st")
	var wm int64 = 1
	s.SetWatermarkSource(func() *int64 { return &wm })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := s.Send(ctx, "t.log", []map[string]any{logRow(1, "layout")}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if err := s.FlushAll(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	keys := up.dataKeys()
	if len(keys) != 1 {
		t.Fatalf("data keys = %v", keys)
	}
	if !strings.HasPrefix(keys[0], "entity=log/event_date=") || strings.Contains(keys[0], "chain=") {
		t.Fatalf("network-volume key = %q, want entity=... without chain= prefix", keys[0])
	}
	if !strings.HasSuffix(keys[0], "part-0000000001-0000000001.parquet") {
		t.Fatalf("key range suffix = %q", keys[0])
	}
	ck, ok := up.final["_checkpoint/checkpoint.json"]
	if !ok || !strings.Contains(string(ck), `"cursor":1`) {
		t.Fatalf("checkpoint mirror missing/invalid: %q", ck)
	}
}

func TestSpoolFlushPolicyUsesPerEntityActualBytes(t *testing.T) {
	// 1) Estimated bytes / max_buffer_bytes must not trigger in spool mode.
	dir := t.TempDir()
	up := newSpoolFake(filepath.Join(dir, "staging"))
	store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
	s := NewSink(SinkConfig{
		Name: "databricks", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "",
		Checkpoint: store, CheckpointID: testID(),
		CheckpointKey: "_checkpoint/checkpoint.json",
		JournalPath:   filepath.Join(dir, "checkpoint.json.journal"),
		SpoolDir:      filepath.Join(dir, "spool"),
		FlushInterval: 0, TargetFileBytes: 1 << 30, MaxFileBytes: 1024 << 20, MaxBufferBytes: 1,
		FlushOnShutdown: true, FlushOnShutdownSet: true,
	})
	s.SetTopics(map[string]string{"t.log": "log"})
	var wm int64 = 1
	s.SetWatermarkSource(func() *int64 { return &wm })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := s.Send(ctx, "t.log", []map[string]any{logRow(1, "policy")}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if snap := s.Snapshot(); snap.Flush.SuccessfulFlushBatches != 0 || snap.Buffer.TotalBufferedRows != 1 {
		t.Fatalf("estimated/max_buffer_bytes must not trigger spool flush: %+v", snap)
	}
	if !strings.Contains(s.Snapshot().Policy.ActiveTriggerPolicy, "per_entity_file_bytes") {
		t.Fatalf("active policy = %q", s.Snapshot().Policy.ActiveTriggerPolicy)
	}

	// 2) Reaching the per-entity actual Parquet byte target triggers flush in
	// Send even before any explicit FlushAll call.
	dir2 := t.TempDir()
	up2 := newSpoolFake(filepath.Join(dir2, "staging"))
	store2 := checkpoint.NewFileStore(filepath.Join(dir2, "checkpoint.json"))
	s2 := NewSink(SinkConfig{
		Name: "databricks", Uploader: up2, ChainSlug: "ethereum-mainnet", Prefix: "",
		Checkpoint: store2, CheckpointID: testID(),
		CheckpointKey: "_checkpoint/checkpoint.json",
		JournalPath:   filepath.Join(dir2, "checkpoint.json.journal"),
		SpoolDir:      filepath.Join(dir2, "spool"),
		FlushInterval: 0, TargetFileBytes: 1, MaxFileBytes: 1024 << 20, MaxBufferBytes: 1 << 30,
		FlushOnShutdown: true, FlushOnShutdownSet: true,
	})
	s2.SetTopics(map[string]string{"t.log": "log"})
	var wm2 int64 = 1
	s2.SetWatermarkSource(func() *int64 { return &wm2 })
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	if err := s2.Start(ctx2); err != nil {
		t.Fatalf("start2: %v", err)
	}
	if _, err := s2.Send(ctx2, "t.log", []map[string]any{logRow(1, "hit")}); err != nil {
		t.Fatalf("send2: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		snap := s2.Snapshot()
		return snap.Flush.SuccessfulFlushBatches == 1 && snap.Buffer.TotalBufferedRows == 0
	}, "per-entity byte target async flush")
	if snap := s2.Snapshot(); snap.Flush.SuccessfulFlushBatches != 1 || snap.Buffer.TotalBufferedRows != 0 {
		t.Fatalf("per-entity byte target should trigger flush: %+v", snap)
	}
	if keys := up2.dataKeys(); len(keys) != 1 || decodeRowCount(t, up2.final[keys[0]]) != 1 {
		t.Fatalf("flushed data = %v", keys)
	}
}
