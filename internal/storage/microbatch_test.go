package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/chainlake/rpcstream/internal/checkpoint"
)

type atomicFake struct {
	mu       sync.Mutex
	final    map[string][]byte
	staged   map[string][]byte
	stages   int
	commits  int
	promotes int
	aborts   int

	failStage        func(key string) error
	failCommit       func(temp, final string) error
	failCommitStaged func(temp, final string) error
}

func newAtomicFake() *atomicFake {
	return &atomicFake{final: map[string][]byte{}, staged: map[string][]byte{}}
}

func (f *atomicFake) Put(ctx context.Context, key string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.final[key] = append([]byte(nil), body...)
	return nil
}

func (f *atomicFake) Stage(_ context.Context, key string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failStage != nil {
		if err := f.failStage(key); err != nil {
			return err
		}
	}
	f.stages++
	f.staged[key] = append([]byte(nil), body...)
	return nil
}

func (f *atomicFake) Commit(_ context.Context, tempKey, finalKey string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failCommit != nil {
		if err := f.failCommit(tempKey, finalKey); err != nil {
			return err
		}
	}
	f.commits++
	f.final[finalKey] = append([]byte(nil), body...)
	delete(f.staged, tempKey)
	return nil
}

func (f *atomicFake) CommitStaged(_ context.Context, tempKey, finalKey string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failCommitStaged != nil {
		if err := f.failCommitStaged(tempKey, finalKey); err != nil {
			return err
		}
	}
	b, ok := f.staged[tempKey]
	if !ok {
		return fmt.Errorf("staged object %s missing", tempKey)
	}
	f.promotes++
	f.final[finalKey] = append([]byte(nil), b...)
	delete(f.staged, tempKey)
	return nil
}

func (f *atomicFake) Abort(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.aborts++
	delete(f.staged, key)
	return nil
}

func (f *atomicFake) Stat(_ context.Context, key string) (bool, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if b, ok := f.final[key]; ok {
		return true, int64(len(b)), nil
	}
	if b, ok := f.staged[key]; ok {
		return true, int64(len(b)), nil
	}
	return false, 0, nil
}

func (f *atomicFake) Get(_ context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if b, ok := f.final[key]; ok {
		return append([]byte(nil), b...), nil
	}
	if b, ok := f.staged[key]; ok {
		return append([]byte(nil), b...), nil
	}
	return nil, errors.New("object not found")
}

func (f *atomicFake) dataKeys() []string {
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

func testID() checkpoint.Identity {
	return checkpoint.Identity{
		Pipeline: "p", ChainUID: "evm:1", ChainType: "evm",
		Network: "mainnet", Mode: "realtime", PrimaryUnit: "block", Entities: []string{"block", "log"},
	}
}

func blockRow(n int64) map[string]any {
	return map[string]any{
		"type": "block", "number": n, "block_number": n,
		"hash": fmt.Sprintf("0x%x", n), "id": fmt.Sprintf("block_%d", n),
		"block_timestamp": int64(1767000000 + n), "ingest_timestamp": int64(1),
		"chain_uid": "evm:1",
	}
}

func logRow(n int64, salt string) map[string]any {
	return map[string]any{
		"type": "log", "log_index": int64(0), "transaction_hash": fmt.Sprintf("0xt%d", n),
		"transaction_index": int64(0), "block_hash": fmt.Sprintf("0x%x", n),
		"block_number": n, "block_timestamp": int64(1767000000 + n),
		"address": "0xaddr", "data": salt, "topics": []string{"0xa"},
		"removed": false, "id": fmt.Sprintf("log_%d_%s", n, salt), "ingest_timestamp": int64(1),
		"chain_uid": "evm:1",
	}
}

func decodeRowCount(t *testing.T, body []byte) int {
	t.Helper()
	r := parquet.NewReader(bytes.NewReader(body))
	defer r.Close()
	n := 0
	buf := make([]parquet.Row, 16)
	for {
		got, err := r.ReadRows(buf)
		n += got
		if err != nil || got == 0 {
			break
		}
	}
	return n
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestMicroBatchTimeFlush(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 25 * time.Millisecond, FlushMaxRows: 1_000_000, FlushMaxBlock: 0,
		MaxFileBytes: 64 << 20, MaxBufferRecords: 100_000,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	var mu sync.Mutex
	cur := int64(2)
	s.SetWatermarkSource(func() *int64 { mu.Lock(); defer mu.Unlock(); c := cur; return &c })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// No flush before the interval fires.
	_, _ = s.Send(ctx, "t.block", []map[string]any{blockRow(1), blockRow(2)})
	up.mu.Lock()
	if len(up.final) != 0 {
		t.Fatalf("flushed before interval: %d objects", len(up.final))
	}
	up.mu.Unlock()
	waitFor(t, 2*time.Second, func() bool {
		rec, _ := store.Load(id)
		return rec != nil && rec.Cursor == 2
	}, "timer flush checkpoint")
	keys := up.dataKeys()
	if len(keys) != 1 {
		t.Fatalf("expected 1 micro-batch file, got %d: %v", len(keys), keys)
	}
	up.mu.Lock()
	body := up.final[keys[0]]
	up.mu.Unlock()
	if got := decodeRowCount(t, body); got != 2 {
		t.Fatalf("file rows = %d, want 2", got)
	}
	if len(up.staged) != 0 {
		t.Fatalf("staging leftovers: %v", up.staged)
	}
	cancel()
	_ = s.Close()
}

func TestMicroBatchSizeBasedFlushSplitsFiles(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	maxBytes := int64(1500)
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, FlushMaxBlock: 0,
		MaxFileBytes: maxBytes, MaxBufferRecords: 1_000_000,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.log": "log"})
	s.SetWatermarkSource(func() *int64 { c := int64(10); return &c })
	rows := make([]map[string]any, 0, 10)
	for i := int64(1); i <= 10; i++ {
		rows = append(rows, logRow(i, strings.Repeat("x", 400)))
	}
	if _, err := s.Send(context.Background(), "t.log", rows); err != nil {
		t.Fatal(err)
	}
	// Sending enough estimated bytes triggers FlushAll inline (no explicit
	// FlushAll needed) and splits the result by the encoded byte cap.
	keys := up.dataKeys()
	if len(keys) < 2 {
		t.Fatalf("max_file_size_mb did not split output: %d files", len(keys))
	}
	up.mu.Lock()
	defer up.mu.Unlock()
	for _, k := range keys {
		if int64(len(up.final[k])) > maxBytes {
			// only a single pathological row is allowed to exceed the cap
			if got := decodeRowCount(t, up.final[k]); got != 1 {
				t.Fatalf("file %s is %d bytes > cap %d (%d rows)", k, len(up.final[k]), maxBytes, got)
			}
		}
		if !strings.HasSuffix(k, ".parquet") {
			t.Fatalf("bad key %q", k)
		}
	}
	rec, _ := store.Load(id)
	if rec == nil || rec.Cursor != 10 {
		t.Fatalf("checkpoint = %+v, want 10", rec)
	}
}

func TestMicroBatchMaxBufferRecordsTriggersFlush(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, FlushMaxBlock: 0,
		MaxFileBytes: 64 << 20, MaxBufferRecords: 5,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	var cur int64
	s.SetWatermarkSource(func() *int64 { return &cur })
	for i := int64(1); i <= 5; i++ {
		cur = i
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(i)}); err != nil {
			t.Fatal(err)
		}
	}
	rec, _ := store.Load(id)
	if rec == nil || rec.Cursor != 5 {
		t.Fatalf("max_buffer_records did not flush+checkpoint: %+v", rec)
	}
	if len(up.dataKeys()) == 0 {
		t.Fatal("no object uploaded")
	}
	s.mu.Lock()
	if s.totalBuffered != 0 {
		t.Fatalf("buffer not drained: %d", s.totalBuffered)
	}
	s.mu.Unlock()
}

func TestFlushOnShutdown(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	s.SetWatermarkSource(func() *int64 { c := int64(7); return &c })
	if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(7)}); err != nil {
		t.Fatal(err)
	}
	if len(up.dataKeys()) != 0 {
		t.Fatal("flushed before shutdown")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if len(up.dataKeys()) != 1 {
		t.Fatalf("shutdown flush objects = %d", len(up.dataKeys()))
	}
	rec, _ := store.Load(id)
	if rec == nil || rec.Cursor != 7 {
		t.Fatalf("shutdown checkpoint = %+v", rec)
	}

	// Explicitly disabled: Close must not flush or checkpoint.
	up2 := newAtomicFake()
	s2 := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up2, ChainSlug: "c", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
		FlushOnShutdown: false, FlushOnShutdownSet: true,
		Checkpoint: store, CheckpointID: id,
	})
	s2.SetTopics(map[string]string{"t.block": "block"})
	s2.SetWatermarkSource(func() *int64 { c := int64(8); return &c })
	_, _ = s2.Send(context.Background(), "t.block", []map[string]any{blockRow(8)})
	_ = s2.Close()
	if len(up2.dataKeys()) != 0 {
		t.Fatal("flush_on_shutdown=false still flushed on Close")
	}
}

func TestCheckpointFailureRetriesWithoutReupload(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	s.SetWatermarkSource(func() *int64 { c := int64(1); return &c })
	s.checkpointSaveHook = func(int64) error { return errors.New("disk full") }
	if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(1)}); err != nil {
		t.Fatal(err)
	}
	if err := s.FlushAll(context.Background()); err == nil {
		t.Fatal("expected checkpoint failure")
	}
	if rec, _ := store.Load(id); rec != nil {
		t.Fatalf("checkpoint advanced despite failure: %+v", rec)
	}
	up.mu.Lock()
	commitsAfterFirst := up.commits
	up.mu.Unlock()
	if commitsAfterFirst == 0 {
		t.Fatal("data file was not committed before checkpoint failure")
	}
	if _, err := os.Stat(s.journalPath); err != nil {
		t.Fatalf("journal must remain for recovery: %v", err)
	}
	// Retry: all objects already committed, only checkpoint should be written.
	s.checkpointSaveHook = nil
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	up.mu.Lock()
	commitsAfterRetry := up.commits
	up.mu.Unlock()
	if commitsAfterRetry != commitsAfterFirst {
		t.Fatalf("retry re-uploaded data: commits %d -> %d", commitsAfterFirst, commitsAfterRetry)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 1 {
		t.Fatalf("checkpoint after retry = %+v", rec)
	}
	if _, err := os.Stat(s.journalPath); !os.IsNotExist(err) {
		t.Fatalf("journal not removed after commit: %v", err)
	}
}

func TestUploadFailureDoesNotAdvanceCheckpoint(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})
	s.SetWatermarkSource(func() *int64 { c := int64(2); return &c })
	// Fail only the log object's commit after block already succeeded.
	up.failCommit = func(temp, final string) error {
		if strings.Contains(final, "entity=log") {
			return errors.New("simulated upload failure")
		}
		return nil
	}
	_, _ = s.Send(context.Background(), "t.block", []map[string]any{blockRow(2)})
	_, _ = s.Send(context.Background(), "t.log", []map[string]any{logRow(2, "a")})
	if err := s.FlushAll(context.Background()); err == nil {
		t.Fatal("expected upload failure")
	}
	if rec, _ := store.Load(id); rec != nil {
		t.Fatalf("checkpoint advanced despite upload failure: %+v", rec)
	}
	up.mu.Lock()
	firstCommits := up.commits
	up.mu.Unlock()
	up.failCommit = nil
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	up.mu.Lock()
	secondCommits := up.commits
	up.mu.Unlock()
	if secondCommits != firstCommits+1 {
		t.Fatalf("retry should commit only the failed object: %d -> %d", firstCommits, secondCommits)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 2 {
		t.Fatalf("checkpoint after recovery = %+v", rec)
	}
}

func TestRecoverJournalAfterCrashBeforeCheckpoint(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	mk := func() *Sink {
		s := NewSink(SinkConfig{
			Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
		})
		s.SetTopics(map[string]string{"t.block": "block"})
		s.SetWatermarkSource(func() *int64 { c := int64(3); return &c })
		return s
	}
	s1 := mk()
	s1.checkpointSaveHook = func(int64) error { return errors.New("crash before checkpoint") }
	_, _ = s1.Send(context.Background(), "t.block", []map[string]any{blockRow(3)})
	if err := s1.FlushAll(context.Background()); err == nil {
		t.Fatal("expected checkpoint failure")
	}
	up.mu.Lock()
	commits := up.commits
	up.mu.Unlock()

	// New process with same journal/uploader starts: finalize checkpoint only.
	s2 := mk()
	if err := s2.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 3 {
		t.Fatalf("recovery did not advance checkpoint: %+v", rec)
	}
	up.mu.Lock()
	if up.commits != commits {
		t.Fatalf("recovery re-uploaded committed object: %d -> %d", commits, up.commits)
	}
	up.mu.Unlock()
	if _, err := os.Stat(s2.journalPath); !os.IsNotExist(err) {
		t.Fatalf("journal not removed after recovery: %v", err)
	}
}

func TestRecoverJournalPromotesStagedAfterCrash(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	mk := func() *Sink {
		s := NewSink(SinkConfig{
			Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
		})
		s.SetTopics(map[string]string{"t.block": "block"})
		s.SetWatermarkSource(func() *int64 { c := int64(4); return &c })
		return s
	}
	s1 := mk()
	// Stage succeeds, Commit fails -> staged temp exists, journal uncommitted.
	up.failCommit = func(temp, final string) error { return errors.New("crash during commit") }
	_, _ = s1.Send(context.Background(), "t.block", []map[string]any{blockRow(4)})
	if err := s1.FlushAll(context.Background()); err == nil {
		t.Fatal("expected commit failure")
	}
	up.mu.Lock()
	staged := len(up.staged)
	up.mu.Unlock()
	if staged != 1 {
		t.Fatalf("staged objects = %d, want 1", staged)
	}
	up.failCommit = nil
	s2 := mk()
	if err := s2.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 4 {
		t.Fatalf("recovery checkpoint = %+v, want 4", rec)
	}
	up.mu.Lock()
	if up.promotes == 0 {
		t.Fatal("recovery did not promote staged object")
	}
	if len(up.staged) != 0 {
		t.Fatalf("staged object left behind: %v", up.staged)
	}
	if len(up.final) == 0 {
		t.Fatal("final object missing after recovery")
	}
	up.mu.Unlock()
}

func TestRecoverJournalMissingStagedDiscards(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	jp := dir + "/checkpoint.json.journal"
	j := &batchJournal{
		BatchID: "b1", TargetCursor: 9, CreatedAtMs: time.Now().UnixMilli(),
		Objects: []journalObject{{
			Entity: "block", TempKey: "raw/_staging/b1/chain=x/entity=block/part-0000000009-0000000009.parquet",
			FinalKey: "raw/chain=x/entity=block/part-0000000009-0000000009.parquet",
			Rows:     1, First: 9, Last: 9,
		}},
	}
	if err := writeJournal(jp, j); err != nil {
		t.Fatal(err)
	}
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "x", Prefix: "raw",
		FlushInterval: 0, Checkpoint: store, CheckpointID: testID(), JournalPath: jp,
	})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Load(testID()); rec != nil {
		t.Fatalf("checkpoint advanced from unrecoverable journal: %+v", rec)
	}
	if _, err := os.Stat(jp); !os.IsNotExist(err) {
		t.Fatalf("unrecoverable journal should be discarded: %v", err)
	}
}

func TestConcurrentFlushSubmitsBatchOnce(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	s.SetWatermarkSource(func() *int64 { c := int64(5); return &c })
	_, _ = s.Send(context.Background(), "t.block", []map[string]any{blockRow(5)})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.FlushAll(context.Background())
		}()
	}
	wg.Wait()
	if keys := up.dataKeys(); len(keys) != 1 {
		t.Fatalf("concurrent flush duplicated files: %v", keys)
	}
	up.mu.Lock()
	commits := up.commits
	up.mu.Unlock()
	if commits != 1 {
		t.Fatalf("commits = %d, want 1", commits)
	}
}

func TestReorgReplacementOverwritesSameRangeKey(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	s.SetWatermarkSource(func() *int64 { c := int64(100); return &c })
	oldRow := blockRow(100)
	oldRow["hash"] = "0xold"
	_, _ = s.Send(context.Background(), "t.block", []map[string]any{oldRow})
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	keys1 := up.dataKeys()
	if len(keys1) != 1 {
		t.Fatalf("first batch keys = %v", keys1)
	}
	newRow := blockRow(100)
	newRow["hash"] = "0xnew"
	// Reorg replay from a reset checkpoint reuses the same range key.
	s.lastCheckpoint = 99
	s.haveCheckpoint = true
	_, _ = s.Send(context.Background(), "t.block", []map[string]any{newRow})
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	keys2 := up.dataKeys()
	if len(keys2) != 1 || keys1[0] != keys2[0] {
		t.Fatalf("reorg replacement should overwrite same range key: %v -> %v", keys1, keys2)
	}
	if !strings.HasSuffix(keys2[0], "part-0000000100-0000000100.parquet") {
		t.Fatalf("unexpected range key %q", keys2[0])
	}
	up.mu.Lock()
	body := up.final[keys2[0]]
	up.mu.Unlock()
	if !parquetContainsString(t, body, "0xnew") {
		t.Fatalf("replacement object does not contain new block hash")
	}
}

func parquetContainsString(t *testing.T, body []byte, want string) bool {
	t.Helper()
	r := parquet.NewReader(bytes.NewReader(body))
	defer r.Close()
	buf := make([]parquet.Row, 16)
	for {
		n, err := r.ReadRows(buf)
		for _, row := range buf[:n] {
			for _, v := range row {
				if v.Kind() == parquet.ByteArray && string(v.ByteArray()) == want {
					return true
				}
			}
		}
		if err != nil || n == 0 {
			return false
		}
	}
}

func TestRestartPartialUploadDiscardsAndReplayIsIdempotent(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	mk := func() *Sink {
		s := NewSink(SinkConfig{
			Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
		})
		s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})
		s.SetWatermarkSource(func() *int64 { c := int64(8); return &c })
		return s
	}
	s1 := mk()
	// Stage failure on log: two-phase staging aborts block's temp too, so no
	// object is published. The journal exists but the batch is not durable.
	up.failStage = func(key string) error {
		if strings.Contains(key, "entity=log") {
			return errors.New("simulated network failure")
		}
		return nil
	}
	_, _ = s1.Send(context.Background(), "t.block", []map[string]any{blockRow(8)})
	_, _ = s1.Send(context.Background(), "t.log", []map[string]any{logRow(8, "a")})
	if err := s1.FlushAll(context.Background()); err == nil {
		t.Fatal("expected upload failure")
	}
	if rec, _ := store.Load(id); rec != nil {
		t.Fatalf("checkpoint advanced on partial upload: %+v", rec)
	}
	// Restart: recovery sees the batch is not fully staged, discards it, and
	// leaves the old checkpoint intact for source replay.
	up.failStage = nil
	up.mu.Lock()
	blockCommitsBefore := up.commits
	up.mu.Unlock()
	s2 := mk()
	if err := s2.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Load(id); rec != nil {
		t.Fatalf("discarded journal advanced checkpoint: %+v", rec)
	}
	if _, err := os.Stat(s2.journalPath); !os.IsNotExist(err) {
		t.Fatalf("unrecoverable journal not discarded: %v", err)
	}
	up.mu.Lock()
	if up.commits != blockCommitsBefore {
		t.Fatalf("restart recovery should not commit partial batch: %d -> %d", blockCommitsBefore, up.commits)
	}
	up.mu.Unlock()
	// Source replay sends the same blocks again: same Hive keys overwrite,
	// no duplicate objects.
	_, _ = s2.Send(context.Background(), "t.block", []map[string]any{blockRow(8)})
	_, _ = s2.Send(context.Background(), "t.log", []map[string]any{logRow(8, "a")})
	if err := s2.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	keys := up.dataKeys()
	if len(keys) != 2 {
		t.Fatalf("restart replay produced %d objects, want 2 (one per entity): %v", len(keys), keys)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 8 {
		t.Fatalf("checkpoint after replay = %+v, want 8", rec)
	}
}

func TestRecoverStaleFinalChecksumMismatchDiscards(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	rows := []map[string]any{blockRow(12)}
	body, err := EncodeRows("block", rows)
	if err != nil {
		t.Fatal(err)
	}
	finalKey := HiveKey("raw", "ethereum-mainnet", "block", 12, 12, time.Unix(1767000012, 0).UTC())
	tempKey := "raw/_staging/b-stale/" + strings.TrimPrefix(finalKey, "raw/")
	if err := up.Put(context.Background(), finalKey, []byte("stale-old-object")); err != nil {
		t.Fatal(err)
	}
	j := &batchJournal{
		BatchID: "b-stale", TargetCursor: 12, CreatedAtMs: time.Now().UnixMilli(),
		Objects: []journalObject{{
			Entity: "block", TempKey: tempKey, FinalKey: finalKey,
			Rows: 1, First: 12, Last: 12, SHA256: sha256Hex(body),
		}},
	}
	jp := dir + "/checkpoint.json.journal"
	if err := writeJournal(jp, j); err != nil {
		t.Fatal(err)
	}
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, Checkpoint: store, CheckpointID: id,
	})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Load(id); rec != nil {
		t.Fatalf("stale final object advanced checkpoint: %+v", rec)
	}
	if _, err := os.Stat(jp); !os.IsNotExist(err) {
		t.Fatalf("journal not discarded: %v", err)
	}
	// The stale object must remain untouched until replay overwrites it.
	got, _ := up.Get(context.Background(), finalKey)
	if string(got) != "stale-old-object" {
		t.Fatalf("stale final object was modified during discard")
	}
}

func TestDuplicateSendCheckpointIsIdempotent(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	_, _ = s.Send(context.Background(), "t.block", []map[string]any{blockRow(9)})
	row := map[string]any{"cursor": int64(9)}
	for i := 0; i < 3; i++ {
		if _, err := s.SendCheckpoint(context.Background(), "cp", row); err != nil {
			t.Fatal(err)
		}
	}
	if keys := up.dataKeys(); len(keys) != 1 {
		t.Fatalf("duplicate checkpoint submission wrote %d objects: %v", len(keys), keys)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 9 {
		t.Fatalf("checkpoint = %+v, want 9", rec)
	}
}
