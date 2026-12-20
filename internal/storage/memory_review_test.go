package storage

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/kafka"
)

type reviewBlockingUploader struct {
	mu      sync.Mutex
	bodies  map[string][]byte
	puts    int
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newReviewBlockingUploader() *reviewBlockingUploader {
	return &reviewBlockingUploader{
		bodies: map[string][]byte{}, started: make(chan struct{}), release: make(chan struct{}),
	}
}

func (u *reviewBlockingUploader) Put(_ context.Context, key string, body []byte) error {
	u.mu.Lock()
	u.puts++
	u.bodies[key] = append([]byte(nil), body...)
	u.mu.Unlock()
	u.once.Do(func() { close(u.started) })
	if u.release != nil {
		<-u.release
	}
	return nil
}

func TestBufferBudgetConcurrentSendBoundedAndDrains(t *testing.T) {
	up := newReviewBlockingUploader()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(up.release) }) }
	defer release()

	const workers = 12
	rows := make([]map[string]any, workers)
	var maxRow int64
	for i := range rows {
		rows[i] = logRow(int64(i+1), "concurrent-budget")
		if n := estimateRowBytes(rows[i]); n > maxRow {
			maxRow = n
		}
	}
	const budget = int64(3)
	budgetBytes := budget * maxRow

	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 0, MaxFileBytes: 64 << 20,
		MaxTotalRows: 1_000_000, MaxBufferRecords: 1_000_000, ChainUID: "evm:1",
		TargetFileBytes: 1 << 30, MaxBufferBytes: budgetBytes,
	})
	s.SetTopics(map[string]string{"t.log": "log"})
	cur := int64(workers)
	s.SetWatermarkSource(func() *int64 { return &cur })

	var wg sync.WaitGroup
	// Trigger the first flush with a small sequential prime batch, then launch
	// the remaining senders while the uploader is blocked so the buffer budget
	// wait path is exercised deterministically. (Launching all senders at once
	// can put every row into the first detached batch.)
	const firstBatch = 4
	primeRows := firstBatch
	if primeRows > len(rows) {
		primeRows = len(rows)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < primeRows; i++ {
			if _, err := s.Send(context.Background(), "t.log", []map[string]any{rows[i]}); err != nil {
				t.Errorf("Send failed: %v", err)
				return
			}
		}
	}()

	select {
	case <-up.started:
	case <-time.After(2 * time.Second):
		t.Fatal("flush never reached uploader")
	}
	for i := primeRows; i < len(rows); i++ {
		wg.Add(1)
		go func(row map[string]any) {
			defer wg.Done()
			if _, err := s.Send(context.Background(), "t.log", []map[string]any{row}); err != nil {
				t.Errorf("Send failed: %v", err)
			}
		}(rows[i])
	}
	// Let concurrent senders hit the budget and exercise the wait path. The
	// first flush is intentionally held in Put while others append/block.
	waitFor(t, 2*time.Second, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.bufferedBytes >= budgetBytes && s.bufferedBytes+s.inflightBytes >= budgetBytes
	}, "concurrent senders reaching the buffer budget")

	s.mu.Lock()
	active, inflight := s.bufferedBytes, s.inflightBytes
	s.mu.Unlock()
	if active < 0 || inflight < 0 {
		t.Fatalf("negative accounting: active=%d inflight=%d", active, inflight)
	}
	// Overshoot is bounded by the budget plus at most one per-cursor payload
	// per concurrent worker.
	maxBound := budgetBytes + int64(workers)*maxRow
	if active > maxBound {
		t.Fatalf("active buffer overshoot %d exceeds explained bound %d", active, maxBound)
	}

	release()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent Send calls did not complete after flush released")
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}

	s.mu.Lock()
	active, inflight, total := s.bufferedBytes, s.inflightBytes, s.totalBuffered
	bufCount := len(s.buffers)
	s.mu.Unlock()
	if active != 0 || inflight != 0 || total != 0 || bufCount != 0 {
		t.Fatalf("accounting leaked after drain: active=%d inflight=%d total=%d buffers=%d",
			active, inflight, total, bufCount)
	}

	up.mu.Lock()
	gotRows := 0
	for _, body := range up.bodies {
		gotRows += decodeRowCount(t, body)
	}
	up.mu.Unlock()
	if gotRows != workers {
		t.Fatalf("flushed rows = %d, want %d (no loss/duplication)", gotRows, workers)
	}
}

func TestBufferBudgetWaitHonorsContextCancellation(t *testing.T) {
	up := newReviewBlockingUploader()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(up.release) }) }
	defer release()

	row := logRow(1, "cancel")
	rowSize := estimateRowBytes(row)
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushInterval: 0, MaxFileBytes: 64 << 20, MaxTotalRows: 1_000_000, ChainUID: "evm:1",
		MaxBufferRecords: 1_000_000, TargetFileBytes: 1 << 30,
		MaxBufferBytes: 2 * rowSize,
	})
	s.SetTopics(map[string]string{"t.log": "log"})
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{row}); err != nil {
		t.Fatal(err)
	}
	flushDone := make(chan error, 1)
	go func() { flushDone <- s.FlushAll(context.Background()) }()
	select {
	case <-up.started:
	case <-time.After(2 * time.Second):
		t.Fatal("flush did not reach uploader")
	}
	// In-flight row + one active row reaches the budget. Send must wait, and
	// context cancellation must let it return promptly instead of deadlocking.
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	sendDone := make(chan struct{})
	go func() {
		_, _ = s.Send(ctx, "t.log", []map[string]any{logRow(2, "cancel")})
		close(sendDone)
	}()
	select {
	case <-sendDone:
	case <-time.After(time.Second):
		t.Fatal("Send did not return after budget-wait context cancellation")
	}
	if time.Since(start) > 800*time.Millisecond {
		t.Fatalf("cancelled budget wait took too long: %s", time.Since(start))
	}
	if snap := s.Snapshot(); snap.Buffer.TotalBufferedRows != 1 {
		t.Fatalf("active buffer after cancellation = %+v, want 1 row", snap.Buffer)
	}
	release()
	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("flush did not finish")
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if snap := s.Snapshot(); snap.Buffer.TotalBufferedRows != 0 {
		t.Fatalf("buffer not drained: %+v", snap.Buffer)
	}
}

func TestFlushFailureAutoRetriesWithoutNewSend(t *testing.T) {
	up := newAtomicFake()
	var failCalls atomic.Int32
	up.failCommit = func(temp, final string) error {
		if failCalls.Add(1) <= 2 {
			return errors.New("simulated storage outage")
		}
		return nil
	}
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: time.Hour, MaxFileBytes: 64 << 20, MaxTotalRows: 1_000_000,
		MaxBufferRecords: 1, TargetFileBytes: 1 << 30,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.retryBase = 10 * time.Millisecond
	s.retryMax = 40 * time.Millisecond
	s.SetTopics(map[string]string{"t.log": "log"})
	cur := int64(1)
	s.SetWatermarkSource(func() *int64 { return &cur })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(1, "retry")}); err != nil {
		t.Fatal(err)
	}
	// No further Send occurs. The retry loop must retry the retained pending
	// batch with bounded backoff and complete the checkpoint once storage
	// recovers.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if rec, _ := store.Load(id); rec != nil && rec.Cursor == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 1 {
		up.mu.Lock()
		commits := up.commits
		up.mu.Unlock()
		snap := s.Snapshot()
		t.Fatalf("automatic retry checkpoint timeout: failCalls=%d commits=%d state=%s pending=%v snap=%+v", failCalls.Load(), commits, snap.State, s.pending != nil, snap.Flush)
	}
	s.mu.Lock()
	inflight := s.inflightBytes
	s.mu.Unlock()
	if inflight != 0 {
		t.Fatalf("inflightBytes after recovered retry = %d, want 0", inflight)
	}
	if full, _ := store.Load(id); full == nil || full.Cursor != 1 {
		t.Fatalf("checkpoint = %+v, want cursor 1", full)
	}
	up.mu.Lock()
	commits := up.commits
	up.mu.Unlock()
	if commits != 1 {
		t.Fatalf("commits after retry = %d, want 1", commits)
	}
	if failCalls.Load() < 3 {
		t.Fatalf("failCalls = %d, want at least 3 attempts", failCalls.Load())
	}
}

func TestUnknownEntityFallbackRequeuesAndClearsBudget(t *testing.T) {
	up := newAtomicFake()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushInterval: 0, MaxFileBytes: 64 << 20, MaxTotalRows: 1_000_000,
		MaxBufferRecords: 1_000_000, MaxBufferBytes: 1 << 30,
	})
	s.SetTopics(map[string]string{"t.unknown": "not_a_known_entity"})
	if _, err := s.Send(context.Background(), "t.unknown", []map[string]any{
		{"cursor": int64(1), "type": "x"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.FlushAll(context.Background()); err == nil {
		t.Fatal("expected unknown entity encode error")
	}
	s.mu.Lock()
	total, buffered, inflight := s.totalBuffered, s.bufferedBytes, s.inflightBytes
	s.mu.Unlock()
	if total != 1 || buffered <= 0 {
		t.Fatalf("raw fallback rows not requeued: total=%d bytes=%d", total, buffered)
	}
	if inflight != 0 {
		t.Fatalf("inflightBytes leaked after failed encode requeue: %d", inflight)
	}
	snap := s.Snapshot()
	if snap.State != "flush_failed" || snap.Buffer.TotalBufferedRows != 1 {
		t.Fatalf("unexpected snapshot after failed encode: %+v", snap)
	}
}

func TestCompactEncodingSupportsAllEntitySchemas(t *testing.T) {
	entities := kafka.EVMEntitySchemas()
	for entity, schema := range entities {
		row := make(map[string]any, len(schema.Fields))
		for _, f := range schema.Fields {
			switch {
			case f.Repeated && f.Scalar == "int64":
				row[f.Name] = []int{1, 2}
			case f.Repeated:
				row[f.Name] = []string{"a", "b"}
			case f.Scalar == "int64":
				row[f.Name] = int64(1)
			case f.Scalar == "bool":
				row[f.Name] = true
			default:
				row[f.Name] = "v"
			}
		}
		row["chain_uid"] = "evm:1"
		layout, buf, err := compactBufferFor(entity, []map[string]any{row})
		if err != nil {
			t.Fatalf("%s: %v", entity, err)
		}
		if len(layout.fields) != len(schema.Fields)+1 {
			t.Fatalf("%s layout fields = %d, want %d", entity, len(layout.fields), len(schema.Fields)+1)
		}
		compactBody, err := encodeCompactRows(layout, buf, []int{0})
		if err != nil {
			t.Fatalf("%s compact encode: %v", entity, err)
		}
		mapBody, err := EncodeRows(entity, []map[string]any{row})
		if err != nil {
			t.Fatalf("%s map encode: %v", entity, err)
		}
		if string(compactBody) != string(mapBody) {
			t.Fatalf("%s compact/map encoding mismatch (%d vs %d bytes)", entity, len(compactBody), len(mapBody))
		}
		if got := decodeRowCount(t, compactBody); got != 1 {
			t.Fatalf("%s decoded rows = %d, want 1", entity, got)
		}
	}
}
