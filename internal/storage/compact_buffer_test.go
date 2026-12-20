package storage

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/chainlake/rpcstream/internal/checkpoint"
)

func compactBufferFor(entity string, rows []map[string]any) (*parquetLayout, *entityBuffer, error) {
	layout, err := parquetLayoutFor(entity)
	if err != nil {
		return nil, nil, err
	}
	buf := &entityBuffer{layout: layout}
	now := time.Now()
	for _, row := range rows {
		buf.appendCompactRow(layout, row, cursorOf(row), rowEventUnixSec(row), estimateRowBytes(row), now)
	}
	return layout, buf, nil
}

func TestCompactBufferEncodingMatchesMapEncoding(t *testing.T) {
	blockRows := []map[string]any{blockRow(2), blockRow(1)}
	for _, entity := range []struct {
		name string
		rows []map[string]any
	}{
		{"block", blockRows},
		{"log", []map[string]any{
			logRow(2, "abc"),
			{"type": "log", "block_number": int64(1), "topics": []any{"0xa", nil, "0xb"},
				"removed": true, "id": "log_1", "block_timestamp": int64(1767000001), "chain_uid": "evm:1"},
			logRow(3, ""),
		}},
	} {
		t.Run(entity.name, func(t *testing.T) {
			layout, buf, err := compactBufferFor(entity.name, entity.rows)
			if err != nil {
				t.Fatal(err)
			}
			indices := make([]int, buf.count())
			for i := range indices {
				indices[i] = i
			}
			compactBody, err := encodeCompactRows(layout, buf, indices)
			if err != nil {
				t.Fatal(err)
			}
			mapBody, err := EncodeRows(entity.name, entity.rows)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(compactBody, mapBody) {
				t.Fatalf("compact encoding differs from map encoding (%d vs %d bytes)", len(compactBody), len(mapBody))
			}
		})
	}
}

type budgetUploader struct {
	mu      sync.Mutex
	puts    int
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (u *budgetUploader) Put(_ context.Context, _ string, _ []byte) error {
	u.mu.Lock()
	u.puts++
	u.mu.Unlock()
	if u.started != nil {
		u.once.Do(func() { close(u.started) })
	}
	if u.release != nil {
		<-u.release
	}
	return nil
}

func TestMaxBufferBytesTriggersFlushAcrossEntities(t *testing.T) {
	up := &budgetUploader{}
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	block := blockRow(1)
	log := logRow(2, "budget")
	budget := estimateRowBytes(block) + estimateRowBytes(log)
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 0, MaxFileBytes: 64 << 20, MaxTotalRows: 1_000_000,
		MaxBufferRecords: 1_000_000, TargetFileBytes: 1 << 30, MaxBufferBytes: budget,
		Checkpoint: store, CheckpointID: id, CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})
	cur := int64(1)
	s.SetWatermarkSource(func() *int64 { c := cur; return &c })

	if _, err := s.Send(context.Background(), "t.block", []map[string]any{block}); err != nil {
		t.Fatal(err)
	}
	up.mu.Lock()
	putsAfterOne := up.puts
	up.mu.Unlock()
	if putsAfterOne != 0 {
		t.Fatalf("flushed before crossing combined entity budget: %d puts", putsAfterOne)
	}
	cur = 2
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{log}); err != nil {
		t.Fatal(err)
	}
	up.mu.Lock()
	putsAfterTwo := up.puts
	up.mu.Unlock()
	if putsAfterTwo != 3 { // one parquet object per entity + checkpoint mirror
		t.Fatalf("budget trigger puts = %d, want 3", putsAfterTwo)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 2 {
		t.Fatalf("checkpoint after budget flush = %+v, want 2", rec)
	}
	snap := s.Snapshot()
	if snap.Buffer.TotalBufferedRows != 0 || snap.Buffer.EstimatedBufferedBytes != 0 {
		t.Fatalf("buffer not drained after budget flush: %+v", snap.Buffer)
	}
}

func TestCompactPartialWatermarkSplitAndRequeue(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, MaxFileBytes: 64 << 20, MaxTotalRows: 1_000_000,
		MaxBufferRecords: 1_000_000, Checkpoint: store, CheckpointID: id,
		CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.block": "block"})
	cur := int64(2)
	s.SetWatermarkSource(func() *int64 { c := cur; return &c })
	for i := int64(1); i <= 3; i++ {
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 2 {
		t.Fatalf("checkpoint after partial flush = %+v, want 2", rec)
	}
	snap := s.Snapshot()
	if snap.Buffer.TotalBufferedRows != 1 || len(snap.Buffer.Entities) != 1 {
		t.Fatalf("kept buffer after partial flush = %+v", snap.Buffer)
	}
	b := snap.Buffer.Entities[0]
	if b.FirstCursor == nil || *b.FirstCursor != 3 || b.LastCursor == nil || *b.LastCursor != 3 {
		t.Fatalf("kept cursor range = %+v, want 3..3", b)
	}
	cur = 3
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rec, _ := store.Load(id); rec == nil || rec.Cursor != 3 {
		t.Fatalf("checkpoint after remaining flush = %+v, want 3", rec)
	}
	if snap := s.Snapshot(); snap.Buffer.TotalBufferedRows != 0 || snap.Buffer.EstimatedBufferedBytes != 0 {
		t.Fatalf("buffer not clean after final flush: %+v", snap.Buffer)
	}
	if keys := up.dataKeys(); len(keys) != 2 {
		t.Fatalf("partial split files = %d, want 2: %v", len(keys), keys)
	}
}

func TestBufferBudgetBackpressureIncludesInflightFlush(t *testing.T) {
	up := &budgetUploader{started: make(chan struct{}), release: make(chan struct{})}
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushInterval: 0, FlushMaxRows: 0, MaxFileBytes: 64 << 20, MaxTotalRows: 1_000_000,
		ChainUID: "evm:1", MaxBufferRecords: 1_000_000, TargetFileBytes: 1 << 30,
		MaxBufferBytes: 2 * estimateRowBytes(logRow(1, "abc")),
	})
	s.SetTopics(map[string]string{"t.log": "log"})
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(1, "abc")}); err != nil {
		t.Fatal(err)
	}
	flushDone := make(chan error, 1)
	go func() { flushDone <- s.FlushAll(context.Background()) }()
	select {
	case <-up.started:
	case <-time.After(2 * time.Second):
		t.Fatal("flush did not reach uploader")
	}
	// In-flight flush retains one row's worth of bytes; adding another row
	// reaches the budget, so Send must block until the flush completes.
	sendDone := make(chan error, 1)
	go func() {
		_, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(2, "abc")})
		sendDone <- err
	}()
	select {
	case err := <-sendDone:
		t.Fatalf("Send returned while over budget without waiting for inflight flush: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(up.release)
	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("flush did not finish")
	}
	select {
	case err := <-sendDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Send did not resume after flush released budget")
	}
	if snap := s.Snapshot(); snap.Buffer.TotalBufferedRows != 1 {
		t.Fatalf("active buffer after backpressure = %+v", snap.Buffer)
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestRepeatedCompactFlushesReleaseBuffers(t *testing.T) {
	up := newAtomicFake()
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := testID()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "ethereum-mainnet", Prefix: "raw",
		FlushInterval: 0, MaxFileBytes: 64 << 20, MaxTotalRows: 1_000_000,
		MaxBufferRecords: 1_000_000, Checkpoint: store, CheckpointID: id,
		CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"t.log": "log"})
	cur := int64(0)
	s.SetWatermarkSource(func() *int64 { c := cur; return &c })
	for round := int64(1); round <= 3; round++ {
		cur = round*100 + 50
		rows := make([]map[string]any, 0, 50)
		for i := int64(1); i <= 50; i++ {
			rows = append(rows, logRow(round*100+i, "round"))
		}
		if _, err := s.Send(context.Background(), "t.log", rows); err != nil {
			t.Fatal(err)
		}
		if err := s.FlushAll(context.Background()); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		total, bytesBuf, inflight := s.totalBuffered, s.bufferedBytes, s.inflightBytes
		bufferCount := len(s.buffers)
		s.mu.Unlock()
		if total != 0 || bytesBuf != 0 || inflight != 0 || bufferCount != 0 {
			t.Fatalf("round %d retained buffer state: total=%d bytes=%d inflight=%d buffers=%d",
				round, total, bytesBuf, inflight, bufferCount)
		}
		if rec, _ := store.Load(id); rec == nil || rec.Cursor != cur {
			t.Fatalf("round %d checkpoint = %+v, want %d", round, rec, cur)
		}
	}
	if keys := up.dataKeys(); len(keys) != 3 {
		t.Fatalf("repeated flush files = %d, want 3: %v", len(keys), keys)
	}
}

func TestCompactFlushFailureRetainsDataForRetry(t *testing.T) {
	up := newAtomicFake()
	up.failCommit = func(temp, final string) error { return errors.New("temporary outage") }
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		ChainUID: "evm:1", FlushInterval: 0, MaxFileBytes: 64 << 20, MaxTotalRows: 1_000_000, MaxBufferRecords: 1_000_000,
	})
	s.SetTopics(map[string]string{"t.log": "log"})
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(1, "x"), logRow(2, "y")}); err != nil {
		t.Fatal(err)
	}
	if err := s.FlushAll(context.Background()); err == nil {
		t.Fatal("expected flush failure")
	}
	if snap := s.Snapshot(); snap.State != "flush_failed" {
		t.Fatalf("state after failure = %q, want flush_failed", snap.State)
	}
	up.mu.Lock()
	up.failCommit = nil
	up.mu.Unlock()
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if keys := up.dataKeys(); len(keys) != 1 {
		t.Fatalf("retry files = %d, want 1: %v", len(keys), keys)
	}
	if got := decodeRowCount(t, up.final[up.dataKeys()[0]]); got != 2 {
		t.Fatalf("retry rows = %d, want 2", got)
	}
	if snap := s.Snapshot(); snap.Buffer.TotalBufferedRows != 0 || snap.Flush.RowsFlushed != 2 {
		t.Fatalf("post-retry snapshot = %+v", snap)
	}
}
