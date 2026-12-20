package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSinkSnapshotBufferingAndFlushCounters(t *testing.T) {
	up := &fakeUploader{}
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "bsc-mainnet", Prefix: "raw",
		ChainUID:        "evm:1",
		FlushInterval:   5 * time.Second,
		TargetFileBytes: 64 << 20,
		MaxFileBytes:    128 << 20,
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})

	if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(10), blockRow(11)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(11, "a"), logRow(12, "b"), logRow(13, "c")}); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	if snap == nil {
		t.Fatal("nil snapshot")
	}
	if snap.State != "buffering" {
		t.Fatalf("state = %q, want buffering", snap.State)
	}
	if snap.Buffer.TotalBufferedRows != 5 || snap.Buffer.EntityCount != 2 {
		t.Fatalf("buffer = %+v", snap.Buffer)
	}
	if snap.Buffer.EstimatedBufferedBytes <= 0 {
		t.Fatalf("expected bytes estimate, got %d", snap.Buffer.EstimatedBufferedBytes)
	}
	if len(snap.Buffer.Entities) != 2 {
		t.Fatalf("entities = %+v", snap.Buffer.Entities)
	}
	byEntity := map[string]EntityBufferSnapshot{}
	for _, e := range snap.Buffer.Entities {
		byEntity[e.Entity] = e
		if e.EstimatedBytes <= 0 || e.FirstCursor == nil || e.LastCursor == nil {
			t.Fatalf("bad entity snapshot: %+v", e)
		}
	}
	b := byEntity["block"]
	if b.BufferedRows != 2 || *b.FirstCursor != 10 || *b.LastCursor != 11 {
		t.Fatalf("block snapshot = %+v", b)
	}
	l := byEntity["log"]
	if l.BufferedRows != 3 || *l.FirstCursor != 11 || *l.LastCursor != 13 {
		t.Fatalf("log snapshot = %+v", l)
	}
	if snap.Policy.MaxFlushIntervalMs != 5000 || snap.Policy.TargetFileBytes != 64<<20 || snap.Policy.MaxFileBytes != 128<<20 {
		t.Fatalf("policy = %+v", snap.Policy)
	}
	if !snap.Policy.FlushOnShutdown || !strings.Contains(snap.Policy.ActiveTriggerPolicy, "time_interval") || !strings.Contains(snap.Policy.ActiveTriggerPolicy, "target_file_size") {
		t.Fatalf("policy = %+v", snap.Policy)
	}
	if snap.Flush.SuccessfulFlushBatches != 0 || snap.Flush.LastSuccessfulFlushAt != nil || snap.Flush.LastFlushCursorRange != nil {
		t.Fatalf("unexpected initial flush metrics: %+v", snap.Flush)
	}

	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	snap = s.Snapshot()
	if snap.State != "idle" {
		t.Fatalf("state after flush = %q, want idle", snap.State)
	}
	if snap.Buffer.TotalBufferedRows != 0 || snap.Buffer.EntityCount != 0 || snap.Buffer.EstimatedBufferedBytes != 0 {
		t.Fatalf("buffer after flush = %+v", snap.Buffer)
	}
	fl := snap.Flush
	if fl.SuccessfulFlushBatches != 1 || fl.FailedFlushBatches != 0 {
		t.Fatalf("flush counters = %+v", fl)
	}
	if fl.ParquetFilesPublished != 2 || fl.RowsFlushed != 5 || fl.BytesWritten <= 0 {
		t.Fatalf("flush totals = %+v", fl)
	}
	if fl.LastSuccessfulFlushAt == nil || fl.LastFlushDurationMs == nil {
		t.Fatalf("missing timestamp/duration: %+v", fl)
	}
	if fl.LastFlushCursorRange == nil || fl.LastFlushCursorRange.First != 10 || fl.LastFlushCursorRange.Last != 13 {
		t.Fatalf("last range = %+v", fl.LastFlushCursorRange)
	}
	if fl.LastFlushError != nil {
		t.Fatalf("unexpected error: %v", *fl.LastFlushError)
	}
}

func TestSinkSnapshotFailureIsNotCountedAsSuccess(t *testing.T) {
	up := newAtomicFake()
	up.failCommit = func(temp, final string) error {
		return errors.New("upload failed password=supersecret123 " + strings.Repeat("e", 400))
	}
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushInterval: 10 * time.Second, ChainUID: "evm:1",
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})
	_, _ = s.Send(context.Background(), "t.block", []map[string]any{blockRow(1), blockRow(2)})
	_, _ = s.Send(context.Background(), "t.log", []map[string]any{logRow(1, "a"), logRow(2, "b")})
	if err := s.FlushAll(context.Background()); err == nil {
		t.Fatal("expected flush failure")
	}
	snap := s.Snapshot()
	if snap.State != "flush_failed" {
		t.Fatalf("state = %q, want flush_failed", snap.State)
	}
	fl := snap.Flush
	if fl.SuccessfulFlushBatches != 0 || fl.ParquetFilesPublished != 0 || fl.RowsFlushed != 0 || fl.BytesWritten != 0 {
		t.Fatalf("failed batch counted as success: %+v", fl)
	}
	if fl.FailedFlushBatches != 1 {
		t.Fatalf("failed batches = %d, want 1", fl.FailedFlushBatches)
	}
	if fl.LastSuccessfulFlushAt != nil {
		t.Fatalf("unexpected success timestamp: %v", fl.LastSuccessfulFlushAt)
	}
	if fl.LastFlushError == nil {
		t.Fatal("expected last flush error")
	}
	if len(*fl.LastFlushError) > 256 {
		t.Fatalf("error not bounded: %d", len(*fl.LastFlushError))
	}
	if strings.Contains(*fl.LastFlushError, "supersecret123") {
		t.Fatalf("error leaked secret: %q", *fl.LastFlushError)
	}

	// Retry succeeds: failed count is preserved, success counters advance only now.
	up.mu.Lock()
	up.failCommit = nil
	up.mu.Unlock()
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatalf("retry flush: %v", err)
	}
	snap = s.Snapshot()
	if snap.State != "idle" {
		t.Fatalf("state after retry = %q, want idle", snap.State)
	}
	fl = snap.Flush
	if fl.SuccessfulFlushBatches != 1 || fl.FailedFlushBatches != 1 {
		t.Fatalf("counters after retry = %+v", fl)
	}
	if fl.ParquetFilesPublished == 0 || fl.RowsFlushed != 4 || fl.BytesWritten <= 0 {
		t.Fatalf("totals after retry = %+v", fl)
	}
	if fl.LastSuccessfulFlushAt == nil {
		t.Fatal("expected last successful flush timestamp after retry")
	}
}

func TestSinkSnapshotConcurrentSendAndFlush(t *testing.T) {
	up := &fakeUploader{}
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushInterval: 0, ChainUID: "evm:1",
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log"})

	const perEntity = 100
	validStates := map[string]bool{"idle": true, "buffering": true, "flushing": true, "flush_failed": true}
	done := make(chan struct{})
	errc := make(chan error, 4)

	var sendWG sync.WaitGroup
	sendWG.Add(1)
	go func() {
		defer sendWG.Done()
		for i := int64(0); i < perEntity; i++ {
			if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(i)}); err != nil {
				errc <- err
				return
			}
			if _, err := s.Send(context.Background(), "t.log", []map[string]any{logRow(i, "x")}); err != nil {
				errc <- err
				return
			}
		}
	}()

	var snapWG sync.WaitGroup
	snapWG.Add(1)
	go func() {
		defer snapWG.Done()
		for {
			select {
			case <-done:
				return
			default:
				snap := s.Snapshot()
				if snap == nil || !validStates[snap.State] {
					errc <- fmt.Errorf("bad snapshot state %+v", snap)
					return
				}
				if snap.Buffer.TotalBufferedRows < 0 || snap.Buffer.EstimatedBufferedBytes < 0 {
					errc <- fmt.Errorf("negative buffer stats %+v", snap.Buffer)
					return
				}
			}
		}
	}()

	var flushWG sync.WaitGroup
	flushWG.Add(1)
	go func() {
		defer flushWG.Done()
		for {
			select {
			case <-done:
				return
			default:
				_ = s.FlushAll(context.Background())
				time.Sleep(time.Millisecond)
			}
		}
	}()

	sendWG.Wait()
	close(done)
	snapWG.Wait()
	flushWG.Wait()
	close(errc)
	for err := range errc {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	if snap.Flush.SuccessfulFlushBatches == 0 {
		t.Fatalf("expected successful flushes: %+v", snap.Flush)
	}
	if snap.Flush.RowsFlushed != perEntity*2 {
		t.Fatalf("rows flushed = %d, want %d", snap.Flush.RowsFlushed, perEntity*2)
	}
	if snap.Buffer.TotalBufferedRows != 0 {
		t.Fatalf("buffer not drained: %+v", snap.Buffer)
	}
}
