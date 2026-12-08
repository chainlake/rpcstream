package storage

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/sink"
)

func TestParquetRoundtrip(t *testing.T) {
	rows := []map[string]any{
		{"type": "log", "log_index": int64(0), "transaction_hash": "0xt",
			"transaction_index": int64(1), "block_hash": "0xb", "block_number": int64(16),
			"block_timestamp": int64(1700000000), "address": "0xtoken", "data": "0x",
			"topics": []string{"0xa", "0xb"}, "removed": false,
			"id": "log_0xt_0", "ingest_timestamp": int64(1700000001)},
		{"type": "log", "log_index": int64(1), "transaction_hash": "0xt",
			"transaction_index": int64(1), "block_hash": "0xb", "block_number": int64(16),
			"block_timestamp": int64(1700000000), "address": "0xtoken", "data": "0x",
			"topics": []string{}, "removed": true,
			"id": "log_0xt_1", "ingest_timestamp": int64(1700000002)},
	}
	raw, err := EncodeRows("log", rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < 100 {
		t.Fatalf("parquet payload suspiciously small: %d", len(raw))
	}
	// Decode back generically.
	r := parquet.NewReader(bytes.NewReader(raw))
	defer r.Close()
	back := []parquet.Row{}
	buf := make([]parquet.Row, 8)
	for {
		n, err := r.ReadRows(buf)
		back = append(back, buf[:n]...)
		if err != nil {
			break
		}
		if n == 0 {
			break
		}
	}
	if len(back) != 2 {
		t.Fatalf("decoded rows = %d, want 2", len(back))
	}
	// topics is a repeated column: first row has 2 values, second is null.
	counts := map[string]int{}
	for _, row := range back {
		for _, v := range row {
			if v.Column() == 9 && v.Kind() == parquet.ByteArray {
				counts[string(v.ByteArray())]++
			}
		}
	}
	if counts["0xa"] != 1 || counts["0xb"] != 1 {
		t.Fatalf("repeated topics lost: %v", counts)
	}
}

func TestHiveKey(t *testing.T) {
	got := HiveKey("raw", "bsc-mainnet", "log", 100, 199, time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC))
	want := "raw/chain=bsc-mainnet/entity=log/event_date=2026-12-08/part-100-199.parquet"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

type fakeUploader struct {
	mu   sync.Mutex
	puts map[string][]byte
}

func (f *fakeUploader) Put(_ context.Context, key string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.puts == nil {
		f.puts = map[string][]byte{}
	}
	f.puts[key] = body
	return nil
}

func TestFlushPolicyAndFutures(t *testing.T) {
	up := &fakeUploader{}
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := checkpoint.Identity{Pipeline: "p", ChainUID: "evm:56", ChainType: "evm", Network: "mainnet", Mode: "backfill", PrimaryUnit: "block", Entities: []string{"block"}}
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "bsc-mainnet", Prefix: "raw",
		FlushMaxRows: 3, FlushMaxBlock: 100, FlushInterval: 0,
		Checkpoint: store, CheckpointID: id,
		CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"bsc.raw_block": "block"})
	mkrow := func(n int64) map[string]any {
		return map[string]any{"type": "block", "number": n, "block_number": n, "hash": fmt.Sprintf("0x%x", n), "id": fmt.Sprintf("block_0x%x", n)}
	}
	// 2 rows buffered: futures must NOT resolve yet (durability at flush).
	f1, _ := s.Send(context.Background(), "bsc.raw_block", []map[string]any{mkrow(100), mkrow(101)})
	select {
	case <-waitChan(f1):
		t.Fatalf("future resolved before flush (would advance watermark past unflushed data)")
	default:
	}
	// 3rd row hits FlushMaxRows -> flush -> futures resolve, checkpoint advances.
	f2, _ := s.Send(context.Background(), "bsc.raw_block", []map[string]any{mkrow(102)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f1.Wait(ctx); err != nil {
		t.Fatalf("f1: %v", err)
	}
	if err := f2.Wait(ctx); err != nil {
		t.Fatalf("f2: %v", err)
	}
	up.mu.Lock()
	n := len(up.puts)
	up.mu.Unlock()
	if n != 2 { // 1 parquet object + 1 checkpoint mirror
		t.Fatalf("uploads = %d, want 2 (object + checkpoint mirror)", n)
	}
	rec, err := store.Load(id)
	if err != nil || rec == nil || rec.Cursor != 102 {
		t.Fatalf("checkpoint = %+v/%v, want 102", rec, err)
	}
}

func waitChan(f sink.Waiter) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		_ = f.Wait(context.Background())
		close(ch)
	}()
	return ch
}
