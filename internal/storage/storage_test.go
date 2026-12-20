package storage

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"github.com/chainlake/rpcstream/internal/checkpoint"
)

func TestParquetRoundtrip(t *testing.T) {
	rows := []map[string]any{
		{"type": "log", "log_index": int64(0), "transaction_hash": "0xt",
			"transaction_index": int64(1), "block_hash": "0xb", "block_number": int64(16),
			"block_timestamp": int64(1700000000), "address": "0xtoken", "data": "0x",
			"topics": []string{"0xa", "0xb"}, "removed": false,
			"id": "log_0xt_0", "ingest_timestamp": int64(1700000001), "chain_uid": "evm:1"},
		{"type": "log", "log_index": int64(1), "transaction_hash": "0xt",
			"transaction_index": int64(1), "block_hash": "0xb", "block_number": int64(16),
			"block_timestamp": int64(1700000000), "address": "0xtoken", "data": "0x",
			"topics": []string{}, "removed": true,
			"id": "log_0xt_1", "ingest_timestamp": int64(1700000002), "chain_uid": "evm:1"},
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
	topicsLeaf, ok := r.Schema().Lookup("topics")
	if !ok {
		t.Fatalf("topics column missing from schema")
	}
	topicsCol := int(topicsLeaf.ColumnIndex)
	counts := map[string]int{}
	for _, row := range back {
		for _, v := range row {
			if v.Column() == topicsCol && v.Kind() == parquet.ByteArray {
				counts[string(v.ByteArray())]++
			}
		}
	}
	if counts["0xa"] != 1 || counts["0xb"] != 1 {
		t.Fatalf("repeated topics lost: %v", counts)
	}
}

func TestParquetUsesSnappyCompression(t *testing.T) {
	rows := []map[string]any{
		{"type": "block", "number": int64(1), "block_number": int64(1), "hash": "0xabc",
			"id": "block_1", "block_timestamp": int64(1700000000), "ingest_timestamp": int64(1700000001), "chain_uid": "evm:1"},
	}
	raw, err := EncodeRows("block", rows)
	if err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	md := f.Metadata()
	if len(md.RowGroups) == 0 {
		t.Fatal("no row groups")
	}
	for _, rg := range md.RowGroups {
		for _, col := range rg.Columns {
			if col.MetaData.Codec != format.Snappy {
				t.Fatalf("column codec = %v, want SNAPPY", col.MetaData.Codec)
			}
		}
	}
}

func TestHiveKey(t *testing.T) {
	got := HiveKey("raw", "bsc-mainnet", "log", 100, 199, time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC))
	want := "raw/chain=bsc-mainnet/entity=log/event_date=2026-12-08/part-0000000100-0000000199.parquet"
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

func TestFlushPolicyAndCheckpoint(t *testing.T) {
	up := &fakeUploader{}
	dir := t.TempDir()
	store := checkpoint.NewFileStore(dir + "/checkpoint.json")
	id := checkpoint.Identity{Pipeline: "p", ChainUID: "evm:56", ChainType: "evm", Network: "mainnet", Mode: "backfill", PrimaryUnit: "block", Entities: []string{"block"}}
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "bsc-mainnet", Prefix: "raw",
		FlushMaxRows: 100, FlushMaxBlock: 100, FlushInterval: 0,
		Checkpoint: store, CheckpointID: id,
		CheckpointKey: "raw/_checkpoint/checkpoint.json",
	})
	s.SetTopics(map[string]string{"bsc.raw_block": "block"})
	mkrow := func(n int64) map[string]any {
		return map[string]any{"type": "block", "number": n, "block_number": n, "hash": fmt.Sprintf("0x%x", n), "id": fmt.Sprintf("block_0x%x", n)}
	}
	// Enqueue resolves immediately (engine never blocks on flush).
	f1, _ := s.Send(context.Background(), "bsc.raw_block", []map[string]any{mkrow(100), mkrow(101)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f1.Wait(ctx); err != nil {
		t.Fatalf("enqueue future must resolve immediately: %v", err)
	}
	// File must NOT advance before checkpoint (durability boundary).
	if rec, _ := store.Load(id); rec != nil {
		t.Fatalf("file advanced before checkpoint: %+v", rec)
	}
	// SendCheckpoint flushes objects first, then advances the file.
	if _, err := s.SendCheckpoint(ctx, "bsc.commit_watermark", map[string]any{"cursor": int64(101)}); err != nil {
		t.Fatal(err)
	}
	up.mu.Lock()
	n := len(up.puts)
	up.mu.Unlock()
	if n != 2 { // 1 parquet object + 1 checkpoint mirror
		t.Fatalf("uploads = %d, want 2 (object + checkpoint mirror)", n)
	}
	rec, err := store.Load(id)
	if err != nil || rec == nil || rec.Cursor != 101 {
		t.Fatalf("checkpoint = %+v/%v, want 101", rec, err)
	}
}
