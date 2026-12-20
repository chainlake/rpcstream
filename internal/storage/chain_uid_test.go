package storage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/kafka"
)

func chainUIDTestRow(entity string, cursor int64) map[string]any {
	row := map[string]any{
		"type":             entity,
		"id":               fmt.Sprintf("%s_%d", entity, cursor),
		"block_number":     cursor,
		"block_timestamp":  int64(1767000000 + cursor),
		"ingest_timestamp": int64(1767000000 + cursor),
	}
	switch entity {
	case "block":
		row["number"] = cursor
		row["hash"] = fmt.Sprintf("0xblock%d", cursor)
	case "transaction":
		row["hash"] = fmt.Sprintf("0xtx%d", cursor)
		row["transaction_index"] = int64(0)
	case "log":
		row["log_index"] = int64(0)
		row["transaction_hash"] = fmt.Sprintf("0xtx%d", cursor)
		row["address"] = "0xaddr"
		row["data"] = fmt.Sprintf("payload-%d", cursor)
		row["topics"] = []string{"0xtopic"}
		row["removed"] = false
	case "receipt":
		row["transaction_hash"] = fmt.Sprintf("0xtx%d", cursor)
		row["status"] = int64(1)
	case "trace":
		row["transaction_hash"] = fmt.Sprintf("0xtx%d", cursor)
		row["trace_id"] = "root"
		row["trace_address"] = []int{0}
	case "token_transfer":
		row["transaction_hash"] = fmt.Sprintf("0xtx%d", cursor)
		row["transfer_type"] = "erc20"
		row["amount"] = "1"
	}
	return row
}

func parquetStringColumns(t *testing.T, entity string, body []byte) []map[string]string {
	t.Helper()
	r := parquet.NewReader(bytes.NewReader(body))
	defer r.Close()
	sch := r.Schema()
	leaf, ok := sch.Lookup("chain_uid")
	if !ok {
		t.Fatalf("%s parquet schema missing chain_uid", entity)
	}
	colToName := map[int]string{int(leaf.ColumnIndex): "chain_uid"}
	for _, name := range []string{"type", "id", "data", "hash"} {
		if l, ok := sch.Lookup(name); ok {
			colToName[int(l.ColumnIndex)] = name
		}
	}
	var out []map[string]string
	buf := make([]parquet.Row, 8)
	for {
		n, err := r.ReadRows(buf)
		for _, row := range buf[:n] {
			m := map[string]string{}
			for _, v := range row {
				name, ok := colToName[int(v.Column())]
				if !ok || v.Kind() != parquet.ByteArray {
					continue
				}
				m[name] = string(v.ByteArray())
			}
			out = append(out, m)
		}
		if err != nil || n == 0 {
			break
		}
	}
	return out
}

func newChainUIDSink(up Uploader, chainUID string, id checkpoint.Identity) *Sink {
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "test", Prefix: "raw",
		ChainUID: chainUID, CheckpointID: id,
		FlushInterval: 0, MaxBufferRecords: 1_000_000, TargetFileBytes: 1 << 30, MaxFileBytes: 1 << 30,
	})
	s.SetTopics(map[string]string{"t.block": "block", "t.log": "log", "t.transaction": "transaction", "t.receipt": "receipt", "t.trace": "trace", "t.token_transfer": "token_transfer", "t.dlq": "_dlq"})
	return s
}

func TestParquetAllBusinessEntitiesHaveChainUID(t *testing.T) {
	kafkaSchemas := kafka.EVMEntitySchemas()
	for entity, schema := range kafkaSchemas {
		t.Run(entity, func(t *testing.T) {
			// Kafka Avro schema contract must not include the Parquet-only column.
			for _, f := range schema.Fields {
				if f.Name == "chain_uid" {
					t.Fatalf("kafka schema for %s must remain unchanged", entity)
				}
			}
			row := chainUIDTestRow(entity, 7)
			row["chain_uid"] = "evm:1"
			raw, err := EncodeRows(entity, []map[string]any{row})
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			decoded := parquetStringColumns(t, entity, raw)
			if len(decoded) != 1 {
				t.Fatalf("decoded rows = %d", len(decoded))
			}
			if decoded[0]["chain_uid"] != "evm:1" {
				t.Fatalf("chain_uid = %q, want evm:1", decoded[0]["chain_uid"])
			}
			if decoded[0]["type"] != entity || decoded[0]["id"] != fmt.Sprintf("%s_7", entity) {
				t.Fatalf("existing fields changed: %v", decoded[0])
			}

			// Missing or blank chain_uid must never silently produce business Parquet.
			for _, bad := range []map[string]any{
				chainUIDTestRow(entity, 8),
				func() map[string]any { r := chainUIDTestRow(entity, 9); r["chain_uid"] = "  "; return r }(),
			} {
				if _, err := EncodeRows(entity, []map[string]any{bad}); err == nil || !strings.Contains(err.Error(), "chain_uid") {
					t.Fatalf("expected chain_uid error, got %v", err)
				}
			}
		})
	}

	// System DLQ schema remains unchanged and does not require chain_uid.
	dlq := map[string]any{"id": "dlq_1", "chain": "ethereum", "network": "mainnet", "cursor": int64(1), "stage": "rpc"}
	raw, err := EncodeRows("_dlq", []map[string]any{dlq})
	if err != nil {
		t.Fatalf("dlq encode: %v", err)
	}
	r := parquet.NewReader(bytes.NewReader(raw))
	defer r.Close()
	if _, ok := r.Schema().Lookup("chain_uid"); ok {
		t.Fatalf("_dlq must not gain chain_uid")
	}
}

func TestSinkInjectsChainUIDForStandardAndSpoolBuffers(t *testing.T) {
	// Standard in-memory compact buffer, ETH UID from SinkConfig.ChainUID.
	up := newAtomicFake()
	s := newChainUIDSink(up, "evm:1", checkpoint.Identity{})
	var wm int64 = 1
	s.SetWatermarkSource(func() *int64 { return &wm })
	row := chainUIDTestRow("log", 1)
	row["chain_uid"] = "should-be-overwritten"
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{row}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	keys := up.dataKeys()
	if len(keys) != 1 {
		t.Fatalf("keys = %v", keys)
	}
	rows := parquetStringColumns(t, "log", up.final[keys[0]])
	if len(rows) != 1 || rows[0]["chain_uid"] != "evm:1" || rows[0]["data"] != "payload-1" {
		t.Fatalf("standard sink rows = %v", rows)
	}

	// Spool-mode per-cursor Parquet and merged final object, BSC UID from CheckpointID.
	dir := t.TempDir()
	spoolUp := newSpoolFake(filepath.Join(dir, "staging"))
	store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
	id := checkpoint.Identity{Pipeline: "p", ChainUID: "evm:56", ChainType: "evm", Network: "mainnet", Mode: "realtime", PrimaryUnit: "block", Entities: []string{"block", "transaction", "log", "receipt", "trace", "token_transfer"}}
	spoolSink := NewSink(SinkConfig{
		Name: "databricks", Uploader: spoolUp, ChainSlug: "bsc-mainnet", Prefix: "",
		Checkpoint: store, CheckpointID: id, CheckpointKey: "_checkpoint/checkpoint.json",
		JournalPath: filepath.Join(dir, "checkpoint.json.journal"), SpoolDir: filepath.Join(dir, "spool"),
		FlushInterval: 0, MaxBufferRecords: 1_000_000, TargetFileBytes: 1 << 30, MaxFileBytes: 1 << 30,
	})
	spoolSink.SetTopics(map[string]string{"t.log": "log", "t.trace": "trace", "t.token_transfer": "token_transfer"})
	var wm2 int64 = 2
	spoolSink.SetWatermarkSource(func() *int64 { return &wm2 })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := spoolSink.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	for _, ent := range []string{"log", "trace", "token_transfer"} {
		for _, cursor := range []int64{1, 2} {
			row := chainUIDTestRow(ent, cursor)
			row["chain_uid"] = "stale"
			if _, err := spoolSink.Send(ctx, "t."+ent, []map[string]any{row}); err != nil {
				t.Fatalf("spool send %s: %v", ent, err)
			}
		}
	}
	// The per-cursor spool Parquet files themselves must already carry chain_uid.
	spoolFiles, _ := filepath.Glob(filepath.Join(dir, "spool", "in", "log", "*.parquet"))
	if len(spoolFiles) != 2 {
		t.Fatalf("spool files = %v", spoolFiles)
	}
	for _, p := range spoolFiles {
		body, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if rows := parquetStringColumns(t, "log", body); len(rows) != 1 || rows[0]["chain_uid"] != "evm:56" {
			t.Fatalf("spool chunk chain_uid = %v", rows)
		}
	}
	if err := spoolSink.FlushAll(ctx); err != nil {
		t.Fatalf("spool flush: %v", err)
	}
	keys = spoolUp.dataKeys()
	if len(keys) != 3 {
		t.Fatalf("spool keys = %v", keys)
	}
	for _, k := range keys {
		ent := ""
		switch {
		case strings.Contains(k, "entity=log/"):
			ent = "log"
		case strings.Contains(k, "entity=trace/"):
			ent = "trace"
		case strings.Contains(k, "entity=token_transfer/"):
			ent = "token_transfer"
		}
		rows := parquetStringColumns(t, ent, spoolUp.final[k])
		if len(rows) != 2 {
			t.Fatalf("%s rows = %d", k, len(rows))
		}
		for _, r := range rows {
			if r["chain_uid"] != "evm:56" {
				t.Fatalf("%s chain_uid = %q, want evm:56", k, r["chain_uid"])
			}
		}
	}
}

func TestChainUIDSurvivesBackfillRetryReplay(t *testing.T) {
	up := newAtomicFake()
	var failOnce bool = true
	up.failCommit = func(temp, final string) error {
		if failOnce {
			failOnce = false
			return fmt.Errorf("temporary outage")
		}
		return nil
	}
	id := checkpoint.Identity{Pipeline: "p", ChainUID: "evm:56", ChainType: "evm", Network: "mainnet", Mode: "backfill", PrimaryUnit: "block", Entities: []string{"block"}}
	s := newChainUIDSink(up, "", id)
	var wm int64 = 101
	s.SetWatermarkSource(func() *int64 { return &wm })
	for _, c := range []int64{100, 101} {
		row := chainUIDTestRow("block", c)
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{row}); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	if err := s.FlushAll(context.Background()); err == nil {
		t.Fatalf("expected first commit failure")
	}
	if err := s.FlushAll(context.Background()); err != nil {
		t.Fatalf("retry flush: %v", err)
	}
	keys := up.dataKeys()
	if len(keys) != 1 {
		t.Fatalf("keys = %v", keys)
	}
	rows := parquetStringColumns(t, "block", up.final[keys[0]])
	if len(rows) != 2 {
		t.Fatalf("rows = %d", len(rows))
	}
	for _, r := range rows {
		if r["chain_uid"] != "evm:56" {
			t.Fatalf("backfill retry row chain_uid = %q", r["chain_uid"])
		}
	}
}

func TestSinkMissingRuntimeChainUIDFailsExplicitly(t *testing.T) {
	up := newAtomicFake()
	s := NewSink(SinkConfig{
		Name: "parquet_s3", Uploader: up, ChainSlug: "c", Prefix: "raw",
		FlushInterval: 0, MaxBufferRecords: 1_000_000, TargetFileBytes: 1 << 30, MaxFileBytes: 1 << 30,
	})
	s.SetTopics(map[string]string{"t.log": "log", "t.dlq": "_dlq"})
	if _, err := s.Send(context.Background(), "t.log", []map[string]any{chainUIDTestRow("log", 1)}); err == nil || !strings.Contains(err.Error(), "chain_uid") {
		t.Fatalf("expected explicit missing chain_uid error, got %v", err)
	}
	if snap := s.Snapshot(); snap.Buffer.TotalBufferedRows != 0 {
		t.Fatalf("row should not be buffered when chain_uid missing: %+v", snap.Buffer)
	}
	if len(up.final) != 0 {
		t.Fatalf("no object should be written without chain_uid")
	}
	// System DLQ delivery does not require a business chain_uid.
	if _, err := s.Send(context.Background(), "t.dlq", []map[string]any{{"id": "dlq_1", "cursor": int64(1)}}); err != nil {
		t.Fatalf("dlq send: %v", err)
	}
}

func TestSpoolRetryPreservesChainUID(t *testing.T) {
	dir := t.TempDir()
	up := newSpoolFake(filepath.Join(dir, "staging"))
	store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
	id := checkpoint.Identity{Pipeline: "p", ChainUID: "evm:8453", ChainType: "evm", Network: "mainnet", Mode: "realtime", PrimaryUnit: "block", Entities: []string{"log"}}
	s := NewSink(SinkConfig{
		Name: "databricks", Uploader: up, ChainSlug: "base-mainnet", Prefix: "",
		Checkpoint: store, CheckpointID: id, CheckpointKey: "_checkpoint/checkpoint.json",
		JournalPath: filepath.Join(dir, "checkpoint.json.journal"), SpoolDir: filepath.Join(dir, "spool"),
		FlushInterval: 0, MaxBufferRecords: 1_000_000, TargetFileBytes: 1 << 30, MaxFileBytes: 1 << 30,
	})
	s.SetTopics(map[string]string{"t.log": "log"})
	var wm int64 = 5
	s.SetWatermarkSource(func() *int64 { return &wm })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := s.Send(ctx, "t.log", []map[string]any{chainUIDTestRow("log", 5)}); err != nil {
		t.Fatalf("send: %v", err)
	}
	up.failNext = fmt.Errorf("temporary outage")
	if err := s.FlushAll(ctx); err == nil {
		t.Fatalf("expected first spool commit failure")
	}
	// Use FlushAll with the same context after clearing failure; pending batch is retried.
	if err := s.FlushAll(ctx); err != nil {
		t.Fatalf("spool retry: %v", err)
	}
	keys := up.dataKeys()
	if len(keys) != 1 {
		t.Fatalf("spool keys = %v", keys)
	}
	rows := parquetStringColumns(t, "log", up.final[keys[0]])
	if len(rows) != 1 || rows[0]["chain_uid"] != "evm:8453" {
		t.Fatalf("spool retry rows = %v", rows)
	}
}

func TestBusinessParquetSchemaAddsOnlyChainUID(t *testing.T) {
	layout, err := parquetLayoutFor("log")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range layout.fields {
		names = append(names, f.Name)
	}
	if !strings.Contains(strings.Join(names, ","), "chain_uid") {
		t.Fatalf("compact layout missing chain_uid: %v", names)
	}
	// Ensure the schema and compact layout expose chain_uid as a string column.
	if _, ok := layout.schema.Lookup("chain_uid"); !ok {
		t.Fatalf("schema lookup chain_uid failed")
	}
	foundString := false
	for _, f := range layout.fields {
		if f.Name == "chain_uid" {
			if f.Scalar != "string" || f.Repeated {
				t.Fatalf("chain_uid field = %+v", f)
			}
			foundString = true
		}
	}
	if !foundString {
		t.Fatalf("layout missing chain_uid string field")
	}
}
