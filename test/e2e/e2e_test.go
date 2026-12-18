// Package e2e contains Docker-backed integration tests for the object-store
// micro-batch sink. Run them with:
//
//	./test/e2e/run.sh
//
// or:
//
//	RPCSTREAM_E2E_DOCKER=1 go test ./test/e2e -count=1 -v
//
// The tests are skipped when RPCSTREAM_E2E_DOCKER is unset so normal
// `go test ./...` does not require Docker.
package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/parquet-go/parquet-go"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/storage"
)

const testDateUnix = int64(1767000000)

func requireDockerE2E(t *testing.T) {
	t.Helper()
	if os.Getenv("RPCSTREAM_E2E_DOCKER") == "" {
		t.Skip("set RPCSTREAM_E2E_DOCKER=1 (or run test/e2e/run.sh) to run Docker S3 e2e tests")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skipf("docker CLI not available: %v", err)
	}
}

func seaweendImage() string {
	if v := strings.TrimSpace(os.Getenv("SEAWEED_IMAGE")); v != "" {
		return v
	}
	return "seaweedfs-local:latest"
}

// startSeaweed starts an isolated single-node SeaweedFS S3 gateway in Docker
// and returns its endpoint and a fresh bucket name.
func startSeaweed(t *testing.T) (endpoint, bucket string) {
	t.Helper()
	requireDockerE2E(t)
	image := seaweendImage()
	name := fmt.Sprintf("rpcstream-e2e-%d-%d", os.Getpid(), time.Now().UnixNano())
	args := []string{
		"run", "-d", "--rm", "--name", name,
		"-p", "127.0.0.1::8333",
		"--tmpfs", "/tmp", "--tmpfs", "/data",
		image,
		"server", "-dir=/data",
		"-master.port=9333", "-volume.port=8080",
		"-s3", "-s3.port=8333", "-s3.allowEmptyFolder=false",
		"-filer", "-ip=0.0.0.0",
	}
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker run %s: %v\n%s", image, err, out)
	}
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", name).Run()
	})
	portOut, err := exec.Command("docker", "port", name, "8333/tcp").Output()
	if err != nil {
		t.Fatalf("docker port: %v", err)
	}
	addr := strings.TrimSpace(strings.Split(string(portOut), "\n")[0])
	idx := strings.LastIndex(addr, ":")
	if idx < 0 {
		t.Fatalf("unexpected docker port output %q", addr)
	}
	endpoint = "http://127.0.0.1:" + addr[idx+1:]
	bucket = fmt.Sprintf("rpcstream-e2e-%d", time.Now().UnixNano())

	deadline := time.Now().Add(60 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, lastErr = storage.NewS3Uploader(ctx, endpoint, bucket, "us-east-1", "minioadmin", "minioadmin", false)
		cancel()
		if lastErr == nil {
			return endpoint, bucket
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("SeaweedFS at %s did not become ready: %v", endpoint, lastErr)
	return "", ""
}

func newS3Client(t *testing.T, endpoint string) *s3.Client {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("minioadmin", "minioadmin", "")),
	)
	if err != nil {
		t.Fatal(err)
	}
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
}

func listKeys(t *testing.T, cl *s3.Client, bucket string) []string {
	t.Helper()
	var keys []string
	p := s3.NewListObjectsV2Paginator(cl, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(context.Background())
		if err != nil {
			t.Fatalf("list objects: %v", err)
		}
		for _, o := range page.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
	}
	return keys
}

func dataKeys(keys []string) []string {
	var out []string
	for _, k := range keys {
		if strings.Contains(k, "/_checkpoint/") || strings.HasPrefix(k, "_checkpoint/") || strings.Contains(k, "/_staging/") || strings.HasPrefix(k, "_staging/") {
			continue
		}
		out = append(out, k)
	}
	return out
}

func assertNoStaging(t *testing.T, keys []string) {
	t.Helper()
	for _, k := range keys {
		if strings.Contains(k, "_staging/") {
			t.Fatalf("staging object leaked: %s (all keys: %v)", k, keys)
		}
	}
}

func assertNoLocalStagingFiles(t *testing.T, stagingDir string) {
	t.Helper()
	err := filepath.WalkDir(stagingDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			t.Fatalf("local staging file leaked: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk local staging dir %s: %v", stagingDir, err)
	}
}

func decodeRowCount(t *testing.T, body []byte) int {
	t.Helper()
	r := parquet.NewReader(bytes.NewReader(body))
	defer r.Close()
	buf := make([]parquet.Row, 16)
	n := 0
	for {
		got, err := r.ReadRows(buf)
		n += got
		if got == 0 || err != nil {
			return n
		}
	}
}

func assertSnappyParquet(t *testing.T, body []byte) {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		t.Fatalf("open parquet: %v", err)
	}
	md := f.Metadata()
	if len(md.RowGroups) == 0 {
		t.Fatal("parquet has no row groups")
	}
	for _, rg := range md.RowGroups {
		for _, col := range rg.Columns {
			if col.MetaData.Codec.String() != "SNAPPY" {
				t.Fatalf("parquet codec = %s, want SNAPPY", col.MetaData.Codec)
			}
		}
	}
}

func hasStringValue(t *testing.T, body []byte, want string) bool {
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
		if n == 0 || err != nil {
			return false
		}
	}
}

func blockRow(n int64) map[string]any {
	return map[string]any{
		"type":             "block",
		"number":           n,
		"block_number":     n,
		"hash":             fmt.Sprintf("0xhash%d", n),
		"id":               fmt.Sprintf("block_%d", n),
		"block_timestamp":  testDateUnix + n,
		"ingest_timestamp": int64(1),
	}
}

func e2eIdentity() checkpoint.Identity {
	return checkpoint.Identity{
		Pipeline: "e2e", ChainUID: "evm:1", ChainType: "evm",
		Network: "mainnet", Mode: "backfill", PrimaryUnit: "block", Entities: []string{"block"},
	}
}

func TestE2ES3MicroBatchCommitAndRecovery(t *testing.T) {
	endpoint, bucket := startSeaweed(t)
	uploader, err := storage.NewS3Uploader(context.Background(), endpoint, bucket, "us-east-1", "minioadmin", "minioadmin", false)
	if err != nil {
		t.Fatal(err)
	}
	stagingDir := filepath.Join(t.TempDir(), "staging")
	uploader.SetStagingDir(stagingDir)
	cl := newS3Client(t, endpoint)
	id := e2eIdentity()

	t.Run("micro_batch_commit_checkpoint_and_mirror", func(t *testing.T) {
		dir := t.TempDir()
		store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
		prefix := "raw"
		cur := int64(2)
		s := storage.NewSink(storage.SinkConfig{
			Name: "parquet_s3", Uploader: uploader, ChainSlug: "ethereum-mainnet", Prefix: prefix,
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: prefix + "/_checkpoint/checkpoint.json",
		})
		s.SetTopics(map[string]string{"t.block": "block"})
		s.SetWatermarkSource(func() *int64 { return &cur })
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(1), blockRow(2)}); err != nil {
			t.Fatal(err)
		}
		if err := s.FlushAll(context.Background()); err != nil {
			t.Fatalf("flush: %v", err)
		}
		keys := listKeys(t, cl, bucket)
		assertNoStaging(t, keys)
		dkeys := dataKeysForPrefix(keys, prefix+"/chain=")
		if len(dkeys) != 1 {
			t.Fatalf("expected 1 data object, got %v (all=%v)", dkeys, keys)
		}
		body, err := uploader.Get(context.Background(), dkeys[0])
		if err != nil {
			t.Fatalf("get final object: %v", err)
		}
		if !strings.HasSuffix(dkeys[0], "part-0000000001-0000000002.parquet") {
			t.Fatalf("unexpected micro-batch key %q", dkeys[0])
		}
		assertSnappyParquet(t, body)
		if n := decodeRowCount(t, body); n != 2 {
			t.Fatalf("final parquet rows = %d, want 2", n)
		}
		rec, _ := store.Load(id)
		if rec == nil || rec.Cursor != 2 {
			t.Fatalf("local checkpoint = %+v, want cursor 2", rec)
		}
		mirror, err := uploader.Get(context.Background(), prefix+"/_checkpoint/checkpoint.json")
		if err != nil {
			t.Fatalf("checkpoint mirror missing: %v", err)
		}
		var m struct {
			Cursor int64 `json:"cursor"`
		}
		if err := json.Unmarshal(mirror, &m); err != nil || m.Cursor != 2 {
			t.Fatalf("mirror cursor = %d (%v), want 2", m.Cursor, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "checkpoint.json.journal")); !os.IsNotExist(err) {
			t.Fatalf("journal should be removed after commit: %v", err)
		}
		assertNoLocalStagingFiles(t, stagingDir)
	})

	t.Run("crash_recovery_promotes_staged_and_overwrites_stale_final", func(t *testing.T) {
		dir := t.TempDir()
		prefix := "recover"
		rows := []map[string]any{blockRow(7)}
		body, err := storage.EncodeRows("block", rows)
		if err != nil {
			t.Fatal(err)
		}
		eventTime := time.Unix(testDateUnix+7, 0).UTC()
		batchID := "batch-crash-1"
		finalKey := storage.HiveKey(prefix, "ethereum-mainnet", "block", 7, 7, eventTime)
		tempKey := prefix + "/_staging/" + batchID + "/" + strings.TrimPrefix(finalKey, prefix+"/")
		// Simulate a stale final object from an older reorg plus a local staged
		// temp file left behind by a crash before commit.
		localTemp := uploader.StagingPath(tempKey)
		if err := os.MkdirAll(filepath.Dir(localTemp), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(localTemp, body, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := uploader.Put(context.Background(), finalKey, []byte("stale-old-reorg-object")); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(body)
		journal := map[string]any{
			"batch_id": batchID, "target_cursor": 7, "created_at_ms": time.Now().UnixMilli(),
			"objects": []map[string]any{{
				"entity": "block", "temp_key": tempKey, "final_key": finalKey,
				"rows": 1, "first": 7, "last": 7,
				"sha256": hex.EncodeToString(sum[:]), "committed": false,
			}},
		}
		cpPath := filepath.Join(dir, "checkpoint.json")
		if err := writeJSON(filepath.Join(dir, "checkpoint.json.journal"), journal); err != nil {
			t.Fatal(err)
		}
		store := checkpoint.NewFileStore(cpPath)
		s := storage.NewSink(storage.SinkConfig{
			Name: "parquet_s3", Uploader: uploader, ChainSlug: "ethereum-mainnet", Prefix: prefix,
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: prefix + "/_checkpoint/checkpoint.json",
		})
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("start/recover: %v", err)
		}
		got, err := uploader.Get(context.Background(), finalKey)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, body) {
			t.Fatalf("recovery did not promote staged object over stale final (size %d vs %d)", len(got), len(body))
		}
		if exists, _, err := uploader.Stat(context.Background(), tempKey); err != nil || exists {
			t.Fatalf("local staging file still present after recovery: exists=%v err=%v", exists, err)
		}
		if _, err := os.Stat(localTemp); !os.IsNotExist(err) {
			t.Fatalf("local staged temp should be removed: %v", err)
		}
		assertNoLocalStagingFiles(t, stagingDir)
		rec, _ := store.Load(id)
		if rec == nil || rec.Cursor != 7 {
			t.Fatalf("checkpoint after recovery = %+v, want 7", rec)
		}
		if _, err := os.Stat(cpPath + ".journal"); !os.IsNotExist(err) {
			t.Fatalf("journal still present after recovery: %v", err)
		}
		assertNoStaging(t, listKeys(t, cl, bucket))
		mirror, err := uploader.Get(context.Background(), prefix+"/_checkpoint/checkpoint.json")
		if err != nil {
			t.Fatalf("recovery checkpoint mirror missing: %v", err)
		}
		var m struct {
			Cursor int64 `json:"cursor"`
		}
		if err := json.Unmarshal(mirror, &m); err != nil || m.Cursor != 7 {
			t.Fatalf("mirror cursor = %d (%v), want 7", m.Cursor, err)
		}
	})

	t.Run("checkpoint_failure_keeps_journal_and_recovers_without_reupload", func(t *testing.T) {
		dir := t.TempDir()
		prefix := "cpfail"
		cpDir := filepath.Join(dir, "cp")
		if err := os.MkdirAll(cpDir, 0o755); err != nil {
			t.Fatal(err)
		}
		cpPath := filepath.Join(cpDir, "checkpoint.json")
		journalPath := filepath.Join(dir, "journal", "batch.journal")
		store := checkpoint.NewFileStore(cpPath)
		cur := int64(5)
		s := storage.NewSink(storage.SinkConfig{
			Name: "parquet_s3", Uploader: uploader, ChainSlug: "ethereum-mainnet", Prefix: prefix,
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: prefix + "/_checkpoint/checkpoint.json",
			JournalPath: journalPath,
		})
		s.SetTopics(map[string]string{"t.block": "block"})
		s.SetWatermarkSource(func() *int64 { return &cur })
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(5)}); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(cpDir, 0o555); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(cpDir, 0o755)
		if err := s.FlushAll(context.Background()); err == nil {
			t.Fatal("expected checkpoint write failure")
		}
		if _, err := os.Stat(journalPath); err != nil {
			t.Fatalf("journal must survive checkpoint failure: %v", err)
		}
		rec, _ := store.Load(id)
		if rec != nil {
			t.Fatalf("checkpoint advanced despite failure: %+v", rec)
		}
		keys := listKeys(t, cl, bucket)
		assertNoStaging(t, keys)
		prefixKeys := dataKeysForPrefix(keys, prefix+"/chain=")
		if len(prefixKeys) != 1 {
			t.Fatalf("expected committed data object despite checkpoint failure, got %v", prefixKeys)
		}
		if err := os.Chmod(cpDir, 0o755); err != nil {
			t.Fatal(err)
		}
		s2 := storage.NewSink(storage.SinkConfig{
			Name: "parquet_s3", Uploader: uploader, ChainSlug: "ethereum-mainnet", Prefix: prefix,
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: prefix + "/_checkpoint/checkpoint.json",
			JournalPath: journalPath,
		})
		if err := s2.Start(context.Background()); err != nil {
			t.Fatalf("recover after checkpoint failure: %v", err)
		}
		rec, _ = store.Load(id)
		if rec == nil || rec.Cursor != 5 {
			t.Fatalf("checkpoint after recovery = %+v, want 5", rec)
		}
		if _, err := os.Stat(journalPath); !os.IsNotExist(err) {
			t.Fatalf("journal should be removed after recovery: %v", err)
		}
		assertNoStaging(t, listKeys(t, cl, bucket))
	})

	t.Run("reorg_replacement_overwrites_same_range_object", func(t *testing.T) {
		dir := t.TempDir()
		prefix := "reorg"
		store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
		cur := int64(50)
		s := storage.NewSink(storage.SinkConfig{
			Name: "parquet_s3", Uploader: uploader, ChainSlug: "ethereum-mainnet", Prefix: prefix,
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: prefix + "/_checkpoint/checkpoint.json",
		})
		s.SetTopics(map[string]string{"t.block": "block"})
		s.SetWatermarkSource(func() *int64 { return &cur })
		old := blockRow(50)
		old["hash"] = "0xoldhash"
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{old}); err != nil {
			t.Fatal(err)
		}
		if err := s.FlushAll(context.Background()); err != nil {
			t.Fatal(err)
		}
		newRow := blockRow(50)
		newRow["hash"] = "0xnewhash"
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{newRow}); err != nil {
			t.Fatal(err)
		}
		if err := s.FlushAll(context.Background()); err != nil {
			t.Fatal(err)
		}
		keys := listKeys(t, cl, bucket)
		assertNoStaging(t, keys)
		prefixKeys := dataKeysForPrefix(keys, prefix+"/chain=")
		if len(prefixKeys) != 1 {
			t.Fatalf("reorg replacement should overwrite 1 range object, got %v", prefixKeys)
		}
		if !strings.HasSuffix(prefixKeys[0], "part-0000000050-0000000050.parquet") {
			t.Fatalf("unexpected reorg key %q", prefixKeys[0])
		}
		body, err := uploader.Get(context.Background(), prefixKeys[0])
		if err != nil {
			t.Fatal(err)
		}
		assertSnappyParquet(t, body)
		if !hasStringValue(t, body, "0xnewhash") || hasStringValue(t, body, "0xoldhash") {
			t.Fatalf("reorg replacement content did not overwrite old hash")
		}
	})

	t.Run("upload_failure_does_not_advance_checkpoint_and_recovers", func(t *testing.T) {
		dir := t.TempDir()
		prefix := "upload-fail"
		journalPath := filepath.Join(dir, "checkpoint.json.journal")
		store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
		faulty := &faultAtomicUploader{inner: uploader, failFinalSuffix: "entity=block"}
		cur := int64(20)
		s := storage.NewSink(storage.SinkConfig{
			Name: "parquet_s3", Uploader: faulty, ChainSlug: "ethereum-mainnet", Prefix: prefix,
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: prefix + "/_checkpoint/checkpoint.json",
			JournalPath: journalPath,
		})
		s.SetTopics(map[string]string{"t.block": "block"})
		s.SetWatermarkSource(func() *int64 { return &cur })
		if _, err := s.Send(context.Background(), "t.block", []map[string]any{blockRow(19), blockRow(20)}); err != nil {
			t.Fatal(err)
		}
		if err := s.FlushAll(context.Background()); err == nil {
			t.Fatal("expected simulated final upload failure")
		}
		if rec, _ := store.Load(id); rec != nil {
			t.Fatalf("checkpoint advanced despite upload failure: %+v", rec)
		}
		if _, err := os.Stat(journalPath); err != nil {
			t.Fatalf("journal must survive upload failure: %v", err)
		}
		// Restart with a healthy uploader: staged temp is promoted and only the
		// checkpoint is advanced, without re-uploading the batch.
		faulty.failFinalSuffix = ""
		s2 := storage.NewSink(storage.SinkConfig{
			Name: "parquet_s3", Uploader: faulty, ChainSlug: "ethereum-mainnet", Prefix: prefix,
			FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
			Checkpoint: store, CheckpointID: id, CheckpointKey: prefix + "/_checkpoint/checkpoint.json",
			JournalPath: journalPath,
		})
		if err := s2.Start(context.Background()); err != nil {
			t.Fatalf("recovery start: %v", err)
		}
		if rec, _ := store.Load(id); rec == nil || rec.Cursor != 20 {
			t.Fatalf("checkpoint after recovery = %+v, want 20", rec)
		}
		if _, err := os.Stat(journalPath); !os.IsNotExist(err) {
			t.Fatalf("journal should be removed after recovery: %v", err)
		}
		keys := listKeys(t, cl, bucket)
		assertNoStaging(t, keys)
		prefixKeys := dataKeysForPrefix(keys, prefix+"/chain=")
		if len(prefixKeys) != 1 {
			t.Fatalf("expected 1 recovered object, got %v", prefixKeys)
		}
		body, err := uploader.Get(context.Background(), prefixKeys[0])
		if err != nil {
			t.Fatal(err)
		}
		if n := decodeRowCount(t, body); n != 2 {
			t.Fatalf("recovered file rows = %d, want 2", n)
		}
		assertNoLocalStagingFiles(t, stagingDir)
	})

	t.Run("restart_duplicate_block_replay_overwrites_same_key", func(t *testing.T) {
		dir := t.TempDir()
		prefix := "replay"
		store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
		cur := int64(30)
		mk := func() *storage.Sink {
			s := storage.NewSink(storage.SinkConfig{
				Name: "parquet_s3", Uploader: uploader, ChainSlug: "ethereum-mainnet", Prefix: prefix,
				FlushInterval: 0, FlushMaxRows: 1_000_000, MaxFileBytes: 64 << 20, MaxBufferRecords: 1000,
				Checkpoint: store, CheckpointID: id, CheckpointKey: prefix + "/_checkpoint/checkpoint.json",
			})
			s.SetTopics(map[string]string{"t.block": "block"})
			s.SetWatermarkSource(func() *int64 { return &cur })
			return s
		}
		s1 := mk()
		if _, err := s1.Send(context.Background(), "t.block", []map[string]any{blockRow(30)}); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushAll(context.Background()); err != nil {
			t.Fatal(err)
		}
		// Simulate a restart replaying the same block range from the same
		// checkpoint/watermark: the deterministic Hive key must be overwritten.
		s2 := mk()
		if _, err := s2.Send(context.Background(), "t.block", []map[string]any{blockRow(30)}); err != nil {
			t.Fatal(err)
		}
		if err := s2.FlushAll(context.Background()); err != nil {
			t.Fatal(err)
		}
		keys := listKeys(t, cl, bucket)
		assertNoStaging(t, keys)
		prefixKeys := dataKeysForPrefix(keys, prefix+"/chain=")
		if len(prefixKeys) != 1 {
			t.Fatalf("duplicate replay should overwrite 1 range object, got %v", prefixKeys)
		}
		if !strings.HasSuffix(prefixKeys[0], "part-0000000030-0000000030.parquet") {
			t.Fatalf("unexpected replay key %q", prefixKeys[0])
		}
		body, err := uploader.Get(context.Background(), prefixKeys[0])
		if err != nil {
			t.Fatal(err)
		}
		assertSnappyParquet(t, body)
		if n := decodeRowCount(t, body); n != 1 {
			t.Fatalf("replayed file rows = %d, want 1", n)
		}
	})
}

// faultAtomicUploader forwards to a real AtomicUploader and can fail the
// final commit once for a matching key suffix.
type faultAtomicUploader struct {
	inner           *storage.S3Uploader
	failFinalSuffix string
	failed          bool
}

func (f *faultAtomicUploader) Put(ctx context.Context, key string, body []byte) error {
	return f.inner.Put(ctx, key, body)
}
func (f *faultAtomicUploader) Stage(ctx context.Context, key string, body []byte) error {
	return f.inner.Stage(ctx, key, body)
}
func (f *faultAtomicUploader) Commit(ctx context.Context, tempKey, finalKey string, body []byte) error {
	if f.failFinalSuffix != "" && !f.failed && strings.Contains(finalKey, f.failFinalSuffix) {
		f.failed = true
		return errors.New("simulated final upload failure")
	}
	return f.inner.Commit(ctx, tempKey, finalKey, body)
}
func (f *faultAtomicUploader) CommitStaged(ctx context.Context, tempKey, finalKey string) error {
	return f.inner.CommitStaged(ctx, tempKey, finalKey)
}
func (f *faultAtomicUploader) Abort(ctx context.Context, key string) error {
	return f.inner.Abort(ctx, key)
}
func (f *faultAtomicUploader) Stat(ctx context.Context, key string) (bool, int64, error) {
	return f.inner.Stat(ctx, key)
}
func (f *faultAtomicUploader) Get(ctx context.Context, key string) ([]byte, error) {
	return f.inner.Get(ctx, key)
}

func dataKeysForPrefix(keys []string, prefix string) []string {
	var out []string
	for _, k := range dataKeys(keys) {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out
}

func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func buildRPCStream(t *testing.T) string {
	t.Helper()
	root := repoRoot(t)
	out := filepath.Join(t.TempDir(), "rpcstream")
	cmd := exec.Command("go", "build", "-o", out, "./cmd/rpcstream")
	cmd.Dir = root
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build rpcstream: %v\n%s", err, b)
	}
	return out
}

// fakeEVM serves enough JSON-RPC for block-only ingestion.
func fakeEVM(t *testing.T, head int64) *httptest.Server {
	t.Helper()
	return fakeEVMRPC(t, head, nil, nil)
}

// fakeEVMRPC optionally blocks eth_getBlockByNumber for slowBlock until the
// client cancels the request (used to test SIGTERM during backfill).
func fakeEVMRPC(t *testing.T, head int64, slowBlock *int64, slowReached chan<- struct{}) *httptest.Server {
	t.Helper()
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string `json:"method"`
			ID     any    `json:"id"`
			Params []any  `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode rpc request: %v", err)
			return
		}
		var result any
		switch req.Method {
		case "eth_blockNumber":
			result = fmt.Sprintf("0x%x", head)
		case "eth_getBlockByNumber":
			n := head
			if len(req.Params) > 0 {
				if s, ok := req.Params[0].(string); ok {
					var parsed int64
					if _, err := fmt.Sscanf(strings.TrimPrefix(s, "0x"), "%x", &parsed); err == nil {
						n = parsed
					}
				}
			}
			if slowBlock != nil && n == *slowBlock {
				if slowReached != nil {
					once.Do(func() { close(slowReached) })
				}
				select {
				case <-r.Context().Done():
				case <-time.After(30 * time.Second):
				}
				return
			}
			result = map[string]any{
				"number":       fmt.Sprintf("0x%x", n),
				"hash":         fmt.Sprintf("0xblockhash%d", n),
				"parentHash":   fmt.Sprintf("0xblockhash%d", n-1),
				"nonce":        "0x0",
				"miner":        "0xminer",
				"gasLimit":     "0x1000",
				"gasUsed":      "0x500",
				"timestamp":    fmt.Sprintf("0x%x", testDateUnix+n),
				"transactions": []any{},
			}
		default:
			t.Errorf("unexpected JSON-RPC method %q", req.Method)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0", "id": req.ID, "result": result,
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func cliEnv(root, endpoint, bucket string) []string {
	return append(os.Environ(),
		"S3_ENDPOINT="+endpoint,
		"S3_BUCKET="+bucket,
		"S3_ACCESS_KEY=minioadmin",
		"S3_SECRET_KEY=minioadmin",
		"CHAIN_PROFILES_PATH="+filepath.Join(root, "internal", "config", "profiles", "chain_profiles.yaml"),
		"HEALTH_PORT=0",
		"RPCSTREAM_STRICT_WATERMARK=1",
	)
}

func writeCLIConfig(t *testing.T, dir, rpcURL, endpoint, bucket, checkpointPath, from string, flush map[string]any) string {
	t.Helper()
	flushLines := ""
	for _, k := range []string{"interval_seconds", "target_file_size_mb", "max_file_size_mb", "flush_on_shutdown"} {
		if v, ok := flush[k]; ok {
			flushLines += fmt.Sprintf("    %s: %v\n", k, v)
		}
	}
	fromValue := from
	if fromValue == "" {
		fromValue = "checkpoint"
	}
	yaml := fmt.Sprintf(`logLevel: info
sink:
  type: parquet_s3
  flush:
%s
pipeline:
  from: %s
chain:
  name: "ethereum"
  network: "mainnet"
entities:
  - "block"
erpc:
  project_id: main
  base_url: %s
  timeout_sec: 5
  max_retries: 1
  inflight:
    max_inflight: 4
    min_inflight: 1
s3:
  endpoint: %s
  bucket: %s
  prefix: raw
  access_key_env: S3_ACCESS_KEY
  secret_key_env: S3_SECRET_KEY
  region: us-east-1
  use_ssl: false
  checkpoint_path: %s
`, flushLines, fromValue, rpcURL, endpoint, bucket, checkpointPath)
	path := filepath.Join(dir, "pipeline.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestE2ECLIDockerS3MicroBatchAndShutdownFlush(t *testing.T) {
	requireDockerE2E(t)
	root := repoRoot(t)
	bin := buildRPCStream(t)
	endpoint, bucket := startSeaweed(t)
	cl := newS3Client(t, endpoint)
	rpcSrv := fakeEVM(t, 100)

	t.Run("backfill_commits_one_micro_batch_and_checkpoint", func(t *testing.T) {
		dir := t.TempDir()
		cpPath := filepath.Join(dir, "checkpoint.json")
		cfgPath := writeCLIConfig(t, dir, rpcSrv.URL, endpoint, bucket, cpPath, "",
			map[string]any{"interval_seconds": 300, "target_file_size_mb": 128, "max_file_size_mb": 512, "flush_on_shutdown": true})
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "--config", cfgPath, "run-backfill", "--from", "100", "--to", "102", "--workers", "1")
		cmd.Env = cliEnv(root, endpoint, bucket)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("run-backfill failed: %v\n%s", err, out)
		}
		raw, rerr := os.ReadFile(cpPath)
		if rerr != nil {
			t.Fatalf("read checkpoint: %v", rerr)
		}
		var cp struct {
			Cursor int64  `json:"cursor"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal(raw, &cp); err != nil {
			t.Fatalf("decode checkpoint: %v\n%s", err, raw)
		}
		if cp.Cursor != 102 {
			t.Fatalf("checkpoint cursor = %d, want 102 (json=%s)", cp.Cursor, raw)
		}
		if _, statErr := os.Stat(cpPath + ".journal"); !os.IsNotExist(statErr) {
			t.Fatalf("journal left behind after completed backfill: %v", statErr)
		}
		keys := listKeys(t, cl, bucket)
		assertNoStaging(t, keys)
		files := dataKeysForPrefix(keys, "raw/chain=ethereum-mainnet/entity=block/")
		if len(files) != 1 {
			t.Fatalf("backfill should produce exactly one micro-batch file, got %v (all keys=%v)", files, keys)
		}
		if !strings.Contains(files[0], "chain=ethereum-mainnet/entity=block/event_date=2025-12-29/part-0000000100-0000000102.parquet") {
			t.Fatalf("unexpected micro-batch key %q", files[0])
		}
		up, err := storage.NewS3Uploader(context.Background(), endpoint, bucket, "us-east-1", "minioadmin", "minioadmin", false)
		if err != nil {
			t.Fatal(err)
		}
		body, err := up.Get(context.Background(), files[0])
		if err != nil {
			t.Fatal(err)
		}
		assertSnappyParquet(t, body)
		if n := decodeRowCount(t, body); n != 3 {
			t.Fatalf("micro-batch file rows = %d, want 3", n)
		}
		mirror, err := up.Get(context.Background(), "raw/_checkpoint/checkpoint.json")
		if err != nil {
			t.Fatalf("checkpoint mirror missing: %v", err)
		}
		var m struct {
			Cursor int64 `json:"cursor"`
		}
		if err := json.Unmarshal(mirror, &m); err != nil || m.Cursor != 102 {
			t.Fatalf("mirror cursor = %d (%v), want 102", m.Cursor, err)
		}
		assertNoLocalStagingFiles(t, filepath.Join(dir, "staging"))
	})

	t.Run("realtime_shutdown_flushes_before_interval", func(t *testing.T) {
		// Use a separate bucket for a clean expected key set.
		shutdownBucket := fmt.Sprintf("rpcstream-e2e-shutdown-%d", time.Now().UnixNano())
		if _, err := storage.NewS3Uploader(context.Background(), endpoint, shutdownBucket, "us-east-1", "minioadmin", "minioadmin", false); err != nil {
			t.Fatalf("create shutdown bucket: %v", err)
		}
		cl2 := newS3Client(t, endpoint)
		dir := t.TempDir()
		cpPath := filepath.Join(dir, "checkpoint.json")
		cfgPath := writeCLIConfig(t, dir, rpcSrv.URL, endpoint, shutdownBucket, cpPath, "100",
			map[string]any{"interval_seconds": 300, "target_file_size_mb": 128, "max_file_size_mb": 512, "flush_on_shutdown": true})
		cmd := exec.Command(bin, "--config", cfgPath, "run")
		cmd.Env = cliEnv(root, endpoint, shutdownBucket)
		var buf syncBuffer
		cmd.Stdout = &buf
		cmd.Stderr = &buf
		if err := cmd.Start(); err != nil {
			t.Fatalf("start rpcstream: %v", err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Contains(buf.String(), "engine.processed") {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !strings.Contains(buf.String(), "engine.processed") {
			_ = cmd.Process.Kill()
			<-done
			t.Fatalf("realtime did not process block 100 in time:\n%s", buf.String())
		}
		// No checkpoint yet: timer interval is 300s and no size trigger fired.
		if _, err := os.Stat(cpPath); err == nil {
			_ = cmd.Process.Kill()
			<-done
			t.Fatalf("checkpoint written before shutdown despite 300s interval")
		}
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("send SIGTERM: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("rpcstream exit after SIGTERM: %v\n%s", err, buf.String())
			}
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			t.Fatalf("rpcstream did not exit after SIGTERM:\n%s", buf.String())
		}
		raw, err := os.ReadFile(cpPath)
		if err != nil {
			t.Fatalf("shutdown checkpoint missing: %v\n%s", err, buf.String())
		}
		var cp struct {
			Cursor int64 `json:"cursor"`
		}
		if err := json.Unmarshal(raw, &cp); err != nil || cp.Cursor != 100 {
			t.Fatalf("shutdown checkpoint cursor = %d (%v), want 100; json=%s", cp.Cursor, err, raw)
		}
		keys := listKeys(t, cl2, shutdownBucket)
		assertNoStaging(t, keys)
		files := dataKeysForPrefix(keys, "raw/chain=ethereum-mainnet/entity=block/")
		if len(files) != 1 {
			t.Fatalf("shutdown flush should write 1 file, got %v (all=%v)", files, keys)
		}
		if !strings.Contains(files[0], "part-0000000100-0000000100.parquet") {
			t.Fatalf("unexpected shutdown flush key %q", files[0])
		}
		up, err := storage.NewS3Uploader(context.Background(), endpoint, shutdownBucket, "us-east-1", "minioadmin", "minioadmin", false)
		if err != nil {
			t.Fatal(err)
		}
		body, err := up.Get(context.Background(), files[0])
		if err != nil {
			t.Fatal(err)
		}
		assertSnappyParquet(t, body)
		if n := decodeRowCount(t, body); n != 1 {
			t.Fatalf("shutdown file rows = %d, want 1", n)
		}
		if _, err := os.Stat(cpPath + ".journal"); !os.IsNotExist(err) {
			t.Fatalf("journal left after shutdown flush: %v", err)
		}
		assertNoLocalStagingFiles(t, filepath.Join(dir, "staging"))
	})

	t.Run("backfill_sigterm_flushes_completed_batch_and_exits", func(t *testing.T) {
		reached := make(chan struct{})
		slowBlock := int64(101)
		srv := fakeEVMRPC(t, 101, &slowBlock, reached)
		dir := t.TempDir()
		cpPath := filepath.Join(dir, "checkpoint.json")
		cfgPath := writeCLIConfig(t, dir, srv.URL, endpoint, bucket, cpPath, "100",
			map[string]any{"interval_seconds": 300, "target_file_size_mb": 128, "max_file_size_mb": 512, "flush_on_shutdown": true})
		cmd := exec.Command(bin, "--config", cfgPath, "run-backfill", "--from", "100", "--to", "101", "--workers", "1")
		cmd.Env = cliEnv(root, endpoint, bucket)
		var buf syncBuffer
		cmd.Stdout = &buf
		cmd.Stderr = &buf
		if err := cmd.Start(); err != nil {
			t.Fatalf("start backfill: %v", err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-reached:
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Fatalf("backfill did not reach slow block 101:\n%s", buf.String())
		}
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			_ = cmd.Process.Kill()
			<-done
			t.Fatalf("send SIGTERM: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("backfill should exit cleanly after SIGTERM: %v\n%s", err, buf.String())
			}
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Fatalf("backfill did not exit after SIGTERM:\n%s", buf.String())
		}
		raw, err := os.ReadFile(cpPath)
		if err != nil {
			t.Fatalf("checkpoint missing after backfill SIGTERM: %v\n%s", err, buf.String())
		}
		var cp struct {
			Cursor int64 `json:"cursor"`
		}
		if err := json.Unmarshal(raw, &cp); err != nil || cp.Cursor != 100 {
			t.Fatalf("checkpoint cursor = %d (%v), want 100; json=%s", cp.Cursor, err, raw)
		}
		if _, err := os.Stat(cpPath + ".journal"); !os.IsNotExist(err) {
			t.Fatalf("journal left after interrupted backfill: %v", err)
		}
		keys := listKeys(t, cl, bucket)
		assertNoStaging(t, keys)
		files := dataKeysForPrefix(keys, "raw/chain=ethereum-mainnet/entity=block/")
		var targetFile string
		for _, f := range files {
			if strings.HasSuffix(f, "part-0000000100-0000000100.parquet") {
				targetFile = f
			}
		}
		if targetFile == "" {
			t.Fatalf("interrupted backfill should flush block 100, got %v (all=%v)", files, keys)
		}
		up, err := storage.NewS3Uploader(context.Background(), endpoint, bucket, "us-east-1", "minioadmin", "minioadmin", false)
		if err != nil {
			t.Fatal(err)
		}
		body, err := up.Get(context.Background(), targetFile)
		if err != nil {
			t.Fatal(err)
		}
		assertSnappyParquet(t, body)
		if n := decodeRowCount(t, body); n != 1 {
			t.Fatalf("interrupted backfill file rows = %d, want 1", n)
		}
		assertNoLocalStagingFiles(t, filepath.Join(dir, "staging"))
	})
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
