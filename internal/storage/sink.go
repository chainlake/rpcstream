package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/utils"
)

// Uploader persists one Parquet object (S3 or Databricks Volume).
type Uploader interface {
	Put(ctx context.Context, key string, body []byte) error
}

// AtomicUploader is the optional staging/commit surface. Real object stores
// implement it so a batch is first written to a hidden staging key and then
// promoted to its final hive key. Uploaders without it fall back to a single
// direct Put (which is itself atomic on S3/Volumes).
type AtomicUploader interface {
	Stage(ctx context.Context, key string, body []byte) error
	Commit(ctx context.Context, tempKey, finalKey string, body []byte) error
	// CommitStaged promotes an already-uploaded staging object without
	// needing the original bytes in memory (used by crash recovery).
	CommitStaged(ctx context.Context, tempKey, finalKey string) error
	Abort(ctx context.Context, key string) error
}

// ObjectExister is used by crash recovery to check whether a final object is
// already durable. Optional.
type ObjectExister interface {
	Stat(ctx context.Context, key string) (bool, int64, error)
}

// ObjectReader lets crash recovery compare an already-present final object
// against the checksum recorded in the journal (e.g. a stale object from an
// older reorg must not be mistaken for the new batch). Optional.
type ObjectReader interface {
	Get(ctx context.Context, key string) ([]byte, error)
}

func isStagingKey(key string) bool {
	k := "/" + strings.TrimLeft(key, "/")
	return strings.Contains(k, "/_staging/")
}

func localStagingPath(root, key string) string {
	return filepath.Join(root, filepath.FromSlash(strings.TrimLeft(key, "/")))
}

func writeLocalStagingFile(path string, body []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

func removeLocalStagingFile(path string) error {
	_ = os.Remove(path + ".tmp")
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// S3Uploader writes to S3-compatible storage (MinIO/SeaweedFS/real S3).
// Mirrors ParquetS3Sink endpoint/bucket/prefix + static credentials.
type S3Uploader struct {
	client     *s3.Client
	bucket     string
	stagingDir string
}

func NewS3Uploader(ctx context.Context, endpoint, bucket, region, accessKey, secretKey string, useSSL bool) (*S3Uploader, error) {
	if region == "" {
		region = "us-east-1"
	}
	awscfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")),
	)
	if err != nil {
		return nil, fmt.Errorf("aws config: %w", err)
	}
	_ = useSSL
	client := s3.NewFromConfig(awscfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		o.UsePathStyle = true // required by MinIO / SeaweedFS / RustFS
	})
	u := &S3Uploader{
		client:     client,
		bucket:     bucket,
		stagingDir: filepath.Join(os.TempDir(), "rpcstream-s3-staging"),
	}
	// Auto-create the bucket on first use (mirror Python parquet writer).
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)}); err != nil {
		if _, cerr := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); cerr != nil {
			return nil, fmt.Errorf("s3 create bucket %s: %w", bucket, cerr)
		}
	}
	return u, nil
}

func (u *S3Uploader) Put(ctx context.Context, key string, body []byte) error {
	return u.put(ctx, key, body)
}

func (u *S3Uploader) put(ctx context.Context, key string, body []byte) error {
	_, err := u.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(u.bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(body),
	})
	if err != nil {
		return fmt.Errorf("s3 put %s: %w", key, err)
	}
	return nil
}

// SetStagingDir overrides the local directory used for temporary Parquet files
// before their final atomic upload to S3.
func (u *S3Uploader) SetStagingDir(dir string) {
	if strings.TrimSpace(dir) != "" {
		u.stagingDir = dir
	}
}

// StagingPath returns the local path for a staging/temp key.
func (u *S3Uploader) StagingPath(key string) string {
	return localStagingPath(u.stagingDir, key)
}

// Stage writes a temporary Parquet file to local disk. Nothing is uploaded to
// S3 until all temporary files in the batch are complete.
func (u *S3Uploader) Stage(_ context.Context, key string, body []byte) error {
	if err := writeLocalStagingFile(u.StagingPath(key), body); err != nil {
		return fmt.Errorf("s3 stage %s: %w", key, err)
	}
	return nil
}

// Commit atomically publishes the complete object to its final S3 key with a
// single PutObject (readers see either the old or the complete new object)
// and then deletes the local temp file.
func (u *S3Uploader) Commit(ctx context.Context, tempKey, finalKey string, body []byte) error {
	if body == nil {
		return u.CommitStaged(ctx, tempKey, finalKey)
	}
	if err := u.put(ctx, finalKey, body); err != nil {
		return fmt.Errorf("s3 commit %s -> %s: %w", tempKey, finalKey, err)
	}
	_ = u.Abort(ctx, tempKey)
	return nil
}

// CommitStaged streams the locally staged file to the final S3 key, then
// removes the local temp file.
func (u *S3Uploader) CommitStaged(ctx context.Context, tempKey, finalKey string) error {
	if err := u.putFile(ctx, finalKey, u.StagingPath(tempKey)); err != nil {
		return fmt.Errorf("s3 commit %s -> %s: %w", tempKey, finalKey, err)
	}
	_ = u.Abort(ctx, tempKey)
	return nil
}

func (u *S3Uploader) putFile(ctx context.Context, key, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	_, err = u.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(u.bucket),
		Key:           aws.String(key),
		Body:          f,
		ContentLength: aws.Int64(info.Size()),
	})
	if err != nil {
		return fmt.Errorf("s3 put %s: %w", key, err)
	}
	return nil
}

func (u *S3Uploader) Abort(_ context.Context, key string) error {
	if err := removeLocalStagingFile(u.StagingPath(key)); err != nil {
		return fmt.Errorf("s3 abort %s: %w", key, err)
	}
	return nil
}

func (u *S3Uploader) Stat(ctx context.Context, key string) (bool, int64, error) {
	if isStagingKey(key) {
		info, err := os.Stat(u.StagingPath(key))
		if err != nil {
			if os.IsNotExist(err) {
				return false, 0, nil
			}
			return false, 0, err
		}
		return true, info.Size(), nil
	}
	out, err := u.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(u.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		// HeadObject returns a generic 404; treat a missing key as absent.
		if strings.Contains(strings.ToLower(err.Error()), "not found") ||
			strings.Contains(err.Error(), "StatusCode: 404") ||
			strings.Contains(err.Error(), "404") {
			return false, 0, nil
		}
		return false, 0, err
	}
	var n int64
	if out.ContentLength != nil {
		n = *out.ContentLength
	}
	return true, n, nil
}

func (u *S3Uploader) Get(ctx context.Context, key string) ([]byte, error) {
	out, err := u.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(u.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, fmt.Errorf("s3 get %s: %w", key, err)
	}
	defer out.Body.Close()
	body, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, fmt.Errorf("s3 read %s: %w", key, err)
	}
	return body, nil
}

// DatabricksUploader writes Parquet objects via the Files API to
// /Volumes/<catalog>/<schema>/<volume>/... (mirror databricks_writer.py).
type DatabricksUploader struct {
	http       *http.Client
	host       string
	token      string
	baseDir    string // /Volumes/<catalog>/<schema>/<volume>[/prefix]
	stagingDir string // local directory for temporary Parquet files
}

const defaultUploadTimeout = time.Hour

// UploadTimeout bounds a storage flush/upload phase (including Databricks HTTP
// requests and shutdown flush). It defaults to 1h so large Parquet objects on a
// slow uplink are not aborted mid-upload; override with
// RPCSTREAM_UPLOAD_TIMEOUT using a Go duration string (for example 2h).
func UploadTimeout() time.Duration {
	if v := strings.TrimSpace(os.Getenv("RPCSTREAM_UPLOAD_TIMEOUT")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return defaultUploadTimeout
}

func NewDatabricksUploader(host, token, catalog, schema, volume, prefix string) *DatabricksUploader {
	base := "/Volumes/" + catalog + "/" + schema + "/" + volume
	if prefix != "" {
		base += "/" + strings.Trim(prefix, "/")
	}
	return &DatabricksUploader{
		http:       &http.Client{Timeout: UploadTimeout()},
		host:       strings.TrimRight(host, "/"),
		token:      token,
		baseDir:    base,
		stagingDir: filepath.Join(os.TempDir(), "rpcstream-databricks-staging"),
	}
}

// SetStagingDir overrides the local directory used for temporary Parquet files
// before the final atomic upload to the Databricks Volume.
func (u *DatabricksUploader) SetStagingDir(dir string) {
	if strings.TrimSpace(dir) != "" {
		u.stagingDir = dir
	}
}

// StagingPath returns the local path used to stage a temporary object.
func (u *DatabricksUploader) StagingPath(key string) string {
	return u.localStagingPath(key)
}

func (u *DatabricksUploader) localStagingPath(key string) string {
	return localStagingPath(u.stagingDir, key)
}

func (u *DatabricksUploader) objectPath(key string) string {
	segs := strings.Split(u.baseDir+"/"+strings.Trim(key, "/"), "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	// Restore slashes (PathEscape escapes them).
	return strings.Join(segs, "/")
}

// Put uploads one object (overwrite=true for idempotent reruns).
func (u *DatabricksUploader) Put(ctx context.Context, key string, body []byte) error {
	return u.putReader(ctx, key, bytes.NewReader(body), int64(len(body)))
}

func (u *DatabricksUploader) putReader(ctx context.Context, key string, body io.Reader, size int64) error {
	endpoint := u.host + "/api/2.0/fs/files/" + u.objectPath(key) + "?overwrite=true"
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	req.Header.Set("Authorization", "Bearer "+u.token)
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := u.http.Do(req)
	if err != nil {
		return fmt.Errorf("databricks put %s: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("databricks put %s: status %d", key, resp.StatusCode)
	}
	return nil
}

// putFile streams one local file directly to the Files API without loading it
// into memory.
func (u *DatabricksUploader) putFile(ctx context.Context, key, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	return u.putReader(ctx, key, f, info.Size())
}

// Stage writes the temporary Parquet file to local disk (on the persistent
// checkpoint volume), NOT into the Databricks Volume. Unity Catalog Volumes
// expose no rename Files API, so Commit performs one atomic PUT to the final
// path from the staged bytes, then deletes the local temp file. Readers only
// ever see the complete final object (or the previous version).
func (u *DatabricksUploader) Stage(_ context.Context, key string, body []byte) error {
	if err := writeLocalStagingFile(u.localStagingPath(key), body); err != nil {
		return fmt.Errorf("databricks stage %s: %w", key, err)
	}
	return nil
}

func (u *DatabricksUploader) Commit(ctx context.Context, tempKey, finalKey string, body []byte) error {
	if body == nil {
		return u.CommitStaged(ctx, tempKey, finalKey)
	}
	if err := u.Put(ctx, finalKey, body); err != nil {
		return fmt.Errorf("databricks commit %s -> %s: %w", tempKey, finalKey, err)
	}
	_ = u.Abort(ctx, tempKey)
	return nil
}

// CommitStaged streams the locally staged file to the final path, then removes
// the local temp file.
func (u *DatabricksUploader) CommitStaged(ctx context.Context, tempKey, finalKey string) error {
	if err := u.putFile(ctx, finalKey, u.localStagingPath(tempKey)); err != nil {
		return fmt.Errorf("databricks commit %s -> %s: %w", tempKey, finalKey, err)
	}
	_ = u.Abort(ctx, tempKey)
	return nil
}

func (u *DatabricksUploader) Get(ctx context.Context, key string) ([]byte, error) {
	endpoint := u.host + "/api/2.0/fs/files/" + u.objectPath(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+u.token)
	resp, err := u.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("databricks get %s: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("databricks get %s: status %d", key, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("databricks read %s: %w", key, err)
	}
	return body, nil
}

// Abort removes the local staging file/temp file.
func (u *DatabricksUploader) Abort(_ context.Context, key string) error {
	if err := removeLocalStagingFile(u.localStagingPath(key)); err != nil {
		return fmt.Errorf("databricks abort %s: %w", key, err)
	}
	return nil
}

func (u *DatabricksUploader) Stat(ctx context.Context, key string) (bool, int64, error) {
	if isStagingKey(key) {
		info, err := os.Stat(u.localStagingPath(key))
		if err != nil {
			if os.IsNotExist(err) {
				return false, 0, nil
			}
			return false, 0, err
		}
		return true, info.Size(), nil
	}
	endpoint := u.host + "/api/2.0/fs/files/" + u.objectPath(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return false, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+u.token)
	resp, err := u.http.Do(req)
	if err != nil {
		return false, 0, fmt.Errorf("databricks head %s: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return false, 0, nil
	}
	if resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
		// Some Files API deployments do not implement HEAD; fall back to GET.
		resp.Body.Close()
		gre, gerr := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if gerr != nil {
			return false, 0, gerr
		}
		gre.Header.Set("Authorization", "Bearer "+u.token)
		gresp, gerr := u.http.Do(gre)
		if gerr != nil {
			return false, 0, fmt.Errorf("databricks get %s: %w", key, gerr)
		}
		defer gresp.Body.Close()
		if gresp.StatusCode == http.StatusNotFound {
			return false, 0, nil
		}
		if gresp.StatusCode < 200 || gresp.StatusCode >= 300 {
			return false, 0, fmt.Errorf("databricks get %s: status %d", key, gresp.StatusCode)
		}
		n, _ := io.Copy(io.Discard, gresp.Body)
		return true, n, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, 0, fmt.Errorf("databricks head %s: status %d", key, resp.StatusCode)
	}
	return true, resp.ContentLength, nil
}

// pendingFuture resolves when its rows are flushed to the object store.
type pendingFuture struct {
	done chan struct{}
	err  error
	n    int
}

func (f *pendingFuture) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.done:
		return f.err
	}
}

// entityBuffer is defined in buffer.go (compact column-aligned row storage).

// CursorRange is an inclusive cursor range attached to the last flushed batch.
type CursorRange struct {
	First int64 `json:"first"`
	Last  int64 `json:"last"`
}

// EntityBufferSnapshot describes buffered rows for one entity.
type EntityBufferSnapshot struct {
	Entity         string `json:"entity"`
	BufferedRows   int64  `json:"buffered_rows"`
	EstimatedBytes int64  `json:"estimated_bytes"`
	FirstCursor    *int64 `json:"first_cursor"`
	LastCursor     *int64 `json:"last_cursor"`
}

// BufferSnapshot is the read-only view of the in-memory micro-batch buffer.
type BufferSnapshot struct {
	TotalBufferedRows      int64                  `json:"total_buffered_rows"`
	EstimatedBufferedBytes int64                  `json:"estimated_buffered_bytes"`
	EntityCount            int                    `json:"entity_count"`
	Entities               []EntityBufferSnapshot `json:"entities"`
}

// FlushPolicySnapshot exposes the configured micro-batch flush policy.
type FlushPolicySnapshot struct {
	MaxFlushIntervalMs  int64  `json:"max_flush_interval_ms"`
	TargetFileBytes     int64  `json:"target_file_bytes"`
	MaxFileBytes        int64  `json:"max_file_bytes"`
	FlushOnShutdown     bool   `json:"flush_on_shutdown"`
	ActiveTriggerPolicy string `json:"active_trigger_policy"`
	MaxRows             int    `json:"max_rows,omitempty"`
	MaxBlocks           int64  `json:"max_blocks,omitempty"`
	MaxBufferRecords    int    `json:"max_buffer_records,omitempty"`
	MaxBufferBytes      int64  `json:"max_buffer_bytes,omitempty"`
}

// FlushActivitySnapshot exposes counters updated only at the durable micro-batch
// commit boundary (after every object is published and the checkpoint saved).
type FlushActivitySnapshot struct {
	SuccessfulFlushBatches int64        `json:"successful_flush_batches"`
	FailedFlushBatches     int64        `json:"failed_flush_batches"`
	ParquetFilesPublished  int64        `json:"parquet_files_published"`
	RowsFlushed            int64        `json:"rows_flushed"`
	BytesWritten           int64        `json:"bytes_written"`
	LastSuccessfulFlushAt  *time.Time   `json:"last_successful_flush_at"`
	LastFlushDurationMs    *float64     `json:"last_flush_duration_ms"`
	LastFlushCursorRange   *CursorRange `json:"last_flush_cursor_range"`
	LastFlushError         *string      `json:"last_flush_error"`
}

// SinkSnapshot is the complete read-only observability snapshot of a storage
// micro-batch sink. State is one of buffering, flushing, flush_failed, idle.
type SinkSnapshot struct {
	State  string                `json:"state"`
	Buffer BufferSnapshot        `json:"buffer"`
	Policy FlushPolicySnapshot   `json:"policy"`
	Flush  FlushActivitySnapshot `json:"flush"`
}

type sinkFlushStats struct {
	successfulBatches int64
	failedBatches     int64
	filesPublished    int64
	rowsFlushed       int64
	bytesWritten      int64
	lastSuccessAt     time.Time
	lastDuration      time.Duration
	hasDuration       bool
	lastRange         *CursorRange
	lastError         string
}

// Sink buffers rows per entity and flushes Parquet objects (mirror ParquetS3Sink).
type Sink struct {
	mu            sync.Mutex
	name          string
	uploader      Uploader
	chainSlug     string
	prefix        string
	buffers       map[string]*entityBuffer
	flushMaxRows  int
	flushMaxBlock int64
	flushInterval time.Duration
	checkpoint    *checkpoint.FileStore
	checkpointID  checkpoint.Identity
	checkpointKey string // S3 _checkpoint key or databricks _checkpoint path ("" = skip mirror)
	// checkpoint/state topics are acked without storing (durable resume is
	// the checkpoint file; state is in-run only). Mirror Python send().
	checkpointTopic string
	stateTopic      string
	dlqTopic        string
	topicToEntity   map[string]string
	startOnce       sync.Once
	logger          Logger
	// kumaPushURL mirrors Python's KUMA_PUSH_URL: after each successful
	// flush, fire-and-forget GET url?status=up&msg=blocks <first>-<last>&ping=<ms>.
	// Empty disables. Never blocks ingestion.
	kumaPushURL string
	lastFlushTs time.Time
	// totalBuffered is the sum of rows across all entity buffers; it bounds
	// peak RSS independently of flush_interval_sec.
	totalBuffered int
	maxTotalRows  int
	// Micro-batch policy extensions.
	targetFileBytes  int64 // preferred Parquet file size / flush trigger
	maxFileBytes     int64 // hard max per-file size cap
	maxBufferRecords int
	maxBufferBytes   int64
	bufferedBytes    int64
	// inflightBytes counts estimated rows/encoded objects retained by the
	// serialized flush/pending batch so the memory budget covers both active
	// and flushing batches.
	inflightBytes   int64
	flushOnShutdown bool
	journalPath     string
	// Spool mode: rows are written to local Parquet chunks (spoolDir) until a
	// batch flush stream-merges and streams them to the uploader.
	spoolDir           string
	spool              *spoolStore
	pendingSpoolFiles  []string
	omitChainPartition bool
	chainUID           string
	watermark          func() *int64
	// flushMu serializes timer/size/shutdown flushes so two goroutines never
	// submit the same buffer twice.
	flushMu        sync.Mutex
	pending        *flushBatch
	lastCheckpoint int64
	haveCheckpoint bool
	// checkpointSaveHook is a test seam for injecting a checkpoint-write
	// failure after all object commits succeeded.
	checkpointSaveHook func(cursor int64) error
	// maxBufferConfigured records whether max_buffer_records was explicitly
	// configured (for the policy snapshot; the safety bound always applies).
	maxBufferConfigured      bool
	maxBufferBytesConfigured bool
	// statsMu guards the read-only observability state below. It is separate
	// from mu/flushMu so Snapshot never blocks ingestion or an in-flight flush.
	statsMu      sync.Mutex
	flushing     bool
	retryPending bool
	flushStats   sinkFlushStats

	retryCh      chan struct{}
	flushResetCh chan struct{}
	asyncFlushCh chan struct{}
	retryBase    time.Duration
	retryMax     time.Duration
}

// Logger is the minimal interface for debug logging (mirrors internal/logger).
type Logger interface {
	Debug(msg string, kv ...any)
	Info(msg string, kv ...any)
	Warn(msg string, kv ...any)
	Error(msg string, kv ...any)
}

// SinkConfig mirrors the s3:/databricks: flush policy.
type SinkConfig struct {
	Name          string
	Uploader      Uploader
	ChainSlug     string
	Prefix        string
	FlushMaxRows  int
	FlushMaxBlock int64
	FlushInterval time.Duration
	Checkpoint    *checkpoint.FileStore
	CheckpointID  checkpoint.Identity
	CheckpointKey string
	DLQTopic      string
	Logger        Logger
	// MaxTotalRows caps rows buffered across all entities.
	MaxTotalRows int
	// TargetFileBytes is the preferred Parquet file size (flush trigger and
	// chunk target); MaxFileBytes is the hard per-file cap.
	TargetFileBytes  int64
	MaxFileBytes     int64
	MaxBufferRecords int
	// MaxBufferBytes caps total estimated buffered payload bytes across all
	// entities. Zero uses the 32 MiB default budget.
	MaxBufferBytes int64
	// FlushOnShutdown flushes the tail on Close(). Default true; set
	// FlushOnShutdownSet to explicitly choose false.
	FlushOnShutdown    bool
	FlushOnShutdownSet bool
	// JournalPath is the local batch journal used for crash recovery. When
	// empty it defaults to <checkpoint path>.journal.
	JournalPath string
	// SpoolDir enables the disk-backed streaming Parquet mode. When set, rows
	// are spooled to local Parquet chunks instead of being retained in memory
	// for the entire flush interval.
	SpoolDir string
	// OmitChainPartition drops the chain=<slug>/ level from Hive object keys.
	// Network-scoped Databricks volumes already encode the chain/network.
	OmitChainPartition bool
	// ChainUID is the stable V3 chain identity injected into every business
	// Parquet row as chain_uid. When empty, CheckpointID.ChainUID is used.
	ChainUID string
	// KumaPushURL mirrors Python's KUMA_PUSH_URL (push monitor heartbeat).
	KumaPushURL string
}

func NewSink(cfg SinkConfig) *Sink {
	const defaultTargetBytes = int64(128 << 20)
	const defaultMaxBytes = int64(512 << 20)
	const defaultMaxBufferBytes = int64(32 << 20)
	if cfg.TargetFileBytes <= 0 && cfg.MaxFileBytes <= 0 {
		cfg.TargetFileBytes = defaultTargetBytes
		cfg.MaxFileBytes = defaultMaxBytes
	} else if cfg.TargetFileBytes <= 0 {
		// Backward compatibility: callers that only set MaxFileBytes historically
		// used it as both target and cap.
		cfg.TargetFileBytes = cfg.MaxFileBytes
	} else if cfg.MaxFileBytes <= 0 {
		cfg.MaxFileBytes = defaultMaxBytes
		if cfg.MaxFileBytes < cfg.TargetFileBytes {
			cfg.MaxFileBytes = cfg.TargetFileBytes
		}
	}
	if cfg.TargetFileBytes > cfg.MaxFileBytes {
		cfg.TargetFileBytes = cfg.MaxFileBytes
	}
	maxTotal := cfg.MaxTotalRows
	if maxTotal <= 0 && cfg.MaxBufferRecords > 0 {
		maxTotal = cfg.MaxBufferRecords
	}
	if maxTotal <= 0 {
		// Safety memory bound; time/target-size are the primary triggers.
		maxTotal = 1_000_000
	}
	maxBufferConfigured := cfg.MaxBufferRecords > 0
	if cfg.MaxBufferRecords <= 0 {
		cfg.MaxBufferRecords = maxTotal
	}
	if cfg.MaxBufferBytes <= 0 {
		cfg.MaxBufferBytes = defaultMaxBufferBytes
	}
	if !cfg.FlushOnShutdownSet {
		cfg.FlushOnShutdown = true
	}
	journalPath := cfg.JournalPath
	if journalPath == "" && cfg.Checkpoint != nil {
		journalPath = cfg.Checkpoint.Path() + ".journal"
	}
	chainUID := strings.TrimSpace(cfg.ChainUID)
	if chainUID == "" {
		chainUID = strings.TrimSpace(cfg.CheckpointID.ChainUID)
	}
	s := &Sink{
		name: cfg.Name, uploader: cfg.Uploader, chainSlug: cfg.ChainSlug,
		prefix: cfg.Prefix, buffers: map[string]*entityBuffer{},
		flushMaxRows: cfg.FlushMaxRows, flushMaxBlock: cfg.FlushMaxBlock,
		flushInterval: cfg.FlushInterval, checkpoint: cfg.Checkpoint,
		checkpointID: cfg.CheckpointID, checkpointKey: cfg.CheckpointKey, dlqTopic: cfg.DLQTopic,
		logger: cfg.Logger, maxTotalRows: maxTotal, kumaPushURL: strings.TrimSpace(cfg.KumaPushURL),
		targetFileBytes: cfg.TargetFileBytes, maxFileBytes: cfg.MaxFileBytes,
		maxBufferRecords: cfg.MaxBufferRecords, maxBufferBytes: cfg.MaxBufferBytes,
		flushOnShutdown: cfg.FlushOnShutdown, journalPath: journalPath,
		spoolDir:            cfg.SpoolDir,
		omitChainPartition:  cfg.OmitChainPartition,
		chainUID:            chainUID,
		maxBufferConfigured: maxBufferConfigured,
		lastCheckpoint:      -1,
		retryCh:             make(chan struct{}, 1),
		flushResetCh:        make(chan struct{}, 1),
		asyncFlushCh:        make(chan struct{}, 1),
		retryBase:           time.Second,
		retryMax:            30 * time.Second,
	}
	if s.spoolDir != "" {
		s.spool = &spoolStore{entities: map[string]*spoolEntity{}}
	}
	if cfg.Checkpoint != nil {
		if rec, err := cfg.Checkpoint.Load(cfg.CheckpointID); err == nil && rec != nil {
			s.lastCheckpoint = rec.Cursor
			s.haveCheckpoint = true
		}
	}
	return s
}

func (s *Sink) Name() string { return s.name }

// SetWatermarkSource wires the runner's contiguous commit watermark. Flush
// snapshots this value as the checkpoint target: only rows at or below the
// contiguous watermark are sent to a micro-batch.
func (s *Sink) SetWatermarkSource(fn func() *int64) { s.watermark = fn }

func (s *Sink) Start(ctx context.Context) error {
	s.startOnce.Do(func() {
		if err := s.recoverJournal(ctx); err != nil {
			s.statsMu.Lock()
			s.retryPending = true
			s.flushStats.lastError = utils.SanitizeMessage(err.Error(), 256)
			s.statsMu.Unlock()
			if s.logger != nil {
				s.logger.Warn("storage.journal_recovery_failed", "error", err.Error())
			}
			s.notifyRetry()
		}
		if err := s.resetSpool(); err != nil && s.logger != nil {
			s.logger.Warn("storage.spool_reset_failed", "error", err.Error())
		}
		go s.flushLoop(ctx)
	})
	return nil
}

func (s *Sink) Close() error {
	if !s.flushOnShutdown {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), UploadTimeout())
	defer cancel()
	return s.FlushAll(ctx)
}

// Send buffers rows; the future resolves when the rows are enqueued.
func (s *Sink) Send(ctx context.Context, topic string, rows []map[string]any) (sink.Waiter, error) {
	entity := topic // run.go passes topic maps; storage resolves entity below via SetTopics
	return s.sendEntity(ctx, entity, rows)
}

// Topics maps topic->entity for Send(); set once at wiring.
func (s *Sink) SetTopics(topicToEntity map[string]string) { s.topicToEntity = topicToEntity }

// injectBusinessChainUID stamps the active V3 chain identity onto every
// business entity row at the shared storage boundary, so standard compact
// buffers, spool Parquet chunks, replay/retry rows and both S3/Databricks sinks
// all retain the same non-null chain_uid.
func (s *Sink) injectBusinessChainUID(entity string, rows []map[string]any) error {
	if !isBusinessEntity(entity) {
		return nil
	}
	if strings.TrimSpace(s.chainUID) == "" {
		return fmt.Errorf("storage sink: runtime chain_uid is required for business entity %q", entity)
	}
	for _, row := range rows {
		if row == nil {
			continue
		}
		row[chainUIDField] = s.chainUID
	}
	return nil
}

// SetSystemTopics marks checkpoint/state topics as ack-without-store.
func (s *Sink) SetSystemTopics(checkpointTopic, stateTopic string) {
	s.checkpointTopic = checkpointTopic
	s.stateTopic = stateTopic
}

func (s *Sink) sendEntity(ctx context.Context, topic string, rows []map[string]any) (sink.Waiter, error) {
	// Checkpoint/state topics are acked without storing (mirror Python:
	// durable resume is driven by the checkpoint file; state is in-run only).
	if topic == s.checkpointTopic || topic == s.stateTopic {
		f := &pendingFuture{done: make(chan struct{})}
		close(f.done)
		return f, nil
	}
	entity := topic
	if s.topicToEntity != nil {
		if e, ok := s.topicToEntity[topic]; ok {
			entity = e
		}
	}
	if err := s.injectBusinessChainUID(entity, rows); err != nil {
		return nil, err
	}
	layout, layoutErr := parquetLayoutFor(entity) // unknown entities keep raw fallback
	if s.spoolEnabled() {
		if layoutErr != nil {
			layout = nil
		}
		return s.sendEntitySpool(ctx, topic, entity, layout, rows)
	}
	f := &pendingFuture{done: make(chan struct{})}
	s.mu.Lock()
	buf := s.buffers[entity]
	if buf == nil {
		buf = &entityBuffer{since: time.Now(), layout: layout}
		s.buffers[entity] = buf
	}
	added := 0
	var addedBytes int64
	now := time.Now()
	for _, row := range rows {
		if row == nil {
			continue
		}
		cursor := cursorOf(row)
		size := estimateRowBytes(row)
		if buf.layout != nil {
			buf.appendCompactRow(buf.layout, row, cursor, rowEventUnixSec(row), size, now)
		} else {
			buf.appendRawRow(row, cursor, size, now)
		}
		addedBytes += size
		f.n++
		added++
	}
	s.totalBuffered += added
	s.bufferedBytes += addedBytes
	shouldFlush := s.shouldFlushLocked(buf)
	waitBudget := !shouldFlush && s.maxBufferBytes > 0 && s.bufferedBytes+s.inflightBytes >= s.maxBufferBytes
	s.mu.Unlock()
	// Acknowledge enqueue immediately so the engine never blocks on flush
	// (mirror Python send()). Durability is enforced at the micro-batch
	// commit boundary (flush -> checkpoint).
	close(f.done)
	if shouldFlush {
		if err := s.FlushAll(ctx); err != nil && s.logger != nil {
			s.logger.Warn("storage.size_flush_failed", "error", err.Error())
		}
	} else if waitBudget {
		// Active buffer + in-flight batch reached the memory budget. Wait for
		// the in-flight flush to release memory instead of accumulating
		// unbounded rows while storage is slow.
		s.waitForBufferBudget(ctx)
	}
	return f, nil
}

func (s *Sink) waitForBufferBudget(ctx context.Context) {
	backoff := 10 * time.Millisecond
	for {
		s.mu.Lock()
		ok := s.maxBufferBytes <= 0 || s.bufferedBytes+s.inflightBytes < s.maxBufferBytes
		s.mu.Unlock()
		if ok {
			return
		}
		s.statsMu.Lock()
		needsRetry := s.retryPending && !s.flushing
		s.statsMu.Unlock()
		if needsRetry {
			// A failed batch is retained in memory; retry it so the budget can
			// drain once storage recovers instead of stalling until timeout.
			_ = s.FlushAll(ctx)
			backoff *= 2
			if backoff > time.Second {
				backoff = time.Second
			}
		} else {
			backoff = 10 * time.Millisecond
		}
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

func (s *Sink) shouldFlushLocked(buf *entityBuffer) bool {
	// Primary size trigger: buffered data reached the target Parquet size.
	if s.targetFileBytes > 0 && s.bufferedBytes >= s.targetFileBytes {
		return true
	}
	// Memory budget trigger: estimated buffered payload bytes across all
	// entities reached the configured limit.
	if s.maxBufferBytes > 0 && s.bufferedBytes >= s.maxBufferBytes {
		return true
	}
	// Optional safety/legacy triggers (disabled unless configured).
	if s.maxBufferRecords > 0 && s.totalBuffered >= s.maxBufferRecords {
		return true
	}
	if s.flushMaxRows > 0 && buf.count() >= s.flushMaxRows {
		return true
	}
	if s.flushMaxBlock > 0 && buf.count() > 0 && buf.last-buf.first+1 >= s.flushMaxBlock {
		return true
	}
	return false
}

// SendCheckpoint flushes all buffered rows up to the checkpoint cursor and
// then advances the file. It is also the explicit final-shutdown boundary.
func (s *Sink) SendCheckpoint(ctx context.Context, _ string, row map[string]any) (sink.Waiter, error) {
	f := &pendingFuture{done: make(chan struct{}), n: 1}
	cursor := cursorInt(row)
	s.flushMu.Lock()
	err := s.flushLocked(ctx, flushOptions{target: &cursor, forceCheckpoint: true})
	s.flushMu.Unlock()
	f.err = err
	close(f.done)
	return f, nil
}

// Flush encodes + uploads one entity buffer (no checkpoint advancement).
func (s *Sink) Flush(entity string) error {
	return s.FlushAll(context.Background(), entity)
}

// FlushAll performs one micro-batch commit for all entities (or the listed
// subset). A full flush snapshots the contiguous watermark and advances the
// checkpoint only after every Parquet object is durably committed.
func (s *Sink) FlushAll(ctx context.Context, only ...string) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.flushLocked(ctx, flushOptions{only: only})
}

type flushOptions struct {
	only            []string
	target          *int64
	forceCheckpoint bool
}

// flushLocked wraps the single commit path with observability state/counters.
// Callers must hold s.flushMu. The inner function never updates counters before
// the durable commit boundary succeeds.
func (s *Sink) flushLocked(ctx context.Context, opts flushOptions) error {
	start := time.Now()
	s.statsMu.Lock()
	s.flushing = true
	s.statsMu.Unlock()
	err := s.flushCommitLocked(ctx, opts)
	if err != nil {
		s.recordFlushFailure(err, time.Since(start))
		return err
	}
	s.statsMu.Lock()
	s.flushing = false
	s.retryPending = false
	s.statsMu.Unlock()
	return nil
}

// flushCommitLocked is the single commit path. Callers must hold s.flushMu.
func (s *Sink) flushCommitLocked(ctx context.Context, opts flushOptions) error {
	if s.spoolEnabled() {
		return s.flushCommitSpoolLocked(ctx, opts)
	}
	dlog("flushall-enter", "only", opts.only)
	// First finish any batch that failed at an earlier step (upload or
	// checkpoint). This prevents overlapping batches from being committed
	// twice and lets recovery reuse already-staged objects.
	if s.pending != nil {
		if err := s.finishBatchLocked(ctx, s.pending); err != nil {
			return err
		}
		s.pending = nil
		s.setInflightBytes(0)
	}
	// A journal not backed by an in-memory pending batch means a previous
	// process (or a failed startup recovery) left an interrupted commit.
	if s.pending == nil && s.journalPath != "" {
		if _, err := os.Stat(s.journalPath); err == nil {
			if err := s.recoverJournal(ctx); err != nil {
				return err
			}
		}
	}

	hasTarget := false
	var target int64
	if opts.target != nil {
		hasTarget = true
		target = *opts.target
	} else if len(opts.only) == 0 && s.watermark != nil {
		if wm := s.watermark(); wm != nil {
			hasTarget = true
			target = *wm
		}
	}
	// A partial entity flush intentionally takes every buffered row of that
	// entity and never advances the checkpoint.
	saveCP := hasTarget && len(opts.only) == 0
	if opts.forceCheckpoint {
		saveCP = true
	}

	s.mu.Lock()
	entities := opts.only
	if len(entities) == 0 {
		for e := range s.buffers {
			entities = append(entities, e)
		}
	}
	sort.Strings(entities)
	selected := map[string]*entityBuffer{}
	for _, e := range entities {
		buf := s.buffers[e]
		if buf == nil || buf.count() == 0 {
			continue
		}
		if !hasTarget || len(opts.only) > 0 {
			selected[e] = buf
			delete(s.buffers, e)
			continue
		}
		// Fast paths: the whole buffer is eligible (common flush) or nothing
		// is eligible (watermark behind every buffered row).
		if buf.last <= target {
			selected[e] = buf
			delete(s.buffers, e)
			continue
		}
		if buf.first > target {
			continue
		}
		take, keep := splitEntityBufferByCursor(buf, target)
		if take != nil {
			selected[e] = take
		}
		if keep != nil {
			s.buffers[e] = keep
		} else {
			delete(s.buffers, e)
		}
	}
	s.recalcLocked()
	var selectedBytes int64
	for _, b := range selected {
		selectedBytes += b.bytes
	}
	if len(selected) > 0 {
		s.inflightBytes = selectedBytes
	}
	s.mu.Unlock()

	if len(selected) == 0 {
		if saveCP && hasTarget {
			return s.saveCheckpoint(target)
		}
		return nil
	}

	batchID := newBatchID()
	batch := &flushBatch{journal: batchJournal{
		BatchID: batchID, TargetCursor: -1, CreatedAtMs: time.Now().UnixMilli(),
	}}
	if saveCP && hasTarget {
		batch.journal.TargetCursor = target
	}
	appendChunks := func(entity string, since time.Time, chunks []encodedChunk) {
		for i, chunk := range chunks {
			key := s.hiveKey(entity, chunk.first, chunk.last, since)
			if len(chunks) > 1 {
				key = strings.TrimSuffix(key, ".parquet") + fmt.Sprintf("-p%03d.parquet", i)
			}
			batch.objects = append(batch.objects, batchObject{
				journalObject: journalObject{
					Entity: entity, TempKey: stagingKey(s.prefix, batchID, key), FinalKey: key,
					Rows: chunk.rows, First: chunk.first, Last: chunk.last,
					SHA256: sha256Hex(chunk.body),
				},
				body: chunk.body, bodyLen: len(chunk.body),
			})
		}
	}
	failSelected := func() {
		// Requeue while the detached batch is still counted as inflight so a
		// concurrent Send can never observe a transient under-count.
		s.requeueSelected(selected)
		s.setInflightBytes(0)
	}
	for _, entity := range entities {
		buf := selected[entity]
		if buf == nil || buf.count() == 0 {
			continue
		}
		if buf.layout == nil {
			for _, group := range groupByEventDate(buf.rows, buf.since) {
				chunks, err := encodeChunks(entity, group.rows, s.targetFileBytes, s.maxFileBytes)
				if err != nil {
					if s.logger != nil {
						s.logger.Warn("storage.encode_failed", "entity", entity, "error", err.Error())
					}
					// Put rows back so a transient encode/config error does not drop data.
					failSelected()
					return err
				}
				appendChunks(entity, group.eventTime, chunks)
			}
			continue
		}
		for _, group := range groupCompactByEventDate(buf, buf.since) {
			chunks, err := encodeCompactChunks(buf.layout, buf, group.indices, s.targetFileBytes, s.maxFileBytes)
			if err != nil {
				if s.logger != nil {
					s.logger.Warn("storage.encode_failed", "entity", entity, "error", err.Error())
				}
				failSelected()
				return err
			}
			appendChunks(entity, group.eventTime, chunks)
		}
	}
	if err := writeJournal(s.journalPath, batch.toJournal()); err != nil {
		if s.logger != nil {
			s.logger.Warn("storage.journal_write_failed", "error", err.Error())
		}
		failSelected()
		return err
	}
	var totalBodyBytes int64
	for i := range batch.objects {
		totalBodyBytes += int64(batch.objects[i].bodyLen)
	}
	if totalBodyBytes > selectedBytes {
		s.setInflightBytes(totalBodyBytes)
	}
	// Rows have been encoded into the batch objects and journaled; release
	// the compact buffers before upload so they can be reclaimed.
	for _, b := range selected {
		b.releaseRows()
	}
	if err := s.finishBatchLocked(ctx, batch); err != nil {
		s.pending = batch
		return err
	}
	s.setInflightBytes(0)
	return nil
}

func (s *Sink) setInflightBytes(n int64) {
	s.mu.Lock()
	s.inflightBytes = n
	s.mu.Unlock()
}

// requeue puts detached rows back at the front-ish of the entity buffer.
func (s *Sink) requeue(entity string, buf *entityBuffer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.buffers[entity]
	if cur == nil {
		if buf.bytes == 0 {
			buf.bytes = estimateBufferBytes(buf)
		}
		s.buffers[entity] = buf
	} else {
		if buf.bytes == 0 {
			buf.bytes = estimateBufferBytes(buf)
		}
		prependBuffer(cur, buf)
	}
	s.recalcLocked()
}

func estimateBufferBytes(buf *entityBuffer) int64 {
	if buf == nil {
		return 0
	}
	if buf.layout == nil {
		return estimateRowsBytes(buf.rows)
	}
	var total int64
	for _, n := range buf.sizes {
		total += n
	}
	return total
}

func (s *Sink) requeueSelected(selected map[string]*entityBuffer) {
	for e, b := range selected {
		if b != nil && b.count() > 0 {
			s.requeue(e, b)
		}
	}
}

func (s *Sink) recalcLocked() {
	total := 0
	var bytes int64
	for _, buf := range s.buffers {
		if buf == nil {
			continue
		}
		if buf.bytes == 0 && buf.count() > 0 {
			buf.bytes = estimateBufferBytes(buf)
		}
		total += buf.count()
		bytes += buf.bytes
	}
	s.totalBuffered = total
	s.bufferedBytes = bytes
}

// finishBatchLocked uploads/commits every object in batch, advances the
// checkpoint (when requested), removes the journal, and resolves pending.
//
// Atomic uploaders follow a two-phase protocol: stage ALL objects under
// _staging/<batch-id>/ first, then publish them atomically to their final
// keys. A failure while staging therefore leaves no partial batch visible in
// the final Hive partitions. Non-atomic uploaders fall back to direct Put.
func (s *Sink) finishBatchLocked(ctx context.Context, batch *flushBatch) error {
	batchStart := time.Now()
	au, isAtomic := s.uploader.(AtomicUploader)
	if isAtomic {
		// Phase 1: write all temporary objects first.
		for i := range batch.objects {
			obj := &batch.objects[i]
			if obj.Committed {
				continue
			}
			if s.logger != nil {
				s.logger.Debug("storage.staging", "entity", obj.Entity, "temp_key", obj.TempKey,
					"rows", obj.Rows, "bytes", obj.bodyLen)
			}
			// Spool-mode objects are streamed directly to the local staging
			// path during encoding, so body is nil; verify the staged file is
			// present rather than loading the whole object into memory.
			if obj.body == nil {
				if ex, ok := s.uploader.(ObjectExister); ok {
					ok, _, err := ex.Stat(ctx, obj.TempKey)
					if err != nil {
						return err
					}
					if !ok {
						return fmt.Errorf("staged object %s is missing", obj.TempKey)
					}
				}
				continue
			}
			if err := au.Stage(ctx, obj.TempKey, obj.body); err != nil {
				if s.logger != nil {
					s.logger.Warn("storage.flush_failed", "entity", obj.Entity, "key", obj.FinalKey, "stage", "true", "error", err.Error())
				}
				// Clean up any temporary objects from this attempt; journal is
				// left on disk and pending retains bodies for retry/replay.
				for j := range batch.objects {
					if !batch.objects[j].Committed && batch.objects[j].TempKey != "" {
						_ = au.Abort(ctx, batch.objects[j].TempKey)
					}
				}
				_ = writeJournal(s.journalPath, batch.toJournal())
				return err
			}
		}
		// Phase 2: publish complete objects atomically to their final keys.
		for i := range batch.objects {
			obj := &batch.objects[i]
			if obj.Committed {
				continue
			}
			if err := au.Commit(ctx, obj.TempKey, obj.FinalKey, obj.body); err != nil {
				if s.logger != nil {
					s.logger.Warn("storage.flush_failed", "entity", obj.Entity, "key", obj.FinalKey, "error", err.Error())
				}
				_ = writeJournal(s.journalPath, batch.toJournal())
				return err
			}
			obj.Committed = true
			obj.body = nil
			if werr := writeJournal(s.journalPath, batch.toJournal()); werr != nil && s.logger != nil {
				s.logger.Warn("storage.journal_write_failed", "error", werr.Error())
			}
			if s.logger != nil {
				s.logger.Debug("storage.flushed", "entity", obj.Entity, "key", obj.FinalKey,
					"rows", obj.Rows, "bytes", obj.bodyLen)
			}
		}
	} else {
		for i := range batch.objects {
			obj := &batch.objects[i]
			if obj.Committed {
				continue
			}
			if s.logger != nil {
				s.logger.Debug("storage.flushing", "entity", obj.Entity, "key", obj.FinalKey,
					"rows", obj.Rows, "bytes", obj.bodyLen)
			}
			if obj.body == nil {
				_ = writeJournal(s.journalPath, batch.toJournal())
				return fmt.Errorf("cannot recover %s without body or atomic uploader", obj.FinalKey)
			}
			if err := s.uploader.Put(ctx, obj.FinalKey, obj.body); err != nil {
				if s.logger != nil {
					s.logger.Warn("storage.flush_failed", "entity", obj.Entity, "key", obj.FinalKey, "error", err.Error())
				}
				_ = writeJournal(s.journalPath, batch.toJournal())
				return err
			}
			obj.Committed = true
			obj.body = nil
			if werr := writeJournal(s.journalPath, batch.toJournal()); werr != nil && s.logger != nil {
				s.logger.Warn("storage.journal_write_failed", "error", werr.Error())
			}
			if s.logger != nil {
				s.logger.Debug("storage.flushed", "entity", obj.Entity, "key", obj.FinalKey,
					"rows", obj.Rows, "bytes", obj.bodyLen)
			}
		}
	}
	if batch.journal.TargetCursor >= 0 {
		if err := s.saveCheckpoint(batch.journal.TargetCursor); err != nil {
			return err
		}
	}
	removeJournal(s.journalPath)
	s.pending = nil
	var first, last int64
	var total int
	var totalBytes int64
	have := false
	for _, obj := range batch.objects {
		total += obj.Rows
		totalBytes += int64(obj.bodyLen)
		if !have || obj.First < first {
			first = obj.First
		}
		if !have || obj.Last > last {
			last = obj.Last
		}
		have = true
	}
	if have {
		s.recordFlushBatch(len(batch.objects), total, totalBytes, first, last, time.Since(batchStart))
		s.pushKuma(first, last, total)
	}
	return nil
}

// recoverJournal replays an interrupted batch on startup (or before the next
// flush if startup recovery hit a transient error).
//
// Recovery prefers the staged temp object: if it exists it is promoted,
// overwriting any stale final object left by an earlier reorg. If the temp is
// gone and the final exists with the exact SHA256 recorded in the journal, the
// commit completed before the crash. If neither is true the batch never became
// durable as a whole: the journal is discarded (and staging cleaned) without
// advancing the checkpoint, so the source replays from the old checkpoint.
func (s *Sink) recoverJournal(ctx context.Context) error {
	j, err := loadJournal(s.journalPath)
	if err != nil || j == nil {
		return err
	}
	batch := &flushBatch{journal: *j}
	for _, jo := range j.Objects {
		batch.objects = append(batch.objects, batchObject{journalObject: jo})
	}
	ex, hasStat := s.uploader.(ObjectExister)
	au, hasAtomic := s.uploader.(AtomicUploader)
	rd, hasRead := s.uploader.(ObjectReader)
	discard := func() error {
		if hasAtomic {
			for _, obj := range batch.objects {
				if obj.TempKey != "" {
					_ = au.Abort(ctx, obj.TempKey)
				}
			}
		}
		removeJournal(s.journalPath)
		if s.logger != nil {
			s.logger.Warn("storage.journal_discarded", "batch", j.BatchID, "objects", len(j.Objects))
		}
		return nil
	}

	// First pass: verify the WHOLE batch is recoverable before promoting any
	// object. This prevents a crash during phase-1 staging from publishing a
	// partial batch into final Hive partitions.
	const (
		actionSkip = iota
		actionPromoteStaged
		actionFinalVerified
	)
	actions := make([]int, len(batch.objects))
	for i := range batch.objects {
		obj := &batch.objects[i]
		if obj.Committed {
			actions[i] = actionSkip
			continue
		}
		staged := false
		if hasAtomic && hasStat {
			ok, _, serr := ex.Stat(ctx, obj.TempKey)
			if serr != nil {
				return serr // transient: keep journal for retry
			}
			staged = ok
		}
		if hasAtomic && staged {
			actions[i] = actionPromoteStaged
			continue
		}
		finalExists := false
		if hasStat {
			ok, _, ferr := ex.Stat(ctx, obj.FinalKey)
			if ferr != nil {
				return ferr
			}
			finalExists = ok
		}
		if finalExists {
			verified := obj.SHA256 == ""
			if hasRead && obj.SHA256 != "" {
				body, gerr := rd.Get(ctx, obj.FinalKey)
				if gerr != nil {
					return gerr // transient: keep journal for retry
				}
				verified = sha256Hex(body) == obj.SHA256
			}
			if verified {
				actions[i] = actionFinalVerified
				continue
			}
		}
		return discard()
	}

	// Second pass: promote staged objects / mark verified finals, updating the
	// journal after each object so a crash here resumes idempotently.
	for i := range batch.objects {
		obj := &batch.objects[i]
		switch actions[i] {
		case actionSkip:
			continue
		case actionFinalVerified:
			obj.Committed = true
			_ = writeJournal(s.journalPath, batch.toJournal())
		case actionPromoteStaged:
			if err := au.CommitStaged(ctx, obj.TempKey, obj.FinalKey); err != nil {
				return err // keep journal; promoted objects are verified on retry
			}
			obj.Committed = true
			_ = writeJournal(s.journalPath, batch.toJournal())
		}
	}
	if j.TargetCursor >= 0 {
		if err := s.saveCheckpoint(j.TargetCursor); err != nil {
			return err // journal stays for another recovery attempt
		}
	}
	removeJournal(s.journalPath)
	if s.logger != nil {
		s.logger.Info("storage.journal_recovered", "batch", j.BatchID, "cursor", j.TargetCursor, "objects", len(j.Objects))
	}
	return nil
}

// pushKuma mirrors Python's fire-and-forget Kuma push after each flush:
// GET {url}?status=up&msg=blocks <first>-<last>&ping=<ms since last flush>.
// Runs in its own goroutine; never blocks ingestion.
func (s *Sink) pushKuma(first, last int64, rows int) {
	u := s.kumaPushURL
	if u == "" {
		return
	}
	now := time.Now()
	ping := 0
	if !s.lastFlushTs.IsZero() {
		ping = int(now.Sub(s.lastFlushTs).Milliseconds())
	}
	s.lastFlushTs = now
	msg := fmt.Sprintf("blocks %d-%d", first, last)
	if rows <= 0 {
		msg = fmt.Sprintf("flush %d rows", rows)
	}
	query := "status=up&msg=" + url.QueryEscape(msg) + "&ping=" + strconv.Itoa(ping)
	sep := "&"
	if !strings.Contains(u, "?") {
		sep = "?"
	}
	full := u + sep + query
	if s.logger != nil {
		s.logger.Debug("kuma.push", "url", full, "msg", msg, "ping", ping)
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, full, nil)
		if err != nil {
			return
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			if s.logger != nil {
				s.logger.Warn("kuma.push_failed", "error", err.Error())
			}
			return
		}
		resp.Body.Close()
	}()
}

func (s *Sink) saveCheckpoint(cursor int64) error {
	if cursor < 0 {
		return nil
	}
	// Never regress the committed checkpoint. A retried/older batch must not
	// move recovery backwards.
	if s.haveCheckpoint && cursor <= s.lastCheckpoint {
		return nil
	}
	if s.checkpointSaveHook != nil {
		if err := s.checkpointSaveHook(cursor); err != nil {
			return err
		}
	}
	if s.checkpoint != nil {
		now := time.Now().UnixMilli()
		if err := s.checkpoint.Save(&checkpoint.Record{
			Cursor: cursor, Status: "running", UpdatedAtMs: now, Identity: s.checkpointID,
		}); err != nil {
			return err
		}
		s.lastCheckpoint = cursor
		s.haveCheckpoint = true
	}
	// Mirror the checkpoint JSON next to the objects (S3 _checkpoint/ prefix
	// or Databricks volume _checkpoint/), so a lost local volume still resumes.
	// The local atomic rename is the authoritative commit point; a mirror
	// failure is logged and retried by the next checkpoint.
	if s.checkpointKey == "" {
		return nil
	}
	now := time.Now().UnixMilli()
	payload, err := json.Marshal(map[string]any{
		"cursor": cursor, "status": "running", "updated_at_ms": now,
		"pipeline": s.checkpointID.Pipeline, "chain_uid": s.checkpointID.ChainUID,
		"chain_type": s.checkpointID.ChainType, "network": s.checkpointID.Network,
		"mode": s.checkpointID.Mode, "primary_unit": s.checkpointID.PrimaryUnit,
		"entities": s.checkpointID.Entities,
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := s.uploader.Put(ctx, s.checkpointKey, payload); err != nil && s.logger != nil {
		s.logger.Warn("storage.checkpoint_mirror_failed", "key", s.checkpointKey, "error", err.Error())
	}
	return nil
}

func (s *Sink) recordFlushFailure(err error, dur time.Duration) {
	s.statsMu.Lock()
	s.flushing = false
	s.retryPending = true
	s.flushStats.failedBatches++
	s.flushStats.lastDuration = dur
	s.flushStats.hasDuration = true
	if err != nil {
		s.flushStats.lastError = utils.SanitizeMessage(err.Error(), 256)
	}
	s.statsMu.Unlock()
	s.notifyRetry()
}

func (s *Sink) notifyRetry() {
	if s.retryCh == nil {
		return
	}
	select {
	case s.retryCh <- struct{}{}:
	default:
	}
}

// notifyFlushTimerReset restarts the periodic flush interval after a size- or
// retry-triggered flush, so the next time-based flush is a full interval later
// ("target-file-size or interval, whichever fires first").
func (s *Sink) notifyFlushTimerReset() {
	if s.flushResetCh == nil {
		return
	}
	select {
	case s.flushResetCh <- struct{}{}:
	default:
	}
}

// requestAsyncFlush schedules a spool flush on the flush loop without blocking
// the ingestion goroutine while Parquet merge/upload runs.
func (s *Sink) requestAsyncFlush() {
	if s.asyncFlushCh == nil {
		return
	}
	select {
	case s.asyncFlushCh <- struct{}{}:
	default:
	}
}

func (s *Sink) recordFlushBatch(objects, rows int, bytes int64, first, last int64, dur time.Duration) {
	now := time.Now().UTC()
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	s.flushStats.successfulBatches++
	s.flushStats.filesPublished += int64(objects)
	s.flushStats.rowsFlushed += int64(rows)
	s.flushStats.bytesWritten += bytes
	s.flushStats.lastSuccessAt = now
	s.flushStats.lastDuration = dur
	s.flushStats.hasDuration = true
	s.flushStats.lastRange = &CursorRange{First: first, Last: last}
	s.retryPending = false
}

func (s *Sink) activeTriggerPolicy() string {
	if s.spoolEnabled() {
		var parts []string
		if s.flushInterval > 0 {
			parts = append(parts, "time_interval")
		}
		if s.targetFileBytes > 0 {
			parts = append(parts, "per_entity_file_bytes")
		}
		if s.maxBufferConfigured && s.maxBufferRecords > 0 {
			parts = append(parts, "max_buffer_records")
		}
		if s.flushMaxRows > 0 {
			parts = append(parts, "max_rows")
		}
		if s.flushMaxBlock > 0 {
			parts = append(parts, "max_blocks")
		}
		if len(parts) == 0 {
			return "none"
		}
		return strings.Join(parts, "+")
	}
	var parts []string
	if s.flushInterval > 0 {
		parts = append(parts, "time_interval")
	}
	if s.targetFileBytes > 0 {
		parts = append(parts, "target_file_size")
	}
	if s.maxBufferBytes > 0 {
		parts = append(parts, "max_buffer_bytes")
	}
	if s.maxBufferConfigured {
		parts = append(parts, "max_buffer_records")
	}
	if s.flushMaxRows > 0 {
		parts = append(parts, "max_rows")
	}
	if s.flushMaxBlock > 0 {
		parts = append(parts, "max_blocks")
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, "+")
}

// Snapshot returns a thread-safe, read-only view of the sink's buffer, flush
// policy and committed flush counters. It never performs external I/O and
// never blocks on an in-flight flush.
func (s *Sink) Snapshot() *SinkSnapshot {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	bufSnap := BufferSnapshot{
		TotalBufferedRows:      int64(s.totalBuffered),
		EstimatedBufferedBytes: s.bufferedBytes,
	}
	var entities []EntityBufferSnapshot
	if s.spoolEnabled() {
		entities = s.spoolSnapshotLocked()
	} else {
		entities = make([]EntityBufferSnapshot, 0, len(s.buffers))
		for name, buf := range s.buffers {
			if buf == nil || buf.count() == 0 {
				continue
			}
			if buf.bytes == 0 {
				buf.bytes = estimateBufferBytes(buf)
			}
			var firstPtr, lastPtr *int64
			if buf.count() > 0 {
				first := buf.first
				last := buf.last
				firstPtr = &first
				lastPtr = &last
			}
			entities = append(entities, EntityBufferSnapshot{
				Entity:         name,
				BufferedRows:   int64(buf.count()),
				EstimatedBytes: buf.bytes,
				FirstCursor:    firstPtr,
				LastCursor:     lastPtr,
			})
		}
		sort.Slice(entities, func(i, j int) bool { return entities[i].Entity < entities[j].Entity })
	}
	bufSnap.EntityCount = len(entities)
	bufSnap.Entities = entities
	s.mu.Unlock()

	policy := FlushPolicySnapshot{
		MaxFlushIntervalMs:  s.flushInterval.Milliseconds(),
		TargetFileBytes:     s.targetFileBytes,
		MaxFileBytes:        s.maxFileBytes,
		FlushOnShutdown:     s.flushOnShutdown,
		ActiveTriggerPolicy: s.activeTriggerPolicy(),
		MaxRows:             s.flushMaxRows,
		MaxBlocks:           s.flushMaxBlock,
		MaxBufferRecords:    s.maxBufferRecords,
		MaxBufferBytes:      s.maxBufferBytes,
	}

	s.statsMu.Lock()
	state := "idle"
	switch {
	case s.flushing:
		state = "flushing"
	case s.retryPending:
		state = "flush_failed"
	case bufSnap.TotalBufferedRows > 0:
		state = "buffering"
	}
	flushSnap := FlushActivitySnapshot{
		SuccessfulFlushBatches: s.flushStats.successfulBatches,
		FailedFlushBatches:     s.flushStats.failedBatches,
		ParquetFilesPublished:  s.flushStats.filesPublished,
		RowsFlushed:            s.flushStats.rowsFlushed,
		BytesWritten:           s.flushStats.bytesWritten,
	}
	if !s.flushStats.lastSuccessAt.IsZero() {
		t := s.flushStats.lastSuccessAt
		flushSnap.LastSuccessfulFlushAt = &t
	}
	if s.flushStats.hasDuration {
		ms := float64(s.flushStats.lastDuration.Microseconds()) / 1000.0
		flushSnap.LastFlushDurationMs = &ms
	}
	if s.flushStats.lastRange != nil {
		r := *s.flushStats.lastRange
		flushSnap.LastFlushCursorRange = &r
	}
	if s.flushStats.lastError != "" {
		e := s.flushStats.lastError
		flushSnap.LastFlushError = &e
	}
	s.statsMu.Unlock()

	return &SinkSnapshot{
		State:  state,
		Buffer: bufSnap,
		Policy: policy,
		Flush:  flushSnap,
	}
}

func (s *Sink) flushLoop(ctx context.Context) {
	dlog("flushloop-start", "interval", s.flushInterval.String())
	var flushTimer *time.Timer
	var flushC <-chan time.Time
	if s.flushInterval > 0 {
		flushTimer = time.NewTimer(s.flushInterval)
		defer flushTimer.Stop()
		flushC = flushTimer.C
	}
	resetFlushTimer := func() {
		if flushTimer == nil {
			return
		}
		if !flushTimer.Stop() {
			select {
			case <-flushTimer.C:
			default:
			}
		}
		flushTimer.Reset(s.flushInterval)
		flushC = flushTimer.C
	}
	retryBase := s.retryBase
	if retryBase <= 0 {
		retryBase = time.Second
	}
	retryMax := s.retryMax
	if retryMax < retryBase {
		retryMax = retryBase
	}
	retryDelay := retryBase
	var retryTimer *time.Timer
	var retryC <-chan time.Time

	stopRetry := func() {
		if retryTimer != nil {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
			retryTimer = nil
			retryC = nil
		}
	}
	defer stopRetry()

	scheduleRetry := func() {
		if retryTimer != nil {
			return
		}
		retryTimer = time.NewTimer(retryDelay)
		retryC = retryTimer.C
		retryDelay *= 2
		if retryDelay > retryMax {
			retryDelay = retryMax
		}
	}

	attempt := func() {
		// Background timeout so a periodic/retry commit is not aborted
		// mid-upload when the process receives SIGTERM; Close() also performs
		// the final flush explicitly. Large batches (for example BSC 1GiB
		// spool / ~2GB output) over a 30Mbps uplink need far more than 180s.
		fctx, cancel := context.WithTimeout(context.Background(), UploadTimeout())
		err := s.FlushAll(fctx)
		cancel()
		if err != nil {
			if s.logger != nil {
				s.logger.Warn("storage.flush_retry_failed", "error", err.Error())
			}
			scheduleRetry()
			return
		}
		retryDelay = retryBase
		stopRetry()
		// Drain a queued failure notification from the attempt that just
		// succeeded (or an overlapping caller) so it cannot trigger a stale
		// extra retry cycle.
		select {
		case <-s.retryCh:
		default:
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-flushC:
			dlog("flushloop-tick")
			resetFlushTimer()
			attempt()
		case <-s.flushResetCh:
			dlog("flushloop-reset")
			resetFlushTimer()
		case <-s.asyncFlushCh:
			dlog("flushloop-now")
			attempt()
		case <-s.retryCh:
			// A flush failed outside this loop (Send/timer/checkpoint). If a
			// retry timer is already pending, keep its current backoff.
			scheduleRetry()
		case <-retryC:
			retryTimer = nil
			retryC = nil
			attempt()
		}
	}
}

func dlog(msg string, kv ...any) {
	if os.Getenv("RPCSTREAM_STORAGE_DEBUG") == "" {
		return
	}
	fmt.Fprintf(os.Stderr, "[storage-debug %s] %s %v\n", time.Now().UTC().Format("15:04:05"), msg, kv)
}

func cursorInt(row map[string]any) int64 {
	if v, ok := row["cursor"]; ok {
		switch n := v.(type) {
		case int:
			return int64(n)
		case int64:
			return n
		case float64:
			return int64(n)
		}
	}
	return cursorOf(row)
}

func cursorOf(row map[string]any) int64 {
	for _, k := range []string{"block_number", "number", "cursor"} {
		switch n := row[k].(type) {
		case int:
			return int64(n)
		case int64:
			return n
		case float64:
			return int64(n)
		}
	}
	return 0
}
