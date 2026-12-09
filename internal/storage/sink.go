package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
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
)

// Uploader persists one Parquet object (S3 or Databricks Volume).
type Uploader interface {
	Put(ctx context.Context, key string, body []byte) error
}

// S3Uploader writes to S3-compatible storage (MinIO/SeaweedFS/real S3).
// Mirrors ParquetS3Sink endpoint/bucket/prefix + static credentials.
type S3Uploader struct {
	client *s3.Client
	bucket string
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
	u := &S3Uploader{client: client, bucket: bucket}
	// Auto-create the bucket on first use (mirror Python parquet writer).
	if _, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)}); err != nil {
		if _, cerr := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); cerr != nil {
			return nil, fmt.Errorf("s3 create bucket %s: %w", bucket, cerr)
		}
	}
	return u, nil
}

func (u *S3Uploader) Put(ctx context.Context, key string, body []byte) error {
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

// DatabricksUploader writes Parquet objects via the Files API to
// /Volumes/<catalog>/<schema>/<volume>/... (mirror databricks_writer.py).
type DatabricksUploader struct {
	http    *http.Client
	host    string
	token   string
	baseDir string // /Volumes/<catalog>/<schema>/<volume>[/prefix]
}

func NewDatabricksUploader(host, token, catalog, schema, volume, prefix string) *DatabricksUploader {
	base := "/Volumes/" + catalog + "/" + schema + "/" + volume
	if prefix != "" {
		base += "/" + strings.Trim(prefix, "/")
	}
	return &DatabricksUploader{
		http:    &http.Client{Timeout: 600 * time.Second},
		host:    strings.TrimRight(host, "/"),
		token:   token,
		baseDir: base,
	}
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
	endpoint := u.host + "/api/2.0/fs/files/" + u.objectPath(key) + "?overwrite=true"
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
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

type entityBuffer struct {
	rows  []map[string]any
	first int64 // min cursor in buffer (filenames must be monotonic for idempotent reruns)
	last  int64 // max cursor in buffer
	since time.Time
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
	// peak RSS independently of flush_interval_sec. A long flush interval
	// (databricks: 600s) would otherwise accumulate ~50 blocks x 4 entities
	// x ~1000 map rows (~400MB) before the timer fires.
	totalBuffered int
	maxTotalRows  int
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
	// MaxTotalRows caps rows buffered across all entities (0 = default 50k).
	MaxTotalRows int
	// KumaPushURL mirrors Python's KUMA_PUSH_URL (push monitor heartbeat).
	KumaPushURL string
}

func NewSink(cfg SinkConfig) *Sink {
	if cfg.FlushMaxRows <= 0 {
		cfg.FlushMaxRows = 500_000
	}
	// Hard cap on rows buffered across ALL entities, so memory stays bounded
	// even when flush_interval_sec is long (databricks) and flush_max_rows is
	// huge. Measured ~7.5KB per row (block logs_bloom, log data/topics) and
	// parquet-go encode doubles it, so 8k rows ~= 120MB peak. A 600s flush
	// interval would otherwise buffer ~60k rows (~450MB) before the timer.
	maxTotal := cfg.MaxTotalRows
	if maxTotal <= 0 {
		maxTotal = 8_000
	}
	return &Sink{
		name: cfg.Name, uploader: cfg.Uploader, chainSlug: cfg.ChainSlug,
		prefix: cfg.Prefix, buffers: map[string]*entityBuffer{},
		flushMaxRows: cfg.FlushMaxRows, flushMaxBlock: cfg.FlushMaxBlock,
		flushInterval: cfg.FlushInterval, checkpoint: cfg.Checkpoint,
		checkpointID: cfg.CheckpointID, checkpointKey: cfg.CheckpointKey, dlqTopic: cfg.DLQTopic,
		logger: cfg.Logger, maxTotalRows: maxTotal, kumaPushURL: strings.TrimSpace(cfg.KumaPushURL),
	}
}

func (s *Sink) Name() string { return s.name }

func (s *Sink) Start(ctx context.Context) error {
	s.startOnce.Do(func() {
		if s.flushInterval > 0 {
			go s.flushLoop(ctx)
		}
	})
	return nil
}

func (s *Sink) Close() error { return nil }

// Send buffers rows; the future resolves when the rows are flushed.
func (s *Sink) Send(_ context.Context, topic string, rows []map[string]any) (sink.Waiter, error) {
	entity := topic // run.go passes topic maps; storage resolves entity below via SetTopics
	return s.sendEntity(entity, rows)
}

// Topics maps topic->entity for Send(); set once at wiring.
func (s *Sink) SetTopics(topicToEntity map[string]string) { s.topicToEntity = topicToEntity }

// SetSystemTopics marks checkpoint/state topics as ack-without-store.
func (s *Sink) SetSystemTopics(checkpointTopic, stateTopic string) {
	s.checkpointTopic = checkpointTopic
	s.stateTopic = stateTopic
}

func (s *Sink) sendEntity(topic string, rows []map[string]any) (sink.Waiter, error) {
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
	f := &pendingFuture{done: make(chan struct{})}
	s.mu.Lock()
	buf := s.buffers[entity]
	if buf == nil {
		buf = &entityBuffer{since: time.Now()}
		s.buffers[entity] = buf
	}
	added := 0
	for _, row := range rows {
		if row == nil {
			continue
		}
		cursor := cursorOf(row)
		if len(buf.rows) == 0 {
			buf.first = cursor
			buf.last = cursor
			buf.since = time.Now()
		} else {
			if cursor < buf.first {
				buf.first = cursor
			}
			if cursor > buf.last {
				buf.last = cursor
			}
		}
		buf.rows = append(buf.rows, row)
		f.n++
		added++
	}
	s.totalBuffered += added
	total := s.totalBuffered
	shouldFlush := len(buf.rows) >= s.flushMaxRows ||
		(s.flushMaxBlock > 0 && buf.last-buf.first+1 >= s.flushMaxBlock) ||
		(s.maxTotalRows > 0 && total >= s.maxTotalRows)
	s.mu.Unlock()
	// Acknowledge enqueue immediately so the engine never blocks on flush
	// (mirror Python send()). Durability is enforced at checkpoint time:
	// SendCheckpoint flushes before advancing the file.
	close(f.done)
	if shouldFlush {
		_ = s.Flush(entity)
	}
	return f, nil
}

// SendCheckpoint flushes all buffered rows BEFORE writing the checkpoint
// file, so the file only ever advances past persisted objects (mirror
// send_checkpoint). The row carries the contiguous watermark cursor.
func (s *Sink) SendCheckpoint(ctx context.Context, _ string, row map[string]any) (sink.Waiter, error) {
	f := &pendingFuture{done: make(chan struct{}), n: 1}
	if err := s.FlushAll(ctx); err != nil {
		f.err = err
		close(f.done)
		return f, nil
	}
	cursor, _ := row["cursor"].(int64)
	if cursor == 0 {
		if n, ok := row["cursor"].(int); ok {
			cursor = int64(n)
		}
	}
	if err := s.saveCheckpoint(cursor); err != nil {
		f.err = err
	}
	close(f.done)
	return f, nil
}

// Flush encodes + uploads one entity buffer.
func (s *Sink) Flush(entity string) error {
	return s.FlushAll(context.Background(), entity)
}

// FlushAll uploads listed entities (or all when empty). It never touches the
// checkpoint file: durability of the file is owned by SendCheckpoint, which
// flushes first and then advances the file past persisted data only.
func (s *Sink) FlushAll(ctx context.Context, only ...string) error {
	dlog("flushall-enter", "only", only)
	s.mu.Lock()
	entities := only
	if len(entities) == 0 {
		for e := range s.buffers {
			entities = append(entities, e)
		}
	}
	pending := map[string]*entityBuffer{}
	for _, e := range entities {
		if buf := s.buffers[e]; buf != nil && len(buf.rows) > 0 {
			pending[e] = buf
			s.totalBuffered -= len(buf.rows)
			delete(s.buffers, e)
		}
	}
	if s.totalBuffered < 0 {
		s.totalBuffered = 0
	}
	s.mu.Unlock()
	var firstErr error
	var totalRows int
	var firstCursor, lastCursor int64
	var haveRange bool
	for entity, buf := range pending {
		dlog("flush-entity-start", "entity", entity, "rows", len(buf.rows), "range", fmt.Sprintf("%d-%d", buf.first, buf.last))
		body, err := EncodeRows(entity, buf.rows)
		if err != nil {
			if s.logger != nil {
				s.logger.Warn("storage.encode_failed", "entity", entity, "error", err.Error())
			}
			firstErr = err
			continue
		}
		key := HiveKey(s.prefix, s.chainSlug, entity, buf.first, buf.last, buf.since)
		dlog("flush-put-start", "entity", entity, "bytes", len(body))
		if s.logger != nil {
			s.logger.Debug("storage.flushing", "entity", entity, "key", key, "rows", len(buf.rows), "bytes", len(body))
		}
		if err := s.uploader.Put(ctx, key, body); err != nil {
			if s.logger != nil {
				s.logger.Warn("storage.flush_failed", "entity", entity, "key", key, "error", err.Error())
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if s.logger != nil {
			s.logger.Debug("storage.flushed", "entity", entity, "key", key, "rows", len(buf.rows), "bytes", len(body))
		}
		dlog("flush-entity-done", "entity", entity)
		totalRows += len(buf.rows)
		if !haveRange || buf.first < firstCursor {
			firstCursor = buf.first
		}
		if !haveRange || buf.last > lastCursor {
			lastCursor = buf.last
		}
		haveRange = true
	}
	if haveRange {
		s.pushKuma(firstCursor, lastCursor, totalRows)
	}
	return firstErr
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
	if s.checkpoint == nil {
		return nil
	}
	now := time.Now().UnixMilli()
	if err := s.checkpoint.Save(&checkpoint.Record{
		Cursor: cursor, Status: "running", UpdatedAtMs: now, Identity: s.checkpointID,
	}); err != nil {
		return err
	}
	// Mirror the checkpoint JSON next to the objects (S3 _checkpoint/ prefix
	// or Databricks volume _checkpoint/), so a lost local volume still resumes.
	if s.checkpointKey == "" {
		return nil
	}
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
	return s.uploader.Put(ctx, s.checkpointKey, payload)
}

func (s *Sink) flushLoop(ctx context.Context) {
	dlog("flushloop-start", "interval", s.flushInterval.String())
	t := time.NewTicker(s.flushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			dlog("flushloop-tick")
			_ = s.FlushAll(ctx)
		}
	}
}

func dlog(msg string, kv ...any) {
	if os.Getenv("RPCSTREAM_STORAGE_DEBUG") == "" {
		return
	}
	fmt.Fprintf(os.Stderr, "[storage-debug %s] %s %v\n", time.Now().UTC().Format("15:04:05"), msg, kv)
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
