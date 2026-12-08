package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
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
	return &S3Uploader{client: client, bucket: bucket}, nil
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
	rows   []map[string]any
	first  int64
	last   int64
	since  time.Time
	waiter []*pendingFuture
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
	dlqTopic      string
	topicToEntity map[string]string
	startOnce     sync.Once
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
}

func NewSink(cfg SinkConfig) *Sink {
	if cfg.FlushMaxRows <= 0 {
		cfg.FlushMaxRows = 500_000
	}
	return &Sink{
		name: cfg.Name, uploader: cfg.Uploader, chainSlug: cfg.ChainSlug,
		prefix: cfg.Prefix, buffers: map[string]*entityBuffer{},
		flushMaxRows: cfg.FlushMaxRows, flushMaxBlock: cfg.FlushMaxBlock,
		flushInterval: cfg.FlushInterval, checkpoint: cfg.Checkpoint,
		checkpointID: cfg.CheckpointID, checkpointKey: cfg.CheckpointKey, dlqTopic: cfg.DLQTopic,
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

func (s *Sink) sendEntity(topic string, rows []map[string]any) (sink.Waiter, error) {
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
	for _, row := range rows {
		if row == nil {
			continue
		}
		cursor := cursorOf(row)
		if len(buf.rows) == 0 {
			buf.first = cursor
			buf.since = time.Now()
		}
		buf.last = cursor
		buf.rows = append(buf.rows, row)
		f.n++
	}
	buf.waiter = append(buf.waiter, f)
	shouldFlush := len(buf.rows) >= s.flushMaxRows ||
		(s.flushMaxBlock > 0 && buf.last-buf.first+1 >= s.flushMaxBlock)
	s.mu.Unlock()
	if shouldFlush {
		if err := s.Flush(entity); err != nil {
			return f, nil // future carries the error (cursor -> failed/DLQ)
		}
	}
	return f, nil
}

// SendCheckpoint flushes all entities then resolves (durability boundary).
func (s *Sink) SendCheckpoint(ctx context.Context, _ string, _ map[string]any) (sink.Waiter, error) {
	f := &pendingFuture{done: make(chan struct{}), n: 1}
	if err := s.FlushAll(ctx); err != nil {
		f.err = err
	}
	close(f.done)
	return f, nil
}

// Flush encodes + uploads one entity buffer; resolves its futures; advances checkpoint.
func (s *Sink) Flush(entity string) error {
	return s.FlushAll(context.Background(), entity)
}

// FlushAll flushes listed entities (or all when empty) + checkpoint file + mirror.
func (s *Sink) FlushAll(ctx context.Context, only ...string) error {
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
			delete(s.buffers, e)
		}
	}
	s.mu.Unlock()
	var firstErr error
	var maxCursor int64 = -1
	for entity, buf := range pending {
		body, err := EncodeRows(entity, buf.rows)
		if err != nil {
			s.failWaiters(buf, err)
			firstErr = err
			continue
		}
		key := HiveKey(s.prefix, s.chainSlug, entity, buf.first, buf.last, buf.since)
		if err := s.uploader.Put(ctx, key, body); err != nil {
			s.failWaiters(buf, err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		s.resolveWaiters(buf, nil)
		if buf.last > maxCursor {
			maxCursor = buf.last
		}
	}
	if maxCursor >= 0 && s.checkpoint != nil {
		if err := s.saveCheckpoint(maxCursor); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *Sink) failWaiters(buf *entityBuffer, err error) {
	for _, f := range buf.waiter {
		f.err = err
		close(f.done)
	}
}

func (s *Sink) resolveWaiters(buf *entityBuffer, err error) {
	for _, f := range buf.waiter {
		f.err = err
		close(f.done)
	}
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
	t := time.NewTicker(s.flushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = s.FlushAll(ctx)
		}
	}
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
