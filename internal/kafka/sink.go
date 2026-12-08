package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Compression codecs mirror kafka.producer.compression_type.
func compressionCodec(name string) kgo.CompressionCodec {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "lz4":
		return kgo.Lz4Compression()
	case "zstd":
		return kgo.ZstdCompression()
	case "gzip":
		return kgo.GzipCompression()
	case "snappy":
		return kgo.SnappyCompression()
	case "none", "":
		return kgo.NoCompression()
	default:
		return kgo.ZstdCompression()
	}
}

// Auth mirrors KafkaConnection auth/ssl (secrets resolved from env upstream).
type Auth struct {
	SecurityProtocol string
	SASLMechanism    string
	Username         string
	Password         string
	CAPath           string
}

func (a Auth) kgoOpts() ([]kgo.Opt, error) {
	var opts []kgo.Opt
	proto := strings.ToUpper(strings.TrimSpace(a.SecurityProtocol))
	useTLS := strings.Contains(proto, "SSL")
	mech := strings.ToUpper(strings.TrimSpace(a.SASLMechanism))
	if strings.Contains(proto, "SASL") || a.Username != "" || mech != "" {
		switch mech {
		case "", "PLAIN":
			opts = append(opts, kgo.SASL(plain.Auth{User: a.Username, Pass: a.Password}.AsMechanism()))
		case "SCRAM-SHA-256":
			opts = append(opts, kgo.SASL(scram.Auth{User: a.Username, Pass: a.Password}.AsSha256Mechanism()))
		case "SCRAM-SHA-512":
			opts = append(opts, kgo.SASL(scram.Auth{User: a.Username, Pass: a.Password}.AsSha512Mechanism()))
		default:
			return nil, fmt.Errorf("unsupported sasl.mechanism %q", a.SASLMechanism)
		}
	}
	if useTLS {
		tc := &tls.Config{MinVersion: tls.VersionTLS12}
		if a.CAPath != "" {
			pem, err := os.ReadFile(a.CAPath)
			if err != nil {
				return nil, fmt.Errorf("read ssl ca %s: %w", a.CAPath, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("invalid ssl ca pem %s", a.CAPath)
			}
			tc.RootCAs = pool
		}
		opts = append(opts, kgo.DialTLSConfig(tc))
	}
	return opts, nil
}

// Config mirrors KafkaRuntime producer-relevant fields.
type Config struct {
	Brokers     []string
	Auth        Auth
	LingerMs    int
	BatchBytes  int
	Compression string
	// QueueMaxSize bounds the app-level enqueue gate (mirror
	// streaming.queue_maxsize). Client-level rails are fixed in factory
	// (5000 msgs / 32 MB, mirror librdkafka queue.buffering.* setdefaults).
	QueueMaxSize     int
	MaxBuffered      int
	MaxBufferedBytes int
	EnqueueTimeoutMs int
	EOS              bool
	TransactionalID  string
	// TransactionTimeoutMs mirrors kafka.eos.transaction_timeout_ms.
	TransactionTimeoutMs int
	// DLQTopic bypasses the EOS guard: DLQ rows are a best-effort forensic
	// trail written outside the cursor transaction (the failed cursor has no
	// transaction in flight by the time emitDLQ runs).
	DLQTopic string
}

// Sink is the franz-go Kafka producer (mirror sinks/kafka/producer.py KafkaWriter).
type Sink struct {
	cfg      Config
	client   *kgo.Client
	registry *Registry
	schemas  map[string]Entity
	slots    chan struct{}
	eosMu    sync.Mutex
}

// NewSink connects (metadata fetch validates brokers eagerly).
func NewSink(ctx context.Context, cfg Config, registry *Registry, schemas map[string]Entity) (*Sink, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ProducerBatchCompression(compressionCodec(cfg.Compression)),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(time.Duration(cfg.LingerMs) * time.Millisecond),
		kgo.MaxBufferedRecords(ifPositive(cfg.MaxBuffered, 5000)),
		kgo.MaxBufferedBytes(ifPositive(cfg.MaxBufferedBytes, 32<<20)),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	}
	if cfg.EOS {
		if cfg.TransactionalID == "" {
			return nil, fmt.Errorf("eos enabled but no transactional.id")
		}
		txTimeout := time.Duration(cfg.TransactionTimeoutMs) * time.Millisecond
		if txTimeout <= 0 {
			txTimeout = 60 * time.Second
		}
		opts = append(opts, kgo.TransactionalID(cfg.TransactionalID), kgo.TransactionTimeout(txTimeout))
	}
	authOpts, err := cfg.Auth.kgoOpts()
	if err != nil {
		return nil, err
	}
	opts = append(opts, authOpts...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("kafka ping %v: %w", cfg.Brokers, err)
	}
	maxBuffered := cfg.QueueMaxSize
	if maxBuffered <= 0 {
		maxBuffered = 400
	}
	return &Sink{
		cfg: cfg, client: client, registry: registry, schemas: schemas,
		slots: make(chan struct{}, maxBuffered),
	}, nil
}

// EnsureTopics creates missing topics (mirror bootstrap_kafka_resources).
// Idempotent: existing topics return TOPIC_ALREADY_EXISTS which is ignored.
func (s *Sink) EnsureTopics(ctx context.Context, topics []string, partitions int32, rf int16) error {
	if len(topics) == 0 {
		return nil
	}
	if partitions <= 0 {
		partitions = 1
	}
	if rf <= 0 {
		rf = 1
	}
	req := kmsg.NewCreateTopicsRequest()
	req.ValidateOnly = false
	for _, t := range topics {
		rt := kmsg.NewCreateTopicsRequestTopic()
		rt.Topic = t
		rt.NumPartitions = partitions
		rt.ReplicationFactor = rf
		req.Topics = append(req.Topics, rt)
	}
	resp, err := s.client.Request(ctx, &req)
	if err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	ct, ok := resp.(*kmsg.CreateTopicsResponse)
	if !ok {
		return fmt.Errorf("create topics: unexpected %T", resp)
	}
	for _, t := range ct.Topics {
		if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
			if te, ok := err.(*kerr.Error); ok && te == kerr.TopicAlreadyExists {
				continue
			}
			return fmt.Errorf("create topic %s: %w", t.Topic, err)
		}
	}
	return nil
}

// transact runs fn inside a single transaction (Begin/produce/Commit).
// Used for DLQ rows and the final checkpoint row, which have no cursor
// transaction in flight. Serialized by eosMu like SendTransaction.
func (s *Sink) transact(ctx context.Context, what string, recs []*kgo.Record) error {
	s.eosMu.Lock()
	defer s.eosMu.Unlock()
	if err := s.client.BeginTransaction(); err != nil {
		return fmt.Errorf("eos begin %s: %w", what, err)
	}
	if err := s.client.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		_ = s.client.AbortBufferedRecords(ctx)
		_ = s.client.EndTransaction(ctx, kgo.TryAbort)
		return fmt.Errorf("eos produce %s: %w", what, err)
	}
	if err := s.client.EndTransaction(ctx, kgo.TryCommit); err != nil {
		return fmt.Errorf("eos commit %s: %w", what, err)
	}
	return nil
}

// future mirrors the engine delivery future (wait + summary).
type future struct {
	done chan struct{}
	err  error
	n    int
}

func (f *future) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.done:
		return f.err
	}
}

// encodeRow pops kafka_partition_key (mirror _prepare_message), derives the
// key and the event timestamp for the log timestamp.
func (s *Sink) encodeRow(topic string, row map[string]any) (key []byte, value []byte, eventMs int64, err error) {
	pk, _ := row["kafka_partition_key"].(string)
	id, _ := row["id"].(string)
	keyStr := pk
	if keyStr == "" {
		keyStr = id
	}
	eventMs = eventTimestampMs(row)
	schema, ok := s.schemas[topic]
	var payload []byte
	if !ok || s.registry == nil {
		// Unknown topic or registry disabled: plain JSON (mirror raw_json path).
		payload, err = jsonMarshal(row)
	} else {
		payload, err = s.registry.EncodeTopic(topic, schema, row)
	}
	if err != nil {
		return nil, nil, 0, err
	}
	return []byte(keyStr), payload, eventMs, nil
}

// Send produces rows (non-transactional; EOS path uses SendTransaction).
func (s *Sink) Send(ctx context.Context, topic string, rows []map[string]any) (Waiter, error) {
	// The DLQ topic always uses Send, and in EOS mode it goes through its
	// own single transaction (franz-go forbids non-transactional produce on
	// a transactional client); business topics require SendTransaction.
	if s.cfg.EOS && topic != s.cfg.DLQTopic {
		return nil, fmt.Errorf("eos mode requires SendTransaction (engine serial path)")
	}
	if s.cfg.EOS {
		f := &future{done: make(chan struct{}), n: len(rows)}
		var recs []*kgo.Record
		for _, row := range rows {
			if row == nil {
				continue
			}
			key, value, eventMs, err := s.encodeRow(topic, row)
			if err != nil {
				f.err = err
				close(f.done)
				return f, nil
			}
			rec := &kgo.Record{Topic: topic, Key: key, Value: value}
			if eventMs > 0 {
				rec.Timestamp = time.UnixMilli(eventMs)
			}
			recs = append(recs, rec)
		}
		if len(recs) == 0 {
			close(f.done)
			return f, nil
		}
		if err := s.transact(ctx, topic, recs); err != nil {
			f.err = err
		}
		close(f.done)
		return f, nil
	}
	f := &future{done: make(chan struct{})}
	var wg sync.WaitGroup
	var once sync.Once
	fail := func(err error) {
		once.Do(func() {
			f.err = err
			close(f.done)
		})
	}
	for _, row := range rows {
		if row == nil {
			continue
		}
		key, value, eventMs, err := s.encodeRow(topic, row)
		if err != nil {
			fail(err)
			return f, nil // future carries encode error; cursor -> failed/DLQ
		}
		rec := &kgo.Record{Topic: topic, Key: key, Value: value}
		if eventMs > 0 {
			rec.Timestamp = time.UnixMilli(eventMs)
		}
		if !s.acquireSlot(ctx, f) {
			return f, nil
		}
		wg.Add(1)
		s.client.Produce(ctx, rec, func(_ *kgo.Record, err error) {
			defer wg.Done()
			defer s.releaseSlot()
			if err != nil {
				fail(fmt.Errorf("produce %s: %w", topic, err))
			}
		})
		f.n++
	}
	go func() {
		wg.Wait()
		once.Do(func() { close(f.done) })
	}()
	return f, nil
}

// SendCheckpoint produces one checkpoint row synchronously.
// In EOS mode it goes through its own single transaction (like DLQ rows).
func (s *Sink) SendCheckpoint(ctx context.Context, topic string, row map[string]any) (Waiter, error) {
	f := &future{done: make(chan struct{}), n: 1}
	key, value, _, err := s.encodeRow(topic, row)
	if err != nil {
		f.err = err
		close(f.done)
		return f, nil
	}
	rec := &kgo.Record{Topic: topic, Key: key, Value: value}
	if s.cfg.EOS {
		if err := s.transact(ctx, "checkpoint "+topic, []*kgo.Record{rec}); err != nil {
			f.err = fmt.Errorf("checkpoint produce %s: %w", topic, err)
		}
		close(f.done)
		return f, nil
	}
	results := s.client.ProduceSync(ctx, rec)
	if err := results.FirstErr(); err != nil {
		f.err = fmt.Errorf("checkpoint produce %s: %w", topic, err)
	}
	close(f.done)
	return f, nil
}

// SendTombstone produces a null value for log-compaction (mirror send_tombstone).
// In EOS mode it goes through its own single transaction.
func (s *Sink) SendTombstone(ctx context.Context, topic, key string) error {
	rec := &kgo.Record{Topic: topic, Key: []byte(key), Value: nil}
	if s.cfg.EOS {
		return s.transact(ctx, "tombstone "+topic, []*kgo.Record{rec})
	}
	return s.client.ProduceSync(ctx, rec).FirstErr()
}

// SendTransaction is the EOS path: business rows + state + watermark in one
// transaction (mirror _send_transaction_sync). Serialized by eosMu because the
// engine runs a single worker in EOS mode.
func (s *Sink) SendTransaction(ctx context.Context, topicRows []TopicRows) (Waiter, error) {
	if !s.cfg.EOS {
		return nil, fmt.Errorf("SendTransaction requires eos.enabled")
	}
	f := &future{done: make(chan struct{})}
	s.eosMu.Lock()
	defer s.eosMu.Unlock()
	txErr := s.client.BeginTransaction()
	if txErr != nil {
		f.err = txErr
		close(f.done)
		return f, nil
	}
	aborted := false
	abort := func(err error) {
		if !aborted {
			aborted = true
			_ = s.client.AbortBufferedRecords(ctx)
			_ = s.client.EndTransaction(ctx, kgo.TryAbort)
		}
		f.err = err
		close(f.done)
	}
	for _, tr := range topicRows {
		// Batch one topic's rows into a single ProduceSync: one round trip per
		// topic per cursor instead of per row (linger makes serial per-record
		// syncs take ~50ms each — a full cursor would exceed the 40s default
		// transaction timeout and get fenced with INVALID_PRODUCER_EPOCH).
		recs := make([]*kgo.Record, 0, len(tr.Rows))
		for _, row := range tr.Rows {
			if row == nil {
				continue
			}
			key, value, eventMs, err := s.encodeRow(tr.Topic, row)
			if err != nil {
				abort(err)
				return f, nil
			}
			rec := &kgo.Record{Topic: tr.Topic, Key: key, Value: value}
			if eventMs > 0 {
				rec.Timestamp = time.UnixMilli(eventMs)
			}
			recs = append(recs, rec)
		}
		if len(recs) == 0 {
			continue
		}
		if err := s.client.ProduceSync(ctx, recs...).FirstErr(); err != nil {
			abort(fmt.Errorf("eos produce %s: %w", tr.Topic, err))
			return f, nil
		}
		f.n += len(recs)
	}
	if err := s.client.EndTransaction(ctx, kgo.TryCommit); err != nil {
		abort(fmt.Errorf("eos commit: %w", err))
		return f, nil
	}
	close(f.done)
	return f, nil
}

func (s *Sink) acquireSlot(ctx context.Context, f *future) bool {
	timeout := time.Duration(s.cfg.EnqueueTimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case s.slots <- struct{}{}:
		return true
	case <-ctx.Done():
		f.err = ctx.Err()
		close(f.done)
		return false
	case <-t.C:
		f.err = fmt.Errorf("sink enqueue timeout (%d rows buffered)", len(s.slots))
		close(f.done)
		return false
	}
}

func (s *Sink) releaseSlot() {
	select {
	case <-s.slots:
	default:
	}
}

// Close flushes and shuts down.
func (s *Sink) Close() {
	if s.client != nil {
		s.client.Flush(context.Background())
		s.client.Close()
	}
}

// TopicRows groups rows for one topic in a transaction.
type TopicRows struct {
	Topic string
	Rows  []map[string]any
}

// Waiter mirrors engine.DeliveryFuture.
type Waiter interface {
	Wait(ctx context.Context) error
}

func ifPositive(v, d int) int {
	if v > 0 {
		return v
	}
	return d
}

// eventTimestampMs mirrors EventTimeCalculator.calculate_event_timestamp_ms.
func eventTimestampMs(row map[string]any) int64 {
	var ts any
	if row["type"] == "block" {
		ts = row["timestamp"]
	} else {
		ts = row["block_timestamp"]
	}
	switch n := ts.(type) {
	case int:
		return int64(n) * 1000
	case int64:
		return n * 1000
	case float64:
		return int64(n) * 1000
	}
	return 0
}
