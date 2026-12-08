package kafka

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/runner"
	"github.com/chainlake/rpcstream/internal/sink"
)

// Adapter exposes *Sink as sink.Interface (+ runner.Transactor for EOS).
type Adapter struct {
	*Sink
}

func (a *Adapter) Name() string { return "kafka" }

func (a *Adapter) Start(_ context.Context) error { return nil }

// Close flushes and shuts down (mirror sink.close).
func (a *Adapter) Close() error {
	a.Sink.Close()
	return nil
}

func (a *Adapter) Send(ctx context.Context, topic string, rows []map[string]any) (sink.Waiter, error) {
	f, err := a.Sink.Send(ctx, topic, rows)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// SendCheckpoint mirrors sink.send_checkpoint (watermark flush path).
func (a *Adapter) SendCheckpoint(ctx context.Context, topic string, row map[string]any) (sink.Waiter, error) {
	f, err := a.Sink.SendCheckpoint(ctx, topic, row)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (a *Adapter) SendTransaction(ctx context.Context, batches []runner.TxRows) (engine.DeliveryFuture, error) {
	trs := make([]TopicRows, 0, len(batches))
	for _, b := range batches {
		trs = append(trs, TopicRows{Topic: b.Topic, Rows: b.Rows})
	}
	f, err := a.Sink.SendTransaction(ctx, trs)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// ResumeClient builds a resume helper sharing brokers/auth with the producer.
func (a *Adapter) Resume() *ResumeClient {
	return NewResumeClient(a.cfg.Brokers, a.cfg.Auth)
}

// Registry exposes the schema-registry encoder (nil when disabled).
func (a *Adapter) Registry() *Registry { return a.registry }

// Build constructs the Kafka sink from resolved runtime + raw pipeline config.
// Secrets come from the env vars named in the config (never the file itself),
// mirroring config/builder.py.
func Build(ctx context.Context, rt *config.RuntimeConfig, cfg *config.PipelineConfig) (*Adapter, error) {
	conn := cfg.Kafka.Connection
	brokers := splitList(firstEnv("KAFKA_BOOTSTRAP_SERVERS", conn.BootstrapServers))
	if len(brokers) == 0 {
		return nil, fmt.Errorf("kafka bootstrap.servers is empty")
	}
	auth := Auth{
		SecurityProtocol: firstEnv("KAFKA_SECURITY_PROTOCOL", conn.SecurityProtocol),
		SASLMechanism:    firstEnv("KAFKA_SASL_MECHANISM", conn.SASLMechanism),
		Username:         os.Getenv(conn.Auth.UsernameEnv),
		Password:         os.Getenv(conn.Auth.PasswordEnv),
		CAPath:           os.Getenv(conn.SSL.CAPathEnv),
	}
	streaming := cfg.Kafka.Streaming
	kcfg := Config{
		Brokers:     brokers,
		Auth:        auth,
		LingerMs:    cfg.Kafka.Producer.LingerMs,
		BatchBytes:  cfg.Kafka.Producer.BatchSize,
		Compression: firstEnv("KAFKA_COMPRESSION_TYPE", cfg.Kafka.Producer.CompressionType),
		// Client-level buffer rails mirror Python's setdefault
		// queue.buffering.max.messages=5000 / max.kbytes=32768: they bound
		// librdkafka memory on broker outage. NOTE: BatchBytes (linger batch)
		// must NOT be used here — a single record bigger than the buffer cap
		// is rejected client-side with MESSAGE_TOO_LARGE.
		QueueMaxSize:         ifPositive(streaming.QueueMaxSize, 400),
		MaxBuffered:          5000,
		MaxBufferedBytes:     32 << 20,
		EnqueueTimeoutMs:     ifPositive(streaming.EnqueueTimeoutMs, 2000),
		EOS:                  rt.Kafka.EOSEnabled,
		TransactionalID:      renderTransactionalID(rt, cfg),
		TransactionTimeoutMs: cfg.Kafka.EOS.TransactionTimeoutMs,
		DLQTopic:             rt.Topics.DLQ,
	}
	var reg *Registry
	if rt.Kafka.SchemaRegistryOn {
		srType := strings.ToLower(strings.TrimSpace(firstEnv("KAFKA_SCHEMA_REGISTRY_TYPE", cfg.Kafka.SchemaRegistry.Type)))
		if srType == "" {
			srType = "avro"
		}
		if srType != "avro" {
			return nil, fmt.Errorf("schemaRegistry.type=%q not yet supported in Go (batch-5); use avro", srType)
		}
		var basicAuth string
		if auth.Username != "" {
			basicAuth = auth.Username + ":" + auth.Password
		}
		reg = NewRegistry(firstEnv("KAFKA_SCHEMA_REGISTRY_URL", rt.Kafka.SchemaRegistryURL), basicAuth)
	}
	schemas := map[string]Entity{}
	evm := EVMEntitySchemas()
	for entity, topic := range rt.Topics.Main {
		if e, ok := evm[entity]; ok {
			schemas[topic] = e
		}
	}
	schemas[rt.Topics.DLQ] = DLQSchema()
	schemas[rt.Topics.Checkpoint] = CheckpointSchema()
	schemas[rt.Topics.WatermarkState] = WatermarkStateSchema()
	if reg != nil {
		for topic, e := range schemas {
			if err := reg.EnsureTopic(topic, BuildAvroSchema(e)); err != nil {
				return nil, err
			}
		}
	}
	s, err := NewSink(ctx, kcfg, reg, schemas)
	if err != nil {
		return nil, err
	}
	// Bootstrap: create business + system topics (idempotent).
	all := make([]string, 0, len(schemas))
	for t := range schemas {
		all = append(all, t)
	}
	if err := s.EnsureTopics(ctx, all, 1, 1); err != nil {
		s.Close()
		return nil, err
	}
	return &Adapter{Sink: s}, nil
}

func renderTransactionalID(rt *config.RuntimeConfig, cfg *config.PipelineConfig) string {
	if !rt.Kafka.EOSEnabled {
		return ""
	}
	tmpl := cfg.Kafka.EOS.TransactionalIDTemplate
	if tmpl == "" {
		tmpl = "{pipeline}.{chain_uid}.{mode}.{entities}.{hostname}.{pid}"
	}
	ents := append([]string{}, rt.Entities...)
	sort.Strings(ents)
	hostname, _ := os.Hostname()
	if h := os.Getenv("HOSTNAME"); h != "" {
		hostname = h
	}
	r := strings.NewReplacer(
		"{pipeline}", rt.PipelineName,
		"{chain_uid}", rt.ChainUID,
		"{chain_type}", rt.ChainType,
		"{chain_name}", rt.ChainName,
		"{network}", rt.Network,
		"{mode}", rt.PipelineMode,
		"{entities}", strings.Join(ents, ","),
		"{hostname}", hostname,
		"{pid}", strconv.Itoa(os.Getpid()),
		"{pod_uid}", os.Getenv("POD_UID"),
	)
	return r.Replace(tmpl)
}

func firstEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func splitList(s string) []string {
	out := []string{}
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}
