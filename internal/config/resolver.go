package config

import (
	"fmt"
	"os"
	"sort"
	"strings"
)

// TopicMaps mirrors runtime/topic.py TopicMaps.
type TopicMaps struct {
	Main           map[string]string
	DLQ            string
	Checkpoint     string
	WatermarkState string
}

// RuntimeConfig mirrors config/resolver.py RuntimeConfig (resolved, env-applied).
type RuntimeConfig struct {
	PipelineName string
	PipelineMode string
	StartCursor  any // string chainhead/checkpoint or int64
	EndCursor    *int64
	ChainUID     string
	ChainType    string
	ChainName    string
	Network      string
	NetworkLabel string
	IntervalSec  float64
	Entities     []string
	Internal     []string
	SinkType     string
	Topics       TopicMaps
	Checkpoint   CheckpointRuntime
	Tracker      TrackerRuntimeView
	Scheduler    SchedulerRuntimeView
	Engine       EngineRuntimeView
	Client       ClientRuntimeView
	S3           *S3Config
	Databricks   *DatabricksConfig
	Kafka        KafkaRuntimeView
	Flush        FlushConfig
}

type CheckpointRuntime struct {
	Topic               string
	WatermarkStateTopic string
	FlushIntervalMs     int
	CommitBatchSize     int
	MaxGapAgeSec        float64
	MaxGapCount         int
	MaxPendingCompleted int
	StatePersistWindow  int
}

type TrackerRuntimeView struct {
	PollInterval float64
	WebsocketURL string
}

type SchedulerRuntimeView struct {
	InitialInflight int
	MaxInflight     int
	MinInflight     int
	LatencyTargetMs int
}

type EngineRuntimeView struct {
	Concurrency           int
	MaxInflight           int
	SinkFailureTimeoutSec float64
	SinkCooldownSec       float64
	SinkInflightCursors   int
}

type ClientRuntimeView struct {
	BaseURL    string
	TimeoutSec int
	MaxRetries int
}

type KafkaRuntimeView struct {
	BootstrapServers    string
	TopicTemplate       string
	SchemaRegistryType  string
	SchemaRegistryURL   string
	SchemaRegistryOn    bool
	EOSEnabled          bool
	TransactionalIDTmpl string
}

// Resolve mirrors config/resolver.py resolve().
func Resolve(cfg *PipelineConfig) (*RuntimeConfig, error) {
	prof, err := GetChainProfile(cfg.Chain.Name, cfg.Chain.Network)
	if err != nil {
		return nil, err
	}
	norm, err := NormalizePipeline(cfg.Pipeline)
	if err != nil {
		return nil, err
	}
	name := norm.Name
	if strings.TrimSpace(name) == "" {
		name = BuildPipelineName(prof.ChainName, prof.Network, norm.Mode, norm.From, toAny(norm.To))
	}
	entities := normalizeEntities(cfg.Entities)
	internal := resolveInternalEntities(cfg.Chain.Type, entities)

	sinkType := strings.ToLower(strings.TrimSpace(os.Getenv("SINK_TYPE")))
	if sinkType == "" {
		sinkType = strings.ToLower(strings.TrimSpace(cfg.Sink))
	}
	if sinkType == "" {
		sinkType = "kafka"
	}
	sinkType = NormalizeSinkType(sinkType)

	erpcBase := os.Getenv("ERPC_BASE_URL")
	if erpcBase == "" {
		erpcBase = cfg.Erpc.BaseURL
	}
	// Mirror builder.build_erpc_endpoint: append /{project_id}/{chain_type}/{chain_id}.
	chainID := prof.ChainUID
	if i := strings.LastIndex(chainID, ":"); i >= 0 {
		chainID = chainID[i+1:]
	}
	project := cfg.Erpc.ProjectID
	if project == "" {
		project = "main"
	}
	endpoint := strings.TrimRight(erpcBase, "/") + "/" + project + "/" + prof.ChainType + "/" + chainID
	initial := cfg.Erpc.Inflight.MaxInflight / 2
	if initial < cfg.Erpc.Inflight.MinInflight {
		initial = cfg.Erpc.Inflight.MinInflight
	}
	if cfg.Erpc.Inflight.InitialInflight != nil {
		initial = *cfg.Erpc.Inflight.InitialInflight
	}

	maxInflight := cfg.Erpc.Inflight.MaxInflight
	if maxInflight < 1 {
		maxInflight = 1
	}
	minInflight := cfg.Erpc.Inflight.MinInflight
	if minInflight < 1 {
		minInflight = 1
	}

	// Topics (mirrors runtime/topic.py).
	namespace := defaultNamespace(cfg.Chain.Name, cfg.Chain.Network)
	template := cfg.Kafka.Common.TopicTemplate
	if template == "" {
		template = "{namespace}.{kind}_{entity}"
	}
	main := map[string]string{}
	for _, e := range entities {
		kind := topicKindForEntity(cfg.Chain.Type, e)
		if e == "token_transfer" || kind == "" {
			main[e] = fmt.Sprintf("%s.%s", namespace, e)
			continue
		}
		t := template
		r := strings.NewReplacer(
			"{chain}", cfg.Chain.Name,
			"{network}", cfg.Chain.Network,
			"{type}", cfg.Chain.Type,
			"{namespace}", namespace,
			"{entity}", e,
			"{kind}", kind,
		)
		main[e] = r.Replace(t)
	}
	checkpointTopic := cfg.Pipeline.Checkpoint.Topic
	if strings.TrimSpace(checkpointTopic) == "" {
		// Legacy root checkpoint.topic.
		checkpointTopic = cfg.Checkpoint.Topic
	}
	if strings.TrimSpace(checkpointTopic) == "" {
		checkpointTopic = fmt.Sprintf("%s.commit_watermark", namespace)
	}
	watermarkStateTopic := watermarkStateTopicFor(checkpointTopic)

	trackerPoll := cfg.Tracker.PollInterval
	if trackerPoll <= 0 {
		trackerPoll = 0.5
	}
	trackerPoll = prof.IntervalSeconds * trackerPoll
	wsURL := ""
	if cfg.Tracker.WebsocketURL != nil {
		wsURL = *cfg.Tracker.WebsocketURL
	}

	rt := &RuntimeConfig{
		PipelineName: name,
		PipelineMode: norm.Mode,
		StartCursor:  norm.From,
		EndCursor:    norm.To,
		ChainUID:     prof.ChainUID,
		ChainType:    prof.ChainType,
		ChainName:    prof.ChainName,
		Network:      prof.Network,
		NetworkLabel: prof.ChainName + "-" + prof.Network,
		IntervalSec:  prof.IntervalSeconds,
		Entities:     entities,
		Internal:     internal,
		SinkType:     sinkType,
		Topics: TopicMaps{
			Main:           main,
			DLQ:            "dlq.ingestion",
			Checkpoint:     checkpointTopic,
			WatermarkState: watermarkStateTopic,
		},
		Checkpoint: CheckpointRuntime{
			Topic:               checkpointTopic,
			WatermarkStateTopic: watermarkStateTopic,
			FlushIntervalMs:     firstPositive(cfg.Pipeline.Checkpoint.FlushIntervalMs, cfg.Checkpoint.FlushIntervalMs, 100),
			CommitBatchSize:     firstPositive(cfg.Pipeline.Checkpoint.CommitBatchSize, cfg.Checkpoint.CommitBatchSize, 100),
			MaxGapAgeSec:        cfg.Checkpoint.MaxGapAgeSec,
			MaxGapCount:         cfg.Checkpoint.MaxGapCount,
			MaxPendingCompleted: cfg.Checkpoint.MaxPendingCompleted,
			StatePersistWindow:  cfg.Checkpoint.StatePersistWindow,
		},
		Tracker: TrackerRuntimeView{PollInterval: trackerPoll, WebsocketURL: wsURL},
		Scheduler: SchedulerRuntimeView{
			InitialInflight: initial,
			MaxInflight:     maxInflight,
			MinInflight:     minInflight,
			LatencyTargetMs: cfg.Erpc.Inflight.LatencyTargetMs,
		},
		Engine: EngineRuntimeView{
			Concurrency:           cfg.Engine.Concurrency,
			MaxInflight:           maxInflight,
			SinkFailureTimeoutSec: firstFloatPositive(cfg.Engine.SinkFailureTimeoutSec, 10.0),
			SinkCooldownSec:       firstFloatPositive(cfg.Engine.SinkCooldownSec, 15.0),
			SinkInflightCursors:   firstPositive(cfg.Engine.SinkInflightCursors, 2, 2),
		},
		Client: ClientRuntimeView{BaseURL: endpoint, TimeoutSec: cfg.Erpc.TimeoutSec, MaxRetries: cfg.Erpc.MaxRetries},
		Kafka: KafkaRuntimeView{
			BootstrapServers:    cfg.Kafka.Connection.BootstrapServers,
			TopicTemplate:       template,
			SchemaRegistryType:  strings.ToLower(strings.TrimSpace(cfg.Kafka.SchemaRegistry.Type)),
			SchemaRegistryURL:   strings.TrimSpace(cfg.Kafka.SchemaRegistry.URL),
			SchemaRegistryOn:    cfg.Kafka.SchemaRegistry.Enabled,
			EOSEnabled:          cfg.Kafka.EOS.Enabled,
			TransactionalIDTmpl: cfg.Kafka.EOS.TransactionalIDTemplate,
		},
	}
	if sinkType == "parquet_s3" {
		s3 := cfg.S3
		rt.S3 = &s3
	}
	if sinkType == "databricks" {
		db := cfg.Databricks
		// Support chain/network templates in the target path, e.g.
		// schema: blockchain, volume: "{chain}-{network}".
		db.Catalog = expandDatabricksTemplate(db.Catalog, prof.ChainName, prof.Network)
		db.Schema = expandDatabricksTemplate(db.Schema, prof.ChainName, prof.Network)
		db.Volume = expandDatabricksTemplate(db.Volume, prof.ChainName, prof.Network)
		db.Prefix = expandDatabricksTemplate(db.Prefix, prof.ChainName, prof.Network)
		if db.IncludeChainPartition == nil {
			v := true
			db.IncludeChainPartition = &v
		}
		rt.Databricks = &db
	}
	rt.Flush = cfg.EffectiveFlush(sinkType)
	// Gap policy defaults (mirror schema defaults when file omits them).
	if rt.Checkpoint.MaxGapAgeSec == 0 && cfg.Checkpoint.MaxGapAgeSec == 0 {
		// Distinguish explicit 0 (disabled) from missing: missing decodes to 0 too.
		// Python default is 900/1000; resolver passes them through. Keep 900/1000
		// unless the file explicitly sets checkpoint.* — validated file path
		// always carries schema defaults via applyDefaults path in loader.
		rt.Checkpoint.MaxGapAgeSec = 900.0
		rt.Checkpoint.MaxGapCount = 1000
	}
	return rt, nil
}

func toAny(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}

func normalizeEntities(in []string) []string {
	out := make([]string, 0, len(in))
	for _, e := range in {
		e = strings.ToLower(strings.TrimSpace(e))
		if e != "" {
			out = append(out, e)
		}
	}
	sort.Strings(out)
	return out
}

// resolveInternalEntities mirrors adapters/evm/dag.py resolve_internal_entities.
func resolveInternalEntities(chainType string, entities []string) []string {
	if chainType != "evm" {
		out := append([]string{}, entities...)
		sort.Strings(out)
		return out
	}
	// Full DAG resolution (mirrors Python ENTITY_DEPENDENCIES + INTERNAL_ENTITY_ORDER)
	// Inline to avoid import cycle with chain/evm; logic duplicated from evm.ResolveInternalEntities.
	sinkOrder := []string{"block", "transaction", "receipt", "log", "trace", "raw_envelope"}
	deps := map[string][]string{
		"block":          {"block"},
		"transaction":    {"block", "transaction", "receipt"},
		"log":            {"block", "receipt", "log"},
		"token_transfer": {"log"},
		"trace":          {"block", "trace"},
		"receipt":        {"block", "receipt"},
		"raw_envelope":   {"raw_envelope"},
	}
	reqSet := map[string]bool{}
	for _, e := range entities {
		e = strings.ToLower(strings.TrimSpace(e))
		if e != "" {
			reqSet[e] = true
		}
	}
	internal := map[string]bool{}
	pending := []string{}
	for e := range reqSet {
		pending = append(pending, e)
	}
	for len(pending) > 0 {
		entity := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if internal[entity] {
			continue
		}
		internal[entity] = true
		d, ok := deps[entity]
		if !ok {
			d = []string{entity}
		}
		for _, dep := range d {
			if !internal[dep] {
				pending = append(pending, dep)
			}
		}
	}
	out := []string{}
	for _, e := range sinkOrder {
		if internal[e] {
			out = append(out, e)
		}
	}
	sort.Strings(out)
	return out
}

func topicKindForEntity(chainType, entity string) string {
	if entity == "token_transfer" || entity == "raw_envelope" {
		return ""
	}
	if chainType == "evm" && entity == "transaction" {
		return "enriched"
	}
	return "raw"
}

func expandDatabricksTemplate(v, chainName, network string) string {
	if v == "" {
		return v
	}
	label := chainName + "-" + network
	return strings.NewReplacer(
		"{chain}", chainName,
		"{chain_name}", chainName,
		"{network}", network,
		"{chain_network}", label,
		"{network_label}", label,
	).Replace(v)
}

func defaultNamespace(chain, network string) string {
	c := strings.ToLower(strings.TrimSpace(chain))
	n := strings.ToLower(strings.TrimSpace(network))
	if n == "" || n == "mainnet" {
		return c
	}
	return c + "_" + n
}

func watermarkStateTopicFor(checkpoint string) string {
	if strings.HasSuffix(checkpoint, ".commit_watermark") {
		return strings.TrimSuffix(checkpoint, ".commit_watermark") + ".cursor_state"
	}
	if strings.HasSuffix(checkpoint, ".checkpoint_cursor") {
		return strings.TrimSuffix(checkpoint, ".checkpoint_cursor") + ".cursor_state"
	}
	return checkpoint + ".cursor_state"
}

func firstPositive(vals ...int) int {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return vals[len(vals)-1]
}

func firstFloatPositive(vals ...float64) float64 {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return vals[len(vals)-1]
}
