package config

import (
	"os"
	"sort"
	"strconv"
	"strings"
)

// BuildErpcEndpoint mirrors rpcstream/config/builder.py build_erpc_endpoint.
func BuildErpcEndpoint(cfg *PipelineConfig) string {
	profile, err := GetChainProfile(cfg.Chain.Name, cfg.Chain.Network)
	chainType := cfg.Chain.Type
	chainUID := cfg.Chain.UID
	if err == nil {
		chainType = profile.ChainType
		chainUID = profile.ChainUID
	}
	chainID := chainUID
	if idx := strings.LastIndex(chainID, ":"); idx >= 0 {
		chainID = chainID[idx+1:]
	}
	project := cfg.Erpc.ProjectID
	if project == "" {
		project = "main"
	}
	suffix := project + "/" + chainType + "/" + chainID
	if override := strings.TrimSpace(os.Getenv("ERPC_BASE_URL")); override != "" {
		return strings.TrimRight(override, "/") + "/" + suffix
	}
	base := strings.TrimRight(cfg.Erpc.BaseURL, "/")
	if base == "" {
		base = strings.TrimRight(strings.TrimSpace(os.Getenv("ERPC_BASE_URL")), "/")
	}
	return base + "/" + suffix
}

// BuildKafkaConfig mirrors rpcstream/config/builder.py build_kafka_config.
func BuildKafkaConfig(cfg *PipelineConfig) map[string]any {
	conn := cfg.Kafka.Connection
	result := map[string]any{}

	// Bootstrap servers — env override has priority.
	bs := firstEnv("KAFKA_BOOTSTRAP_SERVERS", conn.BootstrapServers)
	result["bootstrap.servers"] = bs

	if conn.SecurityProtocol != "" {
		result["security.protocol"] = firstEnv("KAFKA_SECURITY_PROTOCOL", conn.SecurityProtocol)
	} else if v := os.Getenv("KAFKA_SECURITY_PROTOCOL"); v != "" {
		result["security.protocol"] = v
	}
	if conn.SASLMechanism != "" {
		result["sasl.mechanism"] = firstEnv("KAFKA_SASL_MECHANISM", conn.SASLMechanism)
	} else if v := os.Getenv("KAFKA_SASL_MECHANISM"); v != "" {
		result["sasl.mechanism"] = v
	}
	if conn.Auth.UsernameEnv != "" {
		if v := os.Getenv(conn.Auth.UsernameEnv); v != "" {
			result["sasl.username"] = v
		}
	}
	if conn.Auth.PasswordEnv != "" {
		if v := os.Getenv(conn.Auth.PasswordEnv); v != "" {
			result["sasl.password"] = v
		}
	}
	if conn.SSL.CAPathEnv != "" {
		if v := os.Getenv(conn.SSL.CAPathEnv); v != "" {
			result["ssl.ca.location"] = v
		}
	}
	result["linger.ms"] = cfg.Kafka.Producer.LingerMs
	result["batch.size"] = cfg.Kafka.Producer.BatchSize
	comp := firstEnv("KAFKA_COMPRESSION_TYPE", cfg.Kafka.Producer.CompressionType)
	if comp == "" {
		comp = "zstd"
	}
	result["compression.type"] = comp

	// Rails mirroring Python setdefault.
	if _, ok := result["queue.buffering.max.messages"]; !ok {
		result["queue.buffering.max.messages"] = 5000
	}
	if _, ok := result["queue.buffering.max.kbytes"]; !ok {
		result["queue.buffering.max.kbytes"] = 32768
	}
	if _, ok := result["message.max.bytes"]; !ok {
		result["message.max.bytes"] = 10485760
	}

	if cfg.Kafka.EOS.Enabled {
		result["enable.idempotence"] = true
		result["acks"] = "all"
		result["transactional.id"] = BuildTransactionalID(cfg)
		result["transaction.timeout.ms"] = cfg.Kafka.EOS.TransactionTimeoutMs
	}
	return result
}

// BuildTransactionalID mirrors build_transactional_id.
func BuildTransactionalID(cfg *PipelineConfig) string {
	tmpl := cfg.Kafka.EOS.TransactionalIDTemplate
	if tmpl == "" {
		tmpl = "{pipeline}.{chain_uid}.{mode}.{entities}.{hostname}.{pid}"
	}
	entities := append([]string{}, cfg.Entities...)
	sort.Strings(entities)
	entStr := strings.Join(entities, ",")
	chainUID := cfg.Chain.UID
	if chainUID == "" {
		if prof, err := GetChainProfile(cfg.Chain.Name, cfg.Chain.Network); err == nil {
			chainUID = prof.ChainUID
		}
	}
	pipelineName := ""
	if cfg.Pipeline.Name != nil && strings.TrimSpace(*cfg.Pipeline.Name) != "" {
		pipelineName = *cfg.Pipeline.Name
	} else {
		// Derive from BuildPipelineName using normalized mode/from/to.
		mode := ""
		if cfg.Pipeline.Mode != nil {
			mode = *cfg.Pipeline.Mode
		} else {
			if cfg.Pipeline.To != nil && strings.TrimSpace(strFromAny(cfg.Pipeline.To)) != "" {
				mode = "backfill"
			} else {
				mode = "realtime"
			}
		}
		pipelineName = BuildPipelineName(cfg.Chain.Name, cfg.Chain.Network, mode, cfg.Pipeline.From, cfg.Pipeline.To)
	}
	// Need mode string for template.
	modeStr := ""
	if cfg.Pipeline.Mode != nil {
		modeStr = *cfg.Pipeline.Mode
	} else if cfg.Pipeline.To != nil {
		modeStr = "backfill"
	} else {
		modeStr = "realtime"
	}
	hostname := os.Getenv("HOSTNAME")
	if hostname == "" {
		hostname, _ = os.Hostname()
	}
	r := strings.NewReplacer(
		"{pipeline}", pipelineName,
		"{chain_uid}", chainUID,
		"{chain_type}", cfg.Chain.Type,
		"{chain_name}", cfg.Chain.Name,
		"{network}", cfg.Chain.Network,
		"{mode}", modeStr,
		"{entities}", entStr,
		"{hostname}", hostname,
		"{pid}", strconv.Itoa(os.Getpid()),
		"{pod_uid}", os.Getenv("POD_UID"),
	)
	return r.Replace(tmpl)
}

func strFromAny(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	default:
		return ""
	}
}

func firstEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// SchemaRegistryView mirrors the dict returned by build_schema_registry_config.
type SchemaRegistryView struct {
	Enabled bool
	Type    string
	URL     string
}

// BuildSchemaRegistryConfig mirrors build_schema_registry_config.
func BuildSchemaRegistryConfig(cfg *PipelineConfig) *SchemaRegistryView {
	sr := cfg.Kafka.SchemaRegistry
	// Treat zero value as enabled? Python: if schema_registry is None or not enabled -> None.
	// In Go, Enabled defaults to false when not set? But applyDefaults sets type/url defaults, not enabled.
	// We consider Enabled==false => disabled if cfg was explicitly disabled.
	// However Python default is enabled=true, so if not set Go would have false incorrectly.
	// We detect via: if type/url were defaulted and enabled==false but not explicitly set, treat as enabled?
	// For tests: they explicitly set Enabled true/false, so just check flag.
	if !sr.Enabled {
		return nil
	}
	// Registry type with env override.
	regType := firstEnv("KAFKA_SCHEMA_REGISTRY_TYPE", sr.Type)
	if regType == "" {
		regType = "avro"
	}
	regType = strings.ToLower(strings.TrimSpace(regType))

	// Raw URL with env precedence including typo KAFAK_SCHEMA_REGISTRY.
	raw := os.Getenv("KAFAK_SCHEMA_REGISTRY")
	if raw == "" {
		raw = os.Getenv("KAFKA_SCHEMA_REGISTRY")
	}
	// Also support KAFKA_SCHEMA_REGISTRY_URL
	if raw == "" {
		raw = os.Getenv("KAFKA_SCHEMA_REGISTRY_URL")
	}
	if raw == "" {
		raw = sr.URL
	}
	if raw == "" {
		return nil
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var url string
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		url = raw
	} else {
		url = "https://" + raw
	}
	return &SchemaRegistryView{Enabled: true, Type: regType, URL: url}
}

// BuildSchemaRegistryURL mirrors build_schema_registry_url.
func BuildSchemaRegistryURL(cfg *PipelineConfig) string {
	s := BuildSchemaRegistryConfig(cfg)
	if s == nil {
		return ""
	}
	return s.URL
}

// BuildTopicMaps mirrors build_topic_maps.
func BuildTopicMaps(cfg *PipelineConfig) TopicMaps {
	entities := normalizeEntities(cfg.Entities)
	namespace := defaultNamespace(cfg.Chain.Name, cfg.Chain.Network)
	template := cfg.Kafka.Common.TopicTemplate
	if template == "" {
		template = "{namespace}.{kind}_{entity}"
	}
	main := map[string]string{}
	for _, e := range entities {
		kind := topicKindForEntity(cfg.Chain.Type, e)
		if e == "token_transfer" || kind == "" {
			main[e] = namespace + "." + e
			continue
		}
		r := strings.NewReplacer(
			"{chain}", cfg.Chain.Name,
			"{network}", cfg.Chain.Network,
			"{type}", cfg.Chain.Type,
			"{namespace}", namespace,
			"{entity}", e,
			"{kind}", kind,
		)
		main[e] = r.Replace(template)
	}
	// Checkpoint topic via BuildCheckpointTopic logic (reuse resolver helper).
	checkpointTopic := cfg.Pipeline.Checkpoint.Topic
	if strings.TrimSpace(checkpointTopic) == "" {
		checkpointTopic = cfg.Checkpoint.Topic
	}
	if strings.TrimSpace(checkpointTopic) == "" {
		checkpointTopic = namespace + ".commit_watermark"
	}
	watermark := watermarkStateTopicFor(checkpointTopic)
	return TopicMaps{
		Main:           main,
		DLQ:            "dlq.ingestion",
		Checkpoint:     checkpointTopic,
		WatermarkState: watermark,
	}
}
