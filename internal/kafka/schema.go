// Package kafka ports sinks/kafka/* to Go (franz-go + Confluent Schema Registry).
//
// Wire compatibility with Python:
//   - key = row["kafka_partition_key"] (popped) or row["id"]
//   - log timestamp = event_timestamp_ms when present
//   - Avro: every field ["null", T] default null, repeated -> array (mirror build_avro_schema)
//   - value framing: 0x00 + big-endian schema id + avro binary
//   - tombstone = null value (log compaction)
//   - EOS: transactional produce of (business rows + cursor_state + commit_watermark)
package kafka

// Field mirrors sinks/kafka/schema.py FieldSchema.
type Field struct {
	Name     string
	Scalar   string // string | int64 | bool
	Repeated bool
}

// Entity mirrors EntitySchema.
type Entity struct {
	Entity  string
	Message string
	Package string
	Fields  []Field
}

func avroType(f Field) string {
	var t string
	switch f.Scalar {
	case "int64":
		t = "long"
	case "bool":
		t = "boolean"
	default:
		t = "string"
	}
	if f.Repeated {
		return `{"type":"array","items":"` + t + `"}`
	}
	return `"` + t + `"`
}

// BuildAvroSchema mirrors protobuf.build_avro_schema.
func BuildAvroSchema(e Entity) string {
	out := `{"type":"record","name":"` + e.Message + `","namespace":"` + e.Package + `","fields":[`
	for i, f := range e.Fields {
		if i > 0 {
			out += ","
		}
		out += `{"name":"` + f.Name + `","type":["null",` + avroType(f) + `],"default":null}`
	}
	return out + `]}`
}

func strFields(names ...string) []Field {
	out := make([]Field, 0, len(names))
	for _, n := range names {
		out = append(out, Field{Name: n, Scalar: "string"})
	}
	return out
}

func i64(name string) Field { return Field{Name: name, Scalar: "int64"} }

// EVMEntitySchemas mirrors adapters/evm/schema.py (field order preserved).
func EVMEntitySchemas() map[string]Entity {
	block := Entity{Entity: "block", Message: "EvmBlock", Package: "rpcstream.evm"}
	block.Fields = append(block.Fields,
		Field{"type", "string", false},
		i64("number"),
		Field{"hash", "string", false},
		Field{"parent_hash", "string", false},
		i64("nonce"),
		Field{"sha3_uncles", "string", false},
		Field{"logs_bloom", "string", false},
		Field{"transactions_root", "string", false},
		Field{"state_root", "string", false},
		Field{"receipts_root", "string", false},
		Field{"miner", "string", false},
		Field{"difficulty", "string", false},
		Field{"total_difficulty", "string", false},
		i64("size"),
		Field{"extra_data", "string", false},
		i64("gas_limit"), i64("gas_used"), i64("timestamp"), i64("transaction_count"),
		Field{"base_fee_per_gas", "string", false},
		Field{"withdrawals_root", "string", false},
		Field{"withdrawals", "string", false},
		i64("blob_gas_used"), i64("excess_blob_gas"),
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	tx := Entity{Entity: "transaction", Message: "EvmEnrichedTransaction", Package: "rpcstream.evm"}
	tx.Fields = append(tx.Fields,
		Field{"type", "string", false},
		Field{"hash", "string", false},
		Field{"block_hash", "string", false},
		i64("transaction_index"),
		Field{"from_address", "string", false},
		Field{"to_address", "string", false},
		i64("nonce"), i64("block_number"), i64("block_timestamp"),
		Field{"value", "string", false},
		i64("gas"),
		Field{"gas_price", "string", false},
		Field{"max_fee_per_gas", "string", false},
		Field{"max_priority_fee_per_gas", "string", false},
		Field{"max_fee_per_blob_gas", "string", false},
		i64("transaction_type"), i64("chain_id"), i64("v"),
		Field{"r", "string", false}, Field{"s", "string", false},
		Field{"input", "string", false},
		Field{"blob_versioned_hashes", "string", true},
		i64("receipt_cumulative_gas_used"), i64("receipt_gas_used"),
		Field{"receipt_contract_address", "string", false},
		i64("receipt_status"),
		Field{"receipt_effective_gas_price", "string", false},
		i64("receipt_transaction_type"),
		Field{"receipt_l1_fee", "string", false},
		i64("receipt_l1_gas_used"),
		Field{"receipt_l1_gas_price", "string", false},
		Field{"receipt_l1_fee_scalar", "string", false},
		Field{"receipt_blob_gas_price", "string", false},
		i64("receipt_blob_gas_used"),
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	log := Entity{Entity: "log", Message: "EvmLog", Package: "rpcstream.evm"}
	log.Fields = append(log.Fields,
		Field{"type", "string", false},
		i64("log_index"),
		Field{"transaction_hash", "string", false},
		i64("transaction_index"),
		Field{"block_hash", "string", false},
		i64("block_number"), i64("block_timestamp"),
		Field{"address", "string", false},
		Field{"data", "string", false},
		Field{"topics", "string", true},
		Field{"removed", "bool", false},
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	xfer := Entity{Entity: "token_transfer", Message: "EvmTokenTransfer", Package: "rpcstream.evm"}
	xfer.Fields = append(xfer.Fields,
		Field{"type", "string", false},
		Field{"transfer_type", "string", false},
		Field{"source_log_id", "string", false},
		Field{"token_address", "string", false},
		Field{"from_address", "string", false},
		Field{"to_address", "string", false},
		Field{"token_id", "string", false},
		Field{"amount", "string", false},
		Field{"transaction_hash", "string", false},
		i64("transaction_index"),
		Field{"block_hash", "string", false},
		i64("block_number"), i64("block_timestamp"), i64("log_index"), i64("transfer_index"),
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	trace := Entity{Entity: "trace", Message: "EvmTrace", Package: "rpcstream.evm"}
	trace.Fields = append(trace.Fields,
		Field{"type", "string", false},
		i64("block_number"),
		Field{"block_hash", "string", false},
		i64("block_timestamp"),
		Field{"transaction_hash", "string", false},
		Field{"trace_id", "string", false},
		Field{"parent_trace_id", "string", false},
		i64("trace_index"),
		Field{"from_address", "string", false},
		Field{"to_address", "string", false},
		Field{"value", "string", false},
		Field{"input", "string", false},
		Field{"output", "string", false},
		Field{"call_type", "string", false},
		Field{"trace_type", "string", false},
		Field{"status", "string", false},
		Field{"error", "string", false},
		i64("gas"), i64("gas_used"), i64("depth"), i64("subtraces"),
		Field{"reward_type", "string", false},
		Field{"trace_address", "int64", true},
		Field{"trace_source", "string", false},
		Field{"trace_method", "string", false},
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	receipt := Entity{Entity: "receipt", Message: "EvmReceipt", Package: "rpcstream.evm"}
	receipt.Fields = append(receipt.Fields,
		Field{"type", "string", false},
		Field{"transaction_hash", "string", false},
		i64("transaction_index"),
		Field{"block_hash", "string", false},
		i64("block_number"),
		Field{"from_address", "string", false},
		Field{"to_address", "string", false},
		i64("cumulative_gas_used"), i64("gas_used"),
		Field{"contract_address", "string", false},
		i64("status"),
		Field{"effective_gas_price", "string", false},
		i64("transaction_type"),
		Field{"l1_fee", "string", false},
		i64("l1_gas_used"),
		Field{"l1_gas_price", "string", false},
		Field{"l1_fee_scalar", "string", false},
		Field{"blob_gas_price", "string", false},
		i64("blob_gas_used"),
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	return map[string]Entity{
		"block": block, "transaction": tx, "log": log,
		"token_transfer": xfer, "trace": trace, "receipt": receipt,
	}
}

// System schemas mirror DLQ/CHECKPOINT/WATERMARK_STATE_SCHEMA.
func DLQSchema() Entity {
	e := Entity{Entity: "dlq", Message: "UnifiedDlqRecord", Package: "rpcstream.system"}
	e.Fields = append(e.Fields,
		Field{"chain", "string", false}, Field{"network", "string", false},
		Field{"pipeline", "string", false}, Field{"entity", "string", false},
		i64("cursor"),
		Field{"stage", "string", false},
		Field{"error_type", "string", false}, Field{"error_message", "string", false},
		Field{"payload", "string", false}, Field{"context", "string", false},
		i64("retry_count"), i64("max_retry"),
		Field{"status", "string", false},
		i64("first_seen_at"), i64("last_attempt_at"), i64("next_retry_at"),
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	return e
}

func CheckpointSchema() Entity {
	e := Entity{Entity: "checkpoint", Message: "UnifiedCheckpointRecord", Package: "rpcstream.system"}
	e.Fields = append(e.Fields,
		i64("cursor"),
		Field{"status", "string", false}, i64("updated_at_ms"),
		Field{"pipeline", "string", false}, Field{"chain_uid", "string", false},
		Field{"chain_type", "string", false}, Field{"network", "string", false},
		Field{"mode", "string", false}, Field{"primary_unit", "string", false},
		Field{"entities", "string", true},
		Field{"error", "string", false}, Field{"cursor_state_snapshot", "string", false},
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	return e
}

func WatermarkStateSchema() Entity {
	e := Entity{Entity: "watermark_state", Message: "UnifiedWatermarkStateRecord", Package: "rpcstream.system"}
	e.Fields = append(e.Fields,
		i64("cursor"),
		Field{"status", "string", false}, i64("updated_at_ms"),
		Field{"pipeline", "string", false}, Field{"chain_uid", "string", false},
		Field{"chain_type", "string", false}, Field{"network", "string", false},
		Field{"mode", "string", false}, Field{"primary_unit", "string", false},
		Field{"entities", "string", true},
		Field{"error", "string", false},
		Field{"id", "string", false}, i64("ingest_timestamp"),
	)
	return e
}
