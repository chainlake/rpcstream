// Package storage implements the object-store sinks (parquet_s3, databricks).
//
// Mirrors rpcstream/sinks/storage/parquet_writer.py + databricks_writer.py:
//   - rows buffered per entity, flushed as Parquet+Snappy objects under hive
//     keys {prefix}/chain=<slug>/entity=<e>/event_date=<date>/part-<first>-<last>.parquet
//   - filenames carry the zero-padded cursor range as a deterministic ID so
//     rerunning the same backfill range overwrites the same objects
//   - staged temp objects are promoted atomically to the final key
//   - delivery futures resolve on FLUSH (not enqueue): the watermark can only
//     advance past persisted objects (mirror "durability enforced at checkpoint time")
//   - checkpoint file advances on flush; mirrored to S3 _checkpoint/ or volume _checkpoint/
package storage

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/chainlake/rpcstream/internal/kafka"
)

const chainUIDField = "chain_uid"

var businessEntitySet = func() map[string]bool {
	m := map[string]bool{}
	for entity := range kafka.EVMEntitySchemas() {
		m[entity] = true
	}
	return m
}()

func isBusinessEntity(entity string) bool { return businessEntitySet[entity] }

// Column order follows adapters/evm/schema.py via kafka entity schemas.
// schemaFor resolves entity schemas (EVM + dlq system entity). Business Parquet
// entities additionally carry a stable chain_uid column; Kafka Avro schemas in
// internal/kafka are intentionally not changed.
func schemaFor(entity string) (*parquet.Schema, []kafka.Field, error) {
	e, ok := kafka.EVMEntitySchemas()[entity]
	business := ok
	if !ok && entity == "_dlq" {
		e, ok = kafka.DLQSchema(), true
	}
	if !ok {
		return nil, nil, fmt.Errorf("unknown entity %q", entity)
	}
	fields := append([]kafka.Field(nil), e.Fields...)
	group := parquet.Group{}
	for _, f := range fields {
		group[f.Name] = parquetNodeForField(f)
	}
	if business {
		group[chainUIDField] = parquet.Optional(parquet.String())
		fields = append(fields, kafka.Field{Name: chainUIDField, Scalar: "string"})
	}
	return parquet.NewSchema("rpcstream_"+entity, group), fields, nil
}

func parquetNodeForField(f kafka.Field) parquet.Node {
	switch {
	case f.Repeated && f.Scalar == "int64":
		return parquet.Repeated(parquet.Leaf(parquet.Int64Type))
	case f.Repeated:
		return parquet.Repeated(parquet.String())
	case f.Scalar == "int64":
		return parquet.Optional(parquet.Leaf(parquet.Int64Type))
	case f.Scalar == "bool":
		return parquet.Optional(parquet.Leaf(parquet.BooleanType))
	default:
		return parquet.Optional(parquet.String())
	}
}

// parquetField is one schema column in ascending column-index order.
type parquetField struct {
	Name     string
	Scalar   string
	Repeated bool
	Column   int
}

// parquetLayout caches the Parquet schema and column-ordered field metadata
// for one entity so encoding does not rebuild the schema or re-sort values on
// every row.
type parquetLayout struct {
	entity        string
	schema        *parquet.Schema
	fields        []parquetField
	chainUIDIndex int // index into fields; -1 for system entities without chain_uid
}

var parquetLayoutCache sync.Map // map[string]*parquetLayout

func parquetLayoutFor(entity string) (*parquetLayout, error) {
	if v, ok := parquetLayoutCache.Load(entity); ok {
		return v.(*parquetLayout), nil
	}
	schema, fields, err := schemaFor(entity)
	if err != nil {
		return nil, err
	}
	lf := make([]parquetField, 0, len(fields))
	for _, f := range fields {
		leaf, ok := schema.Lookup(f.Name)
		if !ok {
			continue
		}
		lf = append(lf, parquetField{
			Name: f.Name, Scalar: f.Scalar, Repeated: f.Repeated,
			Column: int(leaf.ColumnIndex),
		})
	}
	sort.SliceStable(lf, func(i, j int) bool { return lf[i].Column < lf[j].Column })
	chainUIDIndex := -1
	for i, f := range lf {
		if f.Name == chainUIDField {
			chainUIDIndex = i
			break
		}
	}
	layout := &parquetLayout{entity: entity, schema: schema, fields: lf, chainUIDIndex: chainUIDIndex}
	actual, _ := parquetLayoutCache.LoadOrStore(entity, layout)
	return actual.(*parquetLayout), nil
}

// ValidateChainUIDValue enforces non-empty chain_uid for business entities.
func validateChainUIDValue(entity, value string) error {
	if !isBusinessEntity(entity) {
		return nil
	}
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("parquet %s: chain_uid is required for business entities", entity)
	}
	return nil
}

func validateCompactChainUID(layout *parquetLayout, values []any) error {
	if layout == nil || layout.chainUIDIndex < 0 {
		return nil
	}
	if layout.chainUIDIndex >= len(values) {
		return fmt.Errorf("parquet %s: chain_uid column missing", layout.entity)
	}
	v, ok := values[layout.chainUIDIndex].(string)
	if !ok || strings.TrimSpace(v) == "" {
		return fmt.Errorf("parquet %s: chain_uid is required for business entities", layout.entity)
	}
	return nil
}

// EncodeRows encodes rows to Parquet + Snappy bytes. Missing/extra keys are
// tolerated (null / dropped) — same posture as the Avro coercion in
// internal/kafka. Rows are written incrementally through a reused scratch row
// so a full batch is never materialized as parquet.Row values at once.
func EncodeRows(entity string, rows []map[string]any) ([]byte, error) {
	layout, err := parquetLayoutFor(entity)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	w := parquet.NewWriter(&out, layout.schema, parquet.Compression(&parquet.Snappy))
	scratch := make([]parquet.Value, 0, len(layout.fields))
	rowBuf := make([]parquet.Row, 1)
	defer clear(scratch)
	for _, row := range rows {
		if isBusinessEntity(entity) {
			v, _ := row[chainUIDField].(string)
			if err := validateChainUIDValue(entity, v); err != nil {
				return nil, err
			}
		}
		scratch = appendMapRowValues(scratch[:0], layout, row)
		rowBuf[0] = scratch
		if _, err := w.WriteRows(rowBuf); err != nil {
			return nil, fmt.Errorf("parquet write %s: %w", entity, err)
		}
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("parquet close %s: %w", entity, err)
	}
	return out.Bytes(), nil
}

func appendMapRowValues(dst []parquet.Value, layout *parquetLayout, row map[string]any) []parquet.Value {
	for _, f := range layout.fields {
		v := row[f.Name]
		if v == nil {
			dst = append(dst, parquet.NullValue().Level(0, 0, f.Column))
			continue
		}
		dst = appendFieldValues(dst, f, v)
	}
	return dst
}

func appendCompactRowValues(dst []parquet.Value, layout *parquetLayout, values []any) []parquet.Value {
	for i, f := range layout.fields {
		v := values[i]
		if v == nil {
			dst = append(dst, parquet.NullValue().Level(0, 0, f.Column))
			continue
		}
		dst = appendFieldValues(dst, f, v)
	}
	return dst
}

func appendFieldValues(dst []parquet.Value, f parquetField, v any) []parquet.Value {
	if f.Repeated {
		return appendRepeatedValues(dst, f, v)
	}
	switch f.Scalar {
	case "int64":
		if n, ok := toInt64(v); ok {
			return append(dst, parquet.ValueOf(n).Level(0, 1, f.Column))
		}
		return append(dst, parquet.NullValue().Level(0, 0, f.Column))
	case "bool":
		if b, ok := v.(bool); ok {
			return append(dst, parquet.ValueOf(b).Level(0, 1, f.Column))
		}
		return append(dst, parquet.NullValue().Level(0, 0, f.Column))
	default:
		return append(dst, parquet.ValueOf(toString(v)).Level(0, 1, f.Column))
	}
}

// appendRepeatedValues preserves the legacy strItems coercion: []any items
// become strings (nil items skipped), []string stays strings, []int becomes
// int64, anything else is treated as an empty (null) repeated field.
func appendRepeatedValues(dst []parquet.Value, f parquetField, v any) []parquet.Value {
	start := len(dst)
	switch arr := v.(type) {
	case []any:
		for _, item := range arr {
			if item == nil {
				continue
			}
			rep := 0
			if len(dst) > start {
				rep = 1
			}
			dst = append(dst, parquet.ValueOf(toString(item)).Level(rep, 1, f.Column))
		}
	case []string:
		for i, item := range arr {
			rep := 0
			if i > 0 {
				rep = 1
			}
			dst = append(dst, parquet.ValueOf(item).Level(rep, 1, f.Column))
		}
	case []int:
		for i, item := range arr {
			rep := 0
			if i > 0 {
				rep = 1
			}
			dst = append(dst, parquet.ValueOf(int64(item)).Level(rep, 1, f.Column))
		}
	}
	if len(dst) == start {
		dst = append(dst, parquet.NullValue().Level(0, 0, f.Column))
	}
	return dst
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		return int64(n), true
	}
	return 0, false
}

func toString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}

// HiveKey mirrors the Python object key layout (zero-padded 10 digits).
func HiveKey(prefix, chainSlug, entity string, first, last int64, eventTime time.Time) string {
	return HiveKeyFor(prefix, chainSlug, entity, first, last, eventTime, true)
}

// HiveKeyFor builds the Hive object key. When includeChain is false the
// chain=<slug>/ level is omitted (used by network-scoped Databricks volumes
// such as /Volumes/raw/blockchain/{chain}-{network}).
func HiveKeyFor(prefix, chainSlug, entity string, first, last int64, eventTime time.Time, includeChain bool) string {
	date := eventTime.UTC().Format("2006-01-02")
	var key string
	if includeChain {
		key = fmt.Sprintf("chain=%s/entity=%s/event_date=%s/part-%010d-%010d.parquet",
			chainSlug, entity, date, first, last)
	} else {
		key = fmt.Sprintf("entity=%s/event_date=%s/part-%010d-%010d.parquet",
			entity, date, first, last)
	}
	if prefix != "" {
		key = prefix + "/" + key
	}
	return key
}
