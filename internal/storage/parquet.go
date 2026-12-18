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
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/chainlake/rpcstream/internal/kafka"
)

// Column order follows adapters/evm/schema.py via kafka entity schemas.
// schemaFor resolves entity schemas (EVM + dlq system entity).
func schemaFor(entity string) (*parquet.Schema, []kafka.Field, error) {
	e, ok := kafka.EVMEntitySchemas()[entity]
	if !ok && entity == "_dlq" {
		e, ok = kafka.DLQSchema(), true
	}
	if !ok {
		return nil, nil, fmt.Errorf("unknown entity %q", entity)
	}
	group := parquet.Group{}
	for _, f := range e.Fields {
		var leaf parquet.Node
		switch {
		case f.Repeated && f.Scalar == "int64":
			leaf = parquet.Repeated(parquet.Leaf(parquet.Int64Type))
		case f.Repeated:
			leaf = parquet.Repeated(parquet.String())
		case f.Scalar == "int64":
			leaf = parquet.Optional(parquet.Leaf(parquet.Int64Type))
		case f.Scalar == "bool":
			leaf = parquet.Optional(parquet.Leaf(parquet.BooleanType))
		default:
			leaf = parquet.Optional(parquet.String())
		}
		group[f.Name] = leaf
	}
	return parquet.NewSchema("rpcstream_"+entity, group), e.Fields, nil
}

// EncodeRows encodes rows to Parquet + Snappy bytes. Missing/extra keys are
// tolerated (null / dropped) — same posture as the Avro coercion in
// internal/kafka.
func EncodeRows(entity string, rows []map[string]any) ([]byte, error) {
	schema, fields, err := schemaFor(entity)
	if err != nil {
		return nil, err
	}
	buf := new(bytes.Buffer)
	w := parquet.NewWriter(buf, schema, parquet.Compression(&parquet.Snappy))
	prows := make([]parquet.Row, 0, len(rows))
	for _, row := range rows {
		prows = append(prows, toParquetRow(schema, fields, row))
	}
	if _, err := w.WriteRows(prows); err != nil {
		return nil, fmt.Errorf("parquet write %s: %w", entity, err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("parquet close %s: %w", entity, err)
	}
	return buf.Bytes(), nil
}

func toParquetRow(schema *parquet.Schema, fields []kafka.Field, row map[string]any) parquet.Row {
	out := make(parquet.Row, 0, len(fields))
	for _, f := range fields {
		leaf, ok := schema.Lookup(f.Name)
		if !ok {
			continue
		}
		i := leaf.ColumnIndex
		v, ok := row[f.Name]
		if !ok || v == nil {
			out = append(out, parquet.NullValue().Level(0, 0, i))
			continue
		}
		if f.Repeated {
			items := strItems(v)
			if len(items) == 0 {
				out = append(out, parquet.NullValue().Level(0, 0, i))
				continue
			}
			for j, item := range items {
				rep := 0
				if j > 0 {
					rep = 1
				}
				out = append(out, parquet.ValueOf(item).Level(rep, 1, i))
			}
			continue
		}
		switch f.Scalar {
		case "int64":
			if n, ok := toInt64(v); ok {
				out = append(out, parquet.ValueOf(n).Level(0, 1, i))
			} else {
				out = append(out, parquet.NullValue().Level(0, 0, i))
			}
		case "bool":
			if b, ok := v.(bool); ok {
				out = append(out, parquet.ValueOf(b).Level(0, 1, i))
			} else {
				out = append(out, parquet.NullValue().Level(0, 0, i))
			}
		default:
			out = append(out, parquet.ValueOf(toString(v)).Level(0, 1, i))
		}
	}
	// Values within a Row must be ascending by column index for the writer's
	// per-column demux (stable: repeated values of one column keep order).
	sort.SliceStable(out, func(a, b int) bool { return out[a].Column() < out[b].Column() })
	return out
}

func strItems(v any) []any {
	switch arr := v.(type) {
	case []any:
		out := make([]any, 0, len(arr))
		for _, item := range arr {
			if item == nil {
				continue
			}
			out = append(out, toString(item))
		}
		return out
	case []string:
		out := make([]any, 0, len(arr))
		for _, s := range arr {
			out = append(out, s)
		}
		return out
	case []int:
		out := make([]any, 0, len(arr))
		for _, n := range arr {
			out = append(out, int64(n))
		}
		return out
	default:
		return nil
	}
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
	date := eventTime.UTC().Format("2006-01-02")
	key := fmt.Sprintf("chain=%s/entity=%s/event_date=%s/part-%010d-%010d.parquet",
		chainSlug, entity, date, first, last)
	if prefix != "" {
		key = prefix + "/" + key
	}
	return key
}
