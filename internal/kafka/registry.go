package kafka

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
)

// Registry is a minimal Confluent Schema Registry client for AVRO subjects.
// It registers schemas once per topic (value subject) and caches schema ids,
// then encodes rows as 0x00 + id + avro-binary (wire-format compatible with
// the Python confluent_kafka AvroSerializer output).
type Registry struct {
	baseURL string
	auth    string // user:password for basic auth, "" = none
	http    *http.Client

	mu    sync.Mutex
	ids   map[string]int32       // topic -> schema id
	codec map[string]avro.Schema // topic -> parsed schema
}

// NewRegistry returns nil when url is "" or registry disabled (caller then
// falls back to plain JSON encoding, mirroring raw_json topics).
func NewRegistry(rawURL, auth string) *Registry {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil
	}
	return &Registry{
		baseURL: strings.TrimRight(rawURL, "/"),
		auth:    auth,
		http:    &http.Client{Timeout: 15 * time.Second},
		ids:     map[string]int32{},
		codec:   map[string]avro.Schema{},
	}
}

func (r *Registry) do(method, path string, body any) (int, []byte, error) {
	var rd io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rd = bytes.NewReader(buf)
	}
	req, err := http.NewRequest(method, r.baseURL+path, rd)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	req.Header.Set("Accept", "application/vnd.schemaregistry.v1+json, application/json")
	if r.auth != "" {
		u, p, _ := strings.Cut(r.auth, ":")
		req.SetBasicAuth(u, p)
	}
	resp, err := r.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, raw, nil
}

// EnsureTopic registers schemaJSON under {topic}-value (idempotent) and caches it.
func (r *Registry) EnsureTopic(topic, schemaJSON string) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.ids[topic]; ok {
		return nil
	}
	subject := topic + "-value"
	// Fast path: latest version already registered (common on restart).
	if code, raw, err := r.do("GET", "/subjects/"+url.PathEscape(subject)+"/versions/latest", nil); err == nil && code == 200 {
		var latest struct {
			Schema string `json:"schema"`
			ID     int32  `json:"id"`
		}
		if json.Unmarshal(raw, &latest) == nil && normalizeJSON(latest.Schema) == normalizeJSON(schemaJSON) {
			return r.cacheLocked(topic, schemaJSON, latest.ID)
		}
	}
	code, raw, err := r.do("POST", "/subjects/"+url.PathEscape(subject)+"/versions", map[string]any{"schema": schemaJSON})
	if err != nil {
		return fmt.Errorf("schema-registry register %s: %w", subject, err)
	}
	if code != 200 && code != 201 {
		return fmt.Errorf("schema-registry register %s: status %d: %s", subject, code, string(raw))
	}
	var out struct {
		ID int32 `json:"id"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return fmt.Errorf("schema-registry register %s: decode: %w", subject, err)
	}
	return r.cacheLocked(topic, schemaJSON, out.ID)
}

func (r *Registry) cacheLocked(topic, schemaJSON string, id int32) error {
	schema, err := avro.Parse(schemaJSON)
	if err != nil {
		return fmt.Errorf("parse avro schema for %s: %w", topic, err)
	}
	r.ids[topic] = id
	r.codec[topic] = schema
	return nil
}

// EncodeTopic encodes one row for topic (caller must EnsureTopic first when r != nil).
// Rows are coerced to the schema: unknown fields dropped, missing -> null,
// scalars coerced (mirror _prepare_message id/ingest stamping done upstream).
func (r *Registry) EncodeTopic(topic string, schema Entity, row map[string]any) ([]byte, error) {
	if r == nil {
		return json.Marshal(row)
	}
	r.mu.Lock()
	id, ok := r.ids[topic]
	codec := r.codec[topic]
	r.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("no registered schema for topic %s", topic)
	}
	native := coerceRow(schema, row)
	raw, err := avro.Marshal(codec, native)
	if err != nil {
		return nil, fmt.Errorf("avro encode %s: %w", topic, err)
	}
	out := make([]byte, 0, len(raw)+5)
	out = append(out, 0x00)
	var idBuf [4]byte
	binary.BigEndian.PutUint32(idBuf[:], uint32(id))
	out = append(out, idBuf[:]...)
	out = append(out, raw...)
	return out, nil
}

// DecodeValue is a test helper: strip the 5-byte header and decode.
func (r *Registry) DecodeValue(topic string, payload []byte) (map[string]any, error) {
	r.mu.Lock()
	codec := r.codec[topic]
	r.mu.Unlock()
	if codec == nil || len(payload) < 5 || payload[0] != 0x00 {
		return nil, fmt.Errorf("bad confluent framing")
	}
	var out map[string]any
	if err := avro.Unmarshal(codec, payload[5:], &out); err != nil {
		return nil, err
	}
	return out, nil
}

func coerceRow(schema Entity, row map[string]any) map[string]any {
	out := make(map[string]any, len(schema.Fields))
	for _, f := range schema.Fields {
		v, ok := row[f.Name]
		if !ok || v == nil {
			out[f.Name] = nil
			continue
		}
		if f.Repeated {
			out[f.Name] = coerceArray(v)
			continue
		}
		switch f.Scalar {
		case "int64":
			out[f.Name] = toInt64(v)
		case "bool":
			b, _ := v.(bool)
			out[f.Name] = b
		default:
			out[f.Name] = toString(v)
		}
	}
	return out
}

func coerceArray(v any) []any {
	switch arr := v.(type) {
	case []any:
		out := make([]any, 0, len(arr))
		for _, item := range arr {
			if item == nil {
				continue
			}
			switch n := item.(type) {
			case string:
				out = append(out, n)
			case int:
				out = append(out, int64(n))
			case int64:
				out = append(out, n)
			case float64:
				out = append(out, int64(n))
			default:
				out = append(out, fmt.Sprintf("%v", item))
			}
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
		return []any{}
	}
}

func toInt64(v any) any {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	case bool:
		if n {
			return int64(1)
		}
		return int64(0)
	default:
		return nil
	}
}

func toString(v any) any {
	switch s := v.(type) {
	case string:
		return s
	default:
		// Mirror Python normalize_scalar: dict/list -> JSON string.
		switch v.(type) {
		case map[string]any, map[string]string, []any, []string, []int:
			if b, err := json.Marshal(v); err == nil {
				return string(b)
			}
		}
		return fmt.Sprintf("%v", v)
	}
}

// NormalizeScalar mirrors sinks/kafka/protobuf.normalize_scalar for tests.
func NormalizeScalar(scalar string, value any) any {
	switch scalar {
	case "string":
		if _, ok := value.(string); ok {
			return value.(string)
		}
		if m, ok := value.(map[string]any); ok {
			if b, err := json.Marshal(m); err == nil {
				return string(b)
			}
		}
		if arr, ok := value.([]any); ok {
			if b, err := json.Marshal(arr); err == nil {
				return string(b)
			}
		}
		return fmt.Sprintf("%v", value)
	case "int64":
		switch n := value.(type) {
		case int:
			return int64(n)
		case int64:
			return n
		case float64:
			return int64(n)
		}
		return nil
	case "bool":
		if b, ok := value.(bool); ok {
			return b
		}
		return false
	default:
		return value
	}
}

func normalizeJSON(s string) string {
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return s
	}
	out, err := json.Marshal(v)
	if err != nil {
		return s
	}
	return string(out)
}

// EnsureSchemaRegistryHostBypassesProxy mirrors sinks/kafka/protobuf.py _ensure_schema_registry_host_bypasses_proxy.
// It ensures the registry host is in NO_PROXY/no_proxy so the producer does not route through a forward proxy.
func EnsureSchemaRegistryHostBypassesProxy(rawURL string) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return
	}
	host := u.Hostname()
	if host == "" {
		return
	}
	for _, envName := range []string{"NO_PROXY", "no_proxy"} {
		existing := os.Getenv(envName)
		parts := strings.Split(existing, ",")
		entries := []string{}
		seen := map[string]bool{}
		for _, p := range parts {
			s := strings.TrimSpace(p)
			if s == "" {
				continue
			}
			if !seen[s] {
				entries = append(entries, s)
				seen[s] = true
			}
		}
		if seen[host] {
			continue
		}
		entries = append(entries, host)
		os.Setenv(envName, strings.Join(entries, ","))
	}
}

// SchemaRegistryConf mirrors ProtobufSerializerRegistry._schema_registry_conf: returns url and basic.auth when present.
func SchemaRegistryConf(registryURL, basicAuth string) map[string]string {
	conf := map[string]string{"url": registryURL}
	if basicAuth != "" {
		conf["basic.auth.user.info"] = basicAuth
	}
	return conf
}
