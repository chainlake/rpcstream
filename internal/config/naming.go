package config

import (
	"fmt"
	"regexp"
	"strings"
)

var nonAlnumRe = regexp.MustCompile(`[^a-z0-9]+`)

func NormalizeNameComponent(v string) string {
	cleaned := strings.ToLower(strings.TrimSpace(v))
	cleaned = nonAlnumRe.ReplaceAllString(cleaned, "_")
	cleaned = strings.Trim(cleaned, "_")
	if cleaned == "" {
		return "unknown"
	}
	return cleaned
}

func FormatCursorName(v any) string {
	if v == nil {
		return "unknown"
	}
	switch t := v.(type) {
	case int:
		return fmt.Sprintf("%d", t)
	case int64:
		return fmt.Sprintf("%d", t)
	case float64:
		return fmt.Sprintf("%d", int64(t))
	case string:
		text := strings.ToLower(strings.TrimSpace(t))
		if text == "" {
			return "unknown"
		}
		if text == "latest" {
			text = "chainhead"
		}
		if text == "chainhead" || text == "checkpoint" {
			return text
		}
		allDigit := true
		for _, r := range text {
			if r < '0' || r > '9' {
				allDigit = false
				break
			}
		}
		if allDigit {
			return text
		}
		return NormalizeNameComponent(text)
	default:
		return NormalizeNameComponent(fmt.Sprintf("%v", v))
	}
}

// BuildPipelineName mirrors config/naming.py.
func BuildPipelineName(chainName, network, mode string, fromValue, toValue any) string {
	parts := []string{
		NormalizeNameComponent(chainName),
		NormalizeNameComponent(network),
		NormalizeNameComponent(mode),
	}
	if NormalizeNameComponent(mode) == "backfill" {
		parts = append(parts, FormatCursorName(fromValue), FormatCursorName(toValue))
		return strings.Join(parts, "_")
	}
	parts = append(parts, FormatCursorName(fromValue))
	return strings.Join(parts, "_")
}

// ParseCursorValue mirrors _parse_cursor_value.
func ParseCursorValue(v any, field string) (int64, error) {
	switch t := v.(type) {
	case int:
		if t < 0 {
			return 0, fmt.Errorf("%s must be >= 0", field)
		}
		return int64(t), nil
	case int64:
		if t < 0 {
			return 0, fmt.Errorf("%s must be >= 0", field)
		}
		return t, nil
	case float64:
		if t < 0 {
			return 0, fmt.Errorf("%s must be >= 0", field)
		}
		return int64(t), nil
	case string:
		text := strings.TrimSpace(t)
		if text == "" {
			return 0, fmt.Errorf("%s must not be empty", field)
		}
		var n int64
		if _, err := fmt.Sscanf(text, "%d", &n); err != nil {
			return 0, fmt.Errorf("%s must be an integer, got %q", field, t)
		}
		// Ensure pure integer text.
		rest := strings.TrimSpace(strings.TrimPrefix(text, fmt.Sprintf("%d", n)))
		if rest != "" {
			return 0, fmt.Errorf("%s must be an integer, got %q", field, t)
		}
		if n < 0 {
			return 0, fmt.Errorf("%s must be >= 0", field)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("%s must be an integer, got %T", field, v)
	}
}

// InferPipelineMode mirrors _infer_pipeline_mode.
func InferPipelineMode(fromValue, toValue any, explicit *string) (string, error) {
	inferred := "realtime"
	if toValue != nil {
		if s, ok := toValue.(string); !(ok && strings.TrimSpace(s) == "") {
			inferred = "backfill"
		}
	}
	if explicit == nil || strings.TrimSpace(*explicit) == "" {
		return inferred, nil
	}
	mode := strings.ToLower(strings.TrimSpace(*explicit))
	if mode != "realtime" && mode != "backfill" {
		return "", fmt.Errorf("pipeline.mode must be either 'realtime' or 'backfill'")
	}
	if mode != inferred {
		return "", fmt.Errorf("pipeline.mode=%q conflicts with pipeline.from/to inferred mode %q", mode, inferred)
	}
	return mode, nil
}

// NormalizePipeline validates pipeline.from/to/mode (mirrors PipelineConfigModel).
func NormalizePipeline(m PipelineModel) (NormalizedPipeline, error) {
	out := NormalizedPipeline{Checkpoint: m.Checkpoint}
	mode, err := InferPipelineMode(m.From, m.To, m.Mode)
	if err != nil {
		return out, err
	}
	out.Mode = mode
	if m.Name != nil && strings.TrimSpace(*m.Name) != "" {
		out.Name = *m.Name
	}
	if m.From == nil {
		return out, fmt.Errorf("pipeline.from is required")
	}
	if mode == "realtime" {
		if m.To != nil {
			if s, ok := m.To.(string); !(ok && strings.TrimSpace(s) == "") {
				return out, fmt.Errorf("pipeline.to is not allowed in realtime mode")
			}
		}
		if s, ok := m.From.(string); ok {
			v := strings.ToLower(strings.TrimSpace(s))
			if v == "latest" {
				v = "chainhead"
			}
			if v == "chainhead" || v == "checkpoint" {
				out.From = v
			} else {
				n, err := ParseCursorValue(m.From, "pipeline.from")
				if err != nil {
					return out, err
				}
				out.From = n
			}
		} else {
			n, err := ParseCursorValue(m.From, "pipeline.from")
			if err != nil {
				return out, err
			}
			out.From = n
		}
		return out, nil
	}
	start, err := ParseCursorValue(m.From, "pipeline.from")
	if err != nil {
		return out, err
	}
	end, err := ParseCursorValue(m.To, "pipeline.to")
	if err != nil {
		return out, err
	}
	if start > end {
		return out, fmt.Errorf("pipeline.from must be <= pipeline.to in backfill mode")
	}
	out.From = start
	out.To = &end
	return out, nil
}
