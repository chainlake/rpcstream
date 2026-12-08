// Log decoder -> token_transfer. Mirrors adapters/evm/decoder.py EvmDecoder.
//
// The Python decode() is async but performs no I/O internally, so the Go
// port is synchronous with identical topic/word arithmetic.
package evm

import (
	"fmt"
	"math/big"
	"strings"
)

const (
	TransferTopic           = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
	ERC1155SingleTopic      = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
	ERC1155BatchTopicPrefix = "0x4a39dc06"
)

// DecodeLogs derives token_transfer rows from log rows.
func DecodeLogs(logs []map[string]any) []map[string]any {
	out := []map[string]any{}
	for _, log := range logs {
		topics := normalizedTopics(log["topics"])
		if len(topics) == 0 {
			continue
		}
		switch {
		case topics[0] == TransferTopic:
			out = append(out, decodeTransfer(log, topics))
		case topics[0] == ERC1155SingleTopic:
			out = append(out, decodeERC1155Single(log, topics))
		case strings.HasPrefix(topics[0], ERC1155BatchTopicPrefix):
			out = append(out, decodeERC1155Batch(log, topics)...)
		}
	}
	return out
}

func decodeTransfer(log map[string]any, topics []string) map[string]any {
	transferType := "unknown"
	var tokenID, amount any
	switch {
	case len(topics) >= 4:
		transferType = "erc721"
		tokenID = decodeTopicUint256(topics[3])
		amount = "1"
	case len(topics) == 3:
		transferType = "erc20"
		amount = decodeUint256(getStr(log, "data"))
	}
	return buildTokenTransfer(log, transferType, topicToAddress(topics, 1), topicToAddress(topics, 2), tokenID, amount, 0)
}

func decodeERC1155Single(log map[string]any, topics []string) map[string]any {
	words := splitWords(getStr(log, "data"))
	var tokenID, amount any
	if len(words) >= 1 {
		tokenID = decodeWordUint256(words[0])
	}
	if len(words) >= 2 {
		amount = decodeWordUint256(words[1])
	}
	return buildTokenTransfer(log, "erc1155", topicToAddress(topics, 2), topicToAddress(topics, 3), tokenID, amount, 0)
}

func decodeERC1155Batch(log map[string]any, topics []string) []map[string]any {
	ids := decodeUint256Array(getStr(log, "data"), 0)
	values := decodeUint256Array(getStr(log, "data"), 1)
	if len(ids) == 0 || len(ids) != len(values) {
		return nil
	}
	out := make([]map[string]any, 0, len(ids))
	for i := range ids {
		out = append(out, buildTokenTransfer(log, "erc1155",
			topicToAddress(topics, 2), topicToAddress(topics, 3),
			ids[i], values[i], i))
	}
	return out
}

func buildTokenTransfer(log map[string]any, transferType string, from, to any, tokenID, amount any, transferIndex int) map[string]any {
	txHash := getStr(log, "transaction_hash")
	if txHash == "" {
		txHash = getStr(log, "transactionHash")
	}
	logIndex := getVal(log, "log_index")
	if logIndex == nil {
		logIndex = getVal(log, "logIndex")
	}
	var sourceLogID any
	if txHash != "" && logIndex != nil {
		sourceLogID = fmt.Sprintf("log_%s_%v", txHash, logIndex)
	}
	transferID := fmt.Sprintf("token_transfer_%s_%v_%d", txHash, logIndex, transferIndex)
	return map[string]any{
		"type":              "token_transfer",
		"transfer_type":     transferType,
		"source_log_id":     sourceLogID,
		"id":                transferID,
		"token_address":     getStr(log, "address"),
		"from_address":      from,
		"to_address":        to,
		"token_id":          tokenID,
		"amount":            amount,
		"transaction_hash":  txHash,
		"transaction_index": getVal(log, "transaction_index"),
		"block_hash":        getStr(log, "block_hash"),
		"block_number":      getVal(log, "block_number"),
		"block_timestamp":   getVal(log, "block_timestamp"),
		"log_index":         logIndex,
		"transfer_index":    transferIndex,
	}
}

func getStr(row map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := row[k].(string); ok {
			return v
		}
	}
	return ""
}

func getVal(row map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := row[k]; ok {
			return v
		}
	}
	return nil
}

func normalizedTopics(v any) []string {
	arr, _ := v.([]any)
	if arr == nil {
		if s, ok := v.(string); ok && s != "" {
			return []string{normalizeHex(s)}
		}
		// Already []string (our own ParseReceipts output).
		if ss, ok := v.([]string); ok {
			out := make([]string, 0, len(ss))
			for _, s := range ss {
				out = append(out, normalizeHex(s))
			}
			return out
		}
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		if s, ok := item.(string); ok {
			out = append(out, normalizeHex(s))
		}
	}
	return out
}

func normalizeHex(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "0x"
	}
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		return "0x" + strings.ToLower(s[2:])
	}
	return "0x" + strings.ToLower(s)
}

func topicToAddress(topics []string, i int) any {
	if i >= len(topics) {
		return nil
	}
	t := normalizeHex(topics[i])
	if len(t) < 42 {
		return nil
	}
	return "0x" + t[len(t)-40:]
}

func hexToDecimalString(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	if s == "" {
		return "0"
	}
	// Use big.Int to support >int64 token amounts (e.g. 31564245107957729075).
	b, ok := new(big.Int).SetString(s, 16)
	if !ok {
		return ""
	}
	return b.String()
}

func decodeTopicUint256(topic string) any {
	if topic == "" {
		return nil
	}
	s := hexToDecimalString(topic)
	if s == "" {
		return nil
	}
	return s
}

func decodeWordUint256(word string) any { return decodeTopicUint256(word) }

func decodeUint256(data string) any {
	words := splitWords(data)
	if len(words) == 0 {
		return nil
	}
	return decodeWordUint256(words[0])
}

func decodeUint256Array(data string, index int) []any {
	payload := normalizeHex(data)
	if len(payload) <= 2 {
		return nil
	}
	body := payload[2:]
	if len(body) < 64 {
		return nil
	}
	offsets := dynamicOffsets(body, 2)
	if index >= len(offsets) || offsets[index] == nil {
		return nil
	}
	start := int(*offsets[index]) * 2
	if start+64 > len(body) {
		return nil
	}
	lengthStr := hexToDecimalString("0x" + body[start : start+64])
	if lengthStr == "" {
		return nil
	}
	// Length fits int for array size.
	var length int64
	if v, ok := new(big.Int).SetString(lengthStr, 10); ok {
		if !v.IsInt64() {
			return nil
		}
		length = v.Int64()
		if length < 0 {
			return nil
		}
	} else {
		return nil
	}
	out := []any{}
	cur := start + 64
	for i := int64(0); i < length; i++ {
		if cur+64 > len(body) {
			break
		}
		s := hexToDecimalString("0x" + body[cur : cur+64])
		if s == "" {
			break
		}
		out = append(out, s)
		cur += 64
	}
	return out
}

func dynamicOffsets(body string, count int) []*int64 {
	out := make([]*int64, 0, count)
	for i := 0; i < count; i++ {
		if (i+1)*64 > len(body) {
			out = append(out, nil)
			continue
		}
		v := HexToDec("0x" + body[i*64:(i+1)*64])
		out = append(out, v)
	}
	return out
}

func splitWords(data string) []string {
	payload := normalizeHex(data)
	if len(payload) <= 2 {
		return nil
	}
	body := payload[2:]
	out := []string{}
	for i := 0; i+64 <= len(body); i += 64 {
		out = append(out, "0x"+body[i:i+64])
	}
	return out
}
