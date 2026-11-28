package logx

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	defaultMaxJSONLogSize = 2 * 1024
	maxJSONLogParseSize   = 64 * 1024
)

// FormatJSONPayload 将 HTTP JSON body 格式化为可写入日志的字符串。
// 敏感字段会脱敏，超长内容会截断；非 JSON 或过大的 body 只返回标记，避免日志泄漏与放大。
func FormatJSONPayload(body []byte, contentType string, maxSize int) string {
	if len(body) == 0 {
		return ""
	}
	if !isJSONContentType(contentType) {
		return "not json"
	}
	if len(body) > maxJSONLogParseSize {
		return fmt.Sprintf("<json too large: %d bytes>", len(body))
	}
	if maxSize <= 0 {
		maxSize = defaultMaxJSONLogSize
	}

	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return fmt.Sprintf("<invalid json: %d bytes>", len(body))
	}
	redactJSONValue(value)
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("<invalid json: %d bytes>", len(body))
	}
	return truncateJSONLog(string(encoded), maxSize)
}

func isJSONContentType(contentType string) bool {
	mediaType := strings.ToLower(strings.TrimSpace(strings.SplitN(contentType, ";", 2)[0]))
	return mediaType == "application/json" || strings.HasSuffix(mediaType, "+json")
}

func redactJSONValue(value any) {
	switch typed := value.(type) {
	case map[string]any:
		for key, item := range typed {
			name := normalizeLogFieldName(key)
			if _, ok := sensitiveFieldNames[name]; ok {
				if name != "code" {
					typed[key] = "***"
					continue
				}
				if _, isString := item.(string); isString {
					typed[key] = "***"
					continue
				}
			}
			if _, ok := maskedMobileFieldNames[name]; ok {
				if mobile, isString := item.(string); isString {
					typed[key] = maskMobile(mobile)
					continue
				}
			}
			redactJSONValue(item)
		}
	case []any:
		for _, item := range typed {
			redactJSONValue(item)
		}
	}
}

func truncateJSONLog(payload string, maxSize int) string {
	if len(payload) <= maxSize {
		return payload
	}
	cut := maxSize
	for cut > 0 && !utf8.RuneStart(payload[cut]) {
		cut--
	}
	return payload[:cut] + fmt.Sprintf("...(truncated, total %d bytes)", len(payload))
}
