package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"

	"github.com/tinguo/goworker/ai-runtime/observe"
)

// APIError preserves the status and sanitized diagnostic returned by an upstream API.
type APIError struct {
	StatusCode int
	Detail     string
}

func (e *APIError) Error() string {
	if e.Detail == "" {
		return fmt.Sprintf("API %d", e.StatusCode)
	}
	return fmt.Sprintf("API %d: %s", e.StatusCode, e.Detail)
}

// upstreamErrorLimit caps how many bytes of an upstream error body we read before
// giving up on extracting a structured message. Error bodies are diagnostics and
// should stay small; the cap keeps a misbehaving gateway from dumping unbounded data.
const upstreamErrorLimit = 4096

// upstreamErrorMaxLen is the rune budget for the message surfaced to the caller.
// It is sized for one-line UI rendering; the full upstream message still reaches logs
// through the structured side of UpstreamErrorDetail.
const upstreamErrorMaxLen = 300

// UpstreamErrorDetail extracts a structured diagnostic message from an upstream error
// response. The raw body never leaves this function: it may echo the request (user
// prompt / tool inputs), so only the parsed message field is surfaced — to the caller
// as a rune-safe truncated string, and to logs as structured data. The provider name
// is only used for log attribution.
func UpstreamErrorDetail(resp *http.Response, name string) string {
	return UpstreamErrorDetailContext(context.Background(), resp, name)
}

// UpstreamErrorDetailContext preserves only status/metadata for requests
// carrying private payloads, since even structured upstream error messages may
// echo sensitive request material. Ordinary callers retain existing diagnostics.
func UpstreamErrorDetailContext(ctx context.Context, resp *http.Response, name string) string {
	apiErr, _ := readUpstreamError(ctx, resp, name, false)
	return apiErr.Detail
}

// ErrUnsupportedResponseFormat identifies an explicit rejection of the JSON
// response-format parameter. The underlying API error remains available through
// errors.As; no upstream message is exposed for a private request.
var ErrUnsupportedResponseFormat = errors.New("provider: response format unsupported")

type unsupportedResponseFormatError struct{ *APIError }

func (e *unsupportedResponseFormatError) Is(target error) bool {
	return target == ErrUnsupportedResponseFormat
}
func (e *unsupportedResponseFormatError) Unwrap() error { return e.APIError }

// UpstreamAPIErrorContext classifies an explicit response-format rejection when
// the caller requested that feature. It reads only a bounded structured error
// even for private requests, logs no private data, and returns an opaque
// classification rather than an upstream message for private requests.
func UpstreamAPIErrorContext(ctx context.Context, resp *http.Response, name string) error {
	apiErr, unsupported := readUpstreamError(ctx, resp, name, true)
	if unsupported {
		return &unsupportedResponseFormatError{APIError: apiErr}
	}
	return apiErr
}

func readUpstreamError(ctx context.Context, resp *http.Response, name string, classifyResponseFormat bool) (*APIError, bool) {
	apiErr := &APIError{StatusCode: resp.StatusCode}
	private := !observe.PayloadLoggingAllowed(ctx)
	classifyResponseFormat = classifyResponseFormat && resp.StatusCode == http.StatusBadRequest
	if private {
		slog.Warn("provider: upstream API error", "provider", name, "status", resp.StatusCode, "payload_redacted", true)
		if !classifyResponseFormat {
			return apiErr, false
		}
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, upstreamErrorLimit))
	if len(body) == 0 {
		return apiErr, false
	}
	var wire struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		// 非 JSON 错误体：不把原始内容回传（可能回显请求），只留结构化日志。
		if !private {
			slog.Warn("provider: upstream error body is not JSON", "provider", name, "status", resp.StatusCode)
		}
		return apiErr, false
	}
	message := wire.Error.Message
	if message == "" {
		message = wire.Message
	}
	message = strings.TrimSpace(message)
	// Parameter metadata is best-effort. Some compatible providers return
	// non-string codes; never let that break the existing message diagnostics.
	unsupported := false
	if classifyResponseFormat {
		unsupported = isResponseFormatRejection(body, message)
	}
	if private {
		return apiErr, unsupported
	}
	if message == "" {
		slog.Warn("provider: upstream error without message", "provider", name, "status", resp.StatusCode)
		return apiErr, unsupported
	}
	if r := []rune(message); len(r) > upstreamErrorMaxLen {
		message = string(r[:upstreamErrorMaxLen]) + "…"
	}
	slog.Warn("provider: upstream API error", "provider", name, "status", resp.StatusCode, "message", message)
	apiErr.Detail = message
	return apiErr, unsupported
}

const responseFormatName = `["'\x60]?(?:response_format(?:\.type)?|response format|json_object|json mode)["'\x60]?`

var unsupportedResponseFormatPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)^(?:invalid parameter:\s*)?` + responseFormatName + `(?:\s+of type\s+["'\x60]?json_object["'\x60]?)?\s+(?:(?:is|are)\s+)?(?:not supported|unsupported)\b`),
	regexp.MustCompile(`(?i)^(?:unsupported|unknown|unrecognized)\s+(?:parameter\s*:?\s*|field\s*:?\s*)?` + responseFormatName + `(?:\s|:|\.|$)`),
	regexp.MustCompile(`(?i)^(?:this|the)\s+model\s+does not support\s+` + responseFormatName + `(?:\s|:|\.|$)`),
}

// Accept only parameter-specific metadata or a direct, narrowly worded
// diagnostic. Never retry arbitrary 400s, malformed responses, or a complaint
// about an unrelated option that also mentions response_format.
func isResponseFormatRejection(body []byte, message string) bool {
	var wire struct {
		Error struct {
			Param string `json:"param"`
			Code  any    `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return false
	}
	param := strings.ToLower(strings.TrimSpace(wire.Error.Param))
	if param != "" {
		if param != "response_format" && param != "response_format.type" {
			return false
		}
		code, _ := wire.Error.Code.(string)
		switch strings.ToLower(strings.TrimSpace(code)) {
		case "unsupported_parameter", "unsupported_value", "unknown_parameter":
			return true
		}
	}
	for _, pattern := range unsupportedResponseFormatPatterns {
		if pattern.MatchString(message) {
			return true
		}
	}
	return false
}
