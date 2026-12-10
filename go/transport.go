package utunoti

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type response struct {
	status   int
	headers  http.Header
	body     []byte
	sent     time.Time
	received time.Time
}

func (c *Client) headers() http.Header {
	headers := make(http.Header)
	if c.apiKey != "" {
		headers.Set("Authorization", "Bearer "+c.apiKey)
	}
	return headers
}

func (c *Client) request(ctx context.Context, gate *gate, scope requestScope, background bool, method, path string, data any, etag string) (response, error) {
	if c.base.Host == "" {
		return response{}, sdkError("API_BASE_REQUIRED")
	}
	var body io.Reader
	if data != nil {
		raw, err := json.Marshal(data)
		if err != nil {
			return response{}, sdkError("INVALID_ARGUMENT")
		}
		body = bytes.NewReader(raw)
	}
	target := c.base
	target.Path, target.RawQuery, _ = strings.Cut(path, "?")
	req, err := http.NewRequestWithContext(ctx, method, target.String(), body)
	if err != nil {
		return response{}, sdkError("INVALID_CONFIG")
	}
	req.Header = c.headers()
	req.Header.Set("Accept", "application/json")
	if data != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	release, err := gate.wait(ctx, c.interval, scope, background)
	if err != nil {
		return response{}, err
	}
	defer release()
	sent := c.clock()
	resp, err := c.http.Do(req)
	if err != nil {
		return response{}, networkError(ctx, err)
	}
	defer resp.Body.Close()
	if isRedirect(resp.StatusCode) {
		return response{}, &Error{Code: "REDIRECT_BLOCKED", Status: resp.StatusCode}
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return response{}, networkError(ctx, err)
	}
	if len(raw) > maxBody {
		if resp.StatusCode < 400 && resp.StatusCode != 202 {
			return response{}, protocol(resp.StatusCode)
		}
		raw = nil
	}
	result := response{resp.StatusCode, resp.Header, raw, sent, c.clock()}
	switch resp.StatusCode {
	case 429, 503:
		if retry := c.problem(result).RetryAt; !retry.IsZero() {
			gate.deferUntil(transportOnly, time.Now().Add(retry.Sub(c.clock())), time.Time{})
		}
	case 403:
		problem := c.problem(result)
		if scope != transportOnly && problem.RateLimitScope == accountMinuteScope && !problem.RetryAt.IsZero() {
			gate.deferUntil(accountRequest, time.Now().Add(problem.RetryAt.Sub(c.clock())), problem.RetryAt)
		}
	}
	return result, nil
}

func isRedirect(status int) bool {
	switch status {
	case 300, 301, 302, 303, 305, 307, 308:
		return true
	default:
		return false
	}
}

func networkError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var verification *tls.CertificateVerificationError
	var unknown x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalid x509.CertificateInvalidError
	var header tls.RecordHeaderError
	if errors.As(err, &verification) || errors.As(err, &unknown) || errors.As(err, &hostname) ||
		errors.As(err, &invalid) || errors.As(err, &header) {
		return sdkError("TLS_ERROR")
	}
	return sdkError("NETWORK_ERROR")
}

var problemCode = regexp.MustCompile("^[A-Z][A-Z0-9_]{0,63}$")

func (c *Client) problem(resp response) *Error {
	var p struct {
		Code            string `json:"code"`
		RetryAt         string `json:"retry_at"`
		RateLimitScope  string `json:"rate_limit_scope"`
		RegistrationURL string `json:"registration_url"`
	}
	_ = json.Unmarshal(resp.body, &p)
	if !problemCode.MatchString(p.Code) || containsKey(c.apiKey, p.Code) {
		p.Code = "HTTP_ERROR"
		if resp.status == 401 {
			p.Code = "INVALID_API_KEY"
			if c.apiKey == "" {
				p.Code = "API_KEY_REQUIRED"
			}
		}
	}
	received := resp.received
	if received.IsZero() {
		received = c.clock()
	}
	out := &Error{Code: p.Code, Status: resp.status, RetryAt: retryAt(resp.headers.Get("Retry-After"), p.RetryAt, received)}
	if resp.status == 403 && p.Code == "LIST_RATE_LIMIT" && p.RateLimitScope == accountMinuteScope {
		out.RateLimitScope = accountMinuteScope
	}
	if p.Code == "API_KEY_REQUIRED" {
		out.RegistrationURL = c.signup
		if u, ok := endpoint(p.RegistrationURL, false); ok && u.Host != "" && !containsKey(c.apiKey, p.RegistrationURL) {
			out.RegistrationURL = u.String()
		}
	}
	return out
}

func retryAt(header, field string, now time.Time) time.Time {
	parsed, _ := time.Parse(time.RFC3339Nano, field)
	if !utc(parsed) {
		parsed = time.Time{}
	}
	if seconds, err := strconv.ParseUint(header, 10, 32); err == nil {
		return later(parsed, now.Add(time.Duration(seconds)*time.Second)).UTC()
	}
	if date, err := http.ParseTime(header); err == nil {
		return later(parsed, date).UTC()
	}
	return parsed.UTC()
}

func (c *Client) decode(resp response, into any) error {
	if !c.cleanJSON(resp.body) || json.Unmarshal(resp.body, into) != nil {
		return protocol(resp.status)
	}
	return nil
}

func (c *Client) cleanJSON(raw []byte) bool {
	var data map[string]any
	return json.Unmarshal(raw, &data) == nil && data != nil && !c.leaks(data)
}

func (c *Client) leaks(value any) bool {
	switch value := value.(type) {
	case string:
		return containsKey(c.apiKey, value)
	case []any:
		for _, part := range value {
			if c.leaks(part) {
				return true
			}
		}
	case map[string]any:
		for key, part := range value {
			if containsKey(c.apiKey, key) || c.leaks(part) {
				return true
			}
		}
	}
	return false
}

func (c *Client) backoff(attempt int) time.Duration {
	return c.jitter(min(30*time.Second, 500*time.Millisecond<<min(attempt, 6)))
}

func canRetry(err error) bool {
	var problem *Error
	return errors.As(err, &problem) && (problem.Code == "NETWORK_ERROR" || problem.Status == 429 && !problem.RetryAt.IsZero() ||
		problem.Status == 503 && (problem.Code == "SERVICE_UNAVAILABLE" || !problem.RetryAt.IsZero()))
}
