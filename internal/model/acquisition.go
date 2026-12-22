package model

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"
)

const MaxAcquisitionBytes = 64 * 1024 * 1024
const DefaultAcquisitionBytes = 2 * 1024 * 1024

// QueryParameter represents an allowlisted query key and one or more values.
type QueryParameter struct {
	Key    string   `json:"key"`
	Values []string `json:"values"`
}

type AcquisitionConfig struct {
	Parameters        map[string][]string `json:"parameters,omitempty"`
	Pagination        *PaginationConfig   `json:"pagination,omitempty"`
	MaxBatches        int                 `json:"max_batches,omitempty"`
	MaxRetries        int                 `json:"max_retries,omitempty"`
	MinIntervalMillis int                 `json:"min_interval_millis,omitempty"`
	MaxResponseBytes  int                 `json:"max_response_bytes,omitempty"`
	MaxTotalBytes     int                 `json:"max_total_bytes,omitempty"`
	Auth              string              `json:"auth,omitempty"`
	AuthHeader        string              `json:"auth_header,omitempty"`
	ScheduleSeconds   int                 `json:"schedule_seconds,omitempty"`
}

type PaginationConfig struct {
	Mode       string `json:"mode"`
	Parameter  string `json:"parameter"`
	RowsPath   string `json:"rows_path,omitempty"`
	CursorPath string `json:"cursor_path,omitempty"`
	Start      int    `json:"start,omitempty"`
	Step       int    `json:"step,omitempty"`
	PageSize   int    `json:"page_size,omitempty"`
	MaxPages   int    `json:"max_pages"`
}

func (a AcquisitionConfig) BatchLimit() int {
	if a.MaxBatches == 0 {
		return 1
	}
	return a.MaxBatches
}

func (a AcquisitionConfig) ResponseLimit() int {
	if a.MaxResponseBytes == 0 {
		if a.MaxTotalBytes > 0 {
			return min(DefaultAcquisitionBytes, a.MaxTotalBytes)
		}
		return DefaultAcquisitionBytes
	}
	return a.MaxResponseBytes
}

func (a AcquisitionConfig) TotalLimit() int {
	if a.MaxTotalBytes == 0 {
		return max(DefaultAcquisitionBytes, a.ResponseLimit())
	}
	return a.MaxTotalBytes
}

var queryKey = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
var authHeader = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)

func safeQueryKey(key string) bool {
	if !queryKey.MatchString(key) {
		return false
	}
	normalized := strings.ToLower(strings.NewReplacer("-", "", "_", "", ".", "").Replace(key))
	switch normalized {
	case "key", "apikey", "xapikey", "accesskey", "accesstoken", "authtoken", "oauthtoken", "bearer", "token", "authorization", "password", "secret", "signature", "clientsecret", "credential", "credentials", "session", "sessionid", "cookie", "auth":
		return false
	}
	return true
}

func safeQueryValue(value string) bool {
	return len(value) <= 1024 && utf8.ValidString(value) && !strings.ContainsAny(value, "\r\n\x00")
}

func safePath(path string) bool {
	if len(path) > 256 {
		return false
	}
	for _, field := range strings.Split(path, ".") {
		if !queryKey.MatchString(field) {
			return false
		}
	}
	return true
}

func (a AcquisitionConfig) Validate(source Source) error {
	if a.MaxBatches < 0 || a.MaxBatches > 64 || a.MaxRetries < 0 || a.MaxRetries > 5 ||
		a.MinIntervalMillis < 0 || a.MinIntervalMillis > 60000 ||
		a.MaxResponseBytes < 0 || a.MaxResponseBytes > MaxAcquisitionBytes ||
		a.MaxTotalBytes < 0 || a.MaxTotalBytes > MaxAcquisitionBytes || a.ResponseLimit() > a.TotalLimit() ||
		a.ScheduleSeconds < 0 || a.ScheduleSeconds > 31536000 {
		return errors.New("acquisition limits are outside permitted bounds")
	}
	base, err := url.Parse(source.URL)
	if err != nil {
		return errors.New("invalid configured acquisition URL")
	}
	fixed := base.Query()
	occupied := make(map[string]bool)
	for key := range fixed {
		occupied[strings.ToLower(key)] = true
	}
	if len(a.Parameters) > 64 {
		return errors.New("too many allowed query keys")
	}
	for key, values := range a.Parameters {
		folded := strings.ToLower(key)
		if !safeQueryKey(key) || occupied[folded] || len(values) > 256 {
			return fmt.Errorf("invalid or conflicting allowed query key %q", key)
		}
		occupied[folded] = true
		for _, value := range values {
			if !safeQueryValue(value) {
				return errors.New("invalid configured query value")
			}
		}
	}
	if p := a.Pagination; p != nil {
		if !safeQueryKey(p.Parameter) || occupied[strings.ToLower(p.Parameter)] || p.MaxPages < 1 || p.MaxPages > 256 ||
			p.MaxPages*a.BatchLimit() > 1024 ||
			p.Start < 0 || p.Start > 1000000000 || p.Step < 0 || p.Step > 100000 || p.PageSize < 0 || p.PageSize > 100000 ||
			(p.RowsPath != "" && (source.Format != "json" || !safePath(p.RowsPath))) {
			return errors.New("invalid pagination configuration")
		}
		switch p.Mode {
		case "page", "offset":
			if p.CursorPath != "" || p.Mode == "offset" && p.Step == 0 {
				return errors.New("offset pagination requires a positive step; cursor_path is cursor-only")
			}
		case "cursor":
			if source.Format != "json" || !safePath(p.CursorPath) || p.Start != 0 || p.Step != 0 || p.PageSize != 0 {
				return errors.New("cursor pagination requires a JSON cursor_path and no numeric page settings")
			}
		default:
			return errors.New("pagination mode must be page, offset or cursor")
		}
	}
	switch a.Auth {
	case "", "bearer", "basic":
		if a.AuthHeader != "" {
			return errors.New("auth_header is only valid for api_key authentication")
		}
	case "api_key":
		header := strings.ToLower(a.AuthHeader)
		if !authHeader.MatchString(a.AuthHeader) || !(strings.HasSuffix(header, "-key") || strings.HasSuffix(header, "-token") || header == "apikey") {
			return errors.New("api_key requires a dedicated API-key header")
		}
	default:
		return errors.New("auth must be bearer, basic or api_key")
	}
	if a.Auth != "" && source.CredentialEnv == "" {
		return errors.New("configured authentication requires a credential source")
	}
	return nil
}

// QuerySets combines common and batch-specific values without allowing an
// agent to replace fixed parameters, pagination state or configured headers.
func (s Source) QuerySets(call ToolCall) ([]url.Values, error) {
	if s.Acquisition == nil {
		if len(call.Parameters) != 0 || len(call.Batches) != 0 {
			return nil, errors.New("query parameters and batches are not enabled for this source")
		}
		return []url.Values{{}}, nil
	}
	a := s.Acquisition
	if err := a.Validate(s); err != nil {
		return nil, err
	}
	if len(call.Batches) > a.BatchLimit() {
		return nil, errors.New("batch count exceeds configured limit")
	}
	batches := call.Batches
	if len(batches) == 0 {
		batches = [][]QueryParameter{nil}
	}
	result := make([]url.Values, 0, len(batches))
	seen := make(map[string]bool)
	for _, batch := range batches {
		parameters := make(url.Values)
		size := 0
		for _, group := range [][]QueryParameter{call.Parameters, batch} {
			for _, entry := range group {
				allowed, ok := a.Parameters[entry.Key]
				if _, duplicate := parameters[entry.Key]; !ok || duplicate || len(entry.Values) == 0 || len(entry.Values) > 32 {
					return nil, errors.New("query key is not allowed, repeated or has invalid value count")
				}
				for _, value := range entry.Values {
					size += len(entry.Key) + len(value)
					if !safeQueryValue(value) || len(allowed) != 0 && !containsValue(allowed, value) || size > 4096 {
						return nil, errors.New("query value is outside configured bounds")
					}
					parameters.Add(entry.Key, value)
				}
			}
		}
		encoded := parameters.Encode()
		if seen[encoded] {
			return nil, errors.New("duplicate acquisition batch query")
		}
		seen[encoded] = true
		result = append(result, parameters)
	}
	return result, nil
}

func (s Source) ValidateAcquisitionCall(call ToolCall) error {
	_, err := s.QuerySets(call)
	return err
}

func containsValue(values []string, value string) bool {
	for _, allowed := range values {
		if value == allowed {
			return true
		}
	}
	return false
}
