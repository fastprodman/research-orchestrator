package experiment

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"research-orchestrator/internal/model"
)

type pageRecord struct {
	Version     int              `json:"version"`
	Batch       int              `json:"batch"`
	Page        int              `json:"page"`
	URL         string           `json:"url"`
	Fingerprint string           `json:"request_sha256"`
	FetchedAt   time.Time        `json:"fetched_at"`
	Digest      artifactDigest   `json:"data"`
	Attempts    []requestAttempt `json:"attempts,omitempty"`
}

type requestAttempt struct {
	StartedAt time.Time `json:"started_at"`
	Status    int       `json:"status,omitempty"`
}

// Limit requests per origin across all concurrent workers. Retain the longest
// configured interval for an origin so another source cannot lower its limit.
type originLimiter struct {
	gate     chan struct{}
	interval time.Duration
	next     time.Time
	last     time.Time
}

var origins = struct {
	sync.Mutex
	byName map[string]*originLimiter
}{byName: make(map[string]*originLimiter)}

func originFor(endpoint *url.URL) *originLimiter {
	port := endpoint.Port()
	if port == "" {
		port = "443"
	}
	key := strings.ToLower(endpoint.Hostname()) + ":" + port
	origins.Lock()
	defer origins.Unlock()
	limiter := origins.byName[key]
	if limiter == nil {
		limiter = &originLimiter{gate: make(chan struct{}, 1)}
		origins.byName[key] = limiter
	}
	return limiter
}

func delay(ctx context.Context, until time.Time) error {
	wait := time.Until(until)
	if wait <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func retryDelay(value string) time.Duration {
	var wait time.Duration
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		if seconds > 31536000 {
			seconds = 31536000
		}
		wait = time.Duration(seconds) * time.Second
	} else if date, err := http.ParseTime(value); err == nil {
		wait = time.Until(date)
	}
	return max(0, wait)
}

func secretParts(secret string, config model.AcquisitionConfig) []string {
	if secret == "" {
		return nil
	}
	parts := []string{secret}
	if config.Auth == "basic" {
		_, password, _ := strings.Cut(secret, ":")
		parts = append(parts, password)
	}
	return parts
}

func revealsSecret(text string, secrets []string) bool {
	for _, secret := range secrets {
		if containsSecret(text, secret) {
			return true
		}
	}
	return false
}

func applyAuthentication(request *http.Request, config model.AcquisitionConfig, secret string) error {
	if secret == "" {
		return nil
	}
	switch config.Auth {
	case "", "bearer":
		request.Header.Set("Authorization", "Bearer "+secret)
	case "basic":
		username, password, ok := strings.Cut(secret, ":")
		if !ok || username == "" || password == "" {
			return errors.New("basic credential requires username:password")
		}
		request.SetBasicAuth(username, password)
	case "api_key":
		request.Header.Set(config.AuthHeader, secret)
	}
	return nil
}

func getPage(ctx context.Context, client *http.Client, endpoint *url.URL, source model.Source, config model.AcquisitionConfig, secret string, limit int, attempts *[]requestAttempt) (model.Artifact, error) {
	limiter := originFor(endpoint)
	secrets := secretParts(secret, config)
	if revealsSecret(endpoint.String(), secrets) {
		return model.Artifact{}, errors.New("credential appears outside the authorized request header")
	}
	for key, values := range endpoint.Query() {
		if revealsSecret(key, secrets) {
			return model.Artifact{}, errors.New("credential appears outside the authorized request header")
		}
		for _, value := range values {
			if revealsSecret(value, secrets) {
				return model.Artifact{}, errors.New("credential appears outside the authorized request header")
			}
		}
	}
	for attempt := 0; ; attempt++ {
		select {
		case limiter.gate <- struct{}{}:
		case <-ctx.Done():
			return model.Artifact{}, ctx.Err()
		}
		limiter.interval = max(limiter.interval, time.Duration(config.MinIntervalMillis)*time.Millisecond)
		waitUntil := limiter.next
		if intervalEnd := limiter.last.Add(limiter.interval); intervalEnd.After(waitUntil) {
			waitUntil = intervalEnd
		}
		if err := delay(ctx, waitUntil); err != nil {
			<-limiter.gate
			return model.Artifact{}, err
		}
		limiter.last = time.Now()
		observation := requestAttempt{StartedAt: limiter.last.UTC()}
		artifact, transient, retryAfter, err := requestPage(ctx, client, endpoint, source, config, secret, limit, &observation)
		if attempts != nil {
			*attempts = append(*attempts, observation)
		}
		if retryAfter > 0 {
			limiter.next = time.Now().Add(retryAfter)
		}
		if transient && attempt < config.MaxRetries {
			backoff := time.Now().Add(time.Duration(1<<attempt) * 100 * time.Millisecond)
			if backoff.After(limiter.next) {
				limiter.next = backoff
			}
		}
		<-limiter.gate
		if err == nil || !transient || attempt >= config.MaxRetries || ctx.Err() != nil {
			if ctx.Err() != nil {
				return model.Artifact{}, ctx.Err()
			}
			return artifact, err
		}
	}
}

func requestPage(ctx context.Context, client *http.Client, endpoint *url.URL, source model.Source, config model.AcquisitionConfig, secret string, limit int, observation *requestAttempt) (model.Artifact, bool, time.Duration, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return model.Artifact{}, false, 0, errors.New("unable to construct configured source request")
	}
	if source.Format == "csv" {
		request.Header.Set("Accept", "text/csv")
	} else {
		request.Header.Set("Accept", "application/json")
	}
	if err := applyAuthentication(request, config, secret); err != nil {
		return model.Artifact{}, false, 0, err
	}
	response, err := client.Do(request)
	if err != nil {
		return model.Artifact{}, true, 0, errors.New("configured source request failed")
	}
	defer response.Body.Close()
	observation.Status = response.StatusCode
	if status := response.StatusCode; status < 200 || status >= 300 {
		if secret != "" && (status == http.StatusUnauthorized || status == http.StatusForbidden) {
			return model.Artifact{}, false, 0, errCredentialRejected
		}
		transient := status == 408 || status == 425 || status == 429 || status == 500 || status == 502 || status == 503 || status == 504
		var retryAfter time.Duration
		if transient {
			retryAfter = retryDelay(response.Header.Get("Retry-After"))
		}
		return model.Artifact{}, transient, retryAfter, fmt.Errorf("configured source returned HTTP %d", status)
	}
	if response.ContentLength > int64(limit) {
		return model.Artifact{}, false, 0, errors.New("source response exceeds dataset limit")
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, int64(limit)+1))
	if err != nil {
		return model.Artifact{}, true, 0, errors.New("source response could not be read")
	}
	if len(data) > limit {
		return model.Artifact{}, false, 0, errors.New("source response exceeds dataset limit")
	}
	artifact := model.Artifact{Name: "dataset", Format: source.Format, Content: string(data)}
	for _, part := range secretParts(secret, config) {
		if datasetContainsSecret(artifact.Content, source.Format, part) {
			return model.Artifact{}, false, 0, errors.New("source response reflects the configured credential")
		}
	}
	if err := validateDataLimit(artifact, limit); err != nil {
		return model.Artifact{}, false, 0, errors.New("source returned an invalid dataset")
	}
	return artifact, false, 0, nil
}

func validateDataLimit(artifact model.Artifact, limit int) error {
	if !model.ValidID(artifact.Name) || len(artifact.Content) > limit || !utf8.ValidString(artifact.Content) || strings.TrimSpace(artifact.Content) == "" {
		return errors.New("dataset is empty, too large or contains invalid UTF-8")
	}
	switch artifact.Format {
	case "json":
		if !json.Valid([]byte(artifact.Content)) {
			return errors.New("invalid JSON dataset")
		}
	case "csv":
		reader := csv.NewReader(strings.NewReader(artifact.Content))
		for {
			_, err := reader.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				return errors.New("invalid CSV dataset")
			}
		}
	default:
		return errors.New("numerical input must be JSON or CSV")
	}
	return nil
}

func jsonAtPath(raw json.RawMessage, path string) (json.RawMessage, error) {
	if path == "" {
		return raw, nil
	}
	for _, key := range strings.Split(path, ".") {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(raw, &object); err != nil {
			return nil, errors.New("configured JSON path does not select an object")
		}
		raw = object[key]
		if raw == nil {
			return nil, nil
		}
	}
	return raw, nil
}

func walkJSONRows(content, path string, visit func(json.RawMessage) error) (int, error) {
	raw, err := jsonAtPath(json.RawMessage(content), path)
	raw = bytes.TrimSpace(raw)
	if err != nil || len(raw) == 0 || raw[0] != '[' {
		return 0, errors.New("configured rows path does not contain a JSON array")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if _, err := decoder.Token(); err != nil {
		return 0, errors.New("invalid JSON rows")
	}
	var row json.RawMessage
	count := 0
	for decoder.More() {
		if err := decoder.Decode(&row); err != nil {
			return 0, errors.New("invalid JSON rows")
		}
		count++
		if visit != nil {
			if err := visit(row); err != nil {
				return 0, err
			}
		}
	}
	if _, err := decoder.Token(); err != nil {
		return 0, errors.New("invalid JSON rows")
	}
	return count, nil
}

func paginationNext(page model.Artifact, config *model.PaginationConfig) (string, bool, error) {
	if config == nil {
		return "", false, nil
	}
	if config.Mode == "cursor" {
		raw, err := jsonAtPath(json.RawMessage(page.Content), config.CursorPath)
		if err != nil {
			return "", false, err
		}
		if len(raw) == 0 || string(bytes.TrimSpace(raw)) == "null" {
			return "", false, nil
		}
		var cursor string
		if json.Unmarshal(raw, &cursor) != nil || len(cursor) > 1024 || strings.ContainsAny(cursor, "\r\n\x00") {
			return "", false, errors.New("invalid pagination cursor")
		}
		return cursor, cursor != "", nil
	}
	var count int
	if page.Format == "json" {
		rows, err := walkJSONRows(page.Content, config.RowsPath, nil)
		if err != nil {
			return "", false, err
		}
		count = rows
	} else {
		reader := csv.NewReader(strings.NewReader(page.Content))
		for {
			if _, err := reader.Read(); err != nil {
				if err != io.EOF {
					return "", false, errors.New("invalid CSV page")
				}
				break
			}
			count++
		}
		count--
	}
	return "", count > 0 && (config.PageSize == 0 || count >= config.PageSize), nil
}

func fingerprint(source model.Source, endpoint *url.URL) string {
	data, _ := json.Marshal(source)
	return fmt.Sprintf("%x", sha256.Sum256(append(data, []byte("\x00"+endpoint.String())...)))
}

func recordPage(source model.Source, endpoint *url.URL, batch, number int, page model.Artifact, attempts []requestAttempt) model.Artifact {
	publicURL := *endpoint
	if source.Acquisition.Pagination != nil && source.Acquisition.Pagination.Mode == "cursor" {
		query := publicURL.Query()
		query.Del(source.Acquisition.Pagination.Parameter)
		publicURL.RawQuery = query.Encode()
	}
	record := pageRecord{Version: 1, Batch: batch, Page: number, URL: publicURL.String(), Fingerprint: fingerprint(source, endpoint), FetchedAt: time.Now().UTC(), Digest: digest(page), Attempts: attempts}
	data, _ := json.Marshal(record)
	return model.Artifact{Name: fmt.Sprintf("acquisition-record-%d-%d", batch, number), Format: "json", Content: string(data)}
}

func loadPage(prior map[string]model.Artifact, name, recordName string, source model.Source, endpoint *url.URL, limit int, secret string) (model.Artifact, model.Artifact, bool, error) {
	page, hasPage := prior[name]
	record, hasRecord := prior[recordName]
	if !hasPage && !hasRecord {
		return page, record, false, nil
	}
	var decoded pageRecord
	actual := digest(page)
	actual.Attempt = 0 // The scheduler assigns attempts independently from content.
	if !hasPage || !hasRecord || page.Format != source.Format || json.Unmarshal([]byte(record.Content), &decoded) != nil || decoded.Version != 1 ||
		decoded.Fingerprint != fingerprint(source, endpoint) || decoded.Digest != actual || validateDataLimit(page, limit) != nil {
		return model.Artifact{}, model.Artifact{}, false, errors.New("acquisition page checkpoint is inconsistent")
	}
	for _, part := range secretParts(secret, *source.Acquisition) {
		if datasetContainsSecret(page.Content, page.Format, part) || containsSecret(record.Content, part) {
			return model.Artifact{}, model.Artifact{}, false, errors.New("acquisition checkpoint reflects a configured credential")
		}
	}
	return page, record, true, nil
}

func acquireAll(ctx context.Context, client *http.Client, source model.Source, call model.ToolCall, secret string, prior []model.Artifact, checkpoint func([]model.Artifact) error) ([]model.Artifact, *model.Artifact, error) {
	config := *source.Acquisition
	sets, err := source.QuerySets(call)
	if err != nil {
		return nil, nil, err
	}
	base, _ := url.Parse(source.URL)
	saved := make(map[string]model.Artifact)
	for _, artifact := range prior {
		if strings.HasPrefix(artifact.Name, "acquisition-page-") || strings.HasPrefix(artifact.Name, "acquisition-record-") {
			saved[artifact.Name] = artifact
		}
	}
	var artifacts, pages []model.Artifact
	totalBytes := 0
	for batchIndex, set := range sets {
		cursor, seen := "", make(map[string]bool)
		maxPages := 1
		if config.Pagination != nil {
			maxPages = config.Pagination.MaxPages
		}
		for number := 1; number <= maxPages; number++ {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			endpoint := *base
			query := endpoint.Query()
			for key, values := range set {
				query[key] = values
			}
			if p := config.Pagination; p != nil {
				if p.Mode == "cursor" {
					if cursor != "" {
						query.Set(p.Parameter, cursor)
					}
				} else {
					query.Set(p.Parameter, strconv.Itoa(p.Start+(number-1)*max(p.Step, 1)))
				}
			}
			endpoint.RawQuery = query.Encode()
			limit := min(config.ResponseLimit(), config.TotalLimit()-totalBytes)
			if limit <= 0 {
				return nil, nil, errors.New("acquisition exceeds total dataset limit")
			}
			batch := batchIndex + 1
			name := fmt.Sprintf("acquisition-page-%d-%d", batch, number)
			recordName := fmt.Sprintf("acquisition-record-%d-%d", batch, number)
			page, record, loaded, err := loadPage(saved, name, recordName, source, &endpoint, limit, secret)
			if err != nil {
				return nil, nil, err
			}
			if !loaded {
				var attempts []requestAttempt
				page, err = getPage(ctx, client, &endpoint, source, config, secret, limit, &attempts)
				if err != nil {
					return nil, nil, err
				}
				page.Name = name
				record = recordPage(source, &endpoint, batch, number, page, attempts)
				if revealsSecret(record.Content, secretParts(secret, config)) {
					return nil, nil, errors.New("credential appears in request provenance")
				}
				if checkpoint != nil {
					if err := checkpoint([]model.Artifact{page, record}); err != nil {
						return nil, nil, err
					}
				}
			}
			delete(saved, name)
			delete(saved, recordName)
			page.Attempt, record.Attempt = 0, 0
			pages = append(pages, page)
			artifacts = append(artifacts, page, record)
			totalBytes += len(page.Content)
			nextCursor, more, err := paginationNext(page, config.Pagination)
			if err != nil {
				return nil, nil, err
			}
			if !more {
				break
			}
			if number == maxPages {
				return nil, nil, errors.New("pagination limit reached before source indicated completion")
			}
			if nextCursor != "" && seen[nextCursor] {
				return nil, nil, errors.New("source returned a repeated pagination cursor")
			}
			cursor = nextCursor
			seen[cursor] = true
		}
	}
	if len(saved) != 0 {
		return nil, nil, errors.New("unexpected acquisition checkpoint outside configured requests")
	}
	dataset, err := mergePages(pages, config)
	if err != nil {
		return nil, nil, err
	}
	return artifacts, dataset, nil
}

func mergePages(pages []model.Artifact, config model.AcquisitionConfig) (*model.Artifact, error) {
	if len(pages) == 0 {
		return nil, errors.New("acquisition has no pages")
	}
	if len(pages) == 1 && config.Pagination == nil {
		dataset := pages[0]
		dataset.Name, dataset.Attempt = "dataset", 0
		return &dataset, nil
	}
	var out bytes.Buffer
	if pages[0].Format == "json" {
		path := ""
		if config.Pagination != nil {
			path = config.Pagination.RowsPath
		}
		out.WriteByte('[')
		first := true
		for _, page := range pages {
			_, err := walkJSONRows(page.Content, path, func(row json.RawMessage) error {
				if !first {
					out.WriteByte(',')
				}
				first = false
				out.Write(row)
				if out.Len() > config.TotalLimit() {
					return errors.New("merged dataset exceeds acquisition limit")
				}
				return nil
			})
			if err != nil {
				// Multiple non-array responses can remain independently accessible.
				if config.Pagination == nil || config.Pagination.Mode == "cursor" && path == "" {
					return nil, nil
				}
				return nil, err
			}
		}
		out.WriteByte(']')
	} else {
		writer := csv.NewWriter(&out)
		var header string
		for index, page := range pages {
			reader := csv.NewReader(strings.NewReader(page.Content))
			fields, err := reader.Read()
			if err != nil {
				return nil, errors.New("CSV page is missing a header")
			}
			key, _ := json.Marshal(fields)
			if index == 0 {
				header = string(key)
				_ = writer.Write(fields)
			} else if header != string(key) {
				return nil, nil
			}
			for {
				fields, err = reader.Read()
				if err == io.EOF {
					break
				}
				if err != nil {
					return nil, errors.New("invalid CSV page")
				}
				_ = writer.Write(fields)
				if out.Len() > config.TotalLimit() {
					return nil, errors.New("merged dataset exceeds acquisition limit")
				}
			}
		}
		writer.Flush()
		if err := writer.Error(); err != nil {
			return nil, errors.New("unable to merge CSV pages")
		}
	}
	dataset := model.Artifact{Name: "dataset", Format: pages[0].Format, Content: out.String()}
	if err := validateDataLimit(dataset, config.TotalLimit()); err != nil {
		return nil, err
	}
	return &dataset, nil
}
