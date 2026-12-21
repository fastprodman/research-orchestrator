package experiment

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"

	"research-orchestrator/internal/model"
)

const (
	maxRows       = 10000
	maxColumns    = 128
	maxOperations = 5_000_000
)

type aggregateSpec struct {
	Op    string `json:"op"`
	Expr  string `json:"expr"`
	Expr2 string `json:"expr2,omitempty"`
}

type program struct {
	Rows      int                      `json:"rows,omitempty"`
	Path      string                   `json:"path,omitempty"`
	Filter    string                   `json:"filter,omitempty"`
	Map       map[string]string        `json:"map,omitempty"`
	Aggregate map[string]aggregateSpec `json:"aggregate,omitempty"`
}

type row map[string]float64

type namedExpression struct {
	name  string
	value expression
}

type aggregate struct {
	name  string
	op    string
	value expression
	other expression
}

func compute(ctx context.Context, text string, input *model.Artifact) ([]model.Artifact, error) {
	var spec program
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&spec); err != nil {
		return nil, errors.New("numerical program must be a valid JSON object")
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return nil, errors.New("unexpected trailing numerical program data")
	}
	if len(spec.Map)+len(spec.Aggregate) == 0 || len(spec.Map) > 64 || len(spec.Aggregate) > 64 {
		return nil, errors.New("numerical program requires bounded maps or aggregates")
	}
	var rows []row
	var err error
	if input == nil {
		if spec.Rows <= 0 || spec.Rows > maxRows || spec.Path != "" {
			return nil, errors.New("synthetic programs require rows in 1..10000 and no path")
		}
		rows = make([]row, spec.Rows)
		for i := range rows {
			rows[i] = row{"i": float64(i)}
		}
	} else {
		if spec.Rows != 0 {
			return nil, errors.New("rows cannot override a supplied input dataset")
		}
		rows, err = parseRows(*input, spec.Path)
		if err != nil {
			return nil, err
		}
	}
	var filter expression
	complexity := 0
	if spec.Filter != "" {
		filter, err = compileExpression(spec.Filter)
		if err != nil {
			return nil, fmt.Errorf("filter: %w", err)
		}
		complexity += filter.nodes
	}
	maps := make([]namedExpression, 0, len(spec.Map))
	for _, name := range sortedKeys(spec.Map) {
		if !model.ValidID(name) {
			return nil, errors.New("map output names must be safe identifiers")
		}
		value, err := compileExpression(spec.Map[name])
		if err != nil {
			return nil, fmt.Errorf("map %q: %w", name, err)
		}
		complexity += value.nodes
		maps = append(maps, namedExpression{name, value})
	}
	aggregates := make([]aggregate, 0, len(spec.Aggregate))
	for _, name := range sortedKeys(spec.Aggregate) {
		if !model.ValidID(name) {
			return nil, errors.New("aggregate names must be safe identifiers")
		}
		entry, err := compileAggregate(name, spec.Aggregate[name])
		if err != nil {
			return nil, err
		}
		complexity += entry.value.nodes + entry.other.nodes + 1
		aggregates = append(aggregates, entry)
	}
	if len(rows)*complexity > maxOperations {
		return nil, errors.New("numerical program exceeds operation budget")
	}
	var resultRows []row
	for i, original := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if filter.eval != nil {
			included, err := filter.eval(original)
			if err != nil {
				return nil, fmt.Errorf("filter row %d: %w", i, err)
			}
			if included == 0 {
				continue
			}
		}
		result := make(row, len(original)+len(maps))
		for name, value := range original {
			result[name] = value
		}
		for _, mapping := range maps {
			value, err := mapping.value.eval(original)
			if err != nil {
				return nil, fmt.Errorf("map %q row %d: %w", mapping.name, i, err)
			}
			result[mapping.name] = value
		}
		if len(result) > maxColumns {
			return nil, errors.New("computed data exceeds column limit")
		}
		resultRows = append(resultRows, result)
	}
	if len(resultRows) == 0 {
		return nil, errors.New("numerical program selected no rows")
	}
	statistics := make(map[string]float64, len(aggregates))
	for _, a := range aggregates {
		value, err := calculateAggregate(ctx, a, resultRows)
		if err != nil {
			return nil, fmt.Errorf("aggregate %q: %w", a.name, err)
		}
		statistics[a.name] = value
	}
	computed, err := jsonArtifact("computed", resultRows)
	if err != nil {
		return nil, err
	}
	stats, err := jsonArtifact("statistics", statistics)
	if err != nil {
		return nil, err
	}
	return []model.Artifact{computed, stats}, nil
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func jsonArtifact(name string, value any) (model.Artifact, error) {
	data, err := json.Marshal(value)
	if err != nil || len(data) > MaxDataBytes {
		return model.Artifact{}, errors.New("computed dataset exceeds output limit or is not representable")
	}
	return model.Artifact{Name: name, Format: "json", Content: string(data)}, nil
}

func parseRows(artifact model.Artifact, path string) ([]row, error) {
	if artifact.Format == "csv" {
		if path != "" {
			return nil, errors.New("dataset path applies only to JSON")
		}
		return parseCSV(artifact.Content)
	}
	decoder := json.NewDecoder(strings.NewReader(artifact.Content))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, errors.New("invalid JSON dataset")
	}
	if path != "" {
		if len(path) > 1024 {
			return nil, errors.New("JSON dataset path is too long")
		}
		for _, key := range strings.Split(path, ".") {
			object, ok := value.(map[string]any)
			if !ok || key == "" {
				return nil, errors.New("JSON dataset path does not select rows")
			}
			value, ok = object[key]
			if !ok {
				return nil, errors.New("JSON dataset path not found")
			}
		}
	}
	var entries []any
	switch v := value.(type) {
	case []any:
		entries = v
	case map[string]any:
		entries = []any{v}
	default:
		return nil, errors.New("JSON dataset must contain row objects")
	}
	if len(entries) == 0 || len(entries) > maxRows {
		return nil, errors.New("dataset row count outside supported bounds")
	}
	rows := make([]row, len(entries))
	for i, entry := range entries {
		object, ok := entry.(map[string]any)
		if !ok || len(object) > maxColumns {
			return nil, errors.New("JSON dataset row must be an object with bounded columns")
		}
		rows[i] = make(row)
		for _, key := range sortedKeys(object) {
			var text string
			switch cell := object[key].(type) {
			case json.Number:
				text = string(cell)
			case string:
				text = cell
			default:
				continue
			}
			if number, ok := numericCell(text); ok {
				rows[i][key] = number
			}
		}
	}
	return rows, nil
}

func parseCSV(text string) ([]row, error) {
	reader := csv.NewReader(strings.NewReader(strings.TrimPrefix(text, "\ufeff")))
	headers, err := reader.Read()
	if err != nil || len(headers) == 0 || len(headers) > maxColumns {
		return nil, errors.New("CSV dataset requires a bounded header row")
	}
	seen := make(map[string]bool)
	for _, header := range headers {
		if strings.TrimSpace(header) == "" || seen[header] {
			return nil, errors.New("CSV dataset header is empty or duplicated")
		}
		seen[header] = true
	}
	var rows []row
	for {
		values, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil || len(rows) >= maxRows {
			return nil, errors.New("invalid CSV row or dataset exceeds row limit")
		}
		result := make(row)
		for i, field := range values {
			if number, ok := numericCell(field); ok {
				result[headers[i]] = number
			}
		}
		rows = append(rows, result)
	}
	if len(rows) == 0 {
		return nil, errors.New("CSV dataset contains no rows")
	}
	return rows, nil
}

func numericCell(text string) (float64, bool) {
	value, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
	return value, err == nil && finiteNumber(value)
}

func finiteNumber(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func compileAggregate(name string, spec aggregateSpec) (aggregate, error) {
	result := aggregate{name: name, op: spec.Op}
	switch spec.Op {
	case "count", "sum", "mean", "variance", "population_variance", "stddev", "min", "max", "median", "covariance", "correlation":
	default:
		return result, fmt.Errorf("aggregate %q has unsupported operation", name)
	}
	if spec.Expr == "" && spec.Op == "count" {
		result.value = expression{eval: func(row) (float64, error) { return 1, nil }, nodes: 1}
	} else {
		value, err := compileExpression(spec.Expr)
		if err != nil {
			return result, fmt.Errorf("aggregate %q: %w", name, err)
		}
		result.value = value
	}
	if spec.Op == "covariance" || spec.Op == "correlation" {
		other, err := compileExpression(spec.Expr2)
		if err != nil {
			return result, fmt.Errorf("aggregate %q requires expr2: %w", name, err)
		}
		result.other = other
	} else if spec.Expr2 != "" {
		return result, fmt.Errorf("aggregate %q does not support expr2", name)
	}
	return result, nil
}

func calculateAggregate(ctx context.Context, a aggregate, rows []row) (float64, error) {
	var mean, sum, compensation, m2, meanY, m2Y, coMoment float64
	minimum, maximum := math.Inf(1), math.Inf(-1)
	var values []float64
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		x, err := a.value.eval(row)
		if err != nil {
			return 0, err
		}
		n := float64(i + 1)
		// Compensated summation and Welford's online variance avoid common
		// cancellation errors and avoid retaining rows for these statistics.
		y := x - compensation
		total := sum + y
		compensation = (total - sum) - y
		sum = total
		delta := x - mean
		mean += delta / n
		m2 += delta * (x - mean)
		minimum, maximum = min(minimum, x), max(maximum, x)
		if a.op == "median" {
			values = append(values, x)
		}
		if a.other.eval != nil {
			y, err := a.other.eval(row)
			if err != nil {
				return 0, err
			}
			deltaY := y - meanY
			meanY += deltaY / n
			m2Y += deltaY * (y - meanY)
			coMoment += delta * (y - meanY)
		}
	}
	n := float64(len(rows))
	var result float64
	switch a.op {
	case "count":
		result = n
	case "sum":
		result = sum
	case "mean":
		result = mean
	case "variance", "stddev", "covariance", "correlation":
		if n < 2 {
			return 0, errors.New("sample statistic requires at least two rows")
		}
		if a.op == "variance" {
			result = m2 / (n - 1)
		} else if a.op == "stddev" {
			result = math.Sqrt(m2 / (n - 1))
		} else if a.op == "covariance" {
			result = coMoment / (n - 1)
		} else {
			if !finiteNumber(m2) || !finiteNumber(m2Y) || !finiteNumber(coMoment) {
				return 0, errors.New("correlation intermediate value is nonfinite")
			}
			if m2 <= 0 || m2Y <= 0 {
				return 0, errors.New("correlation requires nonconstant series")
			}
			result = coMoment / math.Sqrt(m2) / math.Sqrt(m2Y)
			if finiteNumber(result) {
				result = max(-1, min(1, result))
			}
		}
	case "population_variance":
		result = m2 / n
	case "min":
		result = minimum
	case "max":
		result = maximum
	case "median":
		sort.Float64s(values)
		middle := len(values) / 2
		result = values[middle]
		if len(values)%2 == 0 {
			result = values[middle-1]/2 + values[middle]/2
		}
	}
	if !finiteNumber(result) {
		return 0, errors.New("nonfinite statistical result")
	}
	return result, nil
}
