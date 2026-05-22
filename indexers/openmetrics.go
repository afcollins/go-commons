// Copyright 2024 The go-commons Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package indexers

import (
	"encoding/json"
	"fmt"
	"os"
	"path"
	"strings"
	"unicode"

	log "github.com/sirupsen/logrus"
)

// OpenMetrics indexer writes metrics to files in OpenMetrics text format.
// Each Index() call writes to {metricsDirectory}/{MetricName}.om.
// The first call creates the file with headers and a kube_burner_info metric carrying
// benchmark metadata. Subsequent calls append data lines only.
type OpenMetrics struct {
	metricsDirectory string
}

var omSkipKeys = map[string]bool{
	"timestamp":   true,
	"metricName":  true,
	"metadata":    true,
	"churnMetric": true,
}

// NewOpenMetricsIndexer returns a new OpenMetrics indexer.
func NewOpenMetricsIndexer(cfg IndexerConfig) (*OpenMetrics, error) {
	if cfg.MetricsDirectory == "" {
		return nil, fmt.Errorf("metricsDirectory not specified for OpenMetrics indexer")
	}
	if err := os.MkdirAll(cfg.MetricsDirectory, 0744); err != nil {
		return nil, fmt.Errorf("error creating metrics directory: %v", err)
	}
	return &OpenMetrics{metricsDirectory: cfg.MetricsDirectory}, nil
}

// Index converts documents to OpenMetrics text format and writes them to a file.
func (o *OpenMetrics) Index(documents []interface{}, opts IndexingOpts) (string, error) {
	if len(documents) == 0 {
		return "", fmt.Errorf("empty document list in %s", opts.MetricName)
	}
	if opts.MetricName == "" {
		return "", fmt.Errorf("MetricName must not be empty")
	}

	filename := path.Join(o.metricsDirectory, opts.MetricName+".om")
	_, statErr := os.Stat(filename)
	firstWrite := os.IsNotExist(statErr)

	var lines []string
	if firstWrite {
		firstDocMap := omToDocMap(documents[0])
		lines = append(lines,
			"# HELP kube_burner_info kube-burner benchmark metadata",
			"# TYPE kube_burner_info info",
			omInfoLine(firstDocMap),
			fmt.Sprintf("# HELP %s kube-burner metric", opts.MetricName),
			fmt.Sprintf("# TYPE %s gauge", opts.MetricName),
		)
	}

	count := 0
	for _, doc := range documents {
		docMap := omToDocMap(doc)
		dataLines, err := omDataLines(docMap, opts.MetricName)
		if err != nil {
			log.Warnf("OpenMetrics indexer: skipping document in %s: %v", opts.MetricName, err)
			continue
		}
		lines = append(lines, dataLines...)
		count += len(dataLines)
	}

	if count == 0 {
		return "", fmt.Errorf("OpenMetrics indexer: no valid samples for %s", opts.MetricName)
	}

	if err := omWriteFile(filename, firstWrite, lines); err != nil {
		return "", err
	}
	return fmt.Sprintf("OpenMetrics indexer: wrote %d samples to %s", count, filename), nil
}

// omWriteFile creates the file on first write or appends to an existing one.
// Existing files have their trailing "# EOF\n" stripped before new lines are added.
func omWriteFile(filename string, firstWrite bool, lines []string) error {
	if firstWrite {
		content := strings.Join(lines, "\n") + "\n# EOF\n"
		return os.WriteFile(filename, []byte(content), 0644)
	}
	existing, err := os.ReadFile(filename)
	if err != nil {
		return fmt.Errorf("error reading %s: %v", filename, err)
	}
	trimmed := strings.TrimSuffix(string(existing), "# EOF\n")
	content := trimmed + strings.Join(lines, "\n") + "\n# EOF\n"
	return os.WriteFile(filename, []byte(content), 0644)
}

// omInfoLine builds the kube_burner_info metric line from a document map.
// uuid and jobName are taken from top-level doc fields; additional labels come
// from flattening the metadata map.
func omInfoLine(doc map[string]interface{}) string {
	labels := map[string]string{}
	if uuid, ok := doc["uuid"].(string); ok && uuid != "" {
		labels["uuid"] = uuid
	}
	if jobName, ok := doc["jobName"].(string); ok && jobName != "" {
		labels["jobName"] = jobName
	}
	if meta, ok := doc["metadata"]; ok {
		for k, v := range omFlattenMeta(meta) {
			labels[k] = v
		}
	}
	return fmt.Sprintf("kube_burner_info{%s} 1", omFormatLabels(labels))
}

// omDataLines converts a document map into one or more OpenMetrics data lines.
func omDataLines(doc map[string]interface{}, metricName string) ([]string, error) {
	ts := extractTimestamp(doc)
	if ts == 0 {
		return nil, fmt.Errorf("missing or unparseable timestamp")
	}
	tsSeconds := float64(ts) / 1000.0

	uuid, _ := doc["uuid"].(string)
	jobName, _ := doc["jobName"].(string)

	// Prometheus-style: single value with optional labels map.
	if valueRaw, hasValue := doc["value"]; hasValue {
		if value, ok := valueRaw.(float64); ok {
			labels := map[string]string{}
			if lm, ok := doc["labels"].(map[string]interface{}); ok {
				for k, v := range lm {
					if sv, ok := v.(string); ok {
						labels[omSanitizeLabel(k)] = sv
					}
				}
			}
			if uuid != "" {
				labels["uuid"] = uuid
			}
			if jobName != "" {
				labels["jobName"] = jobName
			}
			line := fmt.Sprintf("%s{%s} %g %g", metricName, omFormatLabels(labels), value, tsSeconds)
			return []string{line}, nil
		}
	}

	// Measurement-style: one line per numeric field.
	stringLabels := map[string]string{}
	numericFields := map[string]float64{}
	for k, v := range doc {
		if omSkipKeys[k] {
			continue
		}
		switch val := v.(type) {
		case string:
			if val != "" {
				stringLabels[omSanitizeLabel(k)] = val
			}
		case float64:
			numericFields[k] = val
		}
	}
	if uuid != "" {
		stringLabels["uuid"] = uuid
	}
	if jobName != "" {
		stringLabels["jobName"] = jobName
	}

	if len(numericFields) == 0 {
		return nil, fmt.Errorf("no numeric fields and no value field found")
	}

	lines := make([]string, 0, len(numericFields))
	for field, value := range numericFields {
		labels := map[string]string{"field": field}
		for k, v := range stringLabels {
			labels[k] = v
		}
		lines = append(lines, fmt.Sprintf("%s{%s} %g %g", metricName, omFormatLabels(labels), value, tsSeconds))
	}
	return lines, nil
}

// omFormatLabels formats a label map as a comma-separated key="value" string.
// Ordering: field, uuid, jobName first; remainder alphabetical.
func omFormatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	priority := map[string]int{"field": 0, "uuid": 1, "jobName": 2}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0; j-- {
			pi := omLabelPriority(keys[j-1], priority)
			pj := omLabelPriority(keys[j], priority)
			if pi > pj || (pi == pj && keys[j-1] > keys[j]) {
				keys[j-1], keys[j] = keys[j], keys[j-1]
			} else {
				break
			}
		}
	}
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, k, omEscapeValue(labels[k])))
	}
	return strings.Join(parts, ",")
}

func omLabelPriority(k string, priority map[string]int) int {
	if p, ok := priority[k]; ok {
		return p
	}
	return 100
}

// omEscapeValue escapes special characters in label values per OpenMetrics spec.
func omEscapeValue(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return s
}

// omSanitizeLabel converts a string to a valid OpenMetrics label name.
func omSanitizeLabel(s string) string {
	var b strings.Builder
	for i, r := range s {
		switch {
		case unicode.IsLetter(r) || r == '_':
			b.WriteRune(r)
		case unicode.IsDigit(r) && i > 0:
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return b.String()
}

// omFlattenMeta extracts top-level string and float64 values from a metadata map.
func omFlattenMeta(meta interface{}) map[string]string {
	result := map[string]string{}
	metaMap, ok := meta.(map[string]interface{})
	if !ok {
		return result
	}
	for k, v := range metaMap {
		key := omSanitizeLabel(k)
		switch val := v.(type) {
		case string:
			if val != "" {
				result[key] = val
			}
		case float64:
			result[key] = fmt.Sprintf("%g", val)
		}
	}
	return result
}

// omToDocMap marshals an arbitrary document to map[string]interface{} via JSON round-trip.
func omToDocMap(doc interface{}) map[string]interface{} {
	b, err := json.Marshal(doc)
	if err != nil {
		return nil
	}
	var m map[string]interface{}
	if err := json.Unmarshal(b, &m); err != nil {
		return nil
	}
	return m
}
