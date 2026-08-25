package indexers

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/prometheus/model/labels"
)

var _ = Describe("Tests for tsdb.go", func() {
	Context("NewTSDBIndexer()", func() {
		It("returns error when metricsDirectory is empty", func() {
			_, err := NewTSDBIndexer(IndexerConfig{Type: TSDBIndexer})
			Expect(err).To(MatchError("metricsDirectory not specified for TSDB indexer"))
		})

		It("creates indexer and directory successfully", func() {
			dir := filepath.Join(os.TempDir(), "tsdb-test-new")
			defer func() { Expect(os.RemoveAll(dir)).To(Succeed()) }()
			indexer, err := NewTSDBIndexer(IndexerConfig{
				Type:             TSDBIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
			Expect(indexer).NotTo(BeNil())
			_, err = os.Stat(dir)
			Expect(err).To(BeNil())
		})
	})

	Context("Index() with prometheus-style metrics", func() {
		var indexer *TSDB
		var dir string

		BeforeEach(func() {
			dir = filepath.Join(os.TempDir(), "tsdb-test-prom")
			var err error
			indexer, err = NewTSDBIndexer(IndexerConfig{
				Type:             TSDBIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
		})

		AfterEach(func() {
			Expect(os.RemoveAll(dir)).To(Succeed())
		})

		It("returns error on empty document list", func() {
			_, err := indexer.Index([]interface{}{}, IndexingOpts{MetricName: "test"})
			Expect(err).To(MatchError("empty document list in test"))
		})

		It("writes a TSDB block for prometheus-style documents", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				map[string]interface{}{
					"timestamp":  now.Format(time.RFC3339Nano),
					"labels":     map[string]interface{}{"instance": "node1"},
					"value":      42.5,
					"uuid":       "test-uuid",
					"metricName": "cpuUsage",
					"jobName":    "test-job",
				},
				map[string]interface{}{
					"timestamp":  now.Add(30 * time.Second).Format(time.RFC3339Nano),
					"labels":     map[string]interface{}{"instance": "node1"},
					"value":      43.0,
					"uuid":       "test-uuid",
					"metricName": "cpuUsage",
					"jobName":    "test-job",
				},
			}
			resp, err := indexer.Index(docs, IndexingOpts{MetricName: "cpuUsage"})
			Expect(err).To(BeNil())
			Expect(resp).To(ContainSubstring("2 total samples for"))

			// Verify a TSDB block directory was created
			verifyBlockExists(dir)
		})

		It("skips documents with zero timestamp", func() {
			docs := []interface{}{
				map[string]interface{}{
					"value":      1.0,
					"metricName": "test",
					"labels":     map[string]interface{}{},
				},
			}
			_, err := indexer.Index(docs, IndexingOpts{MetricName: "test"})
			Expect(err).To(MatchError("TSDB indexer: no valid samples for test"))
		})
	})

	Context("Index() with runtime measurement documents", func() {
		var indexer *TSDB
		var dir string

		BeforeEach(func() {
			dir = filepath.Join(os.TempDir(), "tsdb-test-measurement")
			var err error
			indexer, err = NewTSDBIndexer(IndexerConfig{
				Type:             TSDBIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
		})

		AfterEach(func() {
			Expect(os.RemoveAll(dir)).To(Succeed())
		})

		It("decomposes measurement documents into per-field samples", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				map[string]interface{}{
					"timestamp":              now.Format(time.RFC3339Nano),
					"schedulingLatency":      100.0,
					"initializedLatency":     200.0,
					"containersReadyLatency": 300.0,
					"podReadyLatency":        400.0,
					"metricName":             "podLatencyMeasurement",
					"namespace":              "default",
					"podName":                "test-pod-1",
					"nodeName":               "node1",
					"uuid":                   "test-uuid",
					"jobName":                "create-pods",
				},
			}
			resp, err := indexer.Index(docs, IndexingOpts{MetricName: "podLatencyMeasurement"})
			Expect(err).To(BeNil())
			// 4 latency fields + jobIteration-like fields if any
			Expect(resp).To(ContainSubstring("total samples for"))
			verifyBlockExists(dir)
		})

		It("handles latency quantiles documents", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				map[string]interface{}{
					"timestamp":    now.Format(time.RFC3339Nano),
					"quantileName": "Ready",
					"P99":          500.0,
					"P95":          400.0,
					"P50":          200.0,
					"min":          50.0,
					"max":          600.0,
					"avg":          250.0,
					"metricName":   "podLatencyQuantilesMeasurement",
					"uuid":         "test-uuid",
					"jobName":      "create-pods",
				},
			}
			resp, err := indexer.Index(docs, IndexingOpts{MetricName: "podLatencyQuantilesMeasurement"})
			Expect(err).To(BeNil())
			// 6 numeric fields: P99, P95, P50, min, max, avg
			Expect(resp).To(ContainSubstring("6 total samples for"))
			verifyBlockExists(dir)
		})

		It("skips documents with no numeric fields", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				map[string]interface{}{
					"timestamp":  now.Format(time.RFC3339Nano),
					"metricName": "test",
					"name":       "something",
				},
			}
			_, err := indexer.Index(docs, IndexingOpts{MetricName: "test"})
			Expect(err).To(MatchError("TSDB indexer: no valid samples for test"))
		})
	})

	Context("extractSamples()", func() {
		It("uses opts.MetricName as __name__ label for prom-style docs with labels", func() {
			now := time.Now().UTC()
			doc := map[string]interface{}{
				"timestamp": now.Format(time.RFC3339Nano),
				"value":     1.0,
				"labels":    map[string]interface{}{},
			}
			samples := extractSamples(doc, IndexingOpts{MetricName: "myMetric"})
			Expect(samples).To(HaveLen(1))
			Expect(samples[0].Labels.Get("__name__")).To(Equal("myMetric"))
		})

		It("handles prom-style docs with value but no labels", func() {
			now := time.Now().UTC()
			doc := map[string]interface{}{
				"timestamp": now.Format(time.RFC3339Nano),
				"value":     42.5,
				"uuid":      "test-uuid",
				"jobName":   "test-job",
			}
			samples := extractSamples(doc, IndexingOpts{MetricName: "simpleMetric"})
			Expect(samples).To(HaveLen(1))
			Expect(samples[0].Labels.Get("__name__")).To(Equal("simpleMetric"))
			Expect(samples[0].Value).To(Equal(42.5))
			Expect(samples[0].Labels.Get("uuid")).To(Equal("test-uuid"))
			Expect(samples[0].Labels.Get("job_name")).To(Equal("test-job"))
		})

		It("sets field label for measurement-style docs", func() {
			now := time.Now().UTC()
			doc := map[string]interface{}{
				"timestamp":         now.Format(time.RFC3339Nano),
				"schedulingLatency": 100.0,
				"namespace":         "default",
			}
			samples := extractSamples(doc, IndexingOpts{MetricName: "podLatency"})
			Expect(samples).To(HaveLen(1))
			Expect(samples[0].Labels.Get("__name__")).To(Equal("podLatency"))
			Expect(samples[0].Labels.Get("field")).To(Equal("schedulingLatency"))
			Expect(samples[0].Labels.Get("namespace")).To(Equal("default"))
			Expect(samples[0].Value).To(Equal(100.0))
		})

		It("carries string fields as labels on measurement samples", func() {
			now := time.Now().UTC()
			doc := map[string]interface{}{
				"timestamp":    now.Format(time.RFC3339Nano),
				"P99":          500.0,
				"P50":          200.0,
				"quantileName": "Ready",
				"uuid":         "abc",
				"jobName":      "test",
			}
			samples := extractSamples(doc, IndexingOpts{MetricName: "quantiles"})
			Expect(samples).To(HaveLen(2))
			for _, s := range samples {
				Expect(s.Labels.Get("quantileName")).To(Equal("Ready"))
				Expect(s.Labels.Get("uuid")).To(Equal("abc"))
				Expect(s.Labels.Get("jobName")).To(Equal("test"))
			}
		})
	})

	Context("Index() with TSDBSampleConvertible fast path", func() {
		var indexer *TSDB
		var dir string

		BeforeEach(func() {
			dir = filepath.Join(os.TempDir(), "tsdb-test-convertible")
			var err error
			indexer, err = NewTSDBIndexer(IndexerConfig{
				Type:             TSDBIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
		})

		AfterEach(func() {
			Expect(os.RemoveAll(dir)).To(Succeed())
		})

		It("indexes documents implementing TSDBSampleConvertible", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				&testConvertibleDoc{
					ts:    now.UnixMilli(),
					value: 99.9,
					name:  "fastMetric",
					tags:  map[string]string{"host": "node1"},
				},
				&testConvertibleDoc{
					ts:    now.Add(10 * time.Second).UnixMilli(),
					value: 100.1,
					name:  "fastMetric",
					tags:  map[string]string{"host": "node2"},
				},
			}
			resp, err := indexer.Index(docs, IndexingOpts{MetricName: "fastMetric"})
			Expect(err).To(BeNil())
			Expect(resp).To(ContainSubstring("2 total samples for"))
			verifyBlockExists(dir)
		})

		It("mixes convertible and non-convertible documents", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				&testConvertibleDoc{
					ts:    now.UnixMilli(),
					value: 1.0,
					name:  "mixedMetric",
					tags:  map[string]string{},
				},
				map[string]interface{}{
					"timestamp": now.Add(5 * time.Second).Format(time.RFC3339Nano),
					"value":     2.0,
					"labels":    map[string]interface{}{},
				},
			}
			resp, err := indexer.Index(docs, IndexingOpts{MetricName: "mixedMetric"})
			Expect(err).To(BeNil())
			Expect(resp).To(ContainSubstring("2 total samples for"))
			verifyBlockExists(dir)
		})
	})

	Context("Index() with multiple 2h time windows", func() {
		var indexer *TSDB
		var dir string

		BeforeEach(func() {
			dir = filepath.Join(os.TempDir(), "tsdb-test-multiwindow")
			var err error
			indexer, err = NewTSDBIndexer(IndexerConfig{
				Type:             TSDBIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
		})

		AfterEach(func() {
			Expect(os.RemoveAll(dir)).To(Succeed())
		})

		It("creates separate blocks for different 2h windows", func() {
			t1 := time.Date(2025, 6, 15, 10, 0, 0, 0, time.UTC)
			t2 := t1.Add(3 * time.Hour)
			docs := []interface{}{
				map[string]interface{}{
					"timestamp": t1.Format(time.RFC3339Nano),
					"value":     1.0,
					"labels":    map[string]interface{}{},
				},
				map[string]interface{}{
					"timestamp": t2.Format(time.RFC3339Nano),
					"value":     2.0,
					"labels":    map[string]interface{}{},
				},
			}
			resp, err := indexer.Index(docs, IndexingOpts{MetricName: "multiWindow"})
			Expect(err).To(BeNil())
			Expect(resp).To(ContainSubstring("2 blocks"))

			// Count block directories
			entries, err := os.ReadDir(dir)
			Expect(err).To(BeNil())
			blockCount := 0
			for _, entry := range entries {
				if entry.IsDir() {
					metaPath := filepath.Join(dir, entry.Name(), "meta.json")
					if _, err := os.Stat(metaPath); err == nil {
						blockCount++
					}
				}
			}
			Expect(blockCount).To(Equal(2))
		})
	})

	Context("Factory integration", func() {
		It("NewIndexer creates TSDB indexer", func() {
			dir := filepath.Join(os.TempDir(), "tsdb-test-factory")
			defer func() { Expect(os.RemoveAll(dir)).To(Succeed()) }()
			indexer, err := NewIndexer(IndexerConfig{
				Type:             TSDBIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
			Expect(indexer).NotTo(BeNil())
		})

		It("returns error for unknown indexer", func() {
			_, err := NewIndexer(IndexerConfig{Type: "unknown"})
			Expect(err).To(BeEquivalentTo(errors.New("Indexer not found: unknown")))
		})
	})
})

type testConvertibleDoc struct {
	ts    int64
	value float64
	name  string
	tags  map[string]string
}

func (d *testConvertibleDoc) ToTSDBSamples(metricName string) []TSDBSample {
	b := labels.NewBuilder(labels.EmptyLabels())
	b.Set(labels.MetricName, metricName)
	for k, v := range d.tags {
		b.Set(k, v)
	}
	return []TSDBSample{{
		Labels:    b.Labels(),
		Timestamp: d.ts,
		Value:     d.value,
	}}
}

func verifyBlockExists(dir string) {
	entries, err := os.ReadDir(dir)
	Expect(err).To(BeNil())
	blockFound := false
	for _, entry := range entries {
		if entry.IsDir() {
			metaPath := filepath.Join(dir, entry.Name(), "meta.json")
			if _, err := os.Stat(metaPath); err == nil {
				blockFound = true
				content, err := os.ReadFile(metaPath)
				Expect(err).To(BeNil())
				var meta map[string]interface{}
				Expect(json.Unmarshal(content, &meta)).To(BeNil())
			}
		}
	}
	Expect(blockFound).To(BeTrue())
}
