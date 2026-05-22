package indexers

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Tests for openmetrics.go", func() {
	Context("NewOpenMetricsIndexer()", func() {
		It("returns error when metricsDirectory is empty", func() {
			_, err := NewOpenMetricsIndexer(IndexerConfig{Type: OpenMetricsIndexer})
			Expect(err).To(MatchError("metricsDirectory not specified for OpenMetrics indexer"))
		})

		It("creates indexer and directory successfully", func() {
			dir := filepath.Join(os.TempDir(), "om-test-new")
			defer func() { Expect(os.RemoveAll(dir)).To(Succeed()) }()
			indexer, err := NewOpenMetricsIndexer(IndexerConfig{
				Type:             OpenMetricsIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
			Expect(indexer).NotTo(BeNil())
			_, err = os.Stat(dir)
			Expect(err).To(BeNil())
		})
	})

	Context("Index() errors", func() {
		var indexer *OpenMetrics
		var dir string

		BeforeEach(func() {
			dir = filepath.Join(os.TempDir(), "om-test-errors")
			var err error
			indexer, err = NewOpenMetricsIndexer(IndexerConfig{
				Type:             OpenMetricsIndexer,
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

		It("returns error on empty MetricName", func() {
			_, err := indexer.Index([]interface{}{map[string]interface{}{"value": 1.0}}, IndexingOpts{})
			Expect(err).To(MatchError("MetricName must not be empty"))
		})

		It("returns error when all documents have invalid timestamps", func() {
			docs := []interface{}{
				map[string]interface{}{
					"value":      1.0,
					"metricName": "test",
				},
			}
			_, err := indexer.Index(docs, IndexingOpts{MetricName: "test"})
			Expect(err).To(MatchError("OpenMetrics indexer: no valid samples for test"))
		})
	})

	Context("Index() with prometheus-style documents", func() {
		var indexer *OpenMetrics
		var dir string

		BeforeEach(func() {
			dir = filepath.Join(os.TempDir(), "om-test-prom")
			var err error
			indexer, err = NewOpenMetricsIndexer(IndexerConfig{
				Type:             OpenMetricsIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
		})

		AfterEach(func() {
			Expect(os.RemoveAll(dir)).To(Succeed())
		})

		It("writes headers, info line, and metric lines on first write", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				map[string]interface{}{
					"timestamp":  now.Format(time.RFC3339Nano),
					"labels":     map[string]interface{}{"verb": "GET", "resource": "pods"},
					"value":      0.0152,
					"uuid":       "test-uuid",
					"metricName": "API99thLatency",
					"jobName":    "cluster-density",
					"metadata":   map[string]interface{}{"env": "staging"},
				},
			}
			resp, err := indexer.Index(docs, IndexingOpts{MetricName: "API99thLatency"})
			Expect(err).To(BeNil())
			Expect(resp).To(ContainSubstring("wrote 1 samples"))

			content := readOMFile(dir, "API99thLatency")
			Expect(content).To(ContainSubstring("# HELP kube_burner_info"))
			Expect(content).To(ContainSubstring("# TYPE kube_burner_info info"))
			Expect(content).To(ContainSubstring(`kube_burner_info{`))
			Expect(content).To(ContainSubstring(`uuid="test-uuid"`))
			Expect(content).To(ContainSubstring(`jobName="cluster-density"`))
			Expect(content).To(ContainSubstring(`env="staging"`))
			Expect(content).To(ContainSubstring("# HELP API99thLatency"))
			Expect(content).To(ContainSubstring("# TYPE API99thLatency gauge"))
			Expect(content).To(ContainSubstring("API99thLatency{"))
			Expect(content).To(ContainSubstring(`verb="GET"`))
			Expect(content).To(ContainSubstring(`resource="pods"`))
			Expect(content).To(HaveSuffix("# EOF\n"))
		})

		It("attaches uuid and jobName to data lines", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				map[string]interface{}{
					"timestamp": now.Format(time.RFC3339Nano),
					"value":     42.0,
					"uuid":      "my-uuid",
					"jobName":   "my-job",
				},
			}
			_, err := indexer.Index(docs, IndexingOpts{MetricName: "cpuUsage"})
			Expect(err).To(BeNil())

			content := readOMFile(dir, "cpuUsage")
			Expect(content).To(ContainSubstring(`uuid="my-uuid"`))
			Expect(content).To(ContainSubstring(`jobName="my-job"`))
		})
	})

	Context("Index() with measurement-style documents", func() {
		var indexer *OpenMetrics
		var dir string

		BeforeEach(func() {
			dir = filepath.Join(os.TempDir(), "om-test-measurement")
			var err error
			indexer, err = NewOpenMetricsIndexer(IndexerConfig{
				Type:             OpenMetricsIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
		})

		AfterEach(func() {
			Expect(os.RemoveAll(dir)).To(Succeed())
		})

		It("produces one line per numeric field", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				map[string]interface{}{
					"timestamp":          now.Format(time.RFC3339Nano),
					"schedulingLatency":  100.0,
					"podReadyLatency":    400.0,
					"metricName":         "podLatencyMeasurement",
					"namespace":          "default",
					"name":               "test-pod-0",
					"uuid":               "test-uuid",
					"jobName":            "create-pods",
				},
			}
			resp, err := indexer.Index(docs, IndexingOpts{MetricName: "podLatencyMeasurement"})
			Expect(err).To(BeNil())
			Expect(resp).To(ContainSubstring("wrote 2 samples"))

			content := readOMFile(dir, "podLatencyMeasurement")
			Expect(strings.Count(content, "podLatencyMeasurement{")).To(Equal(2))
			Expect(content).To(ContainSubstring(`field="schedulingLatency"`))
			Expect(content).To(ContainSubstring(`field="podReadyLatency"`))
			Expect(content).To(ContainSubstring(`namespace="default"`))
			Expect(content).To(ContainSubstring(`name="test-pod-0"`))
		})

		It("skips metricName, metadata, timestamp, churnMetric keys", func() {
			now := time.Now().UTC()
			docs := []interface{}{
				map[string]interface{}{
					"timestamp":   now.Format(time.RFC3339Nano),
					"podReady":    200.0,
					"metricName":  "podLatency",
					"metadata":    map[string]interface{}{"env": "prod"},
					"churnMetric": true,
					"uuid":        "u1",
					"jobName":     "j1",
				},
			}
			_, err := indexer.Index(docs, IndexingOpts{MetricName: "podLatency"})
			Expect(err).To(BeNil())

			content := readOMFile(dir, "podLatency")
			Expect(content).NotTo(ContainSubstring(`metricName=`))
			Expect(content).NotTo(ContainSubstring(`churnMetric=`))
			Expect(content).NotTo(ContainSubstring(`metadata=`))
		})
	})

	Context("Index() append behavior", func() {
		var indexer *OpenMetrics
		var dir string

		BeforeEach(func() {
			dir = filepath.Join(os.TempDir(), "om-test-append")
			var err error
			indexer, err = NewOpenMetricsIndexer(IndexerConfig{
				Type:             OpenMetricsIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
		})

		AfterEach(func() {
			Expect(os.RemoveAll(dir)).To(Succeed())
		})

		It("appends data lines without duplicating headers on second write", func() {
			now := time.Now().UTC()
			doc := func(ts time.Time, val float64) interface{} {
				return map[string]interface{}{
					"timestamp": ts.Format(time.RFC3339Nano),
					"value":     val,
					"uuid":      "test-uuid",
					"jobName":   "test-job",
				}
			}

			_, err := indexer.Index([]interface{}{doc(now, 1.0)}, IndexingOpts{MetricName: "myMetric"})
			Expect(err).To(BeNil())
			_, err = indexer.Index([]interface{}{doc(now.Add(30*time.Second), 2.0)}, IndexingOpts{MetricName: "myMetric"})
			Expect(err).To(BeNil())

			content := readOMFile(dir, "myMetric")
			Expect(strings.Count(content, "# HELP kube_burner_info")).To(Equal(1))
			Expect(strings.Count(content, "# TYPE kube_burner_info info")).To(Equal(1))
			Expect(strings.Count(content, "# HELP myMetric")).To(Equal(1))
			Expect(strings.Count(content, "# TYPE myMetric gauge")).To(Equal(1))
			Expect(strings.Count(content, "myMetric{")).To(Equal(2))
			Expect(strings.Count(content, "# EOF")).To(Equal(1))
			Expect(content).To(HaveSuffix("# EOF\n"))
		})
	})

	Context("omSanitizeLabel()", func() {
		It("passes through valid label names unchanged", func() {
			Expect(omSanitizeLabel("valid_label")).To(Equal("valid_label"))
			Expect(omSanitizeLabel("label123")).To(Equal("label123"))
		})

		It("replaces hyphens and dots with underscores", func() {
			Expect(omSanitizeLabel("some-label")).To(Equal("some_label"))
			Expect(omSanitizeLabel("some.label")).To(Equal("some_label"))
		})

		It("replaces leading digit with underscore", func() {
			result := omSanitizeLabel("9lives")
			Expect(result).To(HavePrefix("_"))
		})
	})

	Context("Factory integration", func() {
		It("NewIndexer creates OpenMetrics indexer", func() {
			dir := filepath.Join(os.TempDir(), "om-test-factory")
			defer func() { Expect(os.RemoveAll(dir)).To(Succeed()) }()
			indexer, err := NewIndexer(IndexerConfig{
				Type:             OpenMetricsIndexer,
				MetricsDirectory: dir,
			})
			Expect(err).To(BeNil())
			Expect(indexer).NotTo(BeNil())
		})
	})
})

func readOMFile(dir, metricName string) string {
	content, err := os.ReadFile(filepath.Join(dir, metricName+".om"))
	Expect(err).To(BeNil())
	return string(content)
}
