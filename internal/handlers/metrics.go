package handlers

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds all Prometheus metrics
type Metrics struct {
	// HTTP metrics
	HTTPRequestsTotal   *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec
	
	// Kafka metrics
	KafkaProducerMessagesTotal *prometheus.CounterVec
	KafkaProducerErrorsTotal   *prometheus.CounterVec
	KafkaProducerLatency       *prometheus.HistogramVec
	
	// Topic metrics
	TopicCount      prometheus.Gauge
	ActiveProducers prometheus.Gauge
}

// NewMetrics creates and registers all Prometheus metrics
func NewMetrics() *Metrics {
	m := &Metrics{
		HTTPRequestsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "http_requests_total",
				Help: "Total number of HTTP requests",
			},
			[]string{"method", "path", "status"},
		),
		HTTPRequestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "http_request_duration_seconds",
				Help:    "HTTP request duration in seconds",
				Buckets: prometheus.DefBuckets,
			},
			[]string{"method", "path"},
		),
		KafkaProducerMessagesTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "kafka_producer_messages_total",
				Help: "Total number of messages produced to Kafka",
			},
			[]string{"topic", "status"},
		),
		KafkaProducerErrorsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "kafka_producer_errors_total",
				Help: "Total number of Kafka producer errors",
			},
			[]string{"topic", "error_type"},
		),
		KafkaProducerLatency: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "kafka_producer_latency_seconds",
				Help:    "Kafka producer latency in seconds",
				Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
			},
			[]string{"topic"},
		),
		TopicCount: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "tributary_topic_count",
				Help: "Number of topics managed by Tributary",
			},
		),
		ActiveProducers: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "tributary_active_producers",
				Help: "Number of active Kafka producers",
			},
		),
	}

	// Register all metrics
	prometheus.MustRegister(m.HTTPRequestsTotal)
	prometheus.MustRegister(m.HTTPRequestDuration)
	prometheus.MustRegister(m.KafkaProducerMessagesTotal)
	prometheus.MustRegister(m.KafkaProducerErrorsTotal)
	prometheus.MustRegister(m.KafkaProducerLatency)
	prometheus.MustRegister(m.TopicCount)
	prometheus.MustRegister(m.ActiveProducers)

	return m
}

// RecordHTTPRequest records metrics for an HTTP request
func (m *Metrics) RecordHTTPRequest(method, path string, status int, duration time.Duration) {
	m.HTTPRequestsTotal.WithLabelValues(method, path, http.StatusText(status)).Inc()
	m.HTTPRequestDuration.WithLabelValues(method, path).Observe(duration.Seconds())
}

// RecordKafkaMessage records metrics for a produced message
func (m *Metrics) RecordKafkaMessage(topic, status string) {
	m.KafkaProducerMessagesTotal.WithLabelValues(topic, status).Inc()
}

// RecordKafkaError records metrics for a Kafka producer error
func (m *Metrics) RecordKafkaError(topic, errorType string) {
	m.KafkaProducerErrorsTotal.WithLabelValues(topic, errorType).Inc()
}

// RecordKafkaLatency records latency for a Kafka produce operation
func (m *Metrics) RecordKafkaLatency(topic string, latency time.Duration) {
	m.KafkaProducerLatency.WithLabelValues(topic).Observe(latency.Seconds())
}

// SetTopicCount sets the current topic count
func (m *Metrics) SetTopicCount(count float64) {
	m.TopicCount.Set(count)
}

// SetActiveProducers sets the number of active producers
func (m *Metrics) SetActiveProducers(count float64) {
	m.ActiveProducers.Set(count)
}

// MetricsHandler returns the Prometheus metrics HTTP handler
func MetricsHandler() gin.HandlerFunc {
	return gin.WrapH(promhttp.Handler())
}

// PrometheusMiddleware creates a Gin middleware that records HTTP metrics
func PrometheusMiddleware(metrics *Metrics) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		
		// Process the request
		c.Next()
		
		// Record metrics after request is processed
		duration := time.Since(start)
		status := c.Writer.Status()
		
		metrics.RecordHTTPRequest(c.Request.Method, c.FullPath(), status, duration)
	}
}
