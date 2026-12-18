package protocolcore

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics instruments the core process per design 9.1.
type Metrics struct {
	Connections       *prometheus.CounterVec
	DetectDuration    *prometheus.HistogramVec
	DetectorAnswers   *prometheus.CounterVec
	RegisteredParsers *prometheus.GaugeVec
	DialErrors        *prometheus.CounterVec
}

// NewMetrics registers the core process metrics.
func NewMetrics(registerer prometheus.Registerer) *Metrics {
	factory := promauto.With(registerer)
	return &Metrics{
		Connections: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "axis_protocol_core_connections_total",
			Help: "Connections handled by the Protocol core process.",
		}, []string{"namespace", "protocol", "result"}),
		DetectDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "axis_protocol_core_detect_duration_seconds",
			Help:    "Time from a complete frame header to the selected Parser, including Detector answers.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2, 10),
		}, []string{"namespace", "protocol"}),
		DetectorAnswers: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "axis_protocol_core_detector_answers_total",
			Help: "Detector answers, by outcome.",
		}, []string{"namespace", "protocol", "parser", "result"}),
		RegisteredParsers: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "axis_protocol_core_registered_parsers",
			Help: "Registered Parser endpoints. The Operator reads it for the Parser Registered condition.",
		}, []string{"namespace", "protocol", "parser"}),
		DialErrors: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "axis_protocol_core_parser_dial_errors_total",
			Help: "Failed attempts to connect a selected Parser's Codec.",
		}, []string{"namespace", "protocol", "parser"}),
	}
}
