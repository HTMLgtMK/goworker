// Package telemetry is the optional OpenTelemetry implementation of observe.Observer.
package telemetry

import (
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"time"
)

type Config struct {
	Enabled          bool     `yaml:"enabled"`
	Endpoint         string   `yaml:"endpoint,omitempty"`
	ServiceName      string   `yaml:"service_name,omitempty"`
	Platform         string   `yaml:"platform,omitempty"`
	TraceSampleRatio *float64 `yaml:"trace_sample_ratio,omitempty"`
	MetricsInterval  string   `yaml:"metrics_interval,omitempty"`
}

// Settings are startup-only; configuration does not mutate live exporters.
func (c Config) settings() (Config, float64, time.Duration, error) {
	if c.Endpoint == "" {
		c.Endpoint = "http://127.0.0.1:4318"
	}
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return c, 0, 0, fmt.Errorf("telemetry endpoint must be an HTTP(S) OTLP base URL without credentials, query or fragment")
	}
	if c.ServiceName == "" {
		c.ServiceName = "goworker-runtime"
	}
	if c.Platform == "" {
		c.Platform = "pc"
		if runtime.GOOS == "android" {
			c.Platform = "android"
		}
	}
	if c.Platform != "pc" && c.Platform != "android" && c.Platform != "server" {
		return c, 0, 0, fmt.Errorf("telemetry platform must be pc, android or server")
	}
	ratio := 1.0
	if c.TraceSampleRatio != nil {
		ratio = *c.TraceSampleRatio
	}
	if !(ratio >= 0 && ratio <= 1) {
		return c, 0, 0, fmt.Errorf("telemetry trace_sample_ratio must be between 0 and 1")
	}
	interval := 10 * time.Second
	if strings.TrimSpace(c.MetricsInterval) != "" {
		interval, err = time.ParseDuration(c.MetricsInterval)
		if err != nil || interval < time.Second || interval > time.Hour {
			return c, 0, 0, fmt.Errorf("telemetry metrics_interval must be between 1s and 1h")
		}
	}
	return c, ratio, interval, nil
}
