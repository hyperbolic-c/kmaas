package deviceplugin

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"time"
)

// Module is the unified lifecycle contract implemented by pluggable device-plugin modules
// across maas-controller, maas-manager, and maas-agent.
type Module interface {
	Name() string
	Start(ctx context.Context) error
	Ready() bool
	Health() HealthStatus
}

// HealthStatus summarizes module readiness and per-subfeature health for host probes.
type HealthStatus struct {
	Module     string                     `json:"module"`
	Healthy    bool                       `json:"healthy"`
	Ready      bool                       `json:"ready"`
	Message    string                     `json:"message,omitempty"`
	Components map[string]ComponentHealth `json:"components,omitempty"`
	UpdatedAt  time.Time                  `json:"updatedAt"`
}

// ComponentHealth describes the live status of one pluggable sub-feature.
type ComponentHealth struct {
	Enabled bool   `json:"enabled"`
	Ready   bool   `json:"ready"`
	Healthy bool   `json:"healthy"`
	Phase   string `json:"phase,omitempty"`
	Message string `json:"message,omitempty"`
}

// Logger decouples device-plugin modules from any specific logging library so host
// frameworks can bridge zap, slog, klog, or logrus without log format conflicts.
type Logger interface {
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}

// StdLogger writes formatted logs via Go's standard log package.
type StdLogger struct {
	Prefix string
}

// NewStdLogger constructs a StdLogger with a default module prefix.
func NewStdLogger(prefix string) StdLogger {
	return StdLogger{Prefix: prefix}
}

func (l StdLogger) Infof(format string, args ...any) {
	if l.Prefix != "" {
		log.Printf("%s %s", l.Prefix, fmt.Sprintf(format, args...))
		return
	}
	log.Printf(format, args...)
}

func (l StdLogger) Warnf(format string, args ...any) {
	if l.Prefix != "" {
		log.Printf("%s WARN: %s", l.Prefix, fmt.Sprintf(format, args...))
		return
	}
	log.Printf("WARN: "+format, args...)
}

func (l StdLogger) Errorf(format string, args ...any) {
	if l.Prefix != "" {
		log.Printf("%s ERROR: %s", l.Prefix, fmt.Sprintf(format, args...))
		return
	}
	log.Printf("ERROR: "+format, args...)
}

// SlogLogger bridges a Go stdlib *slog.Logger to the Logger interface.
type SlogLogger struct {
	Logger *slog.Logger
}

func (l SlogLogger) Infof(format string, args ...any) {
	if l.Logger != nil {
		l.Logger.Info(fmt.Sprintf(format, args...))
	}
}

func (l SlogLogger) Warnf(format string, args ...any) {
	if l.Logger != nil {
		l.Logger.Warn(fmt.Sprintf(format, args...))
	}
}

func (l SlogLogger) Errorf(format string, args ...any) {
	if l.Logger != nil {
		l.Logger.Error(fmt.Sprintf(format, args...))
	}
}

// NopLogger discards all log output (useful in tests or silent embedding).
type NopLogger struct{}

func (NopLogger) Infof(string, ...any)  {}
func (NopLogger) Warnf(string, ...any)  {}
func (NopLogger) Errorf(string, ...any) {}

// EnsureLogger returns l if non-nil, otherwise a StdLogger with fallbackPrefix.
func EnsureLogger(l Logger, fallbackPrefix string) Logger {
	if l != nil {
		return l
	}
	return NewStdLogger(fallbackPrefix)
}
