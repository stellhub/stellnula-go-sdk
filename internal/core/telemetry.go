package core

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// TelemetryRecorder lets frameworks bridge SDK events into OpenTelemetry metrics/logs.
type TelemetryRecorder interface {
	RecordOperation(ctx context.Context, operation, transport, result string, duration time.Duration)
	RecordError(ctx context.Context, operation, transport string, err error)
	RecordSnapshotOperation(ctx context.Context, operation, result string, duration time.Duration)
	RecordSnapshot(ctx context.Context, snapshot Snapshot)
	RecordConfigChanges(ctx context.Context, source ChangeSource, changes []ConfigChange)
	RecordListenerNotification(ctx context.Context, listenerType, result string)
}

type telemetry struct {
	recorder          TelemetryRecorder
	logger            Logger
	baseAttributes    []attribute.KeyValue
	operationCounter  metric.Int64Counter
	operationDuration metric.Float64Histogram
	errorCounter      metric.Int64Counter
	configChanges     metric.Int64Counter
	snapshotCounter   metric.Int64Counter
	snapshotDuration  metric.Float64Histogram
	listenerCounter   metric.Int64Counter
	revisionGauge     metric.Int64ObservableGauge
	entriesGauge      metric.Int64ObservableGauge
	registration      metric.Registration
	currentRevision   atomic.Int64
	currentEntries    atomic.Int64
}

func newTelemetry(options Options) *telemetry {
	t := &telemetry{
		recorder:       options.Observability.Recorder,
		logger:         options.Observability.Logger,
		baseAttributes: telemetryBaseAttributes(options),
	}
	if options.Observability.MeterProvider == nil {
		return t
	}
	meter := options.Observability.MeterProvider.Meter("github.com/stellhub/stellnula-go-sdk")
	var err error
	t.operationCounter, err = meter.Int64Counter(
		"stellnula.client.operations",
		metric.WithDescription("Stellnula client operation count"),
		metric.WithUnit("1"),
	)
	t.instrumentError("stellnula.client.operations", err)
	t.operationDuration, err = meter.Float64Histogram(
		"stellnula.client.operation.duration",
		metric.WithDescription("Stellnula client operation duration"),
		metric.WithUnit("ms"),
	)
	t.instrumentError("stellnula.client.operation.duration", err)
	t.errorCounter, err = meter.Int64Counter(
		"stellnula.client.errors",
		metric.WithDescription("Stellnula client error count"),
		metric.WithUnit("1"),
	)
	t.instrumentError("stellnula.client.errors", err)
	t.configChanges, err = meter.Int64Counter(
		"stellnula.client.config.changes",
		metric.WithDescription("Stellnula config change count"),
		metric.WithUnit("1"),
	)
	t.instrumentError("stellnula.client.config.changes", err)
	t.snapshotCounter, err = meter.Int64Counter(
		"stellnula.client.snapshot.operations",
		metric.WithDescription("Stellnula local snapshot operation count"),
		metric.WithUnit("1"),
	)
	t.instrumentError("stellnula.client.snapshot.operations", err)
	t.snapshotDuration, err = meter.Float64Histogram(
		"stellnula.client.snapshot.operation.duration",
		metric.WithDescription("Stellnula local snapshot operation duration"),
		metric.WithUnit("ms"),
	)
	t.instrumentError("stellnula.client.snapshot.operation.duration", err)
	t.listenerCounter, err = meter.Int64Counter(
		"stellnula.client.listener.notifications",
		metric.WithDescription("Stellnula listener notification count"),
		metric.WithUnit("1"),
	)
	t.instrumentError("stellnula.client.listener.notifications", err)
	t.revisionGauge, err = meter.Int64ObservableGauge(
		"stellnula.client.revision",
		metric.WithDescription("Current Stellnula local config revision"),
		metric.WithUnit("1"),
	)
	t.instrumentError("stellnula.client.revision", err)
	t.entriesGauge, err = meter.Int64ObservableGauge(
		"stellnula.client.config.entries",
		metric.WithDescription("Current Stellnula local config entry count"),
		metric.WithUnit("1"),
	)
	t.instrumentError("stellnula.client.config.entries", err)
	if t.revisionGauge != nil && t.entriesGauge != nil {
		registration, err := meter.RegisterCallback(
			func(ctx context.Context, observer metric.Observer) error {
				observer.ObserveInt64(t.revisionGauge, t.currentRevision.Load(), metric.WithAttributes(t.baseAttributes...))
				observer.ObserveInt64(t.entriesGauge, t.currentEntries.Load(), metric.WithAttributes(t.baseAttributes...))
				return nil
			},
			t.revisionGauge,
			t.entriesGauge,
		)
		if err == nil {
			t.registration = registration
		} else {
			t.debugf("stellnula: register metric callback: %v", err)
		}
	}
	return t
}

func (t *telemetry) operation(ctx context.Context, operation, transport, result string, started time.Time) {
	if t.recorder != nil {
		t.recorder.RecordOperation(ctx, operation, transport, result, time.Since(started))
	}
	attrs := t.withAttributes(
		attribute.String("operation", operation),
		attribute.String("transport", transport),
		attribute.String("result", result),
	)
	if t.operationCounter != nil {
		t.operationCounter.Add(ctx, 1, metric.WithAttributes(attrs...))
	}
	if t.operationDuration != nil {
		t.operationDuration.Record(ctx, float64(time.Since(started).Microseconds())/1000.0, metric.WithAttributes(attrs...))
	}
}

func (t *telemetry) err(ctx context.Context, operation, transport string, err error) {
	if t.recorder != nil && err != nil {
		t.recorder.RecordError(ctx, operation, transport, err)
	}
	if t.errorCounter != nil && err != nil {
		t.errorCounter.Add(
			ctx,
			1,
			metric.WithAttributes(t.withAttributes(
				attribute.String("operation", operation),
				attribute.String("transport", transport),
				attribute.String("error_code", errorCode(err)),
			)...),
		)
	}
}

func (t *telemetry) snapshotOperation(ctx context.Context, operation, result string, started time.Time) {
	if t.recorder != nil {
		t.recorder.RecordSnapshotOperation(ctx, operation, result, time.Since(started))
	}
	attrs := t.withAttributes(attribute.String("operation", operation), attribute.String("result", result))
	if t.snapshotCounter != nil {
		t.snapshotCounter.Add(ctx, 1, metric.WithAttributes(attrs...))
	}
	if t.snapshotDuration != nil {
		t.snapshotDuration.Record(ctx, float64(time.Since(started).Microseconds())/1000.0, metric.WithAttributes(attrs...))
	}
}

func (t *telemetry) snapshot(ctx context.Context, snapshot Snapshot) {
	if t.recorder != nil {
		t.recorder.RecordSnapshot(ctx, snapshot)
	}
	t.currentRevision.Store(snapshot.Revision)
	t.currentEntries.Store(int64(len(snapshot.Entries)))
}

func (t *telemetry) changes(ctx context.Context, source ChangeSource, changes []ConfigChange) {
	if t.recorder != nil {
		t.recorder.RecordConfigChanges(ctx, source, changes)
	}
	if t.configChanges != nil {
		for _, change := range changes {
			t.configChanges.Add(
				ctx,
				1,
				metric.WithAttributes(t.withAttributes(
					attribute.String("source", string(source)),
					attribute.String("change_type", string(change.Type)),
				)...),
			)
		}
	}
}

func (t *telemetry) listener(ctx context.Context, listenerType, result string) {
	if t.recorder != nil {
		t.recorder.RecordListenerNotification(ctx, listenerType, result)
	}
	if t.listenerCounter != nil {
		t.listenerCounter.Add(
			ctx,
			1,
			metric.WithAttributes(t.withAttributes(
				attribute.String("listener_type", listenerType),
				attribute.String("result", result),
			)...),
		)
	}
}

func (t *telemetry) debugf(format string, args ...any) {
	if t.logger != nil {
		t.logger.Printf(format, args...)
	}
}

func (t *telemetry) instrumentError(name string, err error) {
	if err != nil {
		t.debugf("stellnula: create metric instrument %s: %v", name, err)
	}
}

func (t *telemetry) close() {
	if t.registration != nil {
		_ = t.registration.Unregister()
	}
}

func (t *telemetry) withAttributes(extra ...attribute.KeyValue) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, len(t.baseAttributes)+len(extra))
	attrs = append(attrs, t.baseAttributes...)
	attrs = append(attrs, extra...)
	return attrs
}

func telemetryBaseAttributes(options Options) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("service.name", defaultText(options.AppID, "unknown-service")),
		attribute.String("service.instance.id", defaultText(options.ClientID, "default-client")),
		attribute.String("deployment.environment.name", defaultText(options.Env, "dev")),
		attribute.String("cloud.region", defaultText(options.Region, "default")),
		attribute.String("cloud.availability_zone", defaultText(options.Zone, "default")),
		attribute.String("k8s.cluster.name", defaultText(options.Cluster, "default")),
		attribute.String("stellnula.config.namespace", defaultText(options.Namespace, "default")),
		attribute.String("stellnula.config.group", defaultText(options.Group, "default")),
	}
	if options.HostName != "" {
		attrs = append(attrs, attribute.String("host.name", options.HostName))
	}
	return attrs
}
