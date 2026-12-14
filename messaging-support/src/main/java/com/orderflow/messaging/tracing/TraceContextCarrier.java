package com.orderflow.messaging.tracing;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;

/**
 * Carries the trace across the asynchronous outbox hop. When a row is written, the current trace
 * context is captured as a W3C {@code traceparent} string. When the relay publishes the row (later,
 * on a scheduler thread with no trace), it opens a span whose parent is that context, so the Kafka
 * send, and every consumer after it, join the original request's trace.
 *
 * <p>Without a tracer on the classpath (tracing disabled) both operations are no-ops.
 */
public class TraceContextCarrier {

    private static final String TRACEPARENT = "traceparent";

    private final ObjectProvider<Tracer> tracer;
    private final ObjectProvider<Propagator> propagator;

    public TraceContextCarrier(ObjectProvider<Tracer> tracer, ObjectProvider<Propagator> propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /** Returns the current trace context as a {@code traceparent} value, or {@code null}. */
    public String capture() {
        Tracer t = tracer.getIfAvailable();
        Propagator p = propagator.getIfAvailable();
        if (t == null || p == null || t.currentTraceContext().context() == null) {
            return null;
        }
        TraceContext context = t.currentTraceContext().context();
        Map<String, String> carrier = new HashMap<>();
        p.inject(context, carrier, Map::put);
        return carrier.get(TRACEPARENT);
    }

    /** Runs {@code work} inside a span that continues the trace described by {@code traceparent}. */
    public <T> T continueTrace(String traceparent, String spanName, Supplier<T> work) {
        Tracer t = tracer.getIfAvailable();
        Propagator p = propagator.getIfAvailable();
        if (traceparent == null || t == null || p == null) {
            return work.get();
        }
        Span span = p.extract(Map.of(TRACEPARENT, traceparent), Map::get).name(spanName).start();
        try (Tracer.SpanInScope scope = t.withSpan(span)) {
            return work.get();
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }
}
