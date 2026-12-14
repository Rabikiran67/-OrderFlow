package com.orderflow.messaging.correlation;

import com.orderflow.events.Headers;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.listener.RecordInterceptor;

/**
 * Restores the correlation id from the Kafka header into the MDC before each listener call, so logs
 * and any outbox message written by the listener carry the id of the original HTTP request.
 */
public class CorrelationIdRecordInterceptor implements RecordInterceptor<Object, Object> {

    @Override
    public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
                                                    Consumer<Object, Object> consumer) {
        Header header = record.headers().lastHeader(Headers.CORRELATION_ID);
        if (header != null) {
            CorrelationId.set(new String(header.value(), StandardCharsets.UTF_8));
        } else {
            CorrelationId.clear();
        }
        return record;
    }

    @Override
    public void afterRecord(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
        CorrelationId.clear();
    }
}
