package com.eventpipeline.notification.config;

import com.eventpipeline.events.OrderEvent;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.stereotype.Component;

@Component
public class MdcRecordInterceptor implements RecordInterceptor<Object, Object> {

    private static final String ORDER_ID = "orderId";
    private static final String EVENT_ID = "eventId";

    @Override
    public ConsumerRecord<Object, Object> intercept(
            ConsumerRecord<Object, Object> record,
            Consumer<Object, Object> consumer
    ) {
        if (record.value() instanceof OrderEvent event) {
            MDC.put(ORDER_ID, String.valueOf(event.orderId()));
            MDC.put(EVENT_ID, String.valueOf(event.eventId()));
        }
        return record;
    }

    @Override
    public void afterRecord(
            ConsumerRecord<Object, Object> record,
            Consumer<Object, Object> consumer
    ) {
        MDC.remove(ORDER_ID);
        MDC.remove(EVENT_ID);
    }
}
