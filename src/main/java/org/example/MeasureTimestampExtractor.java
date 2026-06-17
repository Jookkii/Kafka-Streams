package org.example;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.example.model.Measure;



public class MeasureTimestampExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        Object value = record.value();

        if (value instanceof Measure) {
            Measure measure = (Measure) value;
            if (measure.getTimestamp() != null) {
                // Instant posiada wbudowaną metodę toEpochMilli()
                return measure.getTimestamp().toEpochMilli();
            }
        }

        // Jeśli timestamp jest null lub obiekt nie jest Measure,
        // wracamy do czasu systemowego (partitionTime)
        return partitionTime;
    }
}