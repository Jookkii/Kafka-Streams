package org.example.model;
import org.apache.datasketches.hll.HllSketch;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.datasketches.memory.Memory;

public class HllSketchSerde extends Serdes.WrapperSerde<HllSketch> {

    public HllSketchSerde() {
        super(new HllSerializer(), new HllDeserializer());
    }

    private static class HllSerializer implements Serializer<HllSketch> {
        @Override
        public byte[] serialize(String topic, HllSketch data) {
            if (data == null) return null;
            return data.toCompactByteArray();
        }
    }

    private static class HllDeserializer implements Deserializer<HllSketch> {
        @Override
        public HllSketch deserialize(String topic, byte[] data) {
            if (data == null) return null;
            return HllSketch.heapify(Memory.wrap(data));
        }
    }
}