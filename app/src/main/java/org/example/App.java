package org.example;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.LongSerializer;

public class App {

    public static void main(String[] args) {
        String topic = "web-events";
        AtomicLong key = new AtomicLong(0);
        Properties properties = new Properties() {
            {
                put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
                put(
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                    LongSerializer.class
                );
                put(
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                    ByteArraySerializer.class
                );
            }
        };
        Producer<Long, byte[]> producer = new KafkaProducer<>(properties);
        final ProducerRecord<Long, byte[]> record = new ProducerRecord<>(
            topic,
            key.get(),
            "Hello world".getBytes()
        );

        producer.send(record);

        key.incrementAndGet();
        producer.close();
    }
}
