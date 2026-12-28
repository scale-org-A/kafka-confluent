package com.tutorialspoint.kafka;

import com.tutorialspoint.theater.TheaterProtos.Theater;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class KafkaProtobufConsumer {
    private static final String TOPIC = "theater-topic";
    private static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "protobuf-consumer-group-1");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaProtobufDeserializer.class.getName());
        props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
        
        // Specify the specific Protobuf message type for deserialization
        props.put(KafkaProtobufDeserializerConfig.SPECIFIC_PROTOBUF_VALUE_TYPE, Theater.class.getName());

        KafkaConsumer<String, Theater> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(TOPIC));

        System.out.println("🚀 Consumer started, waiting for messages...");

        try {
            while (true) {
                ConsumerRecords<String, Theater> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, Theater> record : records) {
                    System.out.println("---------------------------------");
                    System.out.printf("Received message: key=%s, offset=%d%n", record.key(), record.offset());
                    System.out.println("Value (Theater object):");
                    System.out.println(record.value());
                }
            }
        } finally {
            consumer.close();
        }
    }
}