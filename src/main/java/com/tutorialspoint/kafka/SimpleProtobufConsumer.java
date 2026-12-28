package com.tutorialspoint.kafka;

import com.tutorialspoint.theater.TheaterProtos.Theater;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class SimpleProtobufConsumer {
    private static final String TOPIC = "theater-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "simple-protobuf-consumer-group");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(TOPIC));

        System.out.println("🚀 Simple Protobuf Consumer started, waiting for messages...");

        try {
            while (true) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, byte[]> record : records) {
                    try {
                        // Deserialize the protobuf message from bytes
                        Theater theater = Theater.parseFrom(record.value());
                        
                        System.out.println("---------------------------------");
                        System.out.printf("Received message: key=%s, offset=%d%n", record.key(), record.offset());
                        System.out.println("📦 Deserialized " + record.value().length + " bytes");
                        System.out.println("🎭 Theater object:");
                        System.out.println("Name: " + theater.getName());
                        System.out.println("Address: " + theater.getAddress());
                        System.out.println("Capacity: " + theater.getTotalCapacity());
                        System.out.println("Mobile: " + theater.getMobile());
                        System.out.println("Base Price: $" + theater.getBaseTicketPrice());
                        System.out.println("Drive-in: " + theater.getDriveIn());
                        System.out.println("Payment System: " + theater.getPaymentSystem());
                        System.out.println("Snacks: " + theater.getSnacksList());
                        System.out.println("Movie Prices: " + theater.getMovieTicketPriceMap());
                        System.out.println();
                    } catch (Exception e) {
                        System.err.println("❌ Failed to deserialize message: " + e.getMessage());
                    }
                }
            }
        } finally {
            consumer.close();
        }
    }
}