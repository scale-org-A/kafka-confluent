package com.tutorialspoint.kafka;

import com.tutorialspoint.theater.TheaterProtos.Theater;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class SimpleProtobufProducer {
    private static final String TOPIC = "theater-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());

        Producer<String, byte[]> producer = new KafkaProducer<>(props);

        Theater theater = Theater.newBuilder()
                .setName("Grand Cinema")
                .setAddress("greater noida")
                .setTotalCapacity(500)
                .setMobile(1234567890L)
                .setBaseTicketPrice(15.50f)
                .setDriveIn(false)
                .setPaymentSystem(Theater.PaymentSystem.CREDIT_CARD)
                .addSnacks("Popcorn")
                .addSnacks("Burger")
                .putMovieTicketPrice("Dune: Part Two", 20)
                .build();

        // Serialize the protobuf message to bytes
        byte[] serializedTheater = theater.toByteArray();
        
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(TOPIC, "hollywood-cinema", serializedTheater);
        producer.send(record).get(); // .get() makes it synchronous

        System.out.println("✅ Sent message to Kafka topic: " + TOPIC);
        System.out.println("📦 Serialized " + serializedTheater.length + " bytes");
        System.out.println("🎭 Theater object:");
        System.out.println(theater);

        producer.flush();
        producer.close();
    }
}