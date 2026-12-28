package com.tutorialspoint.kafka;

import com.tutorialspoint.theater.TheaterProtos.Theater;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class KafkaProtobufProducer {
    private static final String TOPIC = "theater-topic";
    private static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaProtobufSerializer.class.getName());
        props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
        props.put("auto.register.schemas", "true");

        Producer<String, Theater> producer = new KafkaProducer<>(props);

        Theater theater = Theater.newBuilder()
                .setName("Grand Cinema")
                .setAddress("123 Film Row, Hollywood, CA")
                .setTotalCapacity(500)
                .setMobile(1234567890L)
                .setBaseTicketPrice(15.50f)
                .setDriveIn(false)
                .setPaymentSystem(Theater.PaymentSystem.CREDIT_CARD)
                .addSnacks("Popcorn")
                .addSnacks("Soda")
                .putMovieTicketPrice("Dune: Part Two", 20)
                .build();

        ProducerRecord<String, Theater> record = new ProducerRecord<>(TOPIC, "hollywood-cinema", theater);
        producer.send(record).get(); // .get() makes it synchronous

        System.out.println("✅ Sent message to Kafka topic: " + TOPIC);
        System.out.println(theater);

        producer.flush();
        producer.close();
    }
}