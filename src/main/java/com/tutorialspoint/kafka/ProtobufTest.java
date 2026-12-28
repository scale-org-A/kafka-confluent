package com.tutorialspoint.kafka;

import com.tutorialspoint.theater.TheaterProtos.Theater;

public class ProtobufTest {
    public static void main(String[] args) {
        System.out.println("Testing Protocol Buffer serialization...");
        
        // Create a Theater object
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

        System.out.println("✅ Successfully created Theater object:");
        System.out.println(theater);
        
        // Test serialization
        byte[] serialized = theater.toByteArray();
        System.out.println("\n✅ Serialized to " + serialized.length + " bytes");
        
        // Test deserialization
        try {
            Theater deserialized = Theater.parseFrom(serialized);
            System.out.println("\n✅ Successfully deserialized:");
            System.out.println("Name: " + deserialized.getName());
            System.out.println("Address: " + deserialized.getAddress());
            System.out.println("Capacity: " + deserialized.getTotalCapacity());
            System.out.println("Payment System: " + deserialized.getPaymentSystem());
            System.out.println("Snacks: " + deserialized.getSnacksList());
            System.out.println("Movie Prices: " + deserialized.getMovieTicketPriceMap());
            
            System.out.println("\n🎉 Protocol Buffer serialization test PASSED!");
        } catch (Exception e) {
            System.err.println("❌ Deserialization failed: " + e.getMessage());
        }
    }
}