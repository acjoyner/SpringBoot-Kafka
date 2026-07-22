package com.demo.producer;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.util.MimeTypeUtils;

import java.util.Random;
import java.util.function.Supplier;

@Configuration
public class KafkaProducerStreams {
    @Bean
    public Supplier<RiderLocation> sendRiderLocation(){
        Random random = new Random();
        return () -> {
            String riderd = "rider" + random.nextInt(20);
            RiderLocation location = new RiderLocation(riderd, 16.2,7);
            System.out.println("Sending " + location.getRiderId());
            return location;
        };
    }


    @Bean
    public Supplier<Message<String>> sendRiderStatus(){
        Random random = new Random();
        return () -> {
            String rider = "rider" + random.nextInt(20);
            String status = random.nextBoolean() ? "ride started": "ride completed";
            System.out.println("Sending " + status);
            return MessageBuilder.withPayload(rider+":"+status)
                    .setHeader(KafkaHeaders.KEY, rider.getBytes())
                    .setHeader(MessageHeaders.CONTENT_TYPE, MimeTypeUtils.TEXT_PLAIN)
                    .build();
        };
    }
}
