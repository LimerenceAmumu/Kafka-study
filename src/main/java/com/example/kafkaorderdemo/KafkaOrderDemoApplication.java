package com.example.kafkaorderdemo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.retry.annotation.EnableRetry;
import org.springframework.retry.annotation.Retryable;

@EnableRetry
@SpringBootApplication
public class KafkaOrderDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaOrderDemoApplication.class, args);
    }

}