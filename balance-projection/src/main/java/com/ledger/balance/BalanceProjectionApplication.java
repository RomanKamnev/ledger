package com.ledger.balance;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class BalanceProjectionApplication {
    public static void main(String[] args) {
        SpringApplication.run(BalanceProjectionApplication.class, args);
    }
}
