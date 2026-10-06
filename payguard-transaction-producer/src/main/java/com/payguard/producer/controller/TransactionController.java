package com.payguard.producer.controller;

import java.time.Instant;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.payguard.common.transaction.Transaction;

@RestController 
@RequestMapping("/transactions")
public class TransactionController {

    private  static final String TOPIC = "transactions";
    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    public TransactionController(KafkaTemplate<String, Transaction> kafkaTemplate){
        this.kafkaTemplate=kafkaTemplate;
    }

    @PostMapping
    public ResponseEntity<Transaction> submit(@RequestBody Transaction incoming) throws Exception{
        Transaction resolved = new Transaction(
            incoming.id() != null ? incoming.id() : UUID.randomUUID(),
            incoming.accountId(),
            incoming.amount(),
            incoming.currency(),
            incoming.merchantId(),
            incoming.mcc(),
            incoming.channel(),
            incoming.geo(),
            incoming.timestamp() != null ? incoming.timestamp() : Instant.now()
        ); 

        try {
            kafkaTemplate.send(TOPIC, resolved.accountId(), resolved).get();
        }catch (Exception e){
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(resolved);
    }
}
