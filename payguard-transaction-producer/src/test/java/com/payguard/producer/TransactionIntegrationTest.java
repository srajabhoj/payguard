package com.payguard.producer;

import com.payguard.common.transaction.Transaction;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

@AutoConfigureTestRestTemplate
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 3, topics = "transactions")
@TestPropertySource(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
public class TransactionIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @LocalServerPort
    private int port;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    private Consumer<String, Transaction> consumer;

    @BeforeEach
    void setUpConsumer(){
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                embeddedKafka, "test-group-" + UUID.randomUUID(), true);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                JacksonJsonDeserializer.class);
        consumerProps.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE,
                Transaction.class.getName());
        consumerProps.put(JacksonJsonDeserializer.TRUSTED_PACKAGES,
                "com.payguard.common.transaction");
        DefaultKafkaConsumerFactory<String, Transaction> cf = new
                DefaultKafkaConsumerFactory<>(consumerProps);
        consumer = cf.createConsumer();
        consumer.subscribe(List.of("transactions"));
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void endToEndPublish_consumerReceivesKeyAndValue() {
        Transaction transaction = TransactionTestFixtures
                .baseTransactionBuilder()
                .id(UUID.randomUUID())
                .timestamp(Instant.now())
                .build();

        ResponseEntity<Transaction> response =
                restTemplate.postForEntity(
                        "http://localhost:" + port + "/transactions",
                        transaction, Transaction.class);
        ConsumerRecord<String, Transaction> record =
                KafkaTestUtils.getSingleRecord(consumer, "transactions",
                        Duration.ofSeconds(5));


        assertThat(record.key()).isEqualTo(response.getBody().accountId());
        assertThat(record.value()).isEqualTo(response.getBody());
    }

    @Test
    void sameAccountId_landsOnSamePartition(){
        Transaction transaction1 = TransactionTestFixtures
                .baseTransactionBuilder()
                .id(UUID.randomUUID())
                .accountId("account-1")
                .amount(new BigDecimal("100.00"))
                .timestamp(Instant.now())
                .build();

        Transaction transaction2 = TransactionTestFixtures
                .baseTransactionBuilder()
                .id(UUID.randomUUID())
                .accountId("account-1")
                .amount(new BigDecimal("200.00"))
                .timestamp(Instant.now())
                .build();

        restTemplate.postForEntity(
                "http://localhost:" + port + "/transactions",
                transaction1, Transaction.class);

        restTemplate.postForEntity(
                "http://localhost:" + port + "/transactions",
                transaction2, Transaction.class);

        ConsumerRecord<String, Transaction> record1 =
                KafkaTestUtils.getSingleRecord(consumer, "transactions",
                        Duration.ofSeconds(5));

        ConsumerRecord<String, Transaction> record2 =
                KafkaTestUtils.getSingleRecord(consumer, "transactions",
                        Duration.ofSeconds(5));

        assertThat(record1.partition()).isEqualTo(record2.partition());
    }
}
