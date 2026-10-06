package com.payguard.producer.controller;

import com.payguard.common.transaction.Channel;
import com.payguard.common.transaction.GeoPoint;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.web.servlet.MvcResult;
import tools.jackson.databind.ObjectMapper;
import com.payguard.common.transaction.Transaction;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.mockito.BDDMockito.given;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest
public class TransactionControllerTest {

        @Autowired 
        private MockMvc mockMvc;

        @Autowired 
        private ObjectMapper objectMapper;

        @MockitoBean
        private KafkaTemplate<String, Transaction> kafkaTemplate;

        Transaction transaction;

        private Transaction.TransactionBuilder getBaseTransactionBuilder() {
                return Transaction.builder()
                        .geo(GeoPoint.builder()
                                .lat(12.34)
                                .lon(56.78)
                                .build())
                        .mcc("1234")
                        .merchantId("merchant-1")
                        .accountId("account-1")
                        .amount(new java.math.BigDecimal("100.00"))
                        .currency("USD")
                        .channel(Channel.POS);
        }

        @BeforeEach
        public void setup() {
                this.transaction=getBaseTransactionBuilder()
                        .id(UUID.randomUUID())
                        .timestamp(Instant.now())
                        .build();
        }

        @Test
        public void fullBody_sendsUnchangedAndReturns() throws Exception {

                given(kafkaTemplate.send(anyString(), anyString(), any()))
                    .willReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

                mockMvc.perform(post("/transactions")
                                 .contentType(MediaType.APPLICATION_JSON)
                                 .content(objectMapper.writeValueAsString(transaction)))
                             .andExpect(status().isAccepted());

                verify(kafkaTemplate).send(eq("transactions"), eq(transaction.accountId()), eq(transaction));

        }

        @Test
        public void idAndTimestampOmitted_controllerGeneratesThem() throws Exception {
                Transaction transactionWithoutIdAndTimestamp = getBaseTransactionBuilder()
                        .build();

                given(kafkaTemplate.send(anyString(), anyString(), any()))
                        .willReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

                MvcResult result = mockMvc.perform(post("/transactions")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(objectMapper.writeValueAsString(transactionWithoutIdAndTimestamp)))
                        .andExpect(status().isAccepted())
                        .andReturn();

                Transaction actual = objectMapper.readValue(result.getResponse().getContentAsString(), Transaction.class);
                assertThat(actual.id()).isNotNull();
                assertThat(actual.timestamp()).isNotNull();

                ArgumentCaptor<Transaction> captor = ArgumentCaptor.forClass(Transaction.class);
                verify(kafkaTemplate).send(eq("transactions"), eq(actual.accountId()), captor.capture());
                assertThat(captor.getValue()).usingRecursiveComparison().isEqualTo(actual);
        }

        @Test
        public void kafkaSendFails_returnsServerError() throws Exception {

                CompletableFuture<SendResult<String, Transaction>> failed = new CompletableFuture<>();
                failed.completeExceptionally(new RuntimeException("broker unreachable"));
                given(kafkaTemplate.send(anyString(), anyString(), any())).willReturn(failed);

                mockMvc.perform(post("/transactions")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(objectMapper.writeValueAsString(transaction)))
                        .andExpect(status().isInternalServerError());
        }

}
