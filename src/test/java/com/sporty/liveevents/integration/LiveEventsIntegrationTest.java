package com.sporty.liveevents.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sporty.liveevents.dto.EventStatus;
import com.sporty.liveevents.dto.EventStatusRequest;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ContextConfiguration;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 1, topics = {"live-scores"})
@ContextConfiguration(initializers = LiveEventsIntegrationTest.Initializer.class)
class LiveEventsIntegrationTest {

  static MockWebServer mockWebServer;

  @Autowired TestRestTemplate rest;
  @Autowired EmbeddedKafkaBroker embeddedKafka;

  @BeforeAll
  static void beforeAll() throws Exception {
    mockWebServer = new MockWebServer();
    mockWebServer.start();
  }

  @AfterAll
  static void afterAll() throws Exception {
    mockWebServer.shutdown();
  }

  @Test
  void publishesMessageToKafkaWhenEventIsLive() {
    mockWebServer.enqueue(new MockResponse()
        .setHeader("Content-Type", "application/json")
        .setBody("{\"eventId\":\"1234\",\"currentScore\":\"1:0\"}"));

    rest.postForEntity("/events/status", new EventStatusRequest("1234", EventStatus.LIVE), Void.class);

    Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("testGroup", "true", embeddedKafka);
    var consumer = new DefaultKafkaConsumerFactory<String, String>(consumerProps, new StringDeserializer(), new StringDeserializer()).createConsumer();
    embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "live-scores");

    ConsumerRecord<String, String> rec = KafkaTestUtils.getSingleRecord(consumer, "live-scores", Duration.ofSeconds(10));
    assertThat(rec.key()).isEqualTo("1234");
    assertThat(rec.value()).contains("\"eventId\":\"1234\"").contains("\"currentScore\":\"1:0\"");

    consumer.close();
  }

  @Test
  void recoversAndPublishesWhenApiReturns500ThenSuccess() {
    mockWebServer.enqueue(new MockResponse().setResponseCode(500));
    mockWebServer.enqueue(new MockResponse().setResponseCode(500));
    mockWebServer.enqueue(new MockResponse()
        .setHeader("Content-Type", "application/json")
        .setBody("{\"eventId\":\"5678\",\"currentScore\":\"2:1\"}"));

    rest.postForEntity("/events/status", new EventStatusRequest("5678", EventStatus.LIVE), Void.class);

    Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("testGroup2", "true", embeddedKafka);
    var consumer = new DefaultKafkaConsumerFactory<String, String>(consumerProps, new StringDeserializer(), new StringDeserializer()).createConsumer();
    embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "live-scores");

    ConsumerRecord<String, String> rec = await()
        .atMost(Duration.ofSeconds(15))
        .pollInterval(Duration.ofMillis(200))
        .until(() -> {
          ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
          return records.records(new TopicPartition("live-scores", 0)).stream()
              .filter(r -> "5678".equals(r.key()))
              .findFirst()
              .orElse(null);
        }, Objects::nonNull);
    assertThat(rec.value()).contains("\"eventId\":\"5678\"").contains("\"currentScore\":\"2:1\"");

    consumer.close();
  }

  static class Initializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {
    @Override
    public void initialize(ConfigurableApplicationContext applicationContext) {
      String baseUrl = mockWebServer.url("/").toString().replaceAll("/$", "");

      TestPropertyValues.of(
          "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
          "app.external-api.base-url=" + baseUrl,
          "app.polling.interval=200ms"
      ).applyTo(applicationContext.getEnvironment());
    }
  }
}
