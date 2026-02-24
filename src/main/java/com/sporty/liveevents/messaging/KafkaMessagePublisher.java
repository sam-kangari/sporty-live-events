package com.sporty.liveevents.messaging;

import com.sporty.liveevents.config.AppProperties;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class KafkaMessagePublisher implements MessagePublisher {

  private static final Logger log = LoggerFactory.getLogger(KafkaMessagePublisher.class);

  private final KafkaTemplate<String, String> kafkaTemplate;
  private final AppProperties props;

  public KafkaMessagePublisher(KafkaTemplate<String, String> kafkaTemplate, AppProperties props) {
    this.kafkaTemplate = kafkaTemplate;
    this.props = props;
  }

  @Override
  public void publish(String key, String payloadJson) {
    String topic = props.getKafka().getTopic();
    int maxRetries = props.getKafka().getMaxRetries();
    Duration backoff = props.getKafka().getBackoff();
    Duration timeout = props.getKafka().getPublishTimeout();

    int attempt = 0;
    while (true) {
      attempt++;
      try {
        kafkaTemplate.send(topic, key, payloadJson).get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        log.info("Published message to Kafka (topic={}, key={})", topic, key);
        return;
      } catch (Exception e) {
        if (attempt <= maxRetries) {
          log.warn("Kafka publish failed (topic={}, key={}, attempt={}/{}). Retrying. Error={}",
              topic, key, attempt, maxRetries, e.toString());
          sleep(backoff.multipliedBy(attempt));
          continue;
        }
        log.error("Kafka publish failed (topic={}, key={}, attempt={}/{}). Giving up. Error={}",
            topic, key, attempt, maxRetries, e.toString());
        throw new RuntimeException("Kafka publish failed", e);
      }
    }
  }

  private void sleep(Duration d) {
    try { Thread.sleep(d.toMillis()); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
  }
}
