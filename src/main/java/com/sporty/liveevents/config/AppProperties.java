package com.sporty.liveevents.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Component
@ConfigurationProperties(prefix = "app")
public class AppProperties {

  private ExternalApi externalApi = new ExternalApi();
  private Polling polling = new Polling();
  private Kafka kafka = new Kafka();

  public ExternalApi getExternalApi() { return externalApi; }
  public void setExternalApi(ExternalApi externalApi) { this.externalApi = externalApi; }

  public Polling getPolling() { return polling; }
  public void setPolling(Polling polling) { this.polling = polling; }

  public Kafka getKafka() { return kafka; }
  public void setKafka(Kafka kafka) { this.kafka = kafka; }

  public static class ExternalApi {
    private String baseUrl;
    private Duration timeout = Duration.ofSeconds(2);
    private int maxRetries = 2;
    private Duration backoff = Duration.ofMillis(200);

    public String getBaseUrl() { return baseUrl; }
    public void setBaseUrl(String baseUrl) { this.baseUrl = baseUrl; }
    public Duration getTimeout() { return timeout; }
    public void setTimeout(Duration timeout) { this.timeout = timeout; }
    public int getMaxRetries() { return maxRetries; }
    public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
    public Duration getBackoff() { return backoff; }
    public void setBackoff(Duration backoff) { this.backoff = backoff; }
  }

  public static class Polling {
    private Duration interval = Duration.ofSeconds(10);
    public Duration getInterval() { return interval; }
    public void setInterval(Duration interval) { this.interval = interval; }
  }

  public static class Kafka {
    private String topic = "live-scores";
    private Duration publishTimeout = Duration.ofSeconds(2);
    private int maxRetries = 3;
    private Duration backoff = Duration.ofMillis(200);

    public String getTopic() { return topic; }
    public void setTopic(String topic) { this.topic = topic; }
    public Duration getPublishTimeout() { return publishTimeout; }
    public void setPublishTimeout(Duration publishTimeout) { this.publishTimeout = publishTimeout; }
    public int getMaxRetries() { return maxRetries; }
    public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
    public Duration getBackoff() { return backoff; }
    public void setBackoff(Duration backoff) { this.backoff = backoff; }
  }
}
