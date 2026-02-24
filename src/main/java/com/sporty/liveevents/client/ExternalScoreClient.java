package com.sporty.liveevents.client;

import com.sporty.liveevents.config.AppProperties;
import com.sporty.liveevents.dto.ExternalScoreResponse;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;

@Component
public class ExternalScoreClient {

  private static final Logger log = LoggerFactory.getLogger(ExternalScoreClient.class);

  private final WebClient webClient;
  private final AppProperties props;

  public ExternalScoreClient(WebClient.Builder builder, AppProperties props) {
    this.props = props;
    this.webClient = builder.baseUrl(props.getExternalApi().getBaseUrl()).build();
  }

  public ExternalScoreResponse fetchScore(String eventId) {
    int maxRetries = props.getExternalApi().getMaxRetries();
    Duration backoff = props.getExternalApi().getBackoff();
    Duration timeout = props.getExternalApi().getTimeout();

    int attempt = 0;
    while (true) {
      attempt++;
      try {
        return webClient.get()
            .uri(uriBuilder -> uriBuilder.path("/scores/{eventId}").build(eventId))
            .accept(MediaType.APPLICATION_JSON)
            .retrieve()
            .bodyToMono(ExternalScoreResponse.class)
            .timeout(timeout)
            .block();
      } catch (Exception e) {
        boolean retriable = isRetriable(e);
        if (attempt <= maxRetries && retriable) {
          log.warn("External API call failed (eventId={}, attempt={}/{}). Retrying. Error={}",
              eventId, attempt, maxRetries, e.toString());
          sleep(backoff.multipliedBy(attempt));
          continue;
        }
        log.error("External API call failed (eventId={}, attempt={}/{}). Giving up. Error={}",
            eventId, attempt, maxRetries, e.toString());
        throw e;
      }
    }
  }

  private boolean isRetriable(Exception e) {
    if (e instanceof WebClientResponseException w) {
      int s = w.getStatusCode().value();
      return s >= 500 || s == 429;
    }
    return true;
  }

  private void sleep(Duration d) {
    try { Thread.sleep(d.toMillis()); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
  }
}
