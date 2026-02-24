package com.sporty.liveevents.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sporty.liveevents.client.ExternalScoreClient;
import com.sporty.liveevents.dto.EventStatus;
import com.sporty.liveevents.dto.ExternalScoreResponse;
import com.sporty.liveevents.dto.ScoreMessage;
import com.sporty.liveevents.messaging.MessagePublisher;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class EventTrackerService {

  private static final Logger log = LoggerFactory.getLogger(EventTrackerService.class);

  private final Map<String, EventStatus> state = new ConcurrentHashMap<>();

  private final PollingScheduler scheduler;
  private final ExternalScoreClient externalClient;
  private final MessagePublisher publisher;
  private final ObjectMapper objectMapper;

  public EventTrackerService(PollingScheduler scheduler,
                            ExternalScoreClient externalClient,
                            MessagePublisher publisher,
                            ObjectMapper objectMapper) {
    this.scheduler = scheduler;
    this.externalClient = externalClient;
    this.publisher = publisher;
    this.objectMapper = objectMapper;
  }

  public void updateStatus(String eventId, EventStatus status) {
    EventStatus previous = state.put(eventId, status);
    log.info("Event status update (eventId={}, from={}, to={})", eventId, previous, status);

    if (status == EventStatus.LIVE) {
      scheduler.startIfAbsent(eventId, () -> pollAndPublish(eventId));
    } else {
      scheduler.stopIfPresent(eventId);
    }
  }

  void pollAndPublish(String eventId) {
    try {
      ExternalScoreResponse score = externalClient.fetchScore(eventId);
      ScoreMessage msg = new ScoreMessage(score.eventId(), score.currentScore(), Instant.now());
      String payload = toJson(msg);
      publisher.publish(eventId, payload);
      log.info("Polled & published (eventId={}, score={})", eventId, score.currentScore());
    } catch (Exception e) {
      log.error("Poll/publish cycle failed (eventId={}). Error={}", eventId, e.toString());
    }
  }

  private String toJson(Object o) {
    try {
      return objectMapper.writeValueAsString(o);
    } catch (JsonProcessingException e) {
      throw new RuntimeException("Failed to serialize message", e);
    }
  }
}
