package com.sporty.liveevents.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sporty.liveevents.client.ExternalScoreClient;
import com.sporty.liveevents.dto.EventStatus;
import com.sporty.liveevents.dto.ExternalScoreResponse;
import com.sporty.liveevents.messaging.MessagePublisher;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class EventTrackerServiceTest {

  @Test
  void startsAndStopsSchedulerOnStatusChange() {
    PollingScheduler scheduler = Mockito.mock(PollingScheduler.class);
    ExternalScoreClient client = Mockito.mock(ExternalScoreClient.class);
    MessagePublisher publisher = Mockito.mock(MessagePublisher.class);

    EventTrackerService service = new EventTrackerService(scheduler, client, publisher, new ObjectMapper());

    service.updateStatus("1234", EventStatus.LIVE);
    verify(scheduler).startIfAbsent(eq("1234"), any(Runnable.class));

    service.updateStatus("1234", EventStatus.NOT_LIVE);
    verify(scheduler).stopIfPresent("1234");
  }

  @Test
  void pollAndPublish_publishesWhenApiSucceeds() {
    PollingScheduler scheduler = Mockito.mock(PollingScheduler.class);
    ExternalScoreClient client = Mockito.mock(ExternalScoreClient.class);
    MessagePublisher publisher = Mockito.mock(MessagePublisher.class);

    when(client.fetchScore("1234")).thenReturn(new ExternalScoreResponse("1234", "2:1"));

    EventTrackerService service = new EventTrackerService(scheduler, client, publisher, new ObjectMapper());
    service.pollAndPublish("1234");

    verify(publisher).publish(eq("1234"), any());
  }

  @Test
  void pollAndPublish_doesNotPublishWhenApiFails() {
    PollingScheduler scheduler = Mockito.mock(PollingScheduler.class);
    ExternalScoreClient client = Mockito.mock(ExternalScoreClient.class);
    MessagePublisher publisher = Mockito.mock(MessagePublisher.class);

    when(client.fetchScore("1234")).thenThrow(new RuntimeException("API unavailable"));

    EventTrackerService service = new EventTrackerService(scheduler, client, publisher, new ObjectMapper());
    service.pollAndPublish("1234");

    verifyNoInteractions(publisher);
  }

  @Test
  void pollAndPublish_catchesPublishFailure() {
    PollingScheduler scheduler = Mockito.mock(PollingScheduler.class);
    ExternalScoreClient client = Mockito.mock(ExternalScoreClient.class);
    MessagePublisher publisher = Mockito.mock(MessagePublisher.class);

    when(client.fetchScore("1234")).thenReturn(new ExternalScoreResponse("1234", "1:0"));
    doThrow(new RuntimeException("Kafka unavailable")).when(publisher).publish(any(), any());

    EventTrackerService service = new EventTrackerService(scheduler, client, publisher, new ObjectMapper());
    service.pollAndPublish("1234");

    verify(publisher).publish(eq("1234"), any());
  }
}
