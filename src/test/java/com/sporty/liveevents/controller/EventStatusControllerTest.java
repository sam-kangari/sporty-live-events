package com.sporty.liveevents.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sporty.liveevents.dto.EventStatus;
import com.sporty.liveevents.dto.EventStatusRequest;
import com.sporty.liveevents.service.EventTrackerService;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventStatusController.class)
class EventStatusControllerTest {

  @Autowired MockMvc mvc;
  @Autowired ObjectMapper om;

  @MockBean EventTrackerService service;

  @Test
  void acceptsValidRequest() throws Exception {
    EventStatusRequest req = new EventStatusRequest("1234", EventStatus.LIVE);

    mvc.perform(post("/events/status")
            .contentType(MediaType.APPLICATION_JSON)
            .content(om.writeValueAsString(req)))
        .andExpect(status().isAccepted());

    Mockito.verify(service).updateStatus("1234", EventStatus.LIVE);
  }

  @Test
  void rejectsInvalidRequest() throws Exception {
    String body = "{ \"eventId\": \"\", \"status\": \"LIVE\" }";

    mvc.perform(post("/events/status")
            .contentType(MediaType.APPLICATION_JSON)
            .content(body))
        .andExpect(status().isBadRequest());
  }
}
