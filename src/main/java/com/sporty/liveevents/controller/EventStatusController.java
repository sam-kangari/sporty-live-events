package com.sporty.liveevents.controller;

import com.sporty.liveevents.dto.EventStatusRequest;
import com.sporty.liveevents.service.EventTrackerService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/events")
public class EventStatusController {

  private final EventTrackerService service;

  public EventStatusController(EventTrackerService service) {
    this.service = service;
  }

  @PostMapping("/status")
  public ResponseEntity<Void> updateStatus(@Valid @RequestBody EventStatusRequest request) {
    service.updateStatus(request.eventId(), request.status());
    return ResponseEntity.accepted().build();
  }
}
