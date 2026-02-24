package com.sporty.liveevents.messaging;

public interface MessagePublisher {
  void publish(String key, String payloadJson);
}
