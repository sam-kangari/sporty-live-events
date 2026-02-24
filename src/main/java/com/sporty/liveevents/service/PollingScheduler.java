package com.sporty.liveevents.service;

import com.sporty.liveevents.config.AppProperties;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class PollingScheduler {

  private static final Logger log = LoggerFactory.getLogger(PollingScheduler.class);

  private final ScheduledExecutorService executor;
  private final Duration interval;
  private final Map<String, ScheduledFuture<?>> jobs = new ConcurrentHashMap<>();

  public PollingScheduler(AppProperties props) {
    this.executor = Executors.newScheduledThreadPool(4);
    this.interval = props.getPolling().getInterval();
  }

  public void startIfAbsent(String eventId, Runnable task) {
    jobs.computeIfAbsent(eventId, id -> {
      log.info("Starting polling job (eventId={}, interval={}ms)", id, interval.toMillis());
      return executor.scheduleAtFixedRate(task, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    });
  }

  public void stopIfPresent(String eventId) {
    ScheduledFuture<?> f = jobs.remove(eventId);
    if (f != null) {
      log.info("Stopping polling job (eventId={})", eventId);
      f.cancel(false);
    }
  }

  public boolean isRunning(String eventId) {
    return jobs.containsKey(eventId);
  }

  @PreDestroy
  void shutdown() {
    log.info("Shutting down polling scheduler ({} active jobs)", jobs.size());
    jobs.values().forEach(f -> f.cancel(false));
    jobs.clear();
    executor.shutdown();
    try {
      if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException e) {
      executor.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }
}
