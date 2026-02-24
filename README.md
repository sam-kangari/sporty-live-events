# live-events

Tracks live sports events. When an event goes live, we poll an external scores API every 10 seconds, transform the response, and publish to Kafka.

**Stack:** Java 17, Spring Boot 3, WebClient, Kafka. Tests use embedded Kafka + MockWebServer (no Docker needed for `mvn test`).

---

## Running it

You need Java 17 and Maven. Docker is only for running the full stack locally.

```bash
# Start Kafka + WireMock mock API
docker compose up -d

# Run the app
mvn spring-boot:run
```

WireMock serves `GET /scores/{eventId}` on port 8081 with `{"eventId": "...", "currentScore": "0:0"}`. Kafka runs on 9092.

Mark an event live:

```bash
curl -X POST http://localhost:8080/events/status \
  -H "Content-Type: application/json" \
  -d '{"eventId": "1234", "status": "LIVE"}'
```

You should see polling + publish logs every 10 seconds. To stop polling for that event:

```bash
curl -X POST http://localhost:8080/events/status \
  -H "Content-Type: application/json" \
  -d '{"eventId": "1234", "status": "NOT_LIVE"}'
```

To tail the topic:

```bash
docker exec -it sporty-kafka bash -c "kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic live-scores --from-beginning"
```

---

## Design notes

State is in-memory (`ConcurrentHashMap`) – fine for a prototype, easy to swap for Redis/DB later. Each live event gets its own `ScheduledExecutorService` task; when it goes not-live we cancel immediately so we’re not hammering the API for dead events.

External calls use WebClient with a 2s timeout and retry on 5xx/429. Kafka publish is sync with `send().get(timeout)` and a few retries with backoff – keeps things predictable for this scope. Logging covers status changes, job start/stop, poll results, and publish outcomes.

---

## Tests

```bash
mvn test
```

Unit tests for the controller (validation), service (scheduler behaviour, poll/publish flow, error handling when API or Kafka fails). Integration test wires the whole thing: POST → poll → Kafka message. There’s also one that simulates API 500s then success to verify retry works.

---

## Submission

[Greenhouse link](https://s101.recruiting.eu.greenhouse.io/tests/8909aa9320d38d88f0e301d8ef3e06d4) — repo link + this README.

*AI used for some boilerplate; logic, structure, and tests were reviewed and written by me.*
