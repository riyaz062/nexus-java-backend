package nexus;

import static nexus.Json.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@ConditionalOnProperty(name = "role", havingValue = "replay")
class Replay {
  final Bus b;
  final RestClient http;
  static final List<String> SOURCES = List.of("order", "inventory", "payment", "notification");

  Replay(Bus b) {
    this.b = b;
    var f = new SimpleClientHttpRequestFactory();
    f.setConnectTimeout(Duration.ofSeconds(1));
    f.setReadTimeout(Duration.ofSeconds(2));
    http = RestClient.builder().requestFactory(f).build();
  }

  List<ObjectNode> indexed(UUID id, String source) {
    return b
        .db
        .queryForList(
            "select body::text from events where oid=? and source=? order by seq",
            String.class,
            id,
            source)
        .stream()
        .map(Json::read)
        .toList();
  }

  List<ObjectNode> history(UUID id, String source, String token, List<String> missing) {
    try {
      return Arrays.asList(
          http.get()
              .uri("http://" + source + ":8080/internal/history/" + id)
              .header("Authorization", token)
              .retrieve()
              .body(ObjectNode[].class));
    } catch (RuntimeException unavailable) {
      missing.add(source);
      return indexed(id, source);
    }
  }

  static ObjectNode fold(List<ObjectNode> events, int seq) {
    require(seq > 0 && seq <= events.size(), "Sequence outside history");
    var state = obj();
    for (var event : events.subList(0, seq)) state = Saga.evolve(state, event);
    return state;
  }

  @GetMapping("/v1/debug/{id}/timeline")
  ObjectNode timeline(@PathVariable UUID id, @RequestHeader("Authorization") String token) {
    var missing = new ArrayList<String>();
    var decisions = history(id, "order", token, missing);
    if (decisions.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    var nodes = new ArrayList<ObjectNode>();
    for (var d : decisions)
      if (d.at("/payload/command").isObject()) nodes.add((ObjectNode) d.at("/payload/command"));
    for (var source : SOURCES.subList(1, 4)) nodes.addAll(history(id, source, token, missing));
    return obj(
        "decisions",
        decisions,
        "headSeq",
        decisions.size(),
        "nodes",
        nodes,
        "missingSources",
        missing,
        "state",
        fold(decisions, decisions.size()));
  }

  @GetMapping("/v1/debug/{id}/state")
  ObjectNode state(
      @PathVariable UUID id, @RequestParam int seq, @RequestHeader("Authorization") String token) {
    var missing = new ArrayList<String>();
    var result = fold(history(id, "order", token, missing), seq);
    result.set("missingSources", mapper.valueToTree(missing));
    return result;
  }

  @PostMapping("/v1/debug/{id}/simulations")
  @ResponseStatus(HttpStatus.CREATED)
  ObjectNode simulate(
      @PathVariable UUID id,
      @RequestBody ObjectNode body,
      @RequestHeader("Idempotency-Key") String key,
      JwtAuthenticationToken auth,
      @RequestHeader("Authorization") String token) {
    return b.once(
        auth.getName(),
        "simulate" + id,
        key,
        body,
        () -> {
          var missing = new ArrayList<String>();
          var events = history(id, "order", token, missing);
          require(missing.isEmpty(), "Order unavailable");
          var fork = fold(events, body.path("forkSeq").asInt());
          var result =
              obj(
                  "runId",
                  UUID.randomUUID(),
                  "actual",
                  fold(events, events.size()),
                  "simulated",
                  Simulation.run(fork, body));
          b.db.update(
              "insert into simulation(id,actor,result) values(?,?,?::jsonb)",
              uid(result, "runId"),
              auth.getName(),
              result.toString());
          return result;
        });
  }

  @GetMapping("/v1/debug/simulations/{run}")
  ObjectNode run(@PathVariable UUID run, JwtAuthenticationToken auth) {
    var found =
        b.db.queryForList(
            "select result::text from simulation where id=? and actor=?",
            String.class,
            run,
            auth.getName());
    if (found.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    return read(found.getFirst());
  }

  @GetMapping(value = "/v1/debug/{id}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
  SseEmitter stream(
      @PathVariable UUID id,
      @RequestHeader(value = "Last-Event-ID", defaultValue = "0") int after,
      JwtAuthenticationToken token) {
    var emitter = new SseEmitter(60000L);
    var closed = new java.util.concurrent.atomic.AtomicBoolean();
    emitter.onCompletion(() -> closed.set(true));
    Thread.startVirtualThread(
        () -> {
          int seq = after;
          try {
            for (int i = 0;
                i < 110
                    && !closed.get()
                    && token.getToken().getExpiresAt().isAfter(java.time.Instant.now());
                i++) {
              for (var d : indexed(id, "order")) {
                if (d.path("seq").asInt() != seq + 1) continue;
                emitter.send(SseEmitter.event().id(String.valueOf(++seq)).name("decision").data(d));
              }
              if (i % 20 == 0) emitter.send(SseEmitter.event().comment("heartbeat"));
              Thread.sleep(500);
            }
            emitter.complete();
          } catch (Exception error) {
            emitter.completeWithError(error);
          }
        });
    return emitter;
  }

  @PostMapping("/v1/chaos")
  @ResponseStatus(HttpStatus.ACCEPTED)
  ObjectNode arm(
      @RequestBody ObjectNode body,
      @RequestHeader("Idempotency-Key") String key,
      JwtAuthenticationToken auth,
      @RequestHeader("Authorization") String token) {
    String target = body.path("target").asText();
    require(b.demo && SOURCES.contains(target), "Invalid target");
    return b.once(
        auth.getName(),
        "chaos",
        key,
        body,
        () -> {
          try {
            return http.post()
                .uri("http://" + target + ":8080/internal/faults")
                .header("Authorization", token)
                .header("Idempotency-Key", key)
                .body(body)
                .retrieve()
                .body(ObjectNode.class);
          } catch (org.springframework.web.client.HttpClientErrorException e) {
            throw new Conflict("Target rejected action or already armed");
          } catch (org.springframework.web.client.ResourceAccessException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
          }
        });
  }

  @GetMapping("/v1/chaos")
  Object chaos() {
    return b.db.queryForList(
        "select result::text,created from request_result where operation='chaos' order by created"
            + " desc limit 20");
  }
}
