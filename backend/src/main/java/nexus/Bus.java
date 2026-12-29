package nexus;

import static nexus.Json.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.context.Context;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.FixedBackOff;

@Component
class Bus {
  static final String OE = "nexus.order.events.v1",
      IC = "nexus.inventory.commands.v1",
      IE = "nexus.inventory.events.v1",
      PC = "nexus.payment.commands.v1",
      PE = "nexus.payment.events.v1",
      NE = "nexus.notification.events.v1";
  static final String[] ALL = {OE, IC, IE, PC, PE, NE};
  final JdbcTemplate db;
  final TransactionTemplate tx;
  final String role;
  final KafkaTemplate<String, String> kafka;
  final MeterRegistry metrics;
  final Logger log = LoggerFactory.getLogger(Bus.class);
  final Tracer tracer;
  final UUID boot = UUID.randomUUID();

  @Value("${DEMO:false}")
  boolean demo;

  Bus(
      JdbcTemplate db,
      TransactionTemplate tx,
      @Value("${role}") String role,
      KafkaTemplate<String, String> kafka,
      MeterRegistry metrics,
      io.opentelemetry.api.OpenTelemetry otel) {
    this.db = db;
    this.tx = tx;
    this.role = role;
    this.kafka = kafka;
    this.metrics = metrics;
    this.tracer = otel.getTracer("nexus");
  }

  public String[] subscriptions() {
    return switch (role) {
      case "order" -> new String[] {IE, PE};
      case "inventory" -> new String[] {IC};
      case "payment" -> new String[] {PC};
      case "notification" -> new String[] {OE};
      case "replay" -> new String[] {OE, IE, PE, NE};
      default -> throw new IllegalStateException(role);
    };
  }

  void lock(String name) {
    db.queryForList("select pg_advisory_xact_lock(hashtextextended(?,0))", name);
  }

  ObjectNode once(String actor, String op, String key, ObjectNode body, Supplier<ObjectNode> work) {
    require(key.matches("[!-~]{8,128}"), "Invalid Idempotency-Key");
    return tx.execute(
        t -> {
          lock(actor + op + key);
          var rows =
              db.queryForList(
                  "select result::text, fingerprint::jsonb=?::jsonb as same from request_result"
                      + " where actor=? and operation=? and key=?",
                  body.toString(),
                  actor,
                  op,
                  key);
          if (!rows.isEmpty()) {
            if (!Boolean.TRUE.equals(rows.getFirst().get("same"))) throw new Conflict("KEY_REUSED");
            return read(rows.getFirst().get("result").toString());
          }
          var result = work.get();
          db.update(
              "insert into request_result(actor,operation,key,fingerprint,result)"
                  + " values(?,?,?,?,?::jsonb)",
              actor,
              op,
              key,
              body.toString(),
              result.toString());
          return result;
        });
  }

  ObjectNode message(UUID oid, long seq, String type, UUID cause, ObjectNode payload) {
    var span = Span.current().getSpanContext();
    return obj(
        "messageId",
        UUID.randomUUID(),
        "orderId",
        oid,
        "seq",
        seq,
        "type",
        type,
        "causeId",
        cause,
        "source",
        role,
        "schemaVersion",
        1,
        "policyVersion",
        "checkout-1",
        "tenantId",
        "demo",
        "occurredAt",
        Instant.now().toString(),
        "payload",
        payload,
        "traceparent",
        "00-" + span.getTraceId() + "-" + span.getSpanId() + "-01");
  }

  void save(ObjectNode m) {
    db.update(
        "insert into events(id,oid,source,seq,kind,body) values(?,?,?,?,?,?::jsonb)",
        uid(m, "messageId"),
        uid(m, "orderId"),
        m.get("source").asText(),
        m.get("seq").asLong(),
        m.get("type").asText(),
        m.toString());
  }

  void send(String topic, ObjectNode m) {
    db.update(
        "insert into outbox(oid,topic,body) values(?,?,?::jsonb)",
        uid(m, "orderId"),
        topic,
        m.toString());
  }

  void reply(ObjectNode in, String topic, String type, ObjectNode payload) {
    UUID oid = uid(in, "orderId");
    long seq =
        db.queryForObject("select coalesce(max(seq),0)+1 from events where oid=?", Long.class, oid);
    var m = message(oid, seq, type, uid(in, "messageId"), payload);
    save(m);
    send(topic, m);
  }

  void traced(ObjectNode m, Runnable action) {
    String[] p = m.path("traceparent").asText().split("-");
    var builder =
        tracer
            .spanBuilder(role + " " + m.path("type").asText())
            .setAttribute("order.id", m.path("orderId").asText());
    if (p.length == 4)
      builder.setParent(
          Context.root()
              .with(
                  Span.wrap(
                      SpanContext.createFromRemoteParent(
                          p[1], p[2], TraceFlags.getSampled(), TraceState.getDefault()))));
    var span = builder.startSpan();
    try (var scope = span.makeCurrent();
        var id = MDC.putCloseable("orderId", m.path("orderId").asText())) {
      action.run();
    } catch (RuntimeException e) {
      span.recordException(e);
      span.setStatus(StatusCode.ERROR);
      throw e;
    } finally {
      span.end();
    }
  }

  // The session holding this transaction is the only relay for this database.
  @Scheduled(fixedDelay = 75)
  synchronized void flush() {
    if (role.equals("replay")) return;
    tx.executeWithoutResult(
        t -> {
          if (!db.queryForObject("select pg_try_advisory_xact_lock(901)", Boolean.class)) return;
          var rows =
              db.queryForList(
                  "select pos,topic,oid,body::text from outbox where sent is null order by pos"
                      + " limit 100");
          var futures = new ArrayList<java.util.concurrent.CompletableFuture<?>>();
          for (var r : rows)
            futures.add(
                kafka.send(
                    r.get("topic").toString(), "demo/" + r.get("oid"), r.get("body").toString()));
          if (rows.isEmpty()) return;
          try {
            java.util.concurrent.CompletableFuture.allOf(
                    futures.toArray(new java.util.concurrent.CompletableFuture[0]))
                .get(12, TimeUnit.SECONDS);
          } catch (Exception e) {
            throw new IllegalStateException("Relay will retry", e);
          }
          db.batchUpdate(
              "update outbox set sent=now() where pos=?",
              rows,
              100,
              (ps, row) -> ps.setObject(1, row.get("pos")));
        });
  }

  @Scheduled(fixedDelay = 60000)
  void cleanup() {
    db.update("delete from outbox where sent<now()-interval '24 hours'");
  }

  Map<String, Object> fault(String hook) {
    if (!demo) return Map.of();
    var rows =
        db.queryForList(
            """
update faults set used=now() where id=(select id from faults where hook=? and used is null
and expires>now() order by expires limit 1 for update skip locked) returning *
""",
            hook);
    return rows.isEmpty() ? Map.of() : rows.getFirst();
  }

  void before() {
    var f = fault("BEFORE");
    if (f.isEmpty()) return;
    int delay = (int) f.get("delay_ms");
    if (delay == 0) Runtime.getRuntime().halt(17);
    try {
      Thread.sleep(delay);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}

class Conflict extends RuntimeException {
  Conflict(String msg) {
    super(msg);
  }
}

@Component
class Consumer {
  final Bus b;
  final Orders orders;
  final Participants workers;

  Consumer(Bus b, Orders orders, Participants workers) {
    this.b = b;
    this.orders = orders;
    this.workers = workers;
  }

  @Bean
  DefaultErrorHandler errors() {
    var handler =
        new DefaultErrorHandler(
            (record, ex) -> {
              // Database availability failures must never be treated as bad messages.
              for (Throwable e = ex; e != null; e = e.getCause())
                if (e instanceof org.springframework.dao.DataAccessException
                    || e instanceof org.springframework.transaction.TransactionException)
                  throw new IllegalStateException(ex);
              b.db.update(
                  "insert into quarantine(topic,part,offset_id,raw,error) values(?,?,?,?,?) on"
                      + " conflict do nothing",
                  record.topic(),
                  record.partition(),
                  record.offset(),
                  String.valueOf(record.value()),
                  ex.getClass().getName());
              b.kafka
                  .send(
                      record.topic() + ".dlt." + b.role,
                      String.valueOf(record.key()),
                      String.valueOf(record.value()))
                  .join();
              b.metrics.counter("nexus.quarantined").increment();
            },
            new FixedBackOff(500, 3));
    return handler;
  }

  @KafkaListener(topics = "#{@bus.subscriptions()}")
  void consume(ConsumerRecord<String, String> record) {
    var m = read(record.value());
    require(
        m.path("schemaVersion").asInt() == 1 && "demo".equals(m.path("tenantId").asText()),
        "Unsupported message");
    var oid = uid(m, "orderId");
    require(("demo/" + oid).equals(record.key()), "Wrong key");
    b.before();
    // In the one-replica demo, prevent publication between commit and the deliberate exit.
    if (b.demo && b.role.equals("payment")) {
      synchronized (b) {
        apply(m, oid);
      }
    } else apply(m, oid);
  }

  private void apply(ObjectNode m, UUID oid) {
    b.traced(
        m,
        () -> {
          boolean crash =
              Boolean.TRUE.equals(
                  b.tx.execute(
                      t -> {
                        if (b.db.update(
                                "insert into inbox(id) values(?) on conflict do nothing",
                                uid(m, "messageId"))
                            == 0) {
                          b.metrics.counter("nexus.duplicates").increment();
                          return false;
                        }
                        b.lock(oid.toString());
                        switch (b.role) {
                          case "replay" -> b.save(m);
                          case "order" -> orders.result(m);
                          case "inventory" -> workers.inventory(m);
                          case "payment" -> {
                            return workers.payment(m);
                          }
                          case "notification" -> workers.notifyOrder(m);
                        }
                        return false;
                      }));
          if (crash) Runtime.getRuntime().halt(19);
          b.log.info(
              "Applied {} messageId={} traceId={}",
              m.path("type").asText(),
              m.path("messageId").asText(),
              Span.current().getSpanContext().getTraceId());
        });
  }
}
