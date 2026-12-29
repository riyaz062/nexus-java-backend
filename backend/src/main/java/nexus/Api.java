package nexus;

import static nexus.Json.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestControllerAdvice
class Problems {
  @ExceptionHandler({IllegalArgumentException.class, Conflict.class, ResponseStatusException.class})
  ProblemDetail problem(RuntimeException ex) {
    if (ex instanceof ResponseStatusException e) return e.getBody();
    var detail =
        ProblemDetail.forStatusAndDetail(
            ex instanceof Conflict ? HttpStatus.CONFLICT : HttpStatus.BAD_REQUEST,
            ex.getMessage() == null ? "Invalid request" : ex.getMessage());
    detail.setProperty("requestId", UUID.randomUUID().toString());
    return detail;
  }
}

@RestController
class CommonApi {
  final Bus b;
  final AtomicInteger pending;

  CommonApi(Bus b) {
    this.b = b;
    pending = b.metrics.gauge("nexus.pending", new AtomicInteger());
  }

  @Scheduled(fixedDelay = 5000)
  void sample() {
    pending.set(
        b.db.queryForObject("select count(*) from outbox where sent is null", Integer.class));
  }

  @GetMapping("/internal/history/{id}")
  List<ObjectNode> history(@PathVariable UUID id) {
    return b
        .db
        .queryForList("select body::text from events where oid=? order by seq", String.class, id)
        .stream()
        .map(Json::read)
        .toList();
  }

  @PostMapping("/internal/faults")
  ObjectNode fault(
      @RequestBody ObjectNode body,
      @RequestHeader("Idempotency-Key") String key,
      JwtAuthenticationToken auth) {
    if (!b.demo
        || auth.getAuthorities().stream().noneMatch(a -> a.getAuthority().equals("SCOPE_admin")))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    return b.once(
        auth.getName(),
        "fault",
        key,
        body,
        () -> {
          String hook = body.path("hook").asText();
          int delay = body.path("delayMs").asInt();
          require(
              hook.equals("BEFORE")
                  || Set.of("MID_DEBIT", "AFTER_DEBIT_COMMIT").contains(hook)
                      && b.role.equals("payment"),
              "Invalid hook");
          require(
              delay >= 0 && delay <= 10000 && (hook.equals("BEFORE") || delay == 0),
              "Delay out of bounds");
          b.lock("fault");
          if (b.db.queryForObject(
                  "select count(*) from faults where used is null and expires>now()", Integer.class)
              > 0) throw new Conflict("Fault already armed");
          UUID id = UUID.randomUUID();
          b.db.update(
              "insert into faults(id,hook,delay_ms,expires) values(?,?,?,now()+interval '30"
                  + " seconds')",
              id,
              hook,
              delay);
          return obj(
              "actionId",
              id,
              "status",
              "ARMED",
              "bootId",
              b.boot,
              "target",
              b.role,
              "ttlSeconds",
              30);
        });
  }
}

@RestController
@ConditionalOnProperty(name = "role", havingValue = "order")
class OrderApi {
  final Orders orders;
  final Bus b;

  OrderApi(Orders orders, Bus b) {
    this.orders = orders;
    this.b = b;
  }

  @GetMapping("/v1/products")
  Object products() {
    return b.db.queryForList("select * from product order by price");
  }

  @PostMapping("/v1/orders")
  ResponseEntity<ObjectNode> checkout(
      @RequestBody ObjectNode body,
      @RequestHeader("Idempotency-Key") String key,
      JwtAuthenticationToken token) {
    var result =
        b.metrics
            .timer("nexus.accept")
            .record(
                () ->
                    b.once(
                        token.getName(),
                        "checkout",
                        key,
                        body,
                        () -> orders.checkout(token.getName(), body)));
    return ResponseEntity.accepted()
        .location(java.net.URI.create("/v1/orders/" + result.path("orderId").asText()))
        .eTag(result.path("version").asText())
        .body(result);
  }

  @GetMapping("/v1/orders")
  Object list(JwtAuthenticationToken token) {
    return b
        .db
        .queryForList(
            "select data::text from orders where actor=? order by created desc limit 100",
            String.class,
            token.getName())
        .stream()
        .map(Json::read)
        .toList();
  }

  @GetMapping("/v1/orders/{id}")
  ResponseEntity<ObjectNode> get(@PathVariable UUID id, JwtAuthenticationToken token) {
    var s = orders.get(id, token.getName());
    return ResponseEntity.ok().eTag(s.path("version").asText()).body(s);
  }

  @PostMapping("/v1/orders/{id}/{action:cancel|resume}")
  @ResponseStatus(HttpStatus.ACCEPTED)
  ObjectNode change(
      @PathVariable UUID id,
      @PathVariable String action,
      @RequestHeader("Idempotency-Key") String key,
      @RequestHeader("If-Match") String etag,
      @RequestBody ObjectNode data,
      JwtAuthenticationToken token) {
    return b.once(
        token.getName(),
        action + id,
        key,
        obj("etag", etag, "data", data),
        () -> {
          b.lock(id.toString());
          var s = orders.get(id, token.getName());
          if (!etag.equals("\"" + s.path("version").asText() + "\""))
            throw new ResponseStatusException(HttpStatus.PRECONDITION_FAILED);
          String state = s.path("state").asText();
          if (action.equals("cancel")) {
            if (!Set.of("RESERVING", "DEBITING").contains(state))
              throw new Conflict("Cancellation closed");
            return orders.transition(s, "Cancel", data, UUID.randomUUID());
          }
          require(!data.path("ticket").asText().isBlank(), "Ticket required");
          if (!state.equals("REVIEW")) throw new Conflict("No pending review");
          return orders.transition(s, "Resume", data, UUID.randomUUID());
        });
  }
}

@RestController
@ConditionalOnProperty(name = "role", havingValue = "inventory")
class StockApi {
  final Bus b;

  StockApi(Bus b) {
    this.b = b;
  }

  @GetMapping("/v1/stock")
  Object stock() {
    return b.db.queryForList("select *,supplied-held-allocated free from stock order by sku");
  }

  @GetMapping("/v1/stock/{sku}")
  Object stock(@PathVariable String sku) {
    return b.db.queryForList("select *,supplied-held-allocated free from stock where sku=?", sku);
  }

  @GetMapping("/v1/reservations/{id}")
  Object reservation(@PathVariable UUID id) {
    return b.db.queryForList("select state,lines::text from reservation where oid=?", id);
  }
}

@RestController
@ConditionalOnProperty(name = "role", havingValue = "notification")
class ReceiptApi {
  final Bus b;

  ReceiptApi(Bus b) {
    this.b = b;
  }

  @GetMapping("/v1/receipts")
  Object receipts(JwtAuthenticationToken token) {
    return b.db.queryForList(
        "select * from receipt where actor=? order by created desc limit 100", token.getName());
  }
}

@RestController
@ConditionalOnProperty(name = "role", havingValue = "payment")
class MoneyApi {
  final Bus b;
  final AtomicInteger errors;

  MoneyApi(Bus b) {
    this.b = b;
    errors = b.metrics.gauge("nexus.audit.errors", new AtomicInteger());
  }

  @GetMapping("/v1/wallets/{id}")
  Object wallet(@PathVariable String id, JwtAuthenticationToken token) {
    if (!id.equals(token.getName())) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    return obj(
        "walletId",
        id,
        "currency",
        "USD",
        "balanceMinor",
        b.db.queryForObject("select balance from account where id=?", Long.class, id).toString());
  }

  @GetMapping("/v1/ledger/orders/{id}")
  Object entries(@PathVariable UUID id) {
    return b.db.queryForList(
        "select kind,t.id,account,delta from ledger_tx t join entry on t.id=tx where oid=? order by"
            + " kind,delta",
        id);
  }

  @Scheduled(fixedDelay = 60000)
  void auditJob() {
    audit();
  }

  @GetMapping("/v1/audit")
  Object audit() {
    var counts =
        b.db.queryForMap(
            """
select (select count(*) from (select a.id from account a left join entry e on a.id=e.account
   group by a.id having a.balance<>coalesce(sum(delta),0)) d) as drift,
   (select count(*) from (select t.id from ledger_tx t left join entry e on t.id=e.tx
   group by t.id having count(e.tx)<>2 or sum(delta)<>0 or max(delta)<>t.amount) x) as invalid,
   (select coalesce(sum(delta),0) from entry) as imbalance
""");
    errors.set(counts.values().stream().mapToInt(x -> ((Number) x).longValue() != 0 ? 1 : 0).sum());
    return counts;
  }
}
