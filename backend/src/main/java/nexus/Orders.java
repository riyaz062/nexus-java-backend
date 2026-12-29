package nexus;

import static nexus.Json.*;

import com.fasterxml.jackson.databind.node.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
class Orders {
  final Bus b;

  Orders(Bus b) {
    this.b = b;
  }

  ObjectNode get(UUID id, String actor) {
    var rows = b.db.queryForList("select data::text from orders where id=?", String.class, id);
    if (rows.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    var s = read(rows.getFirst());
    if (actor != null && !actor.equals(s.path("actor").asText()))
      throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    return s;
  }

  ObjectNode checkout(String actor, ObjectNode input) {
    var checkout = uid(input, "checkoutId");
    b.lock(actor + checkout);
    var found =
        b.db.queryForList(
            "select data::text from orders where actor=? and checkout=?",
            String.class,
            actor,
            checkout);
    if (!found.isEmpty()) {
      var existing = read(found.getFirst());
      if (!existing.path("intent").equals(input)) throw new Conflict("CHECKOUT_REUSED");
      return existing;
    }
    require(
        input.path("currency").asText().equals("USD")
            && actor.equals(input.path("walletId").asText()),
        "Invalid wallet or currency");
    var lines = input.path("lines");
    require(lines.isArray() && lines.size() > 0 && lines.size() <= 20, "Expected 1–20 lines");
    var priced = mapper.createArrayNode();
    var skus = new HashSet<String>();
    long total = 0;
    for (var line : lines) {
      String sku = line.path("sku").asText();
      int qty = line.path("qty").asInt();
      require(
          skus.add(sku) && line.path("qty").isInt() && qty >= 1 && qty <= 100,
          "Invalid order line");
      var prices = b.db.queryForList("select price from product where sku=?", Long.class, sku);
      require(!prices.isEmpty(), "Unknown SKU");
      long price = prices.getFirst();
      total = Math.addExact(total, Math.multiplyExact(price, qty));
      priced.add(obj("sku", sku, "qty", qty, "unitMinor", Long.toString(price)));
    }
    var s =
        obj(
            "orderId",
            UUID.randomUUID(),
            "actor",
            actor,
            "checkoutId",
            checkout,
            "intent",
            input,
            "currency",
            "USD",
            "lines",
            priced,
            "totalMinor",
            Long.toString(total),
            "createdAt",
            Instant.now().toString());
    return transition(s, "Checkout", input, UUID.randomUUID());
  }

  void result(ObjectNode m) {
    var s = get(uid(m, "orderId"), null);
    var commands =
        b.db.queryForList(
            "select body->'payload'->'command' from events where oid=? and"
                + " body->'payload'->'command'->>'messageId'=?",
            String.class,
            uid(m, "orderId"),
            m.path("causeId").asText());
    require(commands.size() == 1, "Missing command");
    String op = read(commands.getFirst()).path("type").asText();
    String input = m.path("type").asText();
    require(
        switch (op) {
          case "ReserveStock" ->
              Set.of("StockReserved", "StockRejected", "InventoryConflict").contains(input);
          case "AllocateStock" ->
              Set.of("StockAllocated", "AllocationRejected", "InventoryConflict").contains(input);
          case "ReleaseStock" -> Set.of("StockReleased", "InventoryConflict").contains(input);
          case "DebitWallet" ->
              Set.of("WalletDebited", "DebitDeclined", "PaymentConflict").contains(input);
          case "ReverseDebit" -> Set.of("DebitReversed", "PaymentConflict").contains(input);
          default -> false;
        },
        "Unexpected result");
    if (input.equals("WalletDebited"))
      require(s.get("totalMinor").equals(m.at("/payload/amountMinor")), "Debit mismatch");
    transition(s, input, (ObjectNode) m.get("payload"), uid(m, "messageId"));
  }

  ObjectNode transition(ObjectNode prior, String input, ObjectNode payload, UUID cause) {
    var s = prior.deepCopy();
    String from = prior.path("state").asText("NEW");
    var d = Saga.decide(s, input, payload.path("code").asText(input));
    UUID id = uid(s, "orderId");
    long version = prior.path("version").asLong() + 1;
    s.put("version", version).put("state", d.state());
    var clock = b.db.queryForObject("select clock_timestamp()", Timestamp.class).toInstant();
    boolean late = d.event().equals("LateResultObserved");
    if (!late) {
      int attempt = d.event().equals("StepRetried") ? s.path("attempt").asInt() + 1 : 0;
      s.put("attempt", attempt);
      if (d.event().equals("ReviewRequired")) s.put("resumeState", from);
      if (d.event().equals("CancellationStarted")) s.put("reason", d.reason());
      if (input.equals("StockReserved")) s.set("freeAfterHold", payload.path("free"));
      if (input.equals("WalletDebited")) {
        s.set("debitTx", payload.path("txId"));
        s.set("walletAfterMinor", payload.path("balanceAfterMinor"));
      }
      if (input.equals("DebitReversed")) s.set("reversal", payload);
      s.remove(List.of("dueAt", "pending"));
      if (d.command() != null) {
        int seconds =
            switch (d.state()) {
              case "DEBITING" -> b.demo ? 35 : 5;
              case "REVERSING" -> 5;
              default -> 3;
            };
        s.put("pending", d.command())
            .put("dueAt", clock.plusSeconds(Math.min(60, seconds << attempt)).toString());
      }
    }
    var details =
        obj(
            "from",
            from,
            "to",
            d.state(),
            "inputType",
            input,
            "inputPayload",
            payload,
            "snapshot",
            s);
    var event = b.message(id, version, d.event(), cause, details);
    if (!late && d.command() != null) {
      boolean money = d.command().endsWith("Wallet") || d.command().equals("ReverseDebit");
      var args =
          money
              ? obj(
                  "walletId", s.get("actor"), "currency", "USD", "amountMinor", s.get("totalMinor"))
              : obj("lines", s.get("lines"));
      var cmd = b.message(id, version, d.command(), uid(event, "messageId"), args);
      ((ObjectNode) event.path("payload")).set("command", cmd);
      b.send(money ? Bus.PC : Bus.IC, cmd);
    }
    b.save(event);
    b.send(Bus.OE, event);
    Timestamp due = s.has("dueAt") ? Timestamp.from(Instant.parse(s.path("dueAt").asText())) : null;
    int count =
        b.db.update(
            """
insert into orders(id,actor,checkout,state,data,version,due) values(?,?,?,?,?::jsonb,?,?)
on conflict(id) do update set state=excluded.state,data=excluded.data,version=excluded.version,due=excluded.due
where orders.version=excluded.version-1
""",
            id,
            s.path("actor").asText(),
            uid(s, "checkoutId"),
            d.state(),
            s.toString(),
            version,
            due);
    if (count != 1) throw new Conflict("VERSION_CONFLICT");
    b.metrics.counter("nexus.transitions", "event", d.event()).increment();
    if (Set.of("OrderConfirmed", "OrderCancelled").contains(d.event()))
      b.metrics
          .timer("nexus.finality")
          .record(Duration.between(Instant.parse(s.path("createdAt").asText()), clock));
    return s;
  }

  @Scheduled(fixedDelay = 300)
  void timers() {
    if (!b.role.equals("order")) return;
    for (UUID id :
        b.db.queryForList(
            "select id from orders where due<=now() order by due limit 50", UUID.class)) {
      b.tx.executeWithoutResult(
          t -> {
            b.lock(id.toString());
            var rows =
                b.db.queryForList(
                    "select data::text from orders where id=? and due<=clock_timestamp()",
                    String.class,
                    id);
            if (rows.isEmpty()) return;
            var latest =
                read(
                    b.db.queryForObject(
                        "select body::text from events where oid=? order by seq desc limit 1",
                        String.class,
                        id));
            b.traced(
                latest,
                () ->
                    transition(
                        read(rows.getFirst()),
                        "Timeout",
                        obj("code", "TIMEOUT"),
                        UUID.randomUUID()));
          });
    }
  }
}
