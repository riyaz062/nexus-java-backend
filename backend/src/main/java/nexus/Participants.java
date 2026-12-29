package nexus;

import static nexus.Json.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.util.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
class Participants {
  final Bus b;
  final StringRedisTemplate redis;
  final CircuitBreaker breaker = CircuitBreaker.ofDefaults("reservation-redis");

  Participants(Bus b, StringRedisTemplate redis) {
    this.b = b;
    this.redis = redis;
  }

  void lease(String sku) {
    String key = "nx:lease:" + sku, token = UUID.randomUUID().toString();
    try {
      boolean acquired =
          breaker.executeSupplier(
              () ->
                  Boolean.TRUE.equals(
                      redis
                          .opsForValue()
                          .setIfAbsent(key, token, java.time.Duration.ofMillis(1500))));
      if (!acquired) {
        b.metrics.counter("nexus.lease.busy").increment();
        return;
      }
      TransactionSynchronizationManager.registerSynchronization(
          new TransactionSynchronization() {
            public void afterCompletion(int status) {
              try {
                redis.execute(
                    new DefaultRedisScript<Long>(
                        "if redis.call('get',KEYS[1])==ARGV[1] then return"
                            + " redis.call('del',KEYS[1]) else return 0 end",
                        Long.class),
                    List.of(key),
                    token);
              } catch (RuntimeException ignored) {
                /* short TTL */
              }
            }
          });
    } catch (RuntimeException unavailable) {
      b.metrics.counter("nexus.lease.fallback").increment();
    }
  }

  void inventory(ObjectNode m) {
    UUID id = uid(m, "orderId");
    var rows = b.db.queryForList("select state,lines::text from reservation where oid=?", id);
    String state = rows.isEmpty() ? "ABSENT" : (String) rows.getFirst().get("state");
    JsonNode lines = m.at("/payload/lines");
    var quantities = new TreeMap<String, Integer>();
    require(lines.isArray() && !lines.isEmpty(), "Missing lines");
    for (var line : lines) {
      int qty = line.path("qty").asInt();
      require(
          qty > 0 && qty <= 100 && quantities.put(line.get("sku").asText(), qty) == null,
          "Invalid quantity");
    }
    if (!rows.isEmpty()
        && !read("{\"lines\":" + rows.getFirst().get("lines") + "}").get("lines").equals(lines)) {
      b.reply(m, Bus.IE, "InventoryConflict", obj("code", "LINES_MISMATCH"));
      return;
    }
    String answer;
    var data = obj("lines", lines);
    switch (m.get("type").asText()) {
      case "ReserveStock" -> {
        if (state.equals("ABSENT")) {
          quantities.keySet().forEach(this::lease);
          var versions = new HashMap<String, Long>();
          boolean available = true;
          for (var item : quantities.entrySet()) {
            var stock =
                b.db.queryForList(
                    "select version,supplied-held-allocated free from stock where sku=? for update",
                    item.getKey());
            if (stock.isEmpty() || (int) stock.getFirst().get("free") < item.getValue()) {
              available = false;
              break;
            }
            versions.put(item.getKey(), (Long) stock.getFirst().get("version"));
          }
          if (available)
            quantities.forEach(
                (sku, q) -> {
                  int n =
                      b.db.update(
                          "update stock set held=held+?,version=version+1 where sku=? and version=?"
                              + " and supplied-held-allocated>=?",
                          q,
                          sku,
                          versions.get(sku),
                          q);
                  if (n != 1) throw new IllegalStateException("Stock changed");
                });
          state = available ? "HELD" : "REJECTED";
        }
        boolean ok = state.equals("HELD") || state.equals("ALLOCATED");
        answer = ok ? "StockReserved" : "StockRejected";
        if (!ok) data.put("code", state.equals("RELEASED") ? "FENCED" : "OUT_OF_STOCK");
        var free = obj();
        if (ok)
          quantities
              .keySet()
              .forEach(
                  sku ->
                      free.put(
                          sku,
                          b.db
                              .queryForObject(
                                  "select supplied-held-allocated from stock where sku=?",
                                  Integer.class,
                                  sku)
                              .intValue()));
        data.set("free", free);
      }
      case "AllocateStock", "ReleaseStock" -> {
        boolean allocate = m.get("type").asText().equals("AllocateStock");
        if (state.equals("HELD")) {
          quantities.forEach(
              (sku, q) ->
                  b.db.update(
                      "update stock set held=held-?,allocated=allocated+?,version=version+1 where"
                          + " sku=?",
                      q,
                      allocate ? q : 0,
                      sku));
          state = allocate ? "ALLOCATED" : "RELEASED";
        }
        if (allocate) {
          if (state.equals("ALLOCATED")) answer = "StockAllocated";
          else if (Set.of("REJECTED", "RELEASED").contains(state)) {
            answer = "AllocationRejected";
            data.put("code", "SEALED_UNALLOCATED");
          } else answer = "InventoryConflict";
        } else if (state.equals("ALLOCATED")) answer = "InventoryConflict";
        else {
          state = "RELEASED";
          answer = "StockReleased";
        }
      }
      default -> throw new IllegalArgumentException("Unknown stock operation");
    }
    b.db.update(
        "insert into reservation values(?,?,?::jsonb) on conflict(oid) do update set"
            + " state=excluded.state",
        id,
        state,
        lines.toString());
    b.reply(m, Bus.IE, answer, data);
  }

  UUID post(UUID oid, String kind, String from, String to, long amount, UUID reverses) {
    UUID id = UUID.randomUUID();
    b.db.update("insert into ledger_tx values(?,?,?,?,?)", id, oid, kind, amount, reverses);
    if (b.db.update(
            "update account set balance=balance-? where id=? and balance>=?", amount, from, amount)
        != 1) throw new IllegalStateException("Insufficient balance");
    if (b.db.update("update account set balance=balance+? where id=?", amount, to) != 1)
      throw new IllegalStateException("No destination");
    b.db.update("insert into entry values(?,?,?),(?,?,?)", id, from, -amount, id, to, amount);
    return id;
  }

  boolean payment(ObjectNode m) {
    UUID oid = uid(m, "orderId");
    String wallet = m.at("/payload/walletId").asText(), escrow = "escrow:" + oid;
    long amount = m.at("/payload/amountMinor").asLong();
    require(
        wallet.equals("demo") && amount > 0 && m.at("/payload/currency").asText().equals("USD"),
        "Invalid transfer");
    var rows = b.db.queryForList("select * from payment where oid=?", oid);
    Map<String, Object> row = rows.isEmpty() ? Map.of() : rows.getFirst();
    String state = (String) row.getOrDefault("state", "ABSENT");
    if (!row.isEmpty()
        && ((long) row.get("amount") != amount || !wallet.equals(row.get("wallet")))) {
      b.reply(m, Bus.PE, "PaymentConflict", obj("code", "ARGUMENT_MISMATCH"));
      return false;
    }
    UUID debit = (UUID) row.get("debit"), refund = (UUID) row.get("refund");
    long balance =
        b.db.queryForObject(
            "select balance from account where id=? for update", Long.class, wallet);
    Long after = (Long) row.get("after_balance");
    String answer;
    boolean crash = false;
    var data = obj("amountMinor", Long.toString(amount), "walletId", wallet, "currency", "USD");
    switch (m.path("type").asText()) {
      case "DebitWallet" -> {
        if (state.equals("ABSENT")) {
          if (balance < amount) state = "DECLINED";
          else {
            b.db.update("insert into account(id) values(?)", escrow);
            debit = post(oid, "DEBIT", wallet, escrow, amount, null);
            if (b.demo) {
              // Consume the hook independently so rollback cannot arm a crash loop.
              var control = new org.springframework.transaction.support.TransactionTemplate(
                  b.tx.getTransactionManager());
              control.setPropagationBehavior(
                  org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
              if (Boolean.TRUE.equals(control.execute(t -> !b.fault("MID_DEBIT").isEmpty()))) {
                Runtime.getRuntime().halt(18);
              }
            }
            after = balance - amount;
            state = "DEBITED";
            crash = !b.fault("AFTER_DEBIT_COMMIT").isEmpty();
          }
        }
        if (state.equals("DEBITED")) {
          answer = "WalletDebited";
          data.put("txId", debit.toString()).put("balanceAfterMinor", after.toString());
        } else {
          answer = "DebitDeclined";
          data.put("code", state.equals("DECLINED") ? "INSUFFICIENT_FUNDS" : "FENCED");
        }
      }
      case "ReverseDebit" -> {
        if (state.equals("DEBITED")) {
          refund = post(oid, "REFUND", escrow, wallet, amount, debit);
          state = "REFUNDED";
        } else if (!state.equals("REFUNDED")) state = "VOIDED";
        answer = "DebitReversed";
        data.put("outcome", state);
        if (refund != null) data.put("refundTxId", refund.toString());
      }
      default -> throw new IllegalArgumentException("Unknown payment operation");
    }
    b.db.update(
        """
        insert into payment values(?,?,?,?,?,?,?) on conflict(oid) do update set
        state=excluded.state,refund=excluded.refund
        """,
        oid,
        state,
        amount,
        wallet,
        debit,
        refund,
        after);
    b.reply(m, Bus.PE, answer, data);
    return crash;
  }

  void notifyOrder(ObjectNode m) {
    if (!Set.of("OrderConfirmed", "OrderCancelled").contains(m.path("type").asText())) return;
    UUID oid = uid(m, "orderId");
    String state = m.at("/payload/to").asText();
    if (b.db.update(
            "insert into receipt(oid,actor,outcome) values(?,?,?) on conflict do nothing",
            oid,
            m.at("/payload/snapshot/actor").asText(),
            state)
        == 1) b.reply(m, Bus.NE, "ReceiptCreated", obj("outcome", state, "receiptId", oid));
  }
}
