package nexus;

import static nexus.Json.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;

@Testcontainers
class PostgresTest {
  @Container
  static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

  Bus bus;
  Participants worker;
  JdbcTemplate db;

  void init(String role) {
    var source =
        new DriverManagerDataSource(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    var schema = "test" + UUID.randomUUID().toString().replace("-", "");
    Flyway.configure()
        .dataSource(source)
        .schemas(schema)
        .locations("classpath:db/common", "classpath:db/" + role)
        .load()
        .migrate();
    source.setSchema(schema);
    db = new JdbcTemplate(source);
    bus =
        new Bus(
            db,
            new TransactionTemplate(new DataSourceTransactionManager(source)),
            role,
            null,
            new SimpleMeterRegistry(),
            OpenTelemetry.noop());
    var redis = mock(StringRedisTemplate.class);
    when(redis.opsForValue()).thenThrow(new IllegalStateException("Redis offline"));
    worker = new Participants(bus, redis);
  }

  void race(List<UUID> ids, Consumer<UUID> op) throws Exception {
    var gate = new CountDownLatch(1);
    try (var pool = Executors.newFixedThreadPool(12)) {
      var jobs =
          ids.stream()
              .map(
                  id ->
                      pool.submit(
                          () -> {
                            gate.await();
                            bus.tx.executeWithoutResult(
                                t -> {
                                  bus.lock(id.toString());
                                  op.accept(id);
                                });
                            return true;
                          }))
              .toList();
      gate.countDown();
      for (var job : jobs) assertTrue(job.get(45, TimeUnit.SECONDS));
    }
  }

  List<UUID> ids() {
    return java.util.stream.Stream.generate(UUID::randomUUID).limit(32).toList();
  }

  void pay(UUID id, String op) {
    worker.payment(
        bus.message(
            id,
            1,
            op,
            UUID.randomUUID(),
            obj("walletId", "demo", "currency", "USD", "amountMinor", "100000")));
  }

  void stock(UUID id, String op) {
    worker.inventory(
        bus.message(
            id, 1, op, UUID.randomUUID(), obj("lines", List.of(obj("sku", "BLUE", "qty", 1)))));
  }

  @Test
  void noOversellWhenRedisIsOffline() throws Exception {
    init("inventory");
    db.update("update stock set supplied=5 where sku='BLUE'");
    var ids = ids();
    race(ids, id -> stock(id, "ReserveStock"));
    race(ids, id -> stock(id, "ReserveStock"));
    assertEquals(5, db.queryForObject("select held from stock where sku='BLUE'", Integer.class));
    assertEquals(
        5, db.queryForObject("select count(*) from reservation where state='HELD'", Integer.class));
    race(ids, id -> stock(id, "ReleaseStock"));
    race(ids, id -> stock(id, "ReserveStock"));
    assertEquals(0, db.queryForObject("select held from stock where sku='BLUE'", Integer.class));
  }

  @Test
  void noDoubleSpendAndRefundIsUnique() throws Exception {
    init("payment");
    var ids = ids();
    race(ids, id -> pay(id, "DebitWallet"));
    race(ids, id -> pay(id, "DebitWallet"));
    assertEquals(0, db.queryForObject("select balance from account where id='demo'", Long.class));
    assertEquals(
        5, db.queryForObject("select count(*) from ledger_tx where kind='DEBIT'", Integer.class));
    var duplicates = new ArrayList<>(ids);
    duplicates.addAll(ids);
    race(duplicates, id -> pay(id, "ReverseDebit"));
    assertEquals(
        500000, db.queryForObject("select balance from account where id='demo'", Long.class));
    assertEquals(
        5, db.queryForObject("select count(*) from ledger_tx where kind='REFUND'", Integer.class));
    assertEquals(0, db.queryForObject("select sum(delta) from entry", Long.class));
    var fenced = UUID.randomUUID();
    race(List.of(fenced), id -> pay(id, "ReverseDebit"));
    race(List.of(fenced), id -> pay(id, "DebitWallet"));
    assertEquals(
        "VOIDED", db.queryForObject("select state from payment where oid=?", String.class, fenced));
  }

  @Test
  void abortedDebitRollsBackWithOutboxAndCanBeRedelivered() throws Exception {
    init("payment");
    var id = UUID.randomUUID();
    bus.tx.executeWithoutResult(
        t -> {
          pay(id, "DebitWallet");
          t.setRollbackOnly();
        });
    for (String table : List.of("payment", "outbox", "events")) {
      assertEquals(0, db.queryForObject("select count(*) from " + table, Integer.class));
    }
    assertEquals(
        500000, db.queryForObject("select balance from account where id='demo'", Long.class));
    race(List.of(id), order -> pay(order, "DebitWallet"));
    assertEquals(
        400000, db.queryForObject("select balance from account where id='demo'", Long.class));
    assertEquals(1, db.queryForObject("select count(*) from outbox", Integer.class));
  }

  @Test
  void deferredLedgerConstraintAndImmutableHistory() {
    init("payment");
    assertThrows(
        org.springframework.dao.DataAccessException.class,
        () ->
            db.update(
                "insert into ledger_tx(id,oid,kind,amount)"
                    + " values(gen_random_uuid(),gen_random_uuid(),'DEBIT',100)"));
    assertThrows(
        org.springframework.dao.DataAccessException.class,
        () -> db.update("update entry set delta=1"));
    assertThrows(
        org.springframework.dao.DataAccessException.class, () -> db.update("delete from events"));
  }
}
