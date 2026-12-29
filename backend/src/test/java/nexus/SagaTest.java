package nexus;

import static nexus.Json.*;
import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class SagaTest {
  @Test
  void cannotRefundAnUncertainAllocation() {
    var s = obj("state", "ALLOCATING");
    for (int n = 0; n < 5; n++) {
      s.put("attempt", n);
      assertEquals("AllocateStock", Saga.decide(s, "Timeout", "").command());
    }
    assertEquals("REVIEW", Saga.decide(s.put("attempt", 5), "Timeout", "").state());
    assertNotEquals("REVERSING", Saga.decide(s, "AllocationRejected", "").state());
    assertEquals(
        "ReverseDebit", Saga.decide(s, "AllocationRejected", "SEALED_UNALLOCATED").command());
  }

  @Test
  void lateSuccessCannotReopenCancellation() {
    for (String step : new String[] {"REVERSING", "RELEASING", "CANCELLED", "CONFIRMED"})
      assertEquals(step, Saga.decide(obj("state", step), "WalletDebited", "").state());
  }

  @Test
  void replayRejectsGaps() {
    assertThrows(IllegalArgumentException.class, () -> Saga.evolve(obj(), obj("seq", 2)));
  }

  @Test
  void counterfactualIsRepeatableAndDoesNotMutateInput() {
    var s =
        read(
            """
{"state":"DEBITING","totalMinor":"2500","lines":[{"sku":"BLUE","qty":2}],"freeAfterHold":{"BLUE":1}}
""");
    var copy = s.deepCopy();
    var request = obj("fault", "COMMIT_DROP_REPLY", "walletBeforeMinor", 5000);
    var out = Simulation.run(s, request);
    assertEquals(out, Simulation.run(s, request));
    assertEquals(copy, s);
    assertEquals("CANCELLED", out.get("state").asText());
    assertEquals(5000, out.get("walletMinor").asInt());
    assertEquals(3, out.at("/free/BLUE").asInt());
    assertEquals(
        "CONFIRMED", Simulation.run(s, request.put("fault", "NONE")).path("state").asText());
  }
}
