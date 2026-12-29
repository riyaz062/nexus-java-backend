package nexus;

import static nexus.Json.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;

final class Saga {
  static final Map<String, String> operations =
      Map.of(
          "RESERVING",
          "ReserveStock",
          "DEBITING",
          "DebitWallet",
          "ALLOCATING",
          "AllocateStock",
          "REVERSING",
          "ReverseDebit",
          "RELEASING",
          "ReleaseStock");

  record Decision(String state, String event, String reason) {
    String command() {
      return operations.get(state);
    }
  }

  static Decision decide(ObjectNode s, String input, String reason) {
    String state = s.path("state").asText("NEW");
    if (state.equals("NEW") && input.equals("Checkout"))
      return new Decision("RESERVING", "OrderAccepted", "");
    if (input.equals("Resume") && state.equals("REVIEW"))
      return new Decision(s.get("resumeState").asText(), "ReviewResumed", reason);
    boolean cancel = input.equals("Cancel") || input.equals("Timeout");
    if (state.equals("RESERVING")) {
      if (input.equals("StockReserved")) return new Decision("DEBITING", "ReservationAccepted", "");
      if (cancel || input.equals("StockRejected"))
        return new Decision("RELEASING", "CancellationStarted", reason);
    }
    if (state.equals("DEBITING")) {
      if (input.equals("WalletDebited")) return new Decision("ALLOCATING", "DebitAccepted", "");
      if (cancel || input.equals("DebitDeclined"))
        return new Decision("REVERSING", "CancellationStarted", reason);
    }
    if (state.equals("ALLOCATING")) {
      if (input.equals("StockAllocated")) return new Decision("CONFIRMED", "OrderConfirmed", "");
      if (input.equals("AllocationRejected") && reason.equals("SEALED_UNALLOCATED"))
        return new Decision("REVERSING", "CancellationStarted", reason);
    }
    if (state.equals("REVERSING") && input.equals("DebitReversed"))
      return new Decision("RELEASING", "ReversalAccepted", reason);
    if (state.equals("RELEASING") && input.equals("StockReleased"))
      return new Decision("CANCELLED", "OrderCancelled", reason);
    if (operations.containsKey(state)) {
      if (input.equals("Timeout") && s.path("attempt").asInt() < 5)
        return new Decision(state, "StepRetried", reason);
      if (input.equals("Timeout") || input.endsWith("Conflict"))
        return new Decision("REVIEW", "ReviewRequired", reason);
    }
    return new Decision(state, "LateResultObserved", reason);
  }

  static ObjectNode evolve(ObjectNode previous, ObjectNode event) {
    var payload = event.path("payload");
    require(event.path("seq").asLong() == previous.path("version").asLong() + 1, "Sequence gap");
    require(
        previous.path("state").asText("NEW").equals(payload.path("from").asText()),
        "State mismatch");
    return ((ObjectNode) payload.get("snapshot")).deepCopy();
  }
}
