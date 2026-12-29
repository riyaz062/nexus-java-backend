package nexus;

import static nexus.Json.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

final class Simulation {
  static ObjectNode run(ObjectNode fork, ObjectNode request) {
    var state = fork.deepCopy();
    String fault = request.path("fault").asText();
    require("DEBITING".equals(state.path("state").asText()), "Fork after StockReserved");
    require(
        Set.of("COMMIT_DROP_REPLY", "REJECT", "DROP_BEFORE_COMMIT", "NONE").contains(fault),
        "Unsupported fault");
    long amount = state.path("totalMinor").asLong();
    long wallet = request.path("walletBeforeMinor").asLong(-1);
    require(wallet >= 0, "Specify starting balance");
    if (!fault.equals("REJECT")) require(wallet >= amount, "Insufficient assumed balance");
    var free = ((ObjectNode) state.get("freeAfterHold")).deepCopy();
    var steps = mapper.createArrayNode();
    boolean paid = false;
    long elapsed = 0;
    for (int i = 0; i < 8; i++) {
      String op = Saga.operations.get(state.path("state").asText());
      if (op == null) break;
      String input;
      switch (op) {
        case "DebitWallet" -> {
          paid = fault.equals("NONE") || fault.equals("COMMIT_DROP_REPLY");
          if (paid) wallet -= amount;
          input =
              switch (fault) {
                case "NONE" -> "WalletDebited";
                case "REJECT" -> "DebitDeclined";
                default -> "Timeout";
              };
          if (input.equals("Timeout")) elapsed += request.path("timeoutMs").asLong(35000);
        }
        case "ReverseDebit" -> {
          if (paid) wallet += amount;
          paid = false;
          input = "DebitReversed";
        }
        case "ReleaseStock" -> {
          for (var line : state.get("lines")) {
            String sku = line.get("sku").asText();
            free.put(sku, free.get(sku).asInt() + line.get("qty").asInt());
          }
          input = "StockReleased";
        }
        case "AllocateStock" -> input = "StockAllocated";
        default -> throw new IllegalArgumentException("Invalid fork");
      }
      var d = Saga.decide(state, input, fault);
      state.put("state", d.state());
      steps.add(
          obj(
              "command",
              op,
              "input",
              input,
              "event",
              d.event(),
              "state",
              d.state(),
              "atMs",
              elapsed,
              "walletMinor",
              String.valueOf(wallet)));
    }
    return obj(
        "state",
        state.get("state"),
        "steps",
        steps,
        "free",
        free,
        "walletMinor",
        String.valueOf(wallet),
        "netChargeMinor",
        paid ? String.valueOf(amount) : "0",
        "assumptions",
        request);
  }
}
