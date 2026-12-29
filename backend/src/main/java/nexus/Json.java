package nexus;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.util.UUID;

final class Json {
  static final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();

  static ObjectNode obj(Object... pairs) {
    var n = mapper.createObjectNode();
    for (int i = 0; i < pairs.length; i += 2)
      n.set((String) pairs[i], mapper.valueToTree(pairs[i + 1]));
    return n;
  }

  static ObjectNode read(String s) {
    try {
      return (ObjectNode) mapper.readTree(s);
    } catch (Exception e) {
      throw new IllegalArgumentException("Invalid JSON object", e);
    }
  }

  static UUID uid(JsonNode n, String field) {
    return UUID.fromString(n.path(field).asText());
  }

  static void require(boolean ok, String msg) {
    if (!ok) throw new IllegalArgumentException(msg);
  }
}
