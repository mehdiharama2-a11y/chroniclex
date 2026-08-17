package dev.chroniclex.events;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

public final class StateHash {
  private static final ObjectMapper CANONICAL = new ObjectMapper()
      .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
      .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
  private StateHash() {}

  public static String sha256(String json) {
    try {
      byte[] canonical = CANONICAL.writeValueAsBytes(CANONICAL.readTree(json));
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical));
    } catch (Exception error) { throw new IllegalArgumentException("Invalid canonical state", error); }
  }
}
