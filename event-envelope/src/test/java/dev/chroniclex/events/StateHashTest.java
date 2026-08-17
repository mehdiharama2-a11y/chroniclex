package dev.chroniclex.events;

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class StateHashTest {
  @Test void javaProjectionMatchesSharedContractHash() throws Exception {
    String state = Files.readString(Path.of("../contracts/fixtures/payment-state-v1.json")).trim();
    String expected = Files.readString(Path.of("../contracts/fixtures/payment-state-v1.sha256")).trim();
    assertThat(StateHash.sha256(state)).isEqualTo(expected);
  }
}
