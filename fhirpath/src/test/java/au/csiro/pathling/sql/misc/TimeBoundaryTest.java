/*
 * Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
 * Organisation (CSIRO) ABN 41 687 119 230.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package au.csiro.pathling.sql.misc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests that the time boundary functions give null for a text that is not a time, and do not throw,
 * so that an invalid time compares as empty (FR-011).
 */
class TimeBoundaryTest {

  @Test
  void aTextThatIsNotATimeHasNoBoundaries() throws Exception {
    final LowBoundaryForTime low = new LowBoundaryForTime();
    final HighBoundaryForTime high = new HighBoundaryForTime();
    for (final String text :
        List.of(
            "25:61:00",
            "abc",
            "99:99",
            "24:00",
            "24:00:00",
            "23:60",
            "12:30:61",
            "14:34:28.1234567890")) {
      assertNull(low.call(text), text);
      assertNull(high.call(text), text);
    }
  }

  /**
   * A time with a leap second is valid, as FHIR's time grammar allows second 60, and is taken as
   * the second before it, as a dateTime with one is.
   */
  @Test
  void aLeapSecondIsTheSecondBeforeIt() throws Exception {
    final LowBoundaryForTime low = new LowBoundaryForTime();
    final HighBoundaryForTime high = new HighBoundaryForTime();
    assertEquals(low.call("23:59:59"), low.call("23:59:60"));
    assertEquals(high.call("23:59:59"), high.call("23:59:60"));
  }

  @Test
  void aTextThatIsATimeHasBoundaries() throws Exception {
    final LowBoundaryForTime low = new LowBoundaryForTime();
    final HighBoundaryForTime high = new HighBoundaryForTime();
    for (final String text :
        List.of("00:00", "14", "23:59:59.999", "14:34:28.123456789", "23:59:60")) {
      assertNotNull(low.call(text), text);
      assertNotNull(high.call(text), text);
    }
  }
}
