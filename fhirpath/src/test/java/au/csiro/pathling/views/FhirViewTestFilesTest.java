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

package au.csiro.pathling.views;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.FileNotFoundException;
import org.junit.jupiter.api.Test;

/** Tests the location of the view test files. */
class FhirViewTestFilesTest {

  @Test
  void missingCorpusNamesSubmoduleCommand() {
    assertThatThrownBy(
            () -> FhirViewTest.findTestFiles("classpath:tests/sql-on-fhir/missing/*.json"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("git submodule update --init");
  }

  @Test
  void otherMissingLocationIsReportedAsIs() {
    assertThatThrownBy(() -> FhirViewTest.findTestFiles("classpath:noSuchViewTests/*.json"))
        .isInstanceOf(FileNotFoundException.class);
  }
}
