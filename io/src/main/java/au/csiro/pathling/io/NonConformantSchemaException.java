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

package au.csiro.pathling.io;

import jakarta.annotation.Nonnull;
import java.io.Serial;

/**
 * Thrown where the schema a resource type is read with does not comply with the schema the
 * definitions derive (FR-003). The message names the resource type, the path, what was expected and
 * what was found.
 *
 * <p>It extends {@link IllegalArgumentException}, so that code catching that keeps working, while a
 * caller such as a language library can tell a schema that does not comply apart from other errors.
 */
public class NonConformantSchemaException extends IllegalArgumentException {

  @Serial private static final long serialVersionUID = 1L;

  /**
   * Creates the exception.
   *
   * @param message the message, naming the resource type, the path, what was expected and what was
   *     found
   */
  public NonConformantSchemaException(@Nonnull final String message) {
    super(message);
  }
}
