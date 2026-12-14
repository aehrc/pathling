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
package au.csiro.pathling.library.io.source;

import lombok.Getter;

/**
 * The outcomes of classifying a stored resource table by its layout, from its schema alone
 * (FR-066).
 *
 * <p>Only {@link #PARQUET_ON_FHIR} is accepted. Every other outcome is refused, by a source with
 * layout detection enabled and by a sink, for the table it appends to or merges into and for the
 * data it writes.
 *
 * @author Piotr Szul
 */
@Getter
public enum StorageLayout {
  /** The Parquet on FHIR layout, at a version this release supports, which it writes and reads. */
  PARQUET_ON_FHIR(true),

  /** The layout written by the encoder of earlier releases, which this release does not read. */
  PREVIOUS(false),

  /** A schema with no layout column and none of the previous layout's root markers. */
  NO_LAYOUT_COLUMN(false),

  /** A schema whose layout column is of a version of the layout this release does not support. */
  UNSUPPORTED_VERSION(false),

  /** A schema with more than one layout column. */
  MULTIPLE_LAYOUT_COLUMNS(false),

  /** A schema with a layout column and the previous layout's root versioned id. */
  MIXED(false);

  /** Whether data in this layout is accepted. */
  private final boolean supported;

  StorageLayout(final boolean supported) {
    this.supported = supported;
  }
}
