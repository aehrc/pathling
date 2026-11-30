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

import jakarta.annotation.Nonnull;
import org.apache.spark.sql.DataFrameReader;

/**
 * The format of the files a {@link FileSource} reads: the extension it expects of them, and the
 * reader that loads them.
 *
 * <p>The constructor checks neither argument, as the constructors of {@link FileSource} check
 * neither the extension nor the reader they are given.
 */
final class SourceFileFormat {

  @Nonnull private final String extension;

  @Nonnull private final DataFrameReader reader;

  /**
   * Creates the format of a source's files.
   *
   * @param extension the file extension that the source expects for its source files
   * @param reader a {@link DataFrameReader} that can be used to read the source files
   */
  SourceFileFormat(@Nonnull final String extension, @Nonnull final DataFrameReader reader) {
    this.extension = extension;
    this.reader = reader;
  }

  /**
   * Returns the file extension that the source expects for its source files.
   *
   * @return the extension
   */
  @Nonnull
  String getExtension() {
    return extension;
  }

  /**
   * Returns the reader that can be used to read the source files.
   *
   * @return the reader
   */
  @Nonnull
  DataFrameReader getReader() {
    return reader;
  }
}
