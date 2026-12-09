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
import java.io.File;
import java.net.URI;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;

/**
 * A local file system under a scheme of its own, {@value #SCHEME}, which Hadoop finds only where
 * {@code fs.scratchfs.impl} names this class, so that a test can tell whether a read sees a file
 * system setting made at runtime.
 */
public class ScratchFileSystem extends RawLocalFileSystem {

  /** The scheme of this file system. */
  @Nonnull public static final String SCHEME = "scratchfs";

  @Override
  @Nonnull
  public String getScheme() {
    return SCHEME;
  }

  @Override
  @Nonnull
  public URI getUri() {
    return URI.create(SCHEME + ":///");
  }

  @Override
  @Nonnull
  public File pathToFile(@Nonnull final Path path) {
    return new File(path.toUri().getPath());
  }
}
