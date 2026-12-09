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
import jakarta.annotation.Nullable;
import java.io.Serializable;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * Takes out of a document, prepared for Spark, every element and attribute whose name matches a
 * name of the parse schema only when case is ignored, so that Spark's parse reads each kept field
 * from its own name alone (R40).
 *
 * <p>FHIR names are case-sensitive, so {@code Gender} is not {@code gender}, but Spark's XML parser
 * matches names case-insensitively unless {@code spark.sql.caseSensitive} is true (SPARK-45844),
 * and would read the one as the other in the caller's session. The names are those the schema keeps
 * at any depth, taken together: Spark matches each at its own level, so an exact name out of place
 * is ignored by it and is left, and only a case variant of a kept name is taken out, with its
 * content. Every other element, attribute and text is kept as it is, and so is the root, which is
 * the resource. The only FHIR names that differ from another FHIR name only in case are resource
 * types, written as the wrapper of a resource within {@code contained} or an element of the
 * abstract type {@code Resource}, which the parse schema never keeps (FR-002), so taking such a
 * wrapper out changes nothing read.
 *
 * <p>The schema inferred from the documents, which the check warns from, is inferred before this,
 * from the documents as prepared, so the warning still names every variant.
 */
final class XmlCaseVariants implements Serializable {

  private static final long serialVersionUID = 1L;

  /** The names of the parse schema, as Spark names elements and attributes, at any depth. */
  @Nonnull private final Set<String> kept;

  /** The same names, in lower case. */
  @Nonnull private final Set<String> folded;

  private XmlCaseVariants(@Nonnull final Set<String> kept) {
    this.kept = kept;
    this.folded = kept.stream().map(XmlCaseVariants::fold).collect(Collectors.toSet());
  }

  /**
   * Returns the pass for a parse schema.
   *
   * @param parseSchema the schema the documents are parsed with
   * @return the pass
   */
  @Nonnull
  static XmlCaseVariants of(@Nonnull final StructType parseSchema) {
    final Set<String> names = new HashSet<>();
    collect(parseSchema, names);
    return new XmlCaseVariants(names);
  }

  private static void collect(@Nonnull final DataType type, @Nonnull final Set<String> names) {
    if (type instanceof final ArrayType array) {
      collect(array.elementType(), names);
    } else if (type instanceof final StructType structure) {
      for (final StructField field : structure.fields()) {
        names.add(field.name());
        collect(field.dataType(), names);
      }
    }
  }

  /**
   * Returns a document without the case variants of the names kept, or null where it is null.
   *
   * @param document a document, as {@link XmlDocuments#prepare} returns it
   * @return the document, rewritten where it holds a case variant
   */
  @Nullable
  String apply(@Nullable final String document) {
    if (document == null) {
      return null;
    }
    try {
      final XMLStreamReader reader = XmlDocuments.reader(document);
      final XmlMarkupWriter writer = new XmlMarkupWriter(false);
      boolean changed = false;
      int depth = 0;
      while (reader.hasNext()) {
        switch (reader.next()) {
          case XMLStreamConstants.START_ELEMENT -> {
            if (depth > 0 && isVariant(sparkName(reader))) {
              XmlDocuments.skip(reader);
              changed = true;
            } else {
              final Map<QualifiedAttribute, String> attributes = new LinkedHashMap<>();
              for (final Map.Entry<QualifiedAttribute, String> attribute :
                  XmlMarkupWriter.attributes(reader).entrySet()) {
                if (isVariant(XmlIngestShape.ATTRIBUTE + attribute.getKey().qualifiedName())) {
                  changed = true;
                } else {
                  attributes.put(attribute.getKey(), attribute.getValue());
                }
              }
              writer.start(
                  XmlDocuments.prefix(reader),
                  reader.getLocalName(),
                  XmlDocuments.namespace(reader),
                  Map.of(),
                  attributes);
              depth++;
            }
          }
          case XMLStreamConstants.END_ELEMENT -> {
            writer.end();
            depth--;
          }
          case XMLStreamConstants.CHARACTERS,
              XMLStreamConstants.CDATA,
              XMLStreamConstants.SPACE -> {
            if (depth > 0) {
              writer.text(reader.getText());
            }
          }
          default -> {
            // Comments and processing instructions carry nothing Spark reads.
          }
        }
      }
      return changed ? writer.markup() : document;
    } catch (final XMLStreamException e) {
      // A prepared document is well-formed, as preparing it checked.
      throw new IllegalStateException(e);
    }
  }

  /** Returns the name Spark gives an element: its local name, prefixed where it has a prefix. */
  @Nonnull
  private static String sparkName(@Nonnull final XMLStreamReader reader) {
    final String prefix = XmlDocuments.prefix(reader);
    return prefix.isEmpty() ? reader.getLocalName() : prefix + ":" + reader.getLocalName();
  }

  private boolean isVariant(@Nonnull final String name) {
    return !kept.contains(name) && folded.contains(fold(name));
  }

  @Nonnull
  private static String fold(@Nonnull final String name) {
    return name.toLowerCase(Locale.ROOT);
  }
}
