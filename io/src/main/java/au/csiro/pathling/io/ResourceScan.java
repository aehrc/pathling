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
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/**
 * One streaming pass over a FHIR resource in XML, from its start tag to its end tag, which notes
 * what the XML routes need to know of it, and optionally writes it out in the form Spark's XML
 * reader reads correctly (ticket 32).
 *
 * <p>Every narrative, an XHTML {@code div} of a {@code text}, is taken out as markup that declares
 * every namespace it uses, and written back as the {@code value} attribute of an empty {@code div}.
 * That includes a narrative of a section, which is stored, and one of a contained resource, which
 * is not but is read all the same. Every other FHIR element is written unprefixed, in the FHIR
 * namespace declared once on the root. An element in another namespace must never be read as FHIR
 * because its name matches, so it is written empty, under its prefix, or under {@value
 * #FOREIGN_PREFIX} where it has none: Spark's XML reader then names it with the prefix, which no
 * FHIR name carries, and the schema check drops it, naming it in its warning (R40). What else FHIR
 * does not read is left out without a finding (FR-018): a {@code div} that is not XHTML, text,
 * comments, processing instructions and attributes in a namespace.
 *
 * <p>A scan is used once, on one thread.
 */
final class ResourceScan {

  /** The prefix an element in another namespace is written under where the source gave it none. */
  @Nonnull static final String FOREIGN_PREFIX = "ns";

  /**
   * The namespace an element in no namespace is written in, as a prefix cannot be bound to no
   * namespace.
   */
  @Nonnull private static final String NO_NAMESPACE = "urn:pathling:no-namespace";

  @Nullable private final XmlMarkupWriter writer;

  @Nonnull private final Set<String> urns = new LinkedHashSet<>();

  @Nullable private String id;

  @Nullable private String versionId;

  private boolean needsRewrite;

  /**
   * Creates a scan.
   *
   * @param writing whether the resource is written out as well as checked
   */
  ResourceScan(final boolean writing) {
    this.writer = writing ? new XmlMarkupWriter(false) : null;
  }

  /**
   * Reads the resource a reader is on the start tag of, leaving the reader on its end tag.
   *
   * @param reader the reader
   * @throws XMLStreamException if the resource is not well-formed XML
   * @throws IllegalArgumentException if the resource is not FHIR XML
   */
  void read(@Nonnull final XMLStreamReader reader) throws XMLStreamException {
    final Deque<String> names = new ArrayDeque<>();
    startFhirElement(reader);
    names.push(reader.getLocalName());
    while (!names.isEmpty()) {
      switch (reader.next()) {
        case XMLStreamConstants.START_ELEMENT -> {
          if (XmlDocuments.isNarrative(reader, names.peek())) {
            narrative(reader);
          } else if (XmlDocuments.isFhir(reader)) {
            element(reader, names);
            names.push(reader.getLocalName());
          } else {
            // An element in another namespace is not FHIR, whatever its name. Its content is left
            // out, and it is written empty under a prefix, so that its name cannot be a FHIR one.
            needsRewrite = true;
            foreign(reader);
          }
        }
        case XMLStreamConstants.END_ELEMENT -> {
          names.pop();
          if (writer != null) {
            writer.end();
          }
        }
        default -> {
          // Text, comments and processing instructions carry nothing FHIR reads.
        }
      }
    }
  }

  /**
   * Writes an element in another namespace, which the reader is on the start tag of, as an empty
   * element under a prefix, leaving the reader on its end tag.
   */
  private void foreign(@Nonnull final XMLStreamReader reader) throws XMLStreamException {
    if (writer != null) {
      final String prefix = XmlDocuments.prefix(reader);
      final String namespace = XmlDocuments.namespace(reader);
      writer.start(
          prefix.isEmpty() ? FOREIGN_PREFIX : prefix,
          reader.getLocalName(),
          namespace.isEmpty() ? NO_NAMESPACE : namespace,
          Map.of(),
          Map.of());
      writer.end();
    }
    XmlDocuments.skip(reader);
  }

  /** Reads the start tag of an element of the resource other than a narrative. */
  private void element(@Nonnull final XMLStreamReader reader, @Nonnull final Deque<String> names) {
    final String name = reader.getLocalName();
    final String parent = names.peek();
    if (names.size() == 1 && "id".equals(name)) {
      id = XmlDocuments.value(reader);
    } else if (names.size() == 2 && "meta".equals(parent) && "versionId".equals(name)) {
      versionId = XmlDocuments.value(reader);
    }
    // The URNs are needed only of a resource that is written out, which is one of the type wanted.
    if (writer != null && XmlDocuments.isUrnReference(reader)) {
      urns.add(XmlDocuments.value(reader));
    }
    startFhirElement(reader);
  }

  private void startFhirElement(@Nonnull final XMLStreamReader reader) {
    if (!XmlDocuments.prefix(reader).isEmpty()) {
      needsRewrite = true;
    }
    if (writer != null) {
      final Map<QualifiedAttribute, String> attributes = new LinkedHashMap<>();
      XmlMarkupWriter.attributes(reader)
          .forEach(
              (attribute, value) -> {
                if (attribute.namespace().isEmpty()) {
                  attributes.put(attribute, value);
                }
              });
      writer.start("", reader.getLocalName(), XmlDocuments.FHIR_NAMESPACE, Map.of(), attributes);
    }
  }

  /**
   * Reads a narrative, which the reader is on the start tag of, leaving the reader on its end tag,
   * and writes it as the value of an attribute.
   */
  private void narrative(@Nonnull final XMLStreamReader reader) throws XMLStreamException {
    needsRewrite = true;
    // A div that is not XHTML is not a narrative, and is left out. A scan that is not writing has
    // no use for the markup, and skips it too.
    if (writer == null || !XmlDocuments.XHTML_NAMESPACE.equals(XmlDocuments.namespace(reader))) {
      XmlDocuments.skip(reader);
      return;
    }
    final XmlMarkupWriter markup = new XmlMarkupWriter(false);
    markup.copyElement(reader, "");
    writer.start(
        "",
        "div",
        XmlDocuments.FHIR_NAMESPACE,
        Map.of(),
        Map.of(new QualifiedAttribute("", "value", ""), markup.markup()));
    writer.end();
  }

  /**
   * Returns whether the resource must be rewritten before Spark can read it correctly.
   *
   * @return whether it must be rewritten
   */
  boolean needsRewrite() {
    return needsRewrite;
  }

  /**
   * Returns the resource as it was written, where the scan was writing it.
   *
   * @return the rewritten document, or empty where the scan was not writing
   */
  @Nonnull
  Optional<String> written() {
    return Optional.ofNullable(writer).map(XmlMarkupWriter::markup);
  }

  /**
   * Returns the resource's id, where it has one.
   *
   * @return the id
   */
  @Nonnull
  Optional<String> getId() {
    return Optional.ofNullable(id);
  }

  /**
   * Returns the version its metadata names, where it names one.
   *
   * @return the version
   */
  @Nonnull
  Optional<String> getVersionId() {
    return Optional.ofNullable(versionId);
  }

  /**
   * Returns the URNs the resource's elements named {@code reference} hold, in the order they occur,
   * where the scan was writing the resource, and none otherwise.
   *
   * @return the URNs
   */
  @Nonnull
  Set<String> getUrns() {
    return urns;
  }
}
