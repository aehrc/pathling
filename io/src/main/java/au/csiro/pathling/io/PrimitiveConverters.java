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
import java.util.Map;
import java.util.Optional;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * The converter for each FHIR primitive type, keyed by the type's code.
 *
 * <p>Every primitive has an entry of its own and there is no default. Most carry text through
 * unchanged today, but the types they carry diverge as soon as anything is stored beside one of
 * them, and a table with a default branch has to be restructured before that can land.
 */
final class PrimitiveConverters {

  /**
   * A decimal is inferred as a double, or as a long where every value in a file is integral, which
   * is conformant FHIR and is not leniency. Where every value is integral and one is beyond the
   * range of a long, inference gives a decimal of scale zero instead. A dataset built with an
   * explicit schema may carry a narrower integral type too, because an integer is an exact decimal.
   * It is stored as the text of that number, so it is numerically equal to the source but not
   * necessarily textually identical to it. The JSON writer writes the stored text by the one rule
   * that {@link ResourceTransformer} applies to every decimal.
   *
   * <p>Text is stored unchanged. That is how XML carries a decimal, so XML keeps a decimal's
   * lexical form while JSON passes it through a double.
   */
  @Nonnull
  private static final PrimitiveConverter DECIMAL =
      PrimitiveConverter.casting(DataTypes.StringType);

  /**
   * A base64Binary value is stored as the bytes it encodes, which is the Parquet on FHIR mapping.
   * Encoding it again breaks the output into lines unless told otherwise, so the line breaks are
   * removed; whitespace the source carried inside the value is not restored. FHIR JSON forbids an
   * empty string, so it is absent when read (#2884), and a value of no bytes, which encodes as one,
   * is not written.
   *
   * @see <a href="https://hl7.org/fhir/R4/json.html">JSON Representation of Resources</a>
   */
  @Nonnull
  private static final PrimitiveConverter BASE64_BINARY =
      PrimitiveConverter.of(
          DataTypes.BinaryType,
          value -> functions.try_to_binary(present(value), functions.lit("base64")),
          value -> present(functions.regexp_replace(functions.base64(value), "[\\r\\n]", "")));

  /**
   * The converter of a type whose values are text in JSON and in storage alike. FHIR JSON forbids
   * an empty string, so it is absent when read (#2884) and is not written.
   *
   * @see <a href="https://hl7.org/fhir/R4/json.html">JSON Representation of Resources</a>
   */
  @Nonnull
  private static final PrimitiveConverter TEXT =
      PrimitiveConverter.of(
          DataTypes.StringType,
          value -> present(value.try_cast(DataTypes.StringType)),
          PrimitiveConverters::present);

  @Nonnull
  private static final Map<String, PrimitiveConverter> CONVERTERS =
      Map.ofEntries(
          Map.entry("boolean", PrimitiveConverter.casting(DataTypes.BooleanType)),
          Map.entry("integer", PrimitiveConverter.casting(DataTypes.IntegerType)),
          Map.entry("unsignedInt", PrimitiveConverter.casting(DataTypes.IntegerType)),
          Map.entry("positiveInt", PrimitiveConverter.casting(DataTypes.IntegerType)),
          Map.entry("integer64", PrimitiveConverter.casting(DataTypes.LongType)),
          Map.entry("decimal", DECIMAL),
          Map.entry("date", TEXT),
          Map.entry("dateTime", TEXT),
          Map.entry("instant", TEXT),
          Map.entry("time", TEXT),
          Map.entry("string", TEXT),
          Map.entry("code", TEXT),
          Map.entry("uri", TEXT),
          Map.entry("url", TEXT),
          Map.entry("canonical", TEXT),
          Map.entry("oid", TEXT),
          Map.entry("uuid", TEXT),
          Map.entry("id", TEXT),
          Map.entry("markdown", TEXT),
          Map.entry("base64Binary", BASE64_BINARY),
          Map.entry("xhtml", TEXT));

  private PrimitiveConverters() {}

  /** Returns text, or null where it is the empty string. */
  @Nonnull
  private static Column present(@Nonnull final Column text) {
    return functions.when(text.notEqual(functions.lit("")), text);
  }

  /**
   * Returns the converter for a FHIR type.
   *
   * @param type the FHIR type
   * @return the converter, or empty where the type is not a primitive
   */
  @Nonnull
  public static Optional<PrimitiveConverter> forType(@Nonnull final FHIRDefinedType type) {
    return forCode(type.toCode());
  }

  /**
   * Returns the converter for the code of a FHIR type.
   *
   * @param code the code of the FHIR type
   * @return the converter, or empty where the type is not a primitive
   */
  @Nonnull
  public static Optional<PrimitiveConverter> forCode(@Nonnull final String code) {
    return Optional.ofNullable(CONVERTERS.get(code));
  }
}
