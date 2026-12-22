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

package au.csiro.pathling.fhirpath.encoding;

import static java.util.Objects.nonNull;
import static org.apache.spark.sql.functions.lit;

import au.csiro.pathling.encoders.ColumnFunctions;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Coding;

/**
 * A scheme for representing {@link Coding} objects within Spark SQL, as a {@code System.Coding}: a
 * system, version, code and display.
 *
 * <p>The {@code id} and {@code userSelected} of a FHIR Coding, and its extensions, are not part of
 * a System.Coding. A stored Coding may carry them, so their names are defined here too.
 */
public interface CodingSchema {

  /** Field name for the id property, which only a stored Coding has. */
  String ID_FIELD = "id";

  /** Field name for the system property. */
  String SYSTEM_FIELD = "system";

  /** Field name for the version property. */
  String VERSION_FIELD = "version";

  /** Field name for the code property. */
  String CODE_FIELD = "code";

  /** Field name for the display property. */
  String DISPLAY_FIELD = "display";

  /** Field name for the userSelected property, which only a stored Coding has. */
  String USER_SELECTED_FIELD = "userSelected";

  /**
   * Creates the Spark StructType for a System.Coding.
   *
   * @return a {@link StructType} that can house a Coding
   */
  @Nonnull
  static StructType codingStructType() {
    final Metadata metadata = new MetadataBuilder().build();
    final StructField system = new StructField(SYSTEM_FIELD, DataTypes.StringType, true, metadata);
    final StructField version =
        new StructField(VERSION_FIELD, DataTypes.StringType, true, metadata);
    final StructField code = new StructField(CODE_FIELD, DataTypes.StringType, true, metadata);
    final StructField display =
        new StructField(DISPLAY_FIELD, DataTypes.StringType, true, metadata);
    return new StructType(new StructField[] {system, version, code, display});
  }

  /** A {@link StructType} for a Coding. */
  StructType DATA_TYPE = codingStructType();

  /**
   * Encodes a Coding to a Row (Spark SQL compatible type).
   *
   * @param coding a coding to encode
   * @return the Row representation of the coding
   */
  @Nullable
  static Row encode(@Nullable final Coding coding) {
    if (coding == null) {
      return null;
    } else {
      return RowFactory.create(
          coding.getSystem(), coding.getVersion(), coding.getCode(), coding.getDisplay());
    }
  }

  /**
   * Decodes a Coding from a Row, reading its fields by name against the row's schema, so that a
   * structure narrower than {@link #DATA_TYPE}, or with its fields in another order, decodes with
   * its absent fields null (FR-031). A row without a schema is read by the positions of {@link
   * #DATA_TYPE}. See {@link CodingDecoder}.
   *
   * @param row the row to decode
   * @return the resulting Coding
   * @throws IllegalArgumentException if the row's structure carries no field a Coding may have
   */
  @Nullable
  static Coding decode(@Nullable final Row row) {
    return CodingDecoder.decodeRow(row);
  }

  /**
   * Encodes a list of Codings to a list of {@link Row} objects.
   *
   * @param codings a list of codings to encode
   * @return a list of the Row representations of the coding
   */
  @Nullable
  static List<Row> encodeList(@Nullable final List<Coding> codings) {
    return codings == null ? null : codings.stream().map(CodingSchema::encode).toList();
  }

  /**
   * Encodes a list of Codings to an array of {@link Row} objects.
   *
   * @param codings a list of codings to encode
   * @return an array of the Row representations of the coding
   */
  @Nullable
  static Row[] encodeListToArray(@Nullable final List<Coding> codings) {
    final List<Row> encoded = encodeList(codings);
    return encoded == null ? null : encoded.toArray(new Row[0]);
  }

  /**
   * Creates a Coding struct column from individual field columns.
   *
   * @param system the system column
   * @param version the version column
   * @param code the code column
   * @param display the display column
   * @return a struct column representing a Coding
   */
  @Nonnull
  static Column toStruct(
      @Nonnull final Column system,
      @Nonnull final Column version,
      @Nonnull final Column code,
      @Nonnull final Column display) {
    return functions.struct(
        system.as(SYSTEM_FIELD),
        version.as(VERSION_FIELD),
        code.as(CODE_FIELD),
        display.as(DISPLAY_FIELD));
  }

  /**
   * Returns whether a Coding, stored or System, has a System value, which is to have at least one
   * of the fields of a System.Coding. A field that the structure does not carry is taken as null.
   *
   * @param coding a column containing a single Coding
   * @return a column that is true where the Coding has a System value, and false where it is null
   *     or has none of the fields
   */
  @Nonnull
  static Column hasSystemValue(@Nonnull final Column coding) {
    return Arrays.stream(DATA_TYPE.fieldNames())
        .map(name -> ColumnFunctions.resolveStringOrNull(coding, name).isNotNull())
        .reduce(Column::or)
        .orElseThrow();
  }

  /**
   * Encodes the coding as a literal column.
   *
   * @param coding the Coding to encode.
   * @return the column with the literal representation of the coding.
   */
  @Nonnull
  static Column toLiteralColumn(@Nullable final Coding coding) {
    return nonNull(coding)
        ? toStruct(
            lit(coding.getSystem()),
            lit(coding.getVersion()),
            lit(coding.getCode()),
            lit(coding.getDisplay()))
        : lit(null);
  }
}
