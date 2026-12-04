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

package au.csiro.pathling.utilities;

import jakarta.annotation.Nonnull;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;

/**
 * The Spark type of the engine's System.Decimal, defined once for the engine, which computes with
 * it, and for the decimal values of terminology properties, which the engine computes with.
 *
 * <p>It is the type of the numeric annotation of a decimal, {@code DECIMAL(38,8)}, which the
 * Parquet on FHIR specification defines, so a stored decimal has one value: its annotation, read
 * unchanged or computed from its text by the same cast. The type holds eight fractional digits, as
 * FHIRPath asks, and 30 integer digits, so a value of 10^30 or more is empty. The previous layout's
 * encoder stores decimals at {@code DECIMAL(32,6)}, which it defines for itself, because that
 * layout's data does not change with this type.
 *
 * <p>Arithmetic uses Spark's decimal operators, whose results Spark narrows to keep at least six
 * fractional digits where they would need more than 38 digits: at this type {@code +} and {@code -}
 * keep seven fractional digits and {@code *} and {@code /} six, rounded half up, before the result
 * is cast back to this type. That is a recorded deviation from FHIRPath (ADR-0009), until the
 * arithmetic is made exact (#3050).
 */
public final class SystemDecimal {

  /** The total number of digits the type holds. */
  public static final int PRECISION = 38;

  /** The number of fractional digits the type holds. */
  public static final int SCALE = 8;

  /** The number of integer digits the type holds. */
  public static final int INTEGER_DIGITS = PRECISION - SCALE;

  /** The type, {@code DECIMAL(38,8)}. */
  @Nonnull public static final DecimalType TYPE = DataTypes.createDecimalType(PRECISION, SCALE);

  private SystemDecimal() {}
}
