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

package au.csiro.pathling.fhirpath;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.definition.ResourceDefinition;
import au.csiro.pathling.definition.fhir.FhirDefinitionContext;
import au.csiro.pathling.fhirpath.evaluation.CollectionDataset;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluator;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluatorBuilder;
import au.csiro.pathling.fhirpath.parser.Parser;
import au.csiro.pathling.io.FhirReader;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.datasource.PrunedSchemaReader;
import au.csiro.pathling.test.layout.PofDatasets;
import ca.uhn.fhir.context.FhirContext;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.instance.model.api.IBaseResource;
import org.hl7.fhir.r4.model.BooleanType;
import org.hl7.fhir.r4.model.CodeableConcept;
import org.hl7.fhir.r4.model.Coding;
import org.hl7.fhir.r4.model.ContactPoint;
import org.hl7.fhir.r4.model.DateTimeType;
import org.hl7.fhir.r4.model.Enumerations.AdministrativeGender;
import org.hl7.fhir.r4.model.Enumerations.PublicationStatus;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.hl7.fhir.r4.model.HumanName;
import org.hl7.fhir.r4.model.IntegerType;
import org.hl7.fhir.r4.model.Observation;
import org.hl7.fhir.r4.model.Observation.ObservationComponentComponent;
import org.hl7.fhir.r4.model.Patient;
import org.hl7.fhir.r4.model.PrimitiveType;
import org.hl7.fhir.r4.model.Quantity;
import org.hl7.fhir.r4.model.Questionnaire;
import org.hl7.fhir.r4.model.Questionnaire.QuestionnaireItemOperator;
import org.hl7.fhir.r4.model.Questionnaire.QuestionnaireItemType;
import org.hl7.fhir.r4.model.StringType;
import org.hl7.fhir.r4.model.Type;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests traversal to elements that the definitions describe but the input schema does not carry
 * (FR-024, FR-026 and FR-027), written ahead of the tolerant traversal that T110 emits.
 *
 * <p>The input is read in the Parquet on FHIR layout, written to Parquet and read back twice: once
 * with the schema it was written with, and once with chosen elements removed from the schema, as
 * they are from a pruned table. The removed elements are never populated in the source, so every
 * answer over the pruned schema is the answer over the full schema. Each case is therefore run
 * twice. The run over the full schema is the control, and passed before T110; the run over the
 * pruned schema is the test, and passes since T110.
 *
 * <p>The schema is fitted to the source together with filler resources that populate every element
 * a case removes, and the fillers are left out of what is written. The full schema therefore
 * carries each removed element as a null, as a table does where other resources populate it, so the
 * control reads the element present but unpopulated and the test reads it absent.
 *
 * <p>The cases cover a missing top-level column and a missing nested field, each at singular and
 * repeating cardinality, for primitive and complex elements.
 *
 * @author Piotr Szul
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class AbsentElementTest {

  /**
   * The name of the known divergence from the released encoder that decision 72 records, so that a
   * test of the layout's behaviour can refer to it rather than discover it.
   */
  static final String KNOWN_DIVERGENCE_DECISION_72 =
      "Known divergence (decision 72): a structure whose only content is a repeating primitive's"
          + " metadata is kept by the layout and dropped by the released encoder";

  private static final Parser PARSER = new Parser();

  @Autowired SparkSession spark;

  @Autowired FhirContext fhirContext;

  @TempDir static Path tempDir;

  private PrunedSchemaReader patients;

  private PrunedSchemaReader observations;

  private PrunedSchemaReader questionnaires;

  private PrunedSchemaReader itemlessQuestionnaires;

  @BeforeAll
  void setUp() {
    patients =
        write("Patient", "Patient", List.of(patient1(), patient2()), List.of(patientFiller()));
    observations =
        write(
            "Observation",
            "Observation",
            List.of(observation1(), observation2()),
            observationFillers());
    questionnaires =
        write(
            "Questionnaire",
            "Questionnaire",
            List.of(questionnaire1(), questionnaire2()),
            List.of(questionnaireFiller()));
    itemlessQuestionnaires =
        write(
            "Questionnaire",
            "ItemlessQuestionnaire",
            List.of(questionnaire2()),
            List.of(questionnaireFiller()));
  }

  // T101: traversal to an element the definitions describe but the schema lacks yields empty.

  @Nonnull
  Stream<Arguments> absentPatientElements() {
    return Stream.of(
        // A missing top-level column: a singular primitive, a repeating complex element and a
        // singular complex element.
        arguments("active", "active"),
        arguments("telecom", "telecom"),
        arguments("telecom", "telecom.value"),
        arguments("managingOrganization", "managingOrganization"),
        arguments("managingOrganization", "managingOrganization.reference"),
        // A missing nested field under a repeating parent: a singular primitive, a repeating
        // primitive and a singular complex element.
        arguments("name.family", "name.family"),
        arguments("name.prefix", "name.prefix"),
        arguments("name.period", "name.period"),
        arguments("name.period", "name.period.start"),
        // A missing nested field under a singular parent.
        arguments("maritalStatus.text", "maritalStatus.text"),
        // A missing repeating complex field under a repeating parent.
        arguments("contact.name", "contact.name"),
        arguments("contact.name", "contact.name.given"));
  }

  @ParameterizedTest(name = "{1} over the full schema")
  @MethodSource("absentPatientElements")
  void traversalToUnpopulatedElementIsEmptyOverFullSchema(
      @Nonnull final String prunedPath, @Nonnull final String expression) {
    assertEmpty(patients.read(), expression);
  }

  @ParameterizedTest(name = "{1} with {0} absent from the schema")
  @MethodSource("absentPatientElements")
  void traversalToAbsentElementIsEmpty(
      @Nonnull final String prunedPath, @Nonnull final String expression) {
    assertEmpty(patients.readWithout(prunedPath), expression);
  }

  /**
   * Every element a case in this class removes, with the type and the reader it is removed from.
   */
  @Nonnull
  Stream<Arguments> removedElements() {
    final Stream<Arguments> fromPatients =
        Stream.concat(
                absentPatientElements().map(arguments -> (String) arguments.get()[0]),
                Stream.of(
                    "active",
                    "telecom",
                    "name.period",
                    "name.family",
                    "address",
                    "contact.address",
                    "generalPractitioner"))
            .distinct()
            .map(path -> arguments("Patient", named("patients", patients), path));
    final Stream<Arguments> fromObservations =
        Stream.of(
                "valueString",
                "valueBoolean",
                "valueCodeableConcept",
                "valueInteger",
                "component.valueString",
                "component.valueCodeableConcept",
                "component.valueInteger")
            .map(path -> arguments("Observation", named("observations", observations), path));
    final Stream<Arguments> fromQuestionnaires =
        Stream.of(
            arguments("Questionnaire", named("questionnaires", questionnaires), "item.enableWhen"),
            arguments(
                "Questionnaire", named("itemlessQuestionnaires", itemlessQuestionnaires), "item"));
    return Stream.of(fromPatients, fromObservations, fromQuestionnaires).flatMap(s -> s);
  }

  @ParameterizedTest(name = "{2} is absent from the pruned schema of {1}")
  @MethodSource("removedElements")
  void prunedSchemaLacksTheElement(
      @Nonnull final String resourceType,
      @Nonnull final PrunedSchemaReader reader,
      @Nonnull final String prunedPath) {
    // A control on the setup: the element is one the definitions describe, the full schema carries
    // it, because a filler populates it, and the pruned schema does not carry it. Without the
    // second check, a filler that stopped populating the element would leave the control over the
    // full schema reading it absent, the same as the test.
    assertThat(PrunedSchemaReader.describes(definition(resourceType), prunedPath)).isTrue();
    assertThat(hasElement(reader.read().schema(), prunedPath)).isTrue();
    assertThat(hasElement(reader.readWithout(prunedPath).schema(), prunedPath)).isFalse();
  }

  @Test
  void nameHoldingOnlyRepeatingPrimitiveMetadataIsKeptWhereTheMetadataIsNotStored() {
    // The layout keeps a name holding only `_given`, which the released encoder drops, because it
    // reads through HAPI's parser, which discards an `_given` array with no `given` array beside
    // it, and so the name that held only it. Ingest stores no metadata of a primitive by default,
    // so the reader drops the `_given` content, and keeps the name with `given` as a null array of
    // the type the definitions give it.
    final Dataset<Row> layout =
        withoutPrimitiveMetadata(
            List.of(
                "{\"resourceType\":\"Patient\",\"id\":\"p1\","
                    + "\"name\":[{\"_given\":[{\"id\":\"a\"},{\"id\":\"b\"}]}]}"));
    assertThat(nameElementType(layout))
        .isEqualTo(new StructType().add("given", DataTypes.createArrayType(DataTypes.StringType)));

    assertThat(evaluate(layout, "Patient", "name.count()"))
        .as(KNOWN_DIVERGENCE_DECISION_72 + ": the layout answers 1")
        .containsExactly("p1=1");
    // Against the specification rather than the released encoder: fhirpath.js answers 2, counting
    // a value-less primitive per `_given` entry, while the layout, which stores none of them,
    // answers 0. T061 decides the alignment that settles it.
    assertThat(evaluate(layout, "Patient", "name.given.count()"))
        .as(KNOWN_DIVERGENCE_DECISION_72 + ": the layout answers 0 for the value-less primitives")
        .containsExactly("p1=0");
  }

  @Test
  void nameHoldingOnlySingularPrimitiveMetadataIsKeptWhereTheMetadataIsNotStored() {
    // A name holding only `_family` is kept, as HAPI's parser, and so the released encoder, keeps
    // a singular primitive that carries only its metadata. The reader drops the `_family` content,
    // as it does `_given`, and keeps the name with `family` as a typed null.
    final Dataset<Row> layout =
        withoutPrimitiveMetadata(
            List.of(
                "{\"resourceType\":\"Patient\",\"id\":\"p1\","
                    + "\"name\":[{\"_family\":{\"id\":\"a\"}}]}"));
    assertThat(nameElementType(layout))
        .isEqualTo(new StructType().add("family", DataTypes.StringType));

    assertThat(evaluate(layout, "Patient", "name.count()")).containsExactly("p1=1");
    assertThat(evaluate(layout, "Patient", "name.family.count()")).containsExactly("p1=0");
  }

  @Test
  void nameHoldingOnlyRepeatingPrimitiveMetadataCountsItsElementsWhereTheMetadataIsStored() {
    // The same name, stored with the metadata of its primitives (decision 154): `_given` is kept
    // beside `given`, and each of its entries is a primitive without a value but with an id, so
    // it is an element, as fhirpath.js counts it.
    final Dataset<Row> layout =
        PofDatasets.fromJson(
            spark,
            fhirContext,
            "Patient",
            List.of(
                "{\"resourceType\":\"Patient\",\"id\":\"p1\","
                    + "\"name\":[{\"_given\":[{\"id\":\"a\"},{\"id\":\"b\"}]}]}"));
    assertThat(nameElementType(layout))
        .isEqualTo(
            new StructType()
                .add("given", DataTypes.createArrayType(DataTypes.StringType))
                .add(
                    "_given",
                    DataTypes.createArrayType(new StructType().add("id", DataTypes.StringType))));

    assertThat(evaluate(layout, "Patient", "name.count()")).containsExactly("p1=1");
    assertThat(evaluate(layout, "Patient", "name.given.count()")).containsExactly("p1=2");
  }

  @Test
  void nameHoldingOnlySingularPrimitiveMetadataCountsItsElementWhereTheMetadataIsStored() {
    // The same name, stored with the metadata of its primitives (decision 154): `_family` is kept
    // beside `family`, and is a primitive without a value but with an id, so it is an element.
    final Dataset<Row> layout =
        PofDatasets.fromJson(
            spark,
            fhirContext,
            "Patient",
            List.of(
                "{\"resourceType\":\"Patient\",\"id\":\"p1\","
                    + "\"name\":[{\"_family\":{\"id\":\"a\"}}]}"));
    assertThat(nameElementType(layout))
        .isEqualTo(
            new StructType()
                .add("family", DataTypes.StringType)
                .add("_family", new StructType().add("id", DataTypes.StringType)));

    assertThat(evaluate(layout, "Patient", "name.count()")).containsExactly("p1=1");
    assertThat(evaluate(layout, "Patient", "name.family.count()")).containsExactly("p1=1");
  }

  /**
   * Reads patients as ingest stores them by default, without the ids and extensions of their
   * primitives, which the shared fixtures store.
   */
  @Nonnull
  private Dataset<Row> withoutPrimitiveMetadata(@Nonnull final List<String> json) {
    return FhirReader.of(spark, FhirDefinitionContext.of(fhirContext))
        .json()
        .read("Patient", spark.createDataset(json, Encoders.STRING()));
  }

  // T102: traversal to an element the definitions do not describe yields empty (FR-025, as
  // amended by decision 76). The engine resolves the name against the definitions before it emits
  // any column, so the answer does not depend on what the schema carries.

  @Nonnull
  Stream<Arguments> undescribedPatientElements() {
    return Stream.of(
        // At the root, under a repeating parent, under a singular parent, and past an undescribed
        // step.
        arguments("undescribed"),
        arguments("name.undescribed"),
        arguments("maritalStatus.undescribed"),
        arguments("undescribed.family"),
        // Beneath elements the pruned schema lacks, at the root and nested.
        arguments("telecom.undescribed"),
        arguments("name.period.undescribed"),
        // Beside a populated element, in a union.
        arguments("(name.given | name.undescribed).where($this = 'none')"));
  }

  @ParameterizedTest(name = "{0} over the full schema")
  @MethodSource("undescribedPatientElements")
  void traversalToUndescribedElementIsEmptyOverFullSchema(@Nonnull final String expression) {
    assertEmpty(patients.read(), expression);
  }

  @ParameterizedTest(name = "{0} over a pruned schema")
  @MethodSource("undescribedPatientElements")
  void traversalToUndescribedElementIsEmptyOverPrunedSchema(@Nonnull final String expression) {
    assertEmpty(patients.readWithout("active", "telecom", "name.period"), expression);
  }

  // T103: selecting a choice variant absent from the schema yields empty.

  @Nonnull
  Stream<Arguments> absentChoiceVariants() {
    return Stream.of(
        // A missing top-level variant, primitive and complex.
        arguments("valueString", "value.ofType(string)"),
        arguments("valueBoolean", "value.ofType(boolean)"),
        arguments("valueCodeableConcept", "value.ofType(CodeableConcept)"),
        arguments("valueCodeableConcept", "value.ofType(CodeableConcept).text"),
        // A missing variant nested under a repeating parent.
        arguments("component.valueString", "component.value.ofType(string)"),
        arguments("component.valueCodeableConcept", "component.value.ofType(CodeableConcept)"));
  }

  @ParameterizedTest(name = "{1} over the full schema")
  @MethodSource("absentChoiceVariants")
  void unpopulatedChoiceVariantIsEmptyOverFullSchema(
      @Nonnull final String prunedPath, @Nonnull final String expression) {
    assertEmpty(observations.read(), "Observation", expression);
  }

  @ParameterizedTest(name = "{1} with {0} absent from the schema")
  @MethodSource("absentChoiceVariants")
  void absentChoiceVariantIsEmpty(
      @Nonnull final String prunedPath, @Nonnull final String expression) {
    assertEmpty(observations.readWithout(prunedPath), "Observation", expression);
  }

  @Nonnull
  Stream<Arguments> populatedVariantsBesideAbsentOnes() {
    return Stream.of(
        arguments("value.ofType(Quantity).value", "o1=5.00000000", "o2=null"),
        arguments("component.value.ofType(Quantity).value.first()", "o1=3.00000000", "o2=null"));
  }

  @ParameterizedTest(name = "{0} over the full schema")
  @MethodSource("populatedVariantsBesideAbsentOnes")
  void populatedVariantOverFullSchema(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    assertThat(evaluate(observations.read(), "Observation", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  // This passes before T110, because selecting one variant reads no other variant's column.
  @ParameterizedTest(name = "{0} with its sibling variants absent from the schema")
  @MethodSource("populatedVariantsBesideAbsentOnes")
  void populatedVariantBesideAbsentVariants(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    final Dataset<Row> pruned =
        observations.readWithout(
            "valueString",
            "valueBoolean",
            "valueCodeableConcept",
            "component.valueString",
            "component.valueCodeableConcept");
    assertThat(evaluate(pruned, "Observation", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  // FR-026: the type of a choice element is read from its variants through the tolerant traversal,
  // so a variant absent from the schema is taken to be unpopulated rather than failing.

  @Nonnull
  Stream<Arguments> choiceTypesBesideAbsentVariants() {
    return Stream.of(
        arguments("value.type().name", "o1=Quantity", "o2=null"),
        arguments("component.value.type().name.first()", "o1=Quantity", "o2=null"),
        arguments("component.where(value.type().name = 'Quantity').count()", "o1=1", "o2=0"));
  }

  @ParameterizedTest(name = "{0} over the full schema")
  @MethodSource("choiceTypesBesideAbsentVariants")
  void choiceTypeOverFullSchema(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    assertThat(evaluate(observations.read(), "Observation", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  @ParameterizedTest(name = "{0} with valueInteger absent from the schema")
  @MethodSource("choiceTypesBesideAbsentVariants")
  void choiceTypeBesideAbsentVariants(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    final Dataset<Row> pruned = observations.readWithout("valueInteger", "component.valueInteger");
    assertThat(evaluate(pruned, "Observation", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  // T110a: recursive traversal stops where it reaches an element absent from the schema, and
  // yields what it collected up to there.

  @Nonnull
  Stream<Arguments> absentRecursionRoots() {
    return Stream.of(
        arguments("repeat(item)"), arguments("repeatAll(item)"), arguments("item.repeat(item)"));
  }

  @ParameterizedTest(name = "{0} over the full schema")
  @MethodSource("absentRecursionRoots")
  void recursionFromUnpopulatedRootOverFullSchema(@Nonnull final String expression) {
    assertEmpty(itemlessQuestionnaires.read(), "Questionnaire", expression);
  }

  @ParameterizedTest(name = "{0} with item absent from the schema")
  @MethodSource("absentRecursionRoots")
  void recursionFromAbsentRootIsEmpty(@Nonnull final String expression) {
    assertEmpty(itemlessQuestionnaires.readWithout("item"), "Questionnaire", expression);
  }

  @Nonnull
  Stream<Arguments> recursionsBesideAbsentLevels() {
    return Stream.of(
        arguments("repeat(item).linkId.count()", "q1=1", "q2=0"),
        arguments("repeatAll(item).linkId.count()", "q1=1", "q2=0"),
        arguments("repeat(item | item.item).linkId.count()", "q1=1", "q2=0"),
        arguments("repeat(item).enableWhen.count()", "q1=0", "q2=0"));
  }

  @ParameterizedTest(name = "{0} over the full schema")
  @MethodSource("recursionsBesideAbsentLevels")
  void recursionBesideUnpopulatedLevelOverFullSchema(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    assertThat(evaluate(questionnaires.read(), "Questionnaire", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  @ParameterizedTest(name = "{0} with item.enableWhen absent from the schema")
  @MethodSource("recursionsBesideAbsentLevels")
  void recursionBesideAbsentLevelCollectsThePopulatedOnes(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    assertThat(evaluate(questionnaires.readWithout("item.enableWhen"), "Questionnaire", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  // T104: combining an absent element with a populated one succeeds (FR-027).

  @Nonnull
  Stream<Arguments> combinationsWithAbsentElements() {
    return Stream.of(
        // Union and combination of an absent primitive with a populated one, in both orders.
        arguments("(name.family | name.given).count()", "p1=2", "p2=2"),
        arguments("(name.given | name.family).count()", "p1=2", "p2=2"),
        arguments("name.family.combine(name.given).count()", "p1=2", "p2=2"),
        arguments("name.given.combine(name.family).first()", "p1=Ann", "p2=Cal"),
        // Union and combination of an absent complex element with a populated one of the same type.
        arguments("(telecom | contact.telecom).count()", "p1=1", "p2=0"),
        arguments("telecom.combine(contact.telecom).first().value", "p1=123", "p2=null"),
        arguments("(contact.telecom | telecom).first().value", "p1=123", "p2=null"),
        // Membership of a populated element in an absent one, and of an absent one in a populated
        // one. Conditional selection cannot be expressed, because the engine does not implement the
        // iif function.
        arguments("name.given.first() in name.family", "p1=false", "p2=false"),
        arguments("name.given contains name.family.first()", "p1=null", "p2=null"),
        // Comparison of an absent element with a populated one.
        arguments("(name.family.first() = name.given.first()).empty()", "p1=true", "p2=true"),
        arguments("(name.given.first() > name.family.first()).empty()", "p1=true", "p2=true"),
        arguments("(active != (gender = 'female')).empty()", "p1=true", "p2=true"));
  }

  @ParameterizedTest(name = "{0} over the full schema")
  @MethodSource("combinationsWithAbsentElements")
  void combinationWithUnpopulatedElementOverFullSchema(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    assertThat(evaluate(patients.read(), "Patient", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  @ParameterizedTest(name = "{0} with the absent elements absent from the schema")
  @MethodSource("combinationsWithAbsentElements")
  void combinationWithAbsentElementSucceeds(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    final Dataset<Row> pruned = patients.readWithout("active", "telecom", "name.family");
    assertThat(evaluate(pruned, "Patient", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  // T042: a repeating complex element absent on both sides of a combination (SC-005). The cases
  // above combine an absent element with a populated one; here neither side is in the schema. Each
  // combination pairs elements of one type, at repeating and singular cardinality, at the root and
  // nested under a repeating parent.

  @Nonnull
  Stream<Arguments> combinationsOfAbsentElements() {
    return Stream.of(
        // The same repeating complex element on both sides.
        arguments("(telecom | telecom).count()", "p1=0", "p2=0"),
        arguments("telecom.combine(telecom).count()", "p1=0", "p2=0"),
        arguments("telecom.combine(telecom).value.count()", "p1=0", "p2=0"),
        // A repeating complex element at the root with a singular one nested under a repeating
        // parent, in both orders.
        arguments("(address | contact.address).count()", "p1=0", "p2=0"),
        arguments("(contact.address | address).city.count()", "p1=0", "p2=0"),
        arguments("address.combine(contact.address).count()", "p1=0", "p2=0"),
        // A singular complex element with a repeating one.
        arguments("(managingOrganization | generalPractitioner).count()", "p1=0", "p2=0"),
        arguments(
            "generalPractitioner.combine(managingOrganization).reference.count()", "p1=0", "p2=0"),
        // Membership and equality of values beneath two absent elements.
        arguments("(address.city.first() in contact.address.city).empty()", "p1=true", "p2=true"),
        arguments("(address.city = contact.address.city).empty()", "p1=true", "p2=true"),
        // The combination beside a populated element, so the rows are not empty by accident.
        arguments("telecom.combine(telecom).count() + name.count()", "p1=1", "p2=2"));
  }

  @ParameterizedTest(name = "{0} over the full schema")
  @MethodSource("combinationsOfAbsentElements")
  void combinationOfUnpopulatedElementsOverFullSchema(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    assertThat(evaluate(patients.read(), "Patient", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  @ParameterizedTest(name = "{0} with both sides absent from the schema")
  @MethodSource("combinationsOfAbsentElements")
  void combinationOfAbsentElementsSucceeds(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    final Dataset<Row> pruned =
        patients.readWithout(
            "telecom", "address", "contact.address", "managingOrganization", "generalPractitioner");
    assertThat(evaluate(pruned, "Patient", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  // T042: a primitive metadata group absent inside a repeating complex element (SC-005). The
  // filler stores an id on each of these primitives, so the full schema carries their groups as
  // nulls, while the pruned schema carries the values without the groups beside them.

  /**
   * The metadata groups the next cases remove, inside a repeating or a singular complex element.
   */
  private static final String[] ABSENT_METADATA_GROUPS = {
    "name._family", "name._given", "contact.name._given", "maritalStatus._text"
  };

  @Nonnull
  Stream<Arguments> absentMetadataGroups() {
    return Stream.of(
        // A singular primitive inside a repeating complex element.
        arguments("name.family.id.count()", "p1=0", "p2=0"),
        arguments("name.family.extension.exists()", "p1=false", "p2=false"),
        // A repeating primitive inside a repeating complex element, whose values are populated.
        arguments("name.given.id.count()", "p1=0", "p2=0"),
        arguments("name.given.extension.exists()", "p1=false", "p2=false"),
        arguments("name.given.count()", "p1=2", "p2=2"),
        arguments("name.given.join(',')", "p1=Ann,Bea", "p2=Cal,Dan"),
        arguments("name.given.where(id.exists()).count()", "p1=0", "p2=0"),
        arguments("name.where(given.id.exists()).count()", "p1=0", "p2=0"),
        // A repeating primitive inside a singular complex element nested in a repeating one.
        arguments("contact.name.given.id.count()", "p1=0", "p2=0"),
        // A singular primitive inside a singular complex element.
        arguments("maritalStatus.text.id.count()", "p1=0", "p2=0"));
  }

  @ParameterizedTest(name = "{0} over the full schema")
  @MethodSource("absentMetadataGroups")
  void unpopulatedMetadataGroupOverFullSchema(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    assertThat(evaluate(patients.read(), "Patient", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  @ParameterizedTest(name = "{0} with the metadata groups absent from the schema")
  @MethodSource("absentMetadataGroups")
  void absentMetadataGroupInsideRepeatingElementIsEmpty(
      @Nonnull final String expression,
      @Nonnull final String expected1,
      @Nonnull final String expected2) {
    assertThat(evaluate(patients.readWithout(ABSENT_METADATA_GROUPS), "Patient", expression))
        .containsExactlyInAnyOrder(expected1, expected2);
  }

  @Test
  void prunedSchemaLacksTheMetadataGroups() {
    // A control on the setup, as for the elements: the full schema carries each group, because the
    // filler stores it, and the pruned schema does not. The definitions do not describe a group as
    // an element, so it is not checked against them.
    for (final String group : ABSENT_METADATA_GROUPS) {
      assertThat(hasElement(patients.read().schema(), group)).as(group).isTrue();
      assertThat(hasElement(patients.readWithout(ABSENT_METADATA_GROUPS).schema(), group))
          .as(group)
          .isFalse();
    }
  }

  // Helpers.

  private void assertEmpty(@Nonnull final Dataset<Row> dataset, @Nonnull final String expression) {
    assertEmpty(dataset, "Patient", expression);
  }

  private void assertEmpty(
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final String resourceType,
      @Nonnull final String expression) {
    final List<String> ids = dataset.select("id").as(Encoders.STRING()).collectAsList();
    assertThat(evaluate(dataset, resourceType, expression + ".empty()"))
        .containsExactlyInAnyOrderElementsOf(ids.stream().map(id -> id + "=true").toList());
    assertThat(evaluate(dataset, resourceType, expression + ".count()"))
        .containsExactlyInAnyOrderElementsOf(ids.stream().map(id -> id + "=0").toList());
  }

  /**
   * Evaluates an expression over each resource in the dataset, returning one {@code id=value} entry
   * per resource.
   */
  @Nonnull
  private List<String> evaluate(
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final String resourceType,
      @Nonnull final String expression) {
    final DatasetEvaluator evaluator =
        DatasetEvaluatorBuilder.create(ResourceType.fromCode(resourceType), fhirContext)
            .withDataset(dataset)
            .build();
    final CollectionDataset result = evaluator.evaluate(PARSER.parse(expression)).toCanonical();
    // The value is read as a caller is given it, so that a stored decimal is its number.
    return result
        .getDataset()
        .select(
            functions.col(CollectionDataset.ID_COLUMN),
            result.getValue().getOutputColumn().getValue())
        .collectAsList()
        .stream()
        .map(row -> row.getString(0) + "=" + Objects.toString(row.get(1)))
        .toList();
  }

  @Nonnull
  private PrunedSchemaReader write(
      @Nonnull final String resourceType,
      @Nonnull final String directory,
      @Nonnull final List<? extends IBaseResource> resources,
      @Nonnull final List<? extends IBaseResource> fillers) {
    return PrunedSchemaReader.write(
        PofDatasets.fromResources(spark, fhirContext, resourceType, resources, fillers),
        tempDir.resolve(directory).toString());
  }

  @Nonnull
  private static DataType nameElementType(@Nonnull final Dataset<Row> patients) {
    return ((ArrayType) patients.schema().apply("name").dataType()).elementType();
  }

  @Nonnull
  private ResourceDefinition definition(@Nonnull final String resourceType) {
    return FhirDefinitionContext.of(fhirContext).findResourceDefinition(resourceType);
  }

  private static boolean hasElement(@Nonnull final StructType schema, @Nonnull final String path) {
    DataType current = schema;
    for (final String step : path.split("\\.")) {
      while (current instanceof final ArrayType array) {
        current = array.elementType();
      }
      if (!(current instanceof final StructType struct)
          || Arrays.stream(struct.fieldNames()).noneMatch(step::equals)) {
        return false;
      }
      current = struct.apply(step).dataType();
    }
    return true;
  }

  // Fixtures. The elements the pruned schemas remove are never populated here.

  @Nonnull
  private static Patient patient1() {
    final Patient patient = new Patient();
    patient.setId("p1");
    patient.setGender(AdministrativeGender.FEMALE);
    patient.addName().addGiven("Ann").addGiven("Bea");
    patient.setMaritalStatus(
        new CodeableConcept(
            new Coding("http://terminology.hl7.org/CodeSystem/v3-MaritalStatus", "M", null)));
    patient
        .addContact()
        .addTelecom(
            new ContactPoint().setSystem(ContactPoint.ContactPointSystem.PHONE).setValue("123"));
    return patient;
  }

  @Nonnull
  private static Patient patient2() {
    final Patient patient = new Patient();
    patient.setId("p2");
    patient.setGender(AdministrativeGender.MALE);
    patient.addName().addGiven("Cal");
    patient.addName().addGiven("Dan");
    return patient;
  }

  /**
   * Populates every Patient element a case removes, so that the full schema carries each of them.
   */
  @Nonnull
  private static Patient patientFiller() {
    final Patient patient = new Patient();
    patient.setId("patient-filler");
    patient.setActive(true);
    patient.addTelecom().setValue("456");
    patient.getManagingOrganization().setReference("Organization/o1");
    patient
        .addName()
        .setFamily("Fil")
        .addPrefix("Dr")
        .getPeriod()
        .setStartElement(new DateTimeType("2020-01-01"));
    patient.getMaritalStatus().setText("married");
    patient.addContact().getName().addGiven("Kin");
    patient.addAddress().setCity("Town");
    patient.getContactFirstRep().getAddress().setCity("Village");
    patient.addGeneralPractitioner().setReference("Practitioner/pr1");
    // An id and an extension on a primitive store its metadata group, so that the schema carries
    // the group. HAPI encodes the id of a primitive only where the primitive has an extension.
    final HumanName name = patient.getNameFirstRep();
    withMetadata(name.getFamilyElement(), "family-id");
    withMetadata(name.addGivenElement().setValue("Gil"), "given-id");
    withMetadata(patient.getContactFirstRep().getName().getGiven().get(0), "contact-given-id");
    withMetadata(patient.getMaritalStatus().getTextElement(), "text-id");
    return patient;
  }

  private static void withMetadata(
      @Nonnull final PrimitiveType<?> primitive, @Nonnull final String id) {
    primitive.setId(id);
    primitive.addExtension("http://example.org/filler", new StringType(id));
  }

  @Nonnull
  private static Questionnaire questionnaire1() {
    final Questionnaire questionnaire = new Questionnaire();
    questionnaire.setId("q1");
    questionnaire.setStatus(PublicationStatus.ACTIVE);
    questionnaire.addItem().setLinkId("1").setType(QuestionnaireItemType.DISPLAY);
    return questionnaire;
  }

  @Nonnull
  private static Questionnaire questionnaire2() {
    final Questionnaire questionnaire = new Questionnaire();
    questionnaire.setId("q2");
    questionnaire.setStatus(PublicationStatus.ACTIVE);
    return questionnaire;
  }

  /** Populates every Questionnaire element a case removes, including {@code item} itself. */
  @Nonnull
  private static Questionnaire questionnaireFiller() {
    final Questionnaire questionnaire = new Questionnaire();
    questionnaire.setId("questionnaire-filler");
    questionnaire.setStatus(PublicationStatus.ACTIVE);
    questionnaire
        .addItem()
        .setLinkId("f")
        .setType(QuestionnaireItemType.BOOLEAN)
        .addEnableWhen()
        .setQuestion("1")
        .setOperator(QuestionnaireItemOperator.EXISTS)
        .setAnswer(new BooleanType(true));
    return questionnaire;
  }

  /**
   * Populates every Observation element a case removes. A resource holds one variant of a choice,
   * so each top-level variant needs its own filler, while one filler's components hold the nested
   * ones.
   */
  @Nonnull
  private static List<Observation> observationFillers() {
    final Observation string = observationFiller("string", new StringType("s"));
    string.addComponent().setValue(new StringType("s"));
    string.addComponent().setValue(new CodeableConcept().setText("t"));
    string.addComponent().setValue(new IntegerType(1));
    return List.of(
        string,
        observationFiller("boolean", new BooleanType(true)),
        observationFiller("concept", new CodeableConcept().setText("t")),
        observationFiller("integer", new IntegerType(1)));
  }

  @Nonnull
  private static Observation observationFiller(
      @Nonnull final String variant, @Nonnull final Type value) {
    final Observation observation = new Observation();
    observation.setId("observation-filler-" + variant);
    observation.setValue(value);
    return observation;
  }

  @Nonnull
  private static Observation observation1() {
    final Observation observation = new Observation();
    observation.setId("o1");
    observation.setValue(new Quantity().setValue(5).setUnit("mg"));
    final ObservationComponentComponent component = observation.addComponent();
    component.setCode(new CodeableConcept().setText("c"));
    component.setValue(new Quantity().setValue(3).setUnit("mg"));
    return observation;
  }

  @Nonnull
  private static Observation observation2() {
    final Observation observation = new Observation();
    observation.setId("o2");
    observation.addComponent().setCode(new CodeableConcept().setText("d"));
    return observation;
  }
}
