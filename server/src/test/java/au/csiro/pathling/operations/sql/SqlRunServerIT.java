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

package au.csiro.pathling.operations.sql;

import static au.csiro.pathling.operations.sqlquery.SqlLibraryParser.LIBRARY_TYPE_SYSTEM;
import static au.csiro.pathling.operations.sqlquery.SqlLibraryParser.SQL_QUERY_TYPE_CODE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assumptions.assumeThat;

import au.csiro.pathling.operations.sqlquery.SqlLibraryParser;
import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.parser.IParser;
import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Attachment;
import org.hl7.fhir.r4.model.CodeableConcept;
import org.hl7.fhir.r4.model.Coding;
import org.hl7.fhir.r4.model.Enumerations.PublicationStatus;
import org.hl7.fhir.r4.model.Library;
import org.hl7.fhir.r4.model.OperationOutcome;
import org.hl7.fhir.r4.model.OperationOutcome.OperationOutcomeIssueComponent;
import org.hl7.fhir.r4.model.ParameterDefinition;
import org.hl7.fhir.r4.model.ParameterDefinition.ParameterUse;
import org.hl7.fhir.r4.model.Patient;
import org.hl7.fhir.r4.model.RelatedArtifact;
import org.hl7.fhir.r4.model.RelatedArtifact.RelatedArtifactType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * Integration tests of the SQL on FHIR run and export operations, which share one server whose data
 * source holds the subjects of {@link SqlRunTestConfiguration}. Each nested class was a test class
 * of its own, with a JVM, Spring context, Spark session and Tomcat of its own. Neither writes to
 * the data source.
 *
 * @author John Grimes
 */
@Tag("IntegrationTest")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ResourceLock(value = "wiremock", mode = ResourceAccessMode.READ_WRITE)
@ActiveProfiles({"integration-test"})
@Import(SqlRunTestConfiguration.class)
class SqlRunServerIT {

  @DynamicPropertySource
  static void configureProperties(final DynamicPropertyRegistry registry) {
    final Path warehouseDir =
        Path.of("src/test/resources/test-data/bulk/fhir/delta").toAbsolutePath();
    registry.add("pathling.storage.warehouseUrl", () -> "file://" + warehouseDir);
  }

  /**
   * End-to-end integration tests for the system-level {@code $sql-run} operation, driving each way
   * a subject can be supplied over both HTTP verbs.
   *
   * <p>Backed by {@link SqlRunTestConfiguration}, which substitutes an in-memory data source
   * holding the stored ViewDefinition, SQLQuery and SQLView subjects together with the Patient data
   * they project.
   *
   * @author John Grimes
   */
  @Nested
  class SqlRunProvider {

    private static final Gson GSON = new Gson();

    private static final String PATH = "/fhir/$sql-run";

    /** A canonical URL that is not stored on the server, so it must be satisfied by context. */
    private static final String AD_HOC_VIEW_URL =
        "https://pathling.csiro.au/test/ViewDefinition/Adh";

    /**
     * The error for a column over {@code meta.profile}, which is a canonical, that declares string.
     */
    private static final String TYPE_MISMATCH_MESSAGE =
        "Column 'profile' with path '$this' has type canonical, but the column declares type"
            + " string";

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @Autowired private FhirContext fhirContext;

    @Autowired private SparkSession sparkSession;

    private IParser jsonParser;

    @BeforeEach
    void setup() {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              // Resolving a dependency graph plans a deeper Spark query than the 5s default allows.
              .responseTimeout(Duration.ofSeconds(60))
              .build();
      jsonParser = fhirContext.newJsonParser();
    }

    // -------------------------------------------------------------------------
    // Stored subjects over GET.
    // -------------------------------------------------------------------------

    @Test
    void getsStoredViewByCanonicalAsCsv() {
      // A stored ViewDefinition resolved by canonical URL, rendered as CSV with a header row.
      final String body =
          getOk(
              PATH
                  + "?subjectCanonical="
                  + SqlRunTestConfiguration.PATIENT_VIEW_URL
                  + "&_format=csv",
              SqlRunFormat.CSV);

      final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
      assertThat(lines).hasSize(4);
      assertThat(lines.get(0)).isEqualTo("id,family_name");
      assertThat(lines.subList(1, 4))
          .containsExactlyInAnyOrder("p1,Smith", "p2,Johnson", "p3,Williams");
    }

    @Test
    void getsStoredViewByReferenceWithRepeatedPatientFilter() {
      // A stored ViewDefinition resolved by relative reference, with the projected data restricted
      // to
      // two of the three patients by a repeated patient parameter.
      final String body =
          getOk(
              PATH
                  + "?subjectReference=ViewDefinition/"
                  + SqlRunTestConfiguration.PATIENT_VIEW_ID
                  + "&patient=Patient/p1&patient=Patient/p3&_format=ndjson",
              SqlRunFormat.NDJSON);

      final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
      assertThat(lines).hasSize(2);
      assertThat(body).contains("Smith").contains("Williams").doesNotContain("Johnson");
    }

    // -------------------------------------------------------------------------
    // Stored subjects over POST.
    // -------------------------------------------------------------------------

    @Test
    void postsStoredQueryByReferenceWithBoundParameter() {
      // A stored SQLQuery resolved by relative reference, with its declared 'family' parameter
      // bound
      // at request time; only the matching patient is returned.
      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              referenceParameter(
                  "subjectReference", "Library/" + SqlRunTestConfiguration.PATIENTS_BY_FAMILY_ID),
              stringParameter("_format", SqlRunFormat.NDJSON.getCode()),
              boundParameters("family", "Johnson")));

      final String body = postOk(GSON.toJson(parameters), SqlRunFormat.NDJSON);

      final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
      assertThat(lines).hasSize(1);
      assertThat(body).contains("\"family_name\":\"Johnson\"").contains("\"id\":\"p2\"");
    }

    @Test
    void postsStoredSqlViewByCanonical() {
      // A stored SQLView is an admissible subject in its own right, not only as a dependency.
      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              stringParameter(
                  "subjectCanonical",
                  SqlRunTestConfiguration.libraryUrl(SqlRunTestConfiguration.ALL_PATIENTS_ID)),
              stringParameter("_format", SqlRunFormat.NDJSON.getCode())));

      final String body = postOk(GSON.toJson(parameters), SqlRunFormat.NDJSON);

      assertThat(body.lines().filter(line -> !line.isBlank())).hasSize(3);
      assertThat(body).contains("Smith").contains("Johnson").contains("Williams");
    }

    // -------------------------------------------------------------------------
    // Inline subjects.
    // -------------------------------------------------------------------------

    @Test
    void postsInlineQueryWithInlineContext() {
      // An inline SQLQuery depends on a canonical the server does not hold; the request supplies
      // that
      // ViewDefinition inline as context, and the dependency resolves against it.
      final Library library =
          sqlQueryLibrary("SELECT id, family_name FROM adh ORDER BY id", "adh", AD_HOC_VIEW_URL);

      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              resourceParameter("subjectResource", jsonParser.encodeResourceToString(library)),
              resourceParameter("context", adHocViewJson()),
              stringParameter("_format", SqlRunFormat.NDJSON.getCode())));

      final String body = postOk(GSON.toJson(parameters), SqlRunFormat.NDJSON);

      assertThat(body.lines().filter(line -> !line.isBlank())).hasSize(3);
      assertThat(body).contains("Smith").contains("Johnson").contains("Williams");
    }

    @Test
    void postsInlineViewOverInlineResourceData() {
      // An inline ViewDefinition projects the resources supplied inline with the request, rather
      // than
      // the data held by the server.
      final Patient inlinePatient = new Patient();
      inlinePatient.setId("inline-1");
      inlinePatient.addName().setFamily("Inline");

      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              resourceParameter("subjectResource", adHocViewJson()),
              stringParameter("resource", jsonParser.encodeResourceToString(inlinePatient)),
              stringParameter("_format", SqlRunFormat.NDJSON.getCode())));

      final String body = postOk(GSON.toJson(parameters), SqlRunFormat.NDJSON);

      final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
      assertThat(lines).hasSize(1);
      assertThat(body).contains("inline-1").contains("Inline");
      // The server's own patients are not projected.
      assertThat(body).doesNotContain("Smith");
    }

    // -------------------------------------------------------------------------
    // Formats available only to a SQL subject.
    // -------------------------------------------------------------------------

    @Test
    void fhirFormatForSqlSubjectReturnsParametersRows() {
      // The fhir format is available to a SQL subject, and renders each row as a Parameters
      // resource.
      final Library library =
          sqlQueryLibrary("SELECT id, family_name FROM adh ORDER BY id", "adh", AD_HOC_VIEW_URL);

      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              resourceParameter("subjectResource", jsonParser.encodeResourceToString(library)),
              resourceParameter("context", adHocViewJson()),
              stringParameter("_format", SqlRunFormat.FHIR.getCode())));

      final String body = postOk(GSON.toJson(parameters), SqlRunFormat.FHIR);

      assertThat(body).contains("Parameters").contains("family_name").contains("Smith");
    }

    // ------------------------------------------------------------------------
    // Parameters that cannot be expressed in a query string.
    // ------------------------------------------------------------------------

    // A resource-carrying parameter has no query-string form, so a GET naming one is refused by the
    // operation itself. Asserted at the wire, because that is the layer where the refusal has to
    // happen: the framework's own binding would otherwise answer first, with a different status.
    @ParameterizedTest
    @ValueSource(strings = {"subjectResource", "parameters", "context", "resource"})
    void rejectsAResourceCarryingParameterOverGet(final String parameterName) {
      final byte[] body =
          webTestClient
              .get()
              .uri(
                  "http://localhost:"
                      + port
                      + PATH
                      + "?subjectReference=ViewDefinition/"
                      + SqlRunTestConfiguration.PATIENT_VIEW_ID
                      + "&"
                      + parameterName
                      + "=x")
              .header("Accept", "application/fhir+json")
              .exchange()
              .expectStatus()
              .isBadRequest()
              .expectBody()
              .returnResult()
              .getResponseBodyContent();

      assertThat(new String(body == null ? new byte[0] : body, StandardCharsets.UTF_8))
          .contains("\"code\":\"invalid\"")
          .contains(parameterName);
    }

    // -------------------------------------------------------------------------
    // Unbound parameters.
    // -------------------------------------------------------------------------

    // A parameter the subject declares but the request never binds is a client fault, not a server
    // one. It is answered with a 400 naming the parameters element and the parameter at fault,
    // rather than reaching the SQL engine and surfacing as an opaque 500.
    @Test
    void rejectsASubjectWhoseDeclaredParameterIsNotBound() {
      final String body =
          postExpectStatus(parameterisedSqlQueryRequest(null), 400, "application/fhir+json");

      assertThat(body)
          .contains("\"code\":\"invalid\"")
          .contains("\"expression\":[\"parameters\"]")
          .contains("family");
    }

    // The bound case is unchanged, so the rejection cannot be reached by declaring a parameter
    // alone.
    @Test
    void runsASubjectWhoseDeclaredParameterIsBound() {
      final String body = postOk(parameterisedSqlQueryRequest("Johnson"), SqlRunFormat.NDJSON);

      final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
      assertThat(lines).hasSize(1);
      assertThat(body).contains("\"family_name\":\"Johnson\"").contains("\"id\":\"p2\"");
    }

    // -------------------------------------------------------------------------
    // Analysis failures.
    // -------------------------------------------------------------------------

    // A column that does not exist is a fault Spark's analyser catches, not one SqlValidator does.
    // It is a conformant subject that cannot be processed, so it is a 422 naming the subject, and
    // it
    // carries Spark's own message - including the "did you mean" suggestions, which are what makes
    // the failure actionable rather than opaque.
    @Test
    void reportsAnUnresolvedColumnAsAnUnprocessableSubject() {
      final String body =
          postExpectStatus(
              inlineSqlQueryRequest("SELECT no_such_col FROM adh"), 422, "application/fhir+json");

      assertThat(body)
          .contains("\"code\":\"invalid\"")
          .contains("\"subject\"")
          .contains("UNRESOLVED_COLUMN")
          .contains("no_such_col");
      // The analyser's suggestions name the columns the subject's own dependency declares.
      assertThat(body).contains("family_name");
      // Spark's getMessage would append the unresolved logical plan, naming the internal
      // request-scoped views the dependency graph was materialised under. It is not returned.
      assertThat(body).doesNotContain("SubqueryAlias").doesNotContain("Project [");
    }

    // The unresolved reference is reported whatever wraps it, so a subquery the outer plan never
    // reads from is still analysed rather than being optimised away into a success.
    @Test
    void reportsAnUnresolvedColumnInsideASubquery() {
      final String body =
          postExpectStatus(
              inlineSqlQueryRequest("SELECT * FROM (SELECT no_such_col FROM adh) x LIMIT 0"),
              422,
              "application/fhir+json");

      assertThat(body).contains("\"code\":\"invalid\"").contains("no_such_col");
    }

    // An unknown function name is deliberately left for Spark's analyser by SqlValidator, on the
    // grounds that its message is more helpful than a synthetic rejection. That only holds if the
    // message reaches the caller.
    @Test
    void reportsAnUnknownFunctionAsAnUnprocessableSubject() {
      final String body =
          postExpectStatus(
              inlineSqlQueryRequest("SELECT no_such_fn(id) FROM adh"),
              422,
              "application/fhir+json");

      assertThat(body).contains("\"code\":\"invalid\"").contains("no_such_fn");
    }

    // The faults SqlValidator catches statically keep their existing status. Analysis translation
    // must not pull a parameter-level rejection up or down into a different tier.
    @Test
    void leavesStaticallyDetectedFaultsAsBadRequests() {
      // Malformed SQL, a table the subject never declared, and a disallowed operation.
      postExpectStatus(inlineSqlQueryRequest("SELEKT id FROM adh"), 400, "application/fhir+json");
      postExpectStatus(inlineSqlQueryRequest("SELECT x FROM nope"), 400, "application/fhir+json");
      postExpectStatus(inlineSqlQueryRequest("DROP TABLE adh"), 400, "application/fhir+json");
    }

    // A built-in function that opens a URL named in the SQL is rejected as a 400 before the query
    // runs, so the server makes no request to that URL (issue 2978).
    @Test
    void rejectsAFunctionThatOpensAUrlBeforeAnyRequestIsMade() throws IOException {
      final AtomicInteger requests = new AtomicInteger();
      final HttpServer listener =
          HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      listener.createContext(
          "/",
          exchange -> {
            requests.incrementAndGet();
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
          });
      listener.start();
      try {
        final String url =
            "http://127.0.0.1:" + listener.getAddress().getPort() + "/latest/meta-data/";
        final String body =
            postExpectStatus(
                inlineSqlQueryRequest(
                    "SELECT from_xml('<a/>', 'a STRING', map('rowValidationXSDPath','"
                        + url
                        + "')) AS x"),
                400,
                "application/fhir+json");
        assertThat(body).contains("disallowed function: from_xml");
      } finally {
        listener.stop(0);
      }
      assertThat(requests).hasValue(0);
    }

    @Test
    void fhirFormatIsRejectedForAViewDefinitionSubject() {
      // The fhir format is not available to a ViewDefinition subject, whose result is a flat table.
      getExpectStatus(
          PATH + "?subjectCanonical=" + SqlRunTestConfiguration.PATIENT_VIEW_URL + "&_format=fhir",
          400);
    }

    // -------------------------------------------------------------------------
    // A column whose declared type differs from the type of its path.
    // -------------------------------------------------------------------------

    // A declared type that differs from the type of the column's path is a fault in the
    // ViewDefinition, and is reported as a 400. It used to surface as an opaque 500 (issue 2865).
    @Test
    void reportsAColumnTypeMismatchInTheSubjectAsABadRequest() {
      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              resourceParameter("subjectResource", typeMismatchViewJson()),
              stringParameter("_format", SqlRunFormat.NDJSON.getCode())));

      final String body = postExpectStatus(GSON.toJson(parameters), 400, "application/fhir+json");

      assertThat(body).contains("Invalid ViewDefinition: " + TYPE_MISMATCH_MESSAGE);
    }

    @Test
    void reportsAColumnTypeMismatchInAContextViewAgainstTheContextParameter() {
      // The subject is valid; the fault is in the ViewDefinition supplied as context, so the
      // outcome
      // names the context parameter rather than the subject.
      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              resourceParameter(
                  "subjectResource",
                  jsonParser.encodeResourceToString(
                      sqlQueryLibrary("SELECT profile FROM adh", "adh", AD_HOC_VIEW_URL))),
              resourceParameter("context", typeMismatchViewJson()),
              stringParameter("_format", SqlRunFormat.NDJSON.getCode())));

      final String body = postExpectStatus(GSON.toJson(parameters), 400, "application/fhir+json");

      assertThat(body)
          .contains("\"code\":\"invalid\"")
          .contains("\"expression\":[\"context\"]")
          .contains("A 'context' ViewDefinition is invalid: " + TYPE_MISMATCH_MESSAGE);
    }

    // -------------------------------------------------------------------------
    // Columns Spark materialises as java.time values.
    // -------------------------------------------------------------------------

    // Spark hands a TIMESTAMP_NTZ column to the streamer as a java.time.LocalDateTime, a day-time
    // interval as a java.time.Duration and a year-month interval as a java.time.Period. Gson has no
    // built-in adapter for any of them, and cannot reflect over java.base under JPMS, so before the
    // fix each of the requests below failed with a JsonIOException surfacing as an opaque 500. The
    // expected strings are the JDK toString() forms, which is what CSV has always emitted.

    @Test
    void serialisesTimestampNtzAsIso8601StringInNdjson() {
      // US1: a TIMESTAMP_NTZ column returns 200 in NDJSON, carrying the canonical ISO-8601 string.
      final JsonObject row = onlyNdjsonRow(SqlRunTestConfiguration.JAVA_TIME_TYPES_ID);

      assertThat(row.get("ts_ntz").getAsString()).isEqualTo("2020-01-01T12:00");
    }

    @Test
    void serialisesTimestampNtzAsIso8601StringInJson() {
      // US1: the same holds for the single-document JSON array form, which serialises the whole
      // result through one Gson call rather than one per row.
      final JsonObject row = onlyJsonRow(SqlRunTestConfiguration.JAVA_TIME_TYPES_ID);

      assertThat(row.get("ts_ntz").getAsString()).isEqualTo("2020-01-01T12:00");
    }

    @Test
    void serialisesIntervalsAsIso8601StringsInNdjson() {
      // US2: both interval kinds return 200 in NDJSON, as an ISO-8601 duration and period
      // respectively.
      final JsonObject row = onlyNdjsonRow(SqlRunTestConfiguration.JAVA_TIME_TYPES_ID);

      assertThat(row.get("dt").getAsString()).isEqualTo("PT1H");
      assertThat(row.get("ym").getAsString()).isEqualTo("P1Y");
    }

    @Test
    void serialisesIntervalsAsIso8601StringsInJson() {
      // US2: and in the JSON array form.
      final JsonObject row = onlyJsonRow(SqlRunTestConfiguration.JAVA_TIME_TYPES_ID);

      assertThat(row.get("dt").getAsString()).isEqualTo("PT1H");
      assertThat(row.get("ym").getAsString()).isEqualTo("P1Y");
    }

    @Test
    void ndjsonJsonAndCsvAgreeOnJavaTimeValues() {
      // US3: one value has one serialised form, whichever format asked for it. CSV is the
      // reference,
      // because it already emitted the canonical strings before the fix - so the CSV assertions
      // here
      // hold both before and after it, pinning CSV as unchanged while the JSON forms are brought
      // into line with it.
      final JsonObject ndjsonRow = onlyNdjsonRow(SqlRunTestConfiguration.JAVA_TIME_TYPES_ID);
      final JsonObject jsonRow = onlyJsonRow(SqlRunTestConfiguration.JAVA_TIME_TYPES_ID);
      final String csvBody =
          postOk(
              storedLibraryRequest(SqlRunTestConfiguration.JAVA_TIME_TYPES_ID, SqlRunFormat.CSV),
              SqlRunFormat.CSV);

      final List<String> csvLines = csvBody.lines().filter(line -> !line.isBlank()).toList();
      assertThat(csvLines).hasSize(2);
      assertThat(csvLines.get(0)).isEqualTo("ts_ntz,dt,ym");
      assertThat(csvLines.get(1)).isEqualTo("2020-01-01T12:00,PT1H,P1Y");

      // Compare the parsed values against the CSV fields, column by column.
      final String[] csvValues = csvLines.get(1).split(",", -1);
      assertThat(ndjsonRow.get("ts_ntz").getAsString()).isEqualTo(csvValues[0]);
      assertThat(jsonRow.get("ts_ntz").getAsString()).isEqualTo(csvValues[0]);
      assertThat(ndjsonRow.get("dt").getAsString()).isEqualTo(csvValues[1]);
      assertThat(jsonRow.get("dt").getAsString()).isEqualTo(csvValues[1]);
      assertThat(ndjsonRow.get("ym").getAsString()).isEqualTo(csvValues[2]);
      assertThat(jsonRow.get("ym").getAsString()).isEqualTo(csvValues[2]);
    }

    @Test
    void fhirFormatMapsTimestampNtzToValueDateTime() {
      // US5: the fhir format does not go through Gson's object model at all - it writes a typed
      // value[x] per column - so its handling of TIMESTAMP_NTZ must be untouched by the fix. The
      // subject here carries no interval column, since one of those is refused outright below.
      final String body =
          postOk(
              storedLibraryRequest(
                  SqlRunTestConfiguration.TIMESTAMP_NTZ_ONLY_ID, SqlRunFormat.FHIR),
              SqlRunFormat.FHIR);

      final JsonObject parameters = JsonParser.parseString(body).getAsJsonObject();
      final JsonArray rows = parameters.getAsJsonArray("parameter");
      assertThat(rows.size()).isEqualTo(1);
      final JsonArray parts = rows.get(0).getAsJsonObject().getAsJsonArray("part");
      assertThat(parts.size()).isEqualTo(1);
      final JsonObject part = parts.get(0).getAsJsonObject();
      assertThat(part.get("name").getAsString()).isEqualTo("ts_ntz");
      assertThat(part.get("valueDateTime").getAsString()).isEqualTo("2020-01-01T12:00");
    }

    @Test
    void fhirFormatRejectsAnIntervalColumn() {
      // US5: an interval column has no FHIR primitive equivalent, so the fhir format refuses the
      // result as unprocessable and names the offending column. The fix must not turn that refusal
      // into a success by serialising the interval as a string.
      final String body =
          postExpectStatus(
              storedLibraryRequest(SqlRunTestConfiguration.JAVA_TIME_TYPES_ID, SqlRunFormat.FHIR),
              422,
              "application/fhir+json");

      final OperationOutcome outcome = (OperationOutcome) jsonParser.parseResource(body);
      final String diagnostics =
          outcome.getIssue().stream()
              .map(OperationOutcomeIssueComponent::getDiagnostics)
              .filter(Objects::nonNull)
              .reduce((a, b) -> a + "; " + b)
              .orElse("");
      assertThat(diagnostics)
          .contains("cannot be expressed as a FHIR primitive")
          .contains("Column 'dt'");
    }

    // -------------------------------------------------------------------------
    // Columns Spark materialises as java.sql values.
    // -------------------------------------------------------------------------

    // Spark hands a DATE column to the streamer as a java.sql.Date and a TIMESTAMP column as a
    // java.sql.Timestamp. Each format must render them as ISO-8601 strings that depend on neither
    // the
    // locale nor the time zone of the JVM. The timestamp literals carry an explicit zone so that
    // the
    // expected instants do not depend on the Spark session time zone, and the second one predates
    // the
    // Gregorian cutover, before which Spark rebases the values it builds onto the Julian calendar.
    @ParameterizedTest
    @EnumSource(
        value = SqlRunFormat.class,
        names = {"NDJSON", "JSON", "CSV", "FHIR"})
    void serialisesDateAndTimestampAsIso8601Strings(final SqlRunFormat format) {
      final Map<String, String> row =
          onlyRowAsStrings(
              "SELECT DATE'2026-01-02' AS d, TIMESTAMP'2026-01-02 03:04:05Z' AS ts,"
                  + " TIMESTAMP'1000-01-01 00:00:00Z' AS ancient_ts FROM adh LIMIT 1",
              format);

      assertThat(row)
          .containsExactly(
              entry("d", "2026-01-02"),
              entry("ts", "2026-01-02T03:04:05Z"),
              entry("ancient_ts", "1000-01-01T00:00:00Z"));
    }

    // -------------------------------------------------------------------------
    // Optimiser faults.
    // -------------------------------------------------------------------------

    // A correlated subquery over the output of a UNION ALL is valid SQL, but Spark's
    // PushProjectionThroughUnion optimiser rule fails on it with a NoSuchElementException
    // (SPARK-59042). The server's default Spark configuration excludes that rule, so the query
    // runs.
    @Test
    void runsACorrelatedSubqueryOverAUnionAll() {
      final String body =
          postOk(
              inlineSqlQueryRequest(
                  "WITH a AS ("
                      + " SELECT family_name f, count(*) n FROM adh GROUP BY family_name"
                      + " UNION ALL"
                      + " SELECT family_name, count(*) FROM adh GROUP BY family_name"
                      + ") SELECT a.*, EXISTS(SELECT 1 FROM adh p WHERE p.family_name = a.f) e"
                      + " FROM a"),
              SqlRunFormat.NDJSON);

      // Each of the three family names appears once in each branch of the union, and each exists.
      final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
      assertThat(lines).hasSize(6);
      assertThat(lines)
          .allSatisfy(line -> assertThat(line).contains("\"n\":1").contains("\"e\":true"));
      assertThat(body).contains("Smith").contains("Johnson").contains("Williams");
    }

    // -------------------------------------------------------------------------
    // Evaluation failures.
    // -------------------------------------------------------------------------

    // A view projecting a singular column over a Patient with two names fails when Spark evaluates
    // the row, not when the query is planned. Nothing may be written before that evaluation, or the
    // response is committed as a 200 and the failure can no longer be reported. The status is the
    // one
    // the export path uses for the same failure.
    @ParameterizedTest
    @ValueSource(strings = {"csv", "ndjson", "json"})
    void reportsAViewEvaluationFailureBeforeTheFirstRowAsABadRequest(final String format) {
      final String body =
          postExpectStatus(
              inlineViewRequest(format, null, patient("bad", "Smith", "Jones")),
              400,
              "application/fhir+json");

      assertThat(body).contains("OperationOutcome").contains("single element");
    }

    // The scenario in the report: a limit large enough to reach the failing resource. A limited
    // result is gathered into a single partition, so every row that could be returned is evaluated
    // before the first is available, and a failure anywhere in it is reported with a status.
    @Test
    void reportsAViewEvaluationFailureAfterAGoodRowAsABadRequestWhenLimited() {
      final String body =
          postExpectStatus(
              inlineViewRequest("csv", 1000, patient("good", "Smith"), patient("bad", "A", "B")),
              400,
              "application/fhir+json");

      assertThat(body).contains("OperationOutcome").contains("single element");
    }

    // The same holds for a SQL subject, which reaches the response through a different streamer.
    @ParameterizedTest
    @ValueSource(strings = {"csv", "ndjson", "json", "fhir"})
    void reportsASqlEvaluationFailureBeforeTheFirstRowAsABadRequest(final String format) {
      final String body =
          postExpectStatus(
              inlineSqlQueryRequest(
                  "SELECT id, raise_error('evaluation failed') AS failure FROM adh", format),
              400,
              "application/fhir+json");

      assertThat(body).contains("OperationOutcome").contains("evaluation failed");
    }

    // The scenario in the report: comparing a string column with a number makes Spark cast the
    // string
    // to BIGINT, which fails on the first value that is not an integer. That is a data exception in
    // the caller's own SQL, raised while the aggregate is computed and before anything is written,
    // so
    // it is a 422 naming the subject and carrying Spark's message rather than an opaque 500.
    @Test
    void reportsADataExceptionInAnAggregateAsAnUnprocessableSubject() {
      final String body =
          postExpectStatus(
              inlineSqlQueryRequest(
                  "SELECT COUNT(*) AS n FROM adh WHERE family_name >= 90",
                  SqlRunFormat.CSV.getCode()),
              422,
              "application/fhir+json");

      assertThat(body)
          .contains("\"code\":\"invalid\"")
          .contains("\"subject\"")
          .contains("CAST_INVALID_INPUT")
          .contains("BIGINT");
      // The message is Spark's own, not the wrapper that names the failed stage and task.
      assertThat(body).doesNotContain("Unexpected error occurred").doesNotContain("stage failure");
    }

    // A data exception raised while the first batch of rows is evaluated is reported the same way
    // in
    // every streamed format, since nothing has been written when it is raised.
    @ParameterizedTest
    @ValueSource(strings = {"csv", "ndjson", "json", "fhir"})
    void reportsADataExceptionBeforeTheFirstRowAsAnUnprocessableSubject(final String format) {
      final String body =
          postExpectStatus(
              inlineSqlQueryRequest("SELECT id, CAST(family_name AS INT) AS n FROM adh", format),
              422,
              "application/fhir+json");

      assertThat(body).contains("\"subject\"").contains("CAST_INVALID_INPUT");
    }

    // Division by zero under ANSI mode is another data exception, from a different SQLSTATE in the
    // same class, and is reported the same way.
    @Test
    void reportsADivisionByZeroAsAnUnprocessableSubject() {
      final String body =
          postExpectStatus(
              inlineSqlQueryRequest("SELECT id, 1 / (LENGTH(id) - LENGTH(id)) AS q FROM adh"),
              422,
              "application/fhir+json");

      assertThat(body).contains("\"subject\"").contains("DIVIDE_BY_ZERO");
    }

    // Without a limit, rows are fetched one partition at a time, so a failure in a later partition
    // happens after earlier rows have been sent and the 200 is already committed. The response must
    // then be cut off without its terminating chunk, so that the client sees a failed transfer
    // rather than a complete result that is silently missing rows.
    @Test
    void abortsTheResponseWhenEvaluationFailsAfterRowsHaveBeenSent() throws Exception {
      // The two resources are placed in separate partitions only when Spark has more than one.
      assumeThat(sparkSession.sparkContext().defaultParallelism()).isGreaterThan(1);
      final HttpRequest request =
          HttpRequest.newBuilder(URI.create("http://localhost:" + port + PATH))
              .header("Content-Type", "application/fhir+json")
              .POST(
                  BodyPublishers.ofString(
                      inlineViewRequest(
                          "csv", null, patient("good", "Smith"), patient("bad", "A", "B"))))
              .build();
      final ByteArrayOutputStream received = new ByteArrayOutputStream();
      try (final HttpClient client =
          HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
        final HttpResponse<InputStream> response =
            client.send(request, BodyHandlers.ofInputStream());

        // The status was committed with the first row.
        assertThat(response.statusCode()).isEqualTo(200);
        try (final InputStream body = response.body()) {
          assertThatThrownBy(() -> body.transferTo(received)).isInstanceOf(IOException.class);
        }
      }
      // The rows sent before the failure arrived, but the transfer did not complete.
      assertThat(received.toString(StandardCharsets.UTF_8)).contains("good,Smith");
    }

    // -------------------------------------------------------------------------
    // Helpers.
    // -------------------------------------------------------------------------

    /**
     * Builds a POST body carrying an inline SQLQuery Library over the ad-hoc view as its context.
     */
    @Nonnull
    private String inlineSqlQueryRequest(@Nonnull final String sql) {
      return inlineSqlQueryRequest(sql, SqlRunFormat.NDJSON.getCode());
    }

    /**
     * Builds a POST body carrying an inline SQLQuery Library over the ad-hoc view as its context,
     * in the given output format.
     */
    @Nonnull
    private String inlineSqlQueryRequest(@Nonnull final String sql, @Nonnull final String format) {
      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              resourceParameter(
                  "subjectResource",
                  jsonParser.encodeResourceToString(sqlQueryLibrary(sql, "adh", AD_HOC_VIEW_URL))),
              resourceParameter("context", adHocViewJson()),
              stringParameter("_format", format)));
      return GSON.toJson(parameters);
    }

    /**
     * Runs the given SQL as an inline SQLQuery in the given format, asserts that it produced
     * exactly one row, and returns that row as column names mapped to the string form of their
     * values.
     */
    @Nonnull
    private Map<String, String> onlyRowAsStrings(
        @Nonnull final String sql, @Nonnull final SqlRunFormat format) {
      final String body = postOk(inlineSqlQueryRequest(sql, format.getCode()), format);
      final Map<String, String> row = new LinkedHashMap<>();
      switch (format) {
        case NDJSON -> {
          final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
          assertThat(lines).hasSize(1);
          JsonParser.parseString(lines.get(0))
              .getAsJsonObject()
              .entrySet()
              .forEach(member -> row.put(member.getKey(), member.getValue().getAsString()));
        }
        case JSON -> {
          final JsonArray rows = JsonParser.parseString(body).getAsJsonArray();
          assertThat(rows.size()).isEqualTo(1);
          rows.get(0)
              .getAsJsonObject()
              .entrySet()
              .forEach(member -> row.put(member.getKey(), member.getValue().getAsString()));
        }
        case CSV -> {
          final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
          assertThat(lines).hasSize(2);
          final String[] names = lines.get(0).split(",", -1);
          final String[] values = lines.get(1).split(",", -1);
          for (int i = 0; i < names.length; i++) {
            row.put(names[i], values[i]);
          }
        }
        case FHIR -> {
          final JsonArray rows =
              JsonParser.parseString(body).getAsJsonObject().getAsJsonArray("parameter");
          assertThat(rows.size()).isEqualTo(1);
          // Each part carries its column name and a single typed value[x] member.
          rows.get(0)
              .getAsJsonObject()
              .getAsJsonArray("part")
              .forEach(
                  part ->
                      part.getAsJsonObject().entrySet().stream()
                          .filter(member -> member.getKey().startsWith("value"))
                          .forEach(
                              member ->
                                  row.put(
                                      part.getAsJsonObject().get("name").getAsString(),
                                      member.getValue().getAsString())));
        }
        default -> throw new IllegalArgumentException("Unsupported format: " + format);
      }
      return row;
    }

    /**
     * Builds a POST body carrying an inline ViewDefinition that projects each Patient's id and a
     * singular family name, over the given inline Patients. A Patient with more than one name fails
     * that projection when its row is evaluated.
     */
    @Nonnull
    private String inlineViewRequest(
        @Nonnull final String format, @Nullable final Integer limit, final Patient... patients) {
      final Map<String, Object> view = new LinkedHashMap<>();
      view.put("resourceType", "ViewDefinition");
      view.put("status", "active");
      view.put("resource", "Patient");
      view.put(
          "select",
          List.of(
              Map.of(
                  "column",
                  List.of(
                      Map.of("name", "id", "path", "id"),
                      Map.of("name", "family", "path", "name.family")))));

      final List<Map<String, Object>> parts = new ArrayList<>();
      parts.add(resourceParameter("subjectResource", GSON.toJson(view)));
      parts.add(stringParameter("_format", format));
      if (limit != null) {
        final Map<String, Object> limitParameter = new LinkedHashMap<>();
        limitParameter.put("name", "_limit");
        limitParameter.put("valueInteger", limit);
        parts.add(limitParameter);
      }
      for (final Patient patient : patients) {
        parts.add(stringParameter("resource", jsonParser.encodeResourceToString(patient)));
      }

      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put("parameter", parts);
      return GSON.toJson(parameters);
    }

    /** Builds a Patient with the given id and one name per given family name. */
    @Nonnull
    private static Patient patient(@Nonnull final String id, @Nonnull final String... families) {
      final Patient patient = new Patient();
      patient.setId(id);
      for (final String family : families) {
        patient.addName().setFamily(family);
      }
      return patient;
    }

    /** Builds a POST body naming a stored Library subject and the requested output format. */
    @Nonnull
    private static String storedLibraryRequest(
        @Nonnull final String libraryId, @Nonnull final SqlRunFormat format) {
      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put(
          "parameter",
          List.of(
              referenceParameter("subjectReference", "Library/" + libraryId),
              stringParameter("_format", format.getCode())));
      return GSON.toJson(parameters);
    }

    /**
     * Requests a stored Library as NDJSON, asserts that it produced exactly one row, and returns
     * that row parsed.
     */
    @Nonnull
    private JsonObject onlyNdjsonRow(@Nonnull final String libraryId) {
      final String body =
          postOk(storedLibraryRequest(libraryId, SqlRunFormat.NDJSON), SqlRunFormat.NDJSON);
      final List<String> lines = body.lines().filter(line -> !line.isBlank()).toList();
      assertThat(lines).hasSize(1);
      return JsonParser.parseString(lines.get(0)).getAsJsonObject();
    }

    /**
     * Requests a stored Library as a single JSON document, asserts that the array holds exactly one
     * row, and returns that row.
     */
    @Nonnull
    private JsonObject onlyJsonRow(@Nonnull final String libraryId) {
      final String body =
          postOk(storedLibraryRequest(libraryId, SqlRunFormat.JSON), SqlRunFormat.JSON);
      final JsonArray rows = JsonParser.parseString(body).getAsJsonArray();
      assertThat(rows.size()).isEqualTo(1);
      return rows.get(0).getAsJsonObject();
    }

    /**
     * Builds a POST body carrying an inline SQLQuery Library that declares a {@code family}
     * parameter, binding it to the given value, or supplying no bindings at all when it is null.
     */
    @Nonnull
    private String parameterisedSqlQueryRequest(@Nullable final String family) {
      final Library library =
          sqlQueryLibrary(
              "SELECT id, family_name FROM adh WHERE family_name = :family",
              "adh",
              AD_HOC_VIEW_URL);
      library.addParameter(
          new ParameterDefinition().setName("family").setUse(ParameterUse.IN).setType("string"));

      final List<Map<String, Object>> parts = new ArrayList<>();
      parts.add(resourceParameter("subjectResource", jsonParser.encodeResourceToString(library)));
      parts.add(resourceParameter("context", adHocViewJson()));
      parts.add(stringParameter("_format", SqlRunFormat.NDJSON.getCode()));
      if (family != null) {
        parts.add(boundParameters("family", family));
      }

      final Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("resourceType", "Parameters");
      parameters.put("parameter", parts);
      return GSON.toJson(parameters);
    }

    /** Issues a POST, asserts the given status code, and returns the body. */
    @Nonnull
    private String postExpectStatus(
        @Nonnull final String body, final int status, @Nonnull final String accept) {
      final byte[] content =
          webTestClient
              .post()
              .uri("http://localhost:" + port + PATH)
              .header("Content-Type", "application/fhir+json")
              .header("Accept", accept)
              .bodyValue(body)
              .exchange()
              .expectStatus()
              .isEqualTo(status)
              .expectBody()
              .returnResult()
              .getResponseBodyContent();
      return new String(content == null ? new byte[0] : content, StandardCharsets.UTF_8);
    }

    /** Serialises the ad-hoc Patient ViewDefinition, which is never stored on the server. */
    @Nonnull
    private String adHocViewJson() {
      final Map<String, Object> view = new LinkedHashMap<>();
      view.put("resourceType", "ViewDefinition");
      view.put("url", AD_HOC_VIEW_URL);
      view.put("name", "adhoc_view");
      view.put("status", "active");
      view.put("resource", "Patient");
      view.put(
          "select",
          List.of(
              Map.of(
                  "column",
                  List.of(
                      Map.of("name", "id", "path", "id"),
                      Map.of("name", "family_name", "path", "name.first().family")))));
      return GSON.toJson(view);
    }

    /**
     * Serialises a ViewDefinition at the ad-hoc canonical whose column declares string over {@code
     * meta.profile}, which is a canonical.
     */
    @Nonnull
    private static String typeMismatchViewJson() {
      final Map<String, Object> view = new LinkedHashMap<>();
      view.put("resourceType", "ViewDefinition");
      view.put("url", AD_HOC_VIEW_URL);
      view.put("name", "type_mismatch_view");
      view.put("status", "active");
      view.put("resource", "Patient");
      view.put(
          "select",
          List.of(
              Map.of(
                  "forEachOrNull",
                  "meta.profile",
                  "column",
                  List.of(Map.of("name", "profile", "path", "$this", "type", "string")))));
      return GSON.toJson(view);
    }

    /** Builds an inline SQLQuery Library with a single depends-on dependency. */
    @Nonnull
    private static Library sqlQueryLibrary(
        @Nonnull final String sql, @Nonnull final String label, @Nonnull final String resource) {
      final Library library = new Library();
      library.setStatus(PublicationStatus.ACTIVE);
      library.setType(
          new CodeableConcept()
              .addCoding(new Coding().setSystem(LIBRARY_TYPE_SYSTEM).setCode(SQL_QUERY_TYPE_CODE)));
      final Attachment content = new Attachment();
      content.setContentType("application/sql");
      content.setData(sql.getBytes(StandardCharsets.UTF_8));
      library.addContent(content);
      library.addRelatedArtifact(
          new RelatedArtifact()
              .setType(RelatedArtifactType.DEPENDSON)
              .setLabel(label)
              .setResource(resource));
      return library;
    }

    /** Builds a Parameters part carrying a string value. */
    @Nonnull
    private static Map<String, Object> stringParameter(
        @Nonnull final String name, @Nonnull final String value) {
      final Map<String, Object> parameter = new LinkedHashMap<>();
      parameter.put("name", name);
      parameter.put("valueString", value);
      return parameter;
    }

    /** Builds a Parameters part carrying a Reference value. */
    @Nonnull
    private static Map<String, Object> referenceParameter(
        @Nonnull final String name, @Nonnull final String reference) {
      final Map<String, Object> parameter = new LinkedHashMap<>();
      parameter.put("name", name);
      parameter.put("valueReference", Map.of("reference", reference));
      return parameter;
    }

    /** Builds a Parameters part carrying a resource, from that resource's JSON. */
    @Nonnull
    private static Map<String, Object> resourceParameter(
        @Nonnull final String name, @Nonnull final String resourceJson) {
      final Map<String, Object> parameter = new LinkedHashMap<>();
      parameter.put("name", name);
      parameter.put("resource", GSON.fromJson(resourceJson, Map.class));
      return parameter;
    }

    /** Builds the nested {@code parameters} part binding a single named value. */
    @Nonnull
    private static Map<String, Object> boundParameters(
        @Nonnull final String name, @Nonnull final String value) {
      final Map<String, Object> nested = new LinkedHashMap<>();
      nested.put("resourceType", "Parameters");
      nested.put("parameter", List.of(stringParameter(name, value)));
      final Map<String, Object> parameter = new LinkedHashMap<>();
      parameter.put("name", "parameters");
      parameter.put("resource", nested);
      return parameter;
    }

    /** Issues a GET and asserts a 200 in the expected format, returning the body. */
    @Nonnull
    private String getOk(@Nonnull final String path, @Nonnull final SqlRunFormat format) {
      final EntityExchangeResult<byte[]> result =
          webTestClient
              .get()
              .uri("http://localhost:" + port + path)
              .header("Accept", format.getContentType())
              .exchange()
              .expectStatus()
              .isOk()
              .expectHeader()
              .contentTypeCompatibleWith(MediaType.parseMediaType(format.getContentType()))
              .expectBody()
              .returnResult();
      return new String(
          Objects.requireNonNull(result.getResponseBodyContent()), StandardCharsets.UTF_8);
    }

    /** Issues a POST and asserts a 200 in the expected format, returning the body. */
    @Nonnull
    private String postOk(@Nonnull final String body, @Nonnull final SqlRunFormat format) {
      final EntityExchangeResult<byte[]> result =
          webTestClient
              .post()
              .uri("http://localhost:" + port + PATH)
              .header("Content-Type", "application/fhir+json")
              .header("Accept", format.getContentType())
              .bodyValue(body)
              .exchange()
              .expectStatus()
              .isOk()
              .expectHeader()
              .contentTypeCompatibleWith(MediaType.parseMediaType(format.getContentType()))
              .expectBody()
              .returnResult();
      return new String(
          Objects.requireNonNull(result.getResponseBodyContent()), StandardCharsets.UTF_8);
    }

    /** Issues a GET and asserts the given status code. */
    private void getExpectStatus(@Nonnull final String path, final int status) {
      webTestClient
          .get()
          .uri("http://localhost:" + port + path)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isEqualTo(status);
    }
  }

  /**
   * End-to-end integration tests for the system-level {@code $sql-export} operation: the
   * asynchronous flow over a job mixing subject kinds, the manifest it produces, cancellation, and
   * the kick-off rejections that must be answered synchronously.
   *
   * <p>Backed by {@link SqlRunTestConfiguration}, which supplies the stored ViewDefinition,
   * SQLQuery and SQLView subjects together with the Patient data they project.
   *
   * @author John Grimes
   */
  @Nested
  class SqlExportProvider extends AbstractAsyncExportIT {

    // -------------------------------------------------------------------------
    // A mixed job, end to end.
    // -------------------------------------------------------------------------

    @Test
    void kickOffReturns202WithAnAcceptedAcknowledgement() {
      final byte[] body =
          kickOff(systemLevelUri(), mixedJob(null))
              .expectStatus()
              .isAccepted()
              .expectHeader()
              .exists("Content-Location")
              .expectBody()
              .returnResult()
              .getResponseBodyContent();

      final Map<String, Object> acknowledgement = parse(body);
      assertThat(acknowledgement.get("resourceType")).isEqualTo("Parameters");
      assertThat(findParamValue(acknowledgement, "status", "valueCode")).isEqualTo("accepted");
      assertThat(findParamValue(acknowledgement, "exportId", "valueString")).isNotNull();
    }

    @Test
    void exportsAMixedJobWithOneOutputPerSubject() throws InterruptedException {
      // A ViewDefinition and a SQLQuery in one job: two outputs, correlated by the names the
      // request
      // gave them, each downloadable in the requested format.
      final Map<String, Object> manifest =
          exportToCompletion(systemLevelUri(), mixedJob("track-1"));

      assertThat(findParamValue(manifest, "status", "valueCode")).isEqualTo("completed");
      assertThat(findParamValue(manifest, "clientTrackingId", "valueString")).isEqualTo("track-1");

      final List<Map<String, Object>> outputs = paramsByName(manifest, "output");
      assertThat(outputs).hasSize(2);
      assertThat(outputs)
          .extracting(o -> partValue(o, "name", "valueString"))
          .containsExactlyInAnyOrder("demographics", "johnsons");

      final Map<String, Object> demographics = outputNamed(outputs, "demographics");
      final String demographicsContent = downloadAll(demographics);
      assertThat(demographicsContent).contains("Smith").contains("Johnson").contains("Williams");

      // The SQL subject's bound parameter narrowed its result to the one matching patient.
      final String johnsonsContent = downloadAll(outputNamed(outputs, "johnsons"));
      assertThat(johnsonsContent).contains("Johnson").doesNotContain("Smith");
    }

    // An inline query whose table source the server does not hold, satisfied by a job-wide context
    // entry. Without this the query fails as an undeclared table (aehrc/pathling#2663).
    @Test
    void exportsAnInlineQueryAgainstAnInlineContextEntry() throws InterruptedException {
      final Map<String, Object> body =
          parameters(
              subject(
                  nameOf("ad_hoc"), resourcePart("subjectResource", inlineQueryOverAdHocView())),
              resourcePart("context", adHocView()));

      final Map<String, Object> manifest = exportToCompletion(systemLevelUri(), body);

      assertThat(findParamValue(manifest, "status", "valueCode")).isEqualTo("completed");
      final List<Map<String, Object>> outputs = paramsByName(manifest, "output");
      assertThat(outputs).hasSize(1);
      final String content = downloadAll(outputNamed(outputs, "ad_hoc"));
      assertThat(content).contains("Smith").contains("Johnson").contains("Williams");
    }

    // A kick-off is executed against the definitions it submitted, not against an earlier
    // kick-off's. Both requests here carry the same subject name and the same inline subject SQL,
    // and both inline a body at the same context url; only that body differs. Matching on the
    // subject alone handed the second request the first one's job and the first one's rows
    // (aehrc/pathling#2757).
    @Test
    void aDifferentInlineContextBodyIsExecutedAsItsOwnJob() throws InterruptedException {
      final Map<String, Object> unfiltered =
          parameters(
              subject(
                  nameOf("ad_hoc"), resourcePart("subjectResource", inlineQueryOverAdHocView())),
              resourcePart("context", adHocView()));
      final Map<String, Object> filtered =
          parameters(
              subject(
                  nameOf("ad_hoc"), resourcePart("subjectResource", inlineQueryOverAdHocView())),
              resourcePart("context", adHocViewLimitedToJohnson()));

      final String firstStatusUrl = contentLocationOf(systemLevelUri(), unfiltered);
      final String secondStatusUrl = contentLocationOf(systemLevelUri(), filtered);
      assertThat(secondStatusUrl)
          .as("A kick-off inlining a different context body must get its own job")
          .isNotEqualTo(firstStatusUrl);

      // The rows are the filtered view's, so the second job ran the body the second request
      // submitted.
      final Map<String, Object> manifest = exportToCompletion(systemLevelUri(), filtered);
      final String content = downloadAll(outputNamed(paramsByName(manifest, "output"), "ad_hoc"));
      assertThat(content).contains("Johnson").doesNotContain("Smith").doesNotContain("Williams");

      // The first job is untouched by the second, and still holds the unfiltered rows.
      final Map<String, Object> firstManifest = exportToCompletion(systemLevelUri(), unfiltered);
      final String firstContent =
          downloadAll(outputNamed(paramsByName(firstManifest, "output"), "ad_hoc"));
      assertThat(firstContent).contains("Smith").contains("Johnson").contains("Williams");
    }

    // The worked example from aehrc/pathling#2768. The second request's top SQLView carries, after
    // a
    // line comment, a rendering of the first request's middle SQLView. Before the cache key encoded
    // its values, the two rendered the same key, so the second kick-off was handed the first one's
    // job and its rows: n = 10 where its own SQL produces n = 1.
    @Test
    void aSqlViewForgingAnotherGraphsCacheKeyIsExecutedAsItsOwnJob() throws InterruptedException {
      final String v1 = "https://example.org/Library/v1";
      final String v2 = "https://example.org/Library/v2";
      final String v3 = "https://example.org/Library/v3";
      final Map<String, Object> subject =
          subject(
              nameOf("forged"),
              resourcePart(
                  "subjectResource",
                  sqlLibrary(
                      SqlLibraryParser.SQL_QUERY_TYPE_CODE, null, "SELECT * FROM a", "a", v1)));
      final Map<String, Object> leaf =
          resourcePart(
              "context",
              sqlLibrary(SqlLibraryParser.SQL_VIEW_TYPE_CODE, v3, "SELECT 1 AS n", null, null));
      final Map<String, Object> threeDeep =
          parameters(
              subject,
              resourcePart(
                  "context",
                  sqlLibrary(
                      SqlLibraryParser.SQL_VIEW_TYPE_CODE, v1, "SELECT * FROM lbl --", "lbl", v2)),
              resourcePart(
                  "context",
                  sqlLibrary(
                      SqlLibraryParser.SQL_VIEW_TYPE_CODE,
                      v2,
                      "SELECT n * 10 AS n FROM lbl",
                      "lbl",
                      v3)),
              leaf);
      final Map<String, Object> forged =
          parameters(
              subject,
              resourcePart(
                  "context",
                  sqlLibrary(
                      SqlLibraryParser.SQL_VIEW_TYPE_CODE,
                      v1,
                      "SELECT * FROM lbl --:{lbl="
                          + v2
                          + "},"
                          + v2
                          + "=sql-view:SELECT n * 10 AS n FROM lbl",
                      "lbl",
                      v3)),
              leaf);

      final String firstStatusUrl = contentLocationOf(systemLevelUri(), threeDeep);
      final String secondStatusUrl = contentLocationOf(systemLevelUri(), forged);
      assertThat(secondStatusUrl)
          .as("A kick-off forging another graph's cache key must get its own job")
          .isNotEqualTo(firstStatusUrl);

      final Map<String, Object> firstManifest = exportToCompletion(systemLevelUri(), threeDeep);
      assertThat(downloadAll(outputNamed(paramsByName(firstManifest, "output"), "forged")))
          .contains("\"n\":10");
      final Map<String, Object> secondManifest = exportToCompletion(systemLevelUri(), forged);
      assertThat(downloadAll(outputNamed(paramsByName(secondManifest, "output"), "forged")))
          .contains("\"n\":1")
          .doesNotContain("\"n\":10");
    }

    // An analysis failure cannot be caught at kick-off, since analysing the SQL needs the
    // dependency
    // graph materialised, so it fails the job instead. The deferred failure keeps the status and
    // the
    // outcome it was raised with across the asynchronous round-trip, and names the subject that
    // failed, which is the only thing distinguishing it in a job carrying several.
    @Test
    void reportsAnAnalysisFailureAsTheJobsFailureOutcome() throws InterruptedException {
      final Map<String, Object> body =
          parameters(
              subject(
                  nameOf("bad_column"),
                  resourcePart(
                      "subjectResource", inlineQueryOverAdHocView("SELECT no_such_col FROM adh"))),
              resourcePart("context", adHocView()));

      final byte[] outcome =
          webTestClient
              .get()
              .uri(resultLocationOf(systemLevelUri(), body))
              .header("Accept", "application/fhir+json")
              .exchange()
              .expectStatus()
              .isEqualTo(422)
              .expectBody()
              .returnResult()
              .getResponseBodyContent();

      assertThat(new String(outcome == null ? new byte[0] : outcome, StandardCharsets.UTF_8))
          .contains("\"code\":\"invalid\"")
          .contains("The subject 'bad_column' cannot be processed")
          .contains("UNRESOLVED_COLUMN")
          .contains("no_such_col");
    }

    @Test
    void writesTheRequestedFormat() throws InterruptedException {
      final Map<String, Object> body = mixedJob(null);
      addParam(body, simpleParam("_format", "valueString", "csv"));

      final Map<String, Object> manifest = exportToCompletion(systemLevelUri(), body);
      final List<Map<String, Object>> outputs = paramsByName(manifest, "output");

      assertThat(findParamValue(manifest, "_format", "valueCode")).isEqualTo("csv");
      final String content = downloadAll(outputNamed(outputs, "demographics"));
      assertThat(content).contains("id,family_name");
    }

    // The plain-JSON manifest is what a client that sends no Accept header receives, and it must
    // name every file the FHIR form names: a location it omits is a file nothing can reach.
    @Test
    void thePlainJsonManifestNamesEveryFileTheFhirFormDoes() throws InterruptedException {
      final String resultLocation = resultLocationOf(systemLevelUri(), mixedJob(null));

      final Map<String, Object> fhirManifest =
          parse(
              webTestClient
                  .get()
                  .uri(resultLocation)
                  .header("Accept", "application/fhir+json")
                  .exchange()
                  .expectStatus()
                  .isOk()
                  .expectBody()
                  .returnResult()
                  .getResponseBodyContent());
      final Map<String, Integer> fhirCounts = new java.util.LinkedHashMap<>();
      for (final Map<String, Object> output : paramsByName(fhirManifest, "output")) {
        fhirCounts.put(
            partValue(output, "name", "valueString"),
            partValues(output, "location", "valueUri").size());
      }
      assertThat(fhirCounts).hasSize(2);

      final Map<String, Object> plainManifest =
          parse(
              webTestClient
                  .get()
                  .uri(resultLocation)
                  .exchange()
                  .expectStatus()
                  .isOk()
                  .expectBody()
                  .returnResult()
                  .getResponseBodyContent());

      @SuppressWarnings("unchecked")
      final List<Map<String, Object>> plainOutputs =
          (List<Map<String, Object>>) plainManifest.get("output");
      assertThat(plainOutputs).hasSize(2);
      for (final Map<String, Object> output : plainOutputs) {
        final String name = (String) output.get("name");
        final Object location = output.get("location");
        final int count = location instanceof final List<?> list ? list.size() : 1;
        assertThat(count)
            .as("The plain-JSON manifest must name every file of output '%s'", name)
            .isEqualTo(fhirCounts.get(name));
      }
    }

    @Test
    void listsTheJobUnderTheSqlExportOperation() throws InterruptedException {
      exportToCompletion(systemLevelUri(), mixedJob(null));

      final byte[] body =
          webTestClient
              .get()
              .uri("http://localhost:" + port + "/fhir/$jobs")
              .header("Accept", "application/fhir+json")
              .exchange()
              .expectStatus()
              .isOk()
              .expectBody()
              .returnResult()
              .getResponseBodyContent();

      final String listing = new String(body == null ? new byte[0] : body, StandardCharsets.UTF_8);
      assertThat(listing).contains("sql-export");
    }

    // -------------------------------------------------------------------------
    // Caching of job status and result responses.
    // -------------------------------------------------------------------------

    // A job's status and result belong to that job alone, so they must not carry the database-wide
    // ETag. When $job-result did, the results of every job shared one ETag, and a cache
    // revalidating
    // a stored response with it was answered 304 Not Modified for as long as the data was
    // unchanged,
    // serving the stored response in place of the current one (aehrc/pathling#2529).
    @Test
    void jobStatusAndResultResponsesDoNotShareAnEtagAcrossJobs() throws InterruptedException {
      final Map<String, Object> csvJob = mixedJob(null);
      addParam(csvJob, simpleParam("_format", "valueString", "csv"));
      final String firstStatus = contentLocationOf(systemLevelUri(), mixedJob(null));
      final String secondStatus = contentLocationOf(systemLevelUri(), csvJob);
      assertThat(firstStatus).isNotEqualTo(secondStatus);
      final String firstResult = awaitResultLocation(firstStatus);
      final String secondResult = awaitResultLocation(secondStatus);

      // The two jobs share no ETag on either endpoint.
      assertNoSharedEtag(firstStatus, secondStatus, HttpStatus.SEE_OTHER);
      assertNoSharedEtag(firstResult, secondResult, HttpStatus.OK);
    }

    private void assertNoSharedEtag(
        @Nonnull final String firstUrl,
        @Nonnull final String secondUrl,
        @Nonnull final HttpStatus expected) {
      final List<String> secondEtags = etagsOf(secondUrl, expected);
      assertThat(etagsOf(firstUrl, expected))
          .as("ETags shared by %s and %s", firstUrl, secondUrl)
          .filteredOn(secondEtags::contains)
          .isEmpty();
    }

    @Nonnull
    private List<String> etagsOf(@Nonnull final String url, @Nonnull final HttpStatus expected) {
      return webTestClient
          .get()
          .uri(url)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isEqualTo(expected)
          .returnResult(String.class)
          .getResponseHeaders()
          .getOrEmpty("ETag");
    }

    // -------------------------------------------------------------------------
    // Cancellation.
    // -------------------------------------------------------------------------

    @Test
    void cancellingAJobMakesItsStatusUrlReturn404() {
      final String contentLocation = contentLocationOf(systemLevelUri(), mixedJob(null));

      webTestClient.delete().uri(contentLocation).exchange().expectStatus().isAccepted();

      webTestClient
          .get()
          .uri(contentLocation)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isNotFound();
    }

    // -------------------------------------------------------------------------
    // Kick-off rejections, all answered synchronously.
    // -------------------------------------------------------------------------

    @Test
    void rejectsAJobWithNoSubject() {
      expectRejection(parameters(), 400, "subject");
    }

    @Test
    void rejectsTwoSubjectsWithTheSameName() {
      expectRejection(
          parameters(
              subject(nameOf("same"), canonicalOf(SqlRunTestConfiguration.PATIENT_VIEW_URL)),
              subject(
                  nameOf("same"),
                  canonicalOf(
                      SqlRunTestConfiguration.libraryUrl(
                          SqlRunTestConfiguration.ALL_PATIENTS_ID)))),
          400,
          "subject");
    }

    @Test
    void rejectsNameContainingParentSegment() {
      // The job is refused at kick-off, so no job is created and nothing is written.
      final int jobsBefore = jobCount();

      expectRejection(
          parameters(
              subject(
                  nameOf("../outside_job"),
                  canonicalOf(
                      SqlRunTestConfiguration.libraryUrl(
                          SqlRunTestConfiguration.ALL_PATIENTS_ID)))),
          400,
          "subject");

      assertThat(jobCount()).isEqualTo(jobsBefore);
    }

    @Test
    void rejectsParametersOnAViewDefinitionSubject() {
      expectRejection(
          parameters(
              subject(
                  canonicalOf(SqlRunTestConfiguration.PATIENT_VIEW_URL),
                  resourcePart("parameters", Map.of("resourceType", "Parameters")))),
          400,
          "parameters");
    }

    @Test
    void rejectsTheJsonFormatAndTheLimitParameter() {
      expectRejection(
          parameters(
              subject(canonicalOf(SqlRunTestConfiguration.PATIENT_VIEW_URL)),
              simpleParam("_format", "valueString", "json")),
          400,
          "_format");

      expectRejection(
          parameters(
              subject(canonicalOf(SqlRunTestConfiguration.PATIENT_VIEW_URL)),
              simpleParam("_limit", "valueInteger", 10)),
          400,
          "_limit");
    }

    @Test
    void rejectsAMissingRespondAsyncPreference() {
      webTestClient
          .post()
          .uri(systemLevelUri())
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(
              gson.toJson(
                  parameters(subject(canonicalOf(SqlRunTestConfiguration.PATIENT_VIEW_URL)))))
          .exchange()
          .expectStatus()
          .isBadRequest();
    }

    @Test
    void reportsAnUnresolvableSubjectAsA404EvenWhenAnotherResolves() {
      final byte[] body =
          kickOff(
                  systemLevelUri(),
                  parameters(
                      subject(canonicalOf(SqlRunTestConfiguration.PATIENT_VIEW_URL)),
                      subject(canonicalOf("https://example.org/nothing-here"))))
              .expectStatus()
              .isNotFound()
              .expectBody()
              .returnResult()
              .getResponseBodyContent();

      final Map<String, Object> outcome = parse(body);
      assertThat(outcome.get("resourceType")).isEqualTo("OperationOutcome");
      assertThat((List<?>) outcome.get("issue")).hasSize(1);
    }

    // -------------------------------------------------------------------------
    // Unbound parameters.
    // -------------------------------------------------------------------------

    // A parameter the subject declares but the request never binds is a client fault, and it is
    // decidable without touching the data, so it is decided here. The operation promises that a job
    // which starts will not be rejected later, so the kick-off is refused outright and no job is
    // registered - the client is not left polling one that was doomed before it began.
    @Test
    void rejectsASubjectWhoseDeclaredParameterIsNotBound() {
      final int jobsBefore = jobCount();

      final byte[] body =
          kickOff(
                  systemLevelUri(),
                  parameters(
                      subject(
                          nameOf("johnsons"),
                          canonicalOf(
                              SqlRunTestConfiguration.libraryUrl(
                                  SqlRunTestConfiguration.PATIENTS_BY_FAMILY_ID)))))
              .expectStatus()
              .isBadRequest()
              .expectHeader()
              .doesNotExist("Content-Location")
              .expectBody()
              .returnResult()
              .getResponseBodyContent();

      final Map<String, Object> outcome = parse(body);
      assertThat(outcome).containsEntry("resourceType", "OperationOutcome");

      final List<Map<String, Object>> issues = issuesOf(outcome);
      assertThat(issues).hasSize(1);
      assertThat(issues.get(0)).containsEntry("severity", "error").containsEntry("code", "invalid");
      assertThat(issues.get(0)).containsEntry("expression", List.of("parameters"));
      assertThat((String) issues.get(0).get("diagnostics")).contains("family");

      // Nothing was accepted, so the registry holds exactly what it held before the request.
      assertThat(jobCount())
          .as("A rejected kick-off must not register a job")
          .isEqualTo(jobsBefore);
    }

    // The missing binding is one subject's failure, so it joins the other subjects' kick-off issues
    // in a single outcome rather than being thrown on its own: a body wrong in more than one way is
    // answered once, naming every problem.
    @Test
    void reportsAnUnboundParameterAlongsideAnotherSubjectsKickOffIssue() {
      final byte[] body =
          kickOff(
                  systemLevelUri(),
                  parameters(
                      subject(
                          nameOf("demographics"),
                          canonicalOf(SqlRunTestConfiguration.PATIENT_VIEW_URL),
                          resourcePart("parameters", Map.of("resourceType", "Parameters"))),
                      subject(
                          nameOf("johnsons"),
                          canonicalOf(
                              SqlRunTestConfiguration.libraryUrl(
                                  SqlRunTestConfiguration.PATIENTS_BY_FAMILY_ID)))))
              .expectStatus()
              .isBadRequest()
              .expectBody()
              .returnResult()
              .getResponseBodyContent();

      final List<Map<String, Object>> issues = issuesOf(parse(body));
      assertThat(issues)
          .hasSize(2)
          .allSatisfy(issue -> assertThat(issue).containsEntry("severity", "error"));

      // The first subject's own rejection: a ViewDefinition declares no parameters.
      assertThat((String) issues.get(0).get("diagnostics")).contains("ViewDefinition");

      // The second subject's unbound declaration, carried through the accumulation with the shape
      // it
      // was raised with: the parameters element named, and the parameter at fault in the
      // diagnostics.
      assertThat(issues.get(1)).containsEntry("code", "invalid");
      assertThat(issues.get(1)).containsEntry("expression", List.of("parameters"));
      assertThat((String) issues.get(1).get("diagnostics")).contains("family");
    }

    // The fully bound case is unchanged, and is covered by exportsAMixedJobWithOneOutputPerSubject
    // above: its SQLQuery subject binds the 'family' parameter the stored Library declares, kicks
    // off with a 202, and completes with the narrowed result.

    // ---- helpers ----

    /** Builds a job mixing a ViewDefinition subject and a parameter-bound SQLQuery subject. */
    @Nonnull
    private Map<String, Object> mixedJob(final String clientTrackingId) {
      final Map<String, Object> bindings =
          Map.of(
              "resourceType",
              "Parameters",
              "parameter",
              List.of(Map.of("name", "family", "valueString", "Johnson")));

      final Map<String, Object> body =
          parameters(
              subject(
                  nameOf("demographics"), canonicalOf(SqlRunTestConfiguration.PATIENT_VIEW_URL)),
              subject(
                  nameOf("johnsons"),
                  referencePart(
                      "subjectReference",
                      "Library/" + SqlRunTestConfiguration.PATIENTS_BY_FAMILY_ID),
                  resourcePart("parameters", bindings)));
      if (clientTrackingId != null) {
        addParam(body, simpleParam("clientTrackingId", "valueString", clientTrackingId));
      }
      return body;
    }

    /** A ViewDefinition the server does not hold, supplied as a context entry. */
    @Nonnull
    private Map<String, Object> adHocView() {
      return Map.of(
          "resourceType",
          "ViewDefinition",
          "url",
          "https://pathling.csiro.au/test/ViewDefinition/ExportAdHoc",
          "name",
          "export_ad_hoc",
          "status",
          "active",
          "resource",
          "Patient",
          "select",
          List.of(
              Map.of(
                  "column",
                  List.of(
                      Map.of("name", "id", "path", "id"),
                      Map.of("name", "family_name", "path", "name.first().family")))));
    }

    /**
     * The same ad-hoc ViewDefinition, under the same canonical url, narrowed to a single patient.
     * Used to show that the body inlined at a url decides what a kick-off exports.
     */
    @Nonnull
    private Map<String, Object> adHocViewLimitedToJohnson() {
      final Map<String, Object> view = new LinkedHashMap<>(adHocView());
      view.put("where", List.of(Map.of("path", "name.first().family = 'Johnson'")));
      return view;
    }

    /** An inline SQLQuery whose only table source is the ad-hoc view above. */
    @Nonnull
    private Map<String, Object> inlineQueryOverAdHocView() {
      return inlineQueryOverAdHocView("SELECT id, family_name FROM adh ORDER BY id");
    }

    /** An inline SQLQuery carrying the given SQL over the ad-hoc view above. */
    @Nonnull
    private Map<String, Object> inlineQueryOverAdHocView(@Nonnull final String query) {
      return sqlLibrary(
          SqlLibraryParser.SQL_QUERY_TYPE_CODE,
          null,
          query,
          "adh",
          "https://pathling.csiro.au/test/ViewDefinition/ExportAdHoc");
    }

    /**
     * A SQLQuery or SQLView Library carrying the given SQL, with an optional url and an optional
     * single dependency declared under the given label.
     */
    @Nonnull
    private static Map<String, Object> sqlLibrary(
        @Nonnull final String typeCode,
        @Nullable final String url,
        @Nonnull final String query,
        @Nullable final String label,
        @Nullable final String dependency) {
      final Map<String, Object> library = new LinkedHashMap<>();
      library.put("resourceType", "Library");
      if (url != null) {
        library.put("url", url);
      }
      library.put("status", "active");
      library.put(
          "type",
          Map.of(
              "coding",
              List.of(Map.of("system", SqlLibraryParser.LIBRARY_TYPE_SYSTEM, "code", typeCode))));
      if (label != null) {
        library.put(
            "relatedArtifact",
            List.of(Map.of("type", "depends-on", "label", label, "resource", dependency)));
      }
      library.put(
          "content",
          List.of(
              Map.of(
                  "contentType",
                  "application/sql",
                  "data",
                  java.util.Base64.getEncoder()
                      .encodeToString(query.getBytes(StandardCharsets.UTF_8)))));
      return library;
    }

    @Nonnull
    private Map<String, Object> nameOf(@Nonnull final String name) {
      return simpleParam("name", "valueString", name);
    }

    @Nonnull
    private Map<String, Object> canonicalOf(@Nonnull final String url) {
      return simpleParam("subjectCanonical", "valueCanonical", url);
    }

    @Nonnull
    private static Map<String, Object> outputNamed(
        @Nonnull final List<Map<String, Object>> outputs, @Nonnull final String name) {
      return outputs.stream()
          .filter(o -> name.equals(partValue(o, "name", "valueString")))
          .findFirst()
          .orElseThrow(() -> new AssertionError("No output named " + name));
    }

    /** The issues of an OperationOutcome response body, in the order the server reported them. */
    @SuppressWarnings("unchecked")
    @Nonnull
    private static List<Map<String, Object>> issuesOf(@Nonnull final Map<String, Object> outcome) {
      final List<Map<String, Object>> issues = (List<Map<String, Object>>) outcome.get("issue");
      return issues == null ? List.of() : issues;
    }

    /** The number of jobs the {@code $jobs} listing currently holds. */
    private int jobCount() {
      final byte[] body =
          webTestClient
              .get()
              .uri("http://localhost:" + port + "/fhir/$jobs")
              .header("Accept", "application/fhir+json")
              .exchange()
              .expectStatus()
              .isOk()
              .expectBody()
              .returnResult()
              .getResponseBodyContent();
      return paramsByName(parse(body), "job").size();
    }

    /**
     * Kicks off a request expected to be rejected, asserting the status and the named parameter.
     */
    private void expectRejection(
        @Nonnull final Map<String, Object> body,
        final int status,
        @Nonnull final String expression) {
      final byte[] content =
          kickOff(systemLevelUri(), body)
              .expectStatus()
              .isEqualTo(status)
              .expectBody()
              .returnResult()
              .getResponseBodyContent();
      assertThat(new String(content == null ? new byte[0] : content, StandardCharsets.UTF_8))
          .contains(expression);
    }
  }
}
