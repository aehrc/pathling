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

package au.csiro.pathling.test.integration;

import static au.csiro.pathling.util.ExportOperationUtil.doPolling;
import static au.csiro.pathling.util.ExportOperationUtil.kickOffRequest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.when;

import au.csiro.pathling.async.JobRegistry;
import au.csiro.pathling.io.DynamicDeltaSource;
import au.csiro.pathling.library.io.sink.FileInformation;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import au.csiro.pathling.security.OidcConfiguration;
import au.csiro.pathling.shaded.com.fasterxml.jackson.databind.JsonNode;
import au.csiro.pathling.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import au.csiro.pathling.util.DirectoryCleanup;
import au.csiro.pathling.util.ExportOperationUtil;
import au.csiro.pathling.util.TestDataSetup;
import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.parser.IParser;
import com.google.gson.Gson;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.commons.io.FileUtils;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Resource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.test.web.reactive.server.WebTestClient.ResponseSpec;
import org.springframework.util.MultiValueMap;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * Integration tests that share one server with authorisation enabled, started over a copy of the
 * Patient and Encounter tables of the test warehouse. Each nested class was a test class of its
 * own, with a JVM, Spring context, Spark session and Tomcat of its own. Before the first test of
 * each nested class, the server is returned to the state those classes started from: no jobs, and a
 * view of the warehouse that matches what is in it. A nested class that started from an empty
 * warehouse implements {@link EmptyWarehouse}.
 *
 * @author John Grimes
 */
@Tag("IntegrationTest")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ResourceLock(value = "wiremock", mode = ResourceAccessMode.READ_WRITE)
@ActiveProfiles({"integration-test"})
@TestPropertySource(
    properties = {
      "pathling.auth.enabled=true",
      "pathling.auth.issuer=https://pathling.acme.com/fhir",
      "pathling.bulk-submit.allowed-submitters[0].system=urn:test",
      "pathling.bulk-submit.allowed-submitters[0].value=hospital-a",
      "pathling.bulk-submit.allowable-sources[0]=https://example.org/"
    })
@MockitoBean(types = OidcConfiguration.class)
class AuthorisedServerIT {

  @TempDir static Path warehouseDir;

  /** The nested class of the test that ran last, so that a change of class can be detected. */
  private static Class<?> lastTestClass;

  @MockitoBean JwtDecoder jwtDecoder;

  @Autowired JobRegistry jobRegistry;

  @Autowired SparkSession spark;

  @Autowired QueryableDataSource deltaLake;

  /** Marks a nested class whose tests start from a warehouse holding no tables. */
  interface EmptyWarehouse {}

  @DynamicPropertySource
  static void configureProperties(final DynamicPropertyRegistry registry) {
    copyTestData();
    registry.add("pathling.storage.warehouseUrl", () -> "file://" + warehouseDir.toAbsolutePath());
  }

  private static void copyTestData() {
    TestDataSetup.copyTestDataToTempDir(warehouseDir.resolve("delta"), "Patient", "Encounter");
  }

  @BeforeEach
  void resetServerForNewClass(final TestInfo testInfo) throws IOException {
    final Class<?> testClass = testInfo.getTestClass().orElseThrow();
    if (testClass.equals(lastTestClass)) {
      return;
    }
    lastTestClass = testClass;
    ServerReset.stopJobs(jobRegistry, spark);
    // An earlier class may have written to the warehouse, and the server may still serve datasets
    // analysed against the tables as they were.
    DirectoryCleanup.cleanDirectoryTolerantly(warehouseDir);
    copyTestData();
    final DynamicDeltaSource source = (DynamicDeltaSource) deltaLake;
    source.refreshAll();
    if (EmptyWarehouse.class.isAssignableFrom(testClass)) {
      // The tables are removed only once the server holds a dataset loaded from each, as refreshing
      // a type whose table was removed before its dataset was loaded fails to load it.
      DirectoryCleanup.cleanDirectoryTolerantly(warehouseDir);
      source.refreshAll();
    }
  }

  @AfterAll
  static void cleanupAll() throws IOException {
    // Clean the temp directory before JUnit's @TempDir cleanup runs, so that Spark and Delta file
    // handles do not prevent its deletion.
    DirectoryCleanup.cleanDirectoryTolerantly(warehouseDir);
  }

  /**
   * Verifies that the output of an asynchronous job can only be read through the {@code $result}
   * operation, which checks the caller's authorities and their ownership of the job. A second user
   * holding no authorities must not be able to read another user's job output by any route.
   *
   * @author John Grimes
   */
  @Nested
  class JobOutputAccess {

    private static final String OWNER_TOKEN = "alice-token";
    private static final String OTHER_USER_TOKEN = "bob-token";

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    private WebTestClient ownerClient;

    private WebTestClient otherUserClient;

    @BeforeEach
    void setup() {
      // The owner may run exports and read all resources. The other user is authenticated but holds
      // no authorities at all.
      when(jwtDecoder.decode(OWNER_TOKEN))
          .thenReturn(jwt(OWNER_TOKEN, "alice", List.of("pathling:export", "pathling:read")));
      when(jwtDecoder.decode(OTHER_USER_TOKEN)).thenReturn(jwt(OTHER_USER_TOKEN, "bob", List.of()));

      ownerClient = clientWithToken(OWNER_TOKEN);
      otherUserClient = clientWithToken(OTHER_USER_TOKEN);
    }

    @Test
    void otherUserCannotReadJobOutput() {
      // Arrange: the owner runs an export to completion and takes the job ID and file name of one
      // of
      // its outputs from the manifest.
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_type=Patient&_outputFormat=application/fhir+ndjson";
      final String pollUrl = kickOffRequest(ownerClient, uri);
      final AtomicReference<String> resultUrl = new AtomicReference<>();
      await()
          .atMost(60, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(
              () ->
                  doPolling(
                      ownerClient,
                      pollUrl,
                      result -> resultUrl.set(firstOutputUrl(result.getResponseBody()))));
      final MultiValueMap<String, String> query =
          UriComponentsBuilder.fromUriString(resultUrl.get()).build().getQueryParams();
      final String jobId = query.getFirst("job");
      final String file = query.getFirst("file");
      assertThat(jobId).isNotBlank();
      assertThat(file).isNotBlank();

      // Positive control: the owner can download the file through $result, so the file exists and
      // the requests below are refused for a reason other than its absence.
      ownerClient.get().uri(resultUrl.get()).exchange().expectStatus().isOk();

      // Act and assert: the other user is refused by $result, for want of an export authority.
      otherUserClient.get().uri(resultUrl.get()).exchange().expectStatus().isForbidden();

      // Act and assert: the other user cannot read the file from the job directory outside of
      // $result either. No such route exists, so the request is not found for the owner too.
      otherUserClient
          .get()
          .uri("http://localhost:" + port + "/jobs/{jobId}/{file}", jobId, file)
          .exchange()
          .expectStatus()
          .isNotFound();
      ownerClient
          .get()
          .uri("http://localhost:" + port + "/jobs/{jobId}/{file}", jobId, file)
          .exchange()
          .expectStatus()
          .isNotFound();
    }

    /** Builds a JWT for the given token, subject and authorities. */
    private static Jwt jwt(
        final String token, final String subject, final List<String> authorities) {
      return Jwt.withTokenValue(token)
          .header("alg", "none")
          .subject(subject)
          .claim("authorities", authorities)
          .issuedAt(Instant.now())
          .expiresAt(Instant.now().plusSeconds(3600))
          .build();
    }

    /** Builds a client that sends the given bearer token with every request. */
    private WebTestClient clientWithToken(final String token) {
      return webTestClient
          .mutate()
          .defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token)
          .build();
    }

    /** Returns the URL of the first output file listed in a completed export manifest. */
    private static String firstOutputUrl(final String manifest) {
      final JsonNode parameters;
      try {
        parameters = new ObjectMapper().readTree(manifest).get("parameter");
      } catch (final IOException e) {
        throw new RuntimeException(e);
      }
      final List<FileInformation> fileInfos = ExportOperationUtil.extractFileInfos(parameters);
      assertThat(fileInfos).isNotEmpty();
      return fileInfos.getFirst().absoluteUrl();
    }
  }

  /**
   * End-to-end coverage for the system-level $export path that silently narrows the exported
   * resource types to those the caller is permitted to read. The kick-off, async execution, polling
   * and download all run over HTTP against a server with authorisation enabled, so the
   * permission-based filtering of the lazily derived source is exercised on the async worker thread
   * rather than through a directly invoked provider.
   *
   * @author John Grimes
   */
  @Nested
  class ExportAuthorisationFiltering {

    private static final String ACCESS_TOKEN = "partial-read-access-token";
    private static final String USERNAME = "test-user";

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @Autowired private FhirContext fhirContext;

    private WebTestClient authenticatedClient;

    private IParser parser;

    @BeforeEach
    void setup() {
      parser = fhirContext.newJsonParser();

      // The mocked decoder accepts the test token and yields a JWT whose authorities grant the
      // export operation plus read access to Patient only. The real PathlingAuthenticationConverter
      // maps the authorities claim, so everything below the decoder in the authorisation chain is
      // exercised for real.
      final Jwt jwt =
          Jwt.withTokenValue(ACCESS_TOKEN)
              .header("alg", "none")
              .subject(USERNAME)
              .claim("authorities", List.of("pathling:export", "pathling:read:Patient"))
              .issuedAt(Instant.now())
              .expiresAt(Instant.now().plusSeconds(3600))
              .build();
      when(jwtDecoder.decode(ACCESS_TOKEN)).thenReturn(jwt);

      authenticatedClient =
          webTestClient
              .mutate()
              .defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer " + ACCESS_TOKEN)
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .build();
    }

    @AfterEach
    void cleanup() throws IOException {
      // Only clean up the jobs directory, preserving the delta tables for reuse.
      final Path jobsDir = warehouseDir.resolve("delta").resolve("jobs");
      if (jobsDir.toFile().exists()) {
        FileUtils.cleanDirectory(jobsDir.toFile());
      }
    }

    @Test
    void systemExportIsSilentlyNarrowedToPermittedResourceTypes() {
      // A system-level export with no _type parameter must be narrowed to the types the caller is
      // permitted to read: Patient files appear in the manifest, Encounter files must not.
      final String uri =
          "http://localhost:" + port + "/fhir/$export?_outputFormat=application/fhir+ndjson";
      final String pollUrl = kickOffRequest(authenticatedClient, uri);
      await()
          .atMost(60, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(
              () ->
                  doPolling(
                      authenticatedClient,
                      pollUrl,
                      result -> {
                        assertNotNull(result.getResponseBody());
                        assertManifestNarrowedToPatient(result.getResponseBody());
                      }));
    }

    /**
     * Asserts that a completed export manifest contains output for the Patient type only, that the
     * manifest declares an access token as required, and that each output file downloads
     * successfully with the caller's token and parses as Patient resources.
     */
    private void assertManifestNarrowedToPatient(final String responseBody) {
      final JsonNode node;
      try {
        node = new ObjectMapper().readTree(responseBody);
      } catch (final IOException e) {
        throw new RuntimeException(e);
      }

      assertThat(node.get("resourceType").asText()).isEqualTo("Parameters");
      final JsonNode parameters = node.get("parameter");
      assertThat(parameters).isNotNull();

      // With authorisation enabled, the manifest must declare that downloads require a token.
      assertThat(getRequiresAccessToken(parameters)).isTrue();

      final List<FileInformation> fileInfos = ExportOperationUtil.extractFileInfos(parameters);
      assertThat(fileInfos).isNotEmpty();

      // The output must be narrowed to the permitted type only: the Encounter table is present in
      // the warehouse but the caller holds no authority to read it.
      final Set<String> resourceTypes =
          fileInfos.stream().map(FileInformation::fhirResourceType).collect(Collectors.toSet());
      assertThat(resourceTypes).containsExactly("Patient");

      // Each output file must be downloadable with the caller's token and contain Patient
      // resources.
      for (final FileInformation fileInfo : fileInfos) {
        final EntityExchangeResult<byte[]> result =
            authenticatedClient
                .get()
                .uri(fileInfo.absoluteUrl())
                .exchange()
                .expectStatus()
                .isOk()
                .expectBody()
                .returnResult();
        final byte[] bytes = result.getResponseBodyContent();
        assertThat(bytes).isNotNull();
        final String content = new String(bytes, StandardCharsets.UTF_8);
        final List<Resource> resources =
            ExportOperationUtil.parseNdjson(parser, content, "Patient");
        assertThat(resources).isNotEmpty();
      }
    }

    /** Reads the requiresAccessToken boolean parameter from a manifest's parameter array. */
    private static boolean getRequiresAccessToken(final JsonNode parameters) {
      return StreamSupport.stream(parameters.spliterator(), false)
          .filter(param -> "requiresAccessToken".equals(param.get("name").asText()))
          .findFirst()
          .map(param -> param.get("valueBoolean").asBoolean())
          .orElse(false);
    }
  }

  /**
   * End-to-end coverage of the read authority required to resolve a Group or to check that a
   * Patient exists, over HTTP against a server with authorisation enabled. Group-level {@code
   * $export} and the {@code group} filter of {@code $sql-run} and {@code $sql-export} resolve a
   * Group to its members, and the {@code patient} filter checks that each named Patient exists.
   * Each of these reveals stored data, so each must be refused with a 403 for a caller without read
   * access to the type, whether or not the named resource exists.
   *
   * <p>Every refusal is paired with a positive control that differs only in the authority or filter
   * under test, so that a 403 caused by something else cannot pass for the check.
   *
   * @author John Grimes
   */
  @Nested
  class FilterReadAuthorisation implements EmptyWarehouse {

    private static final Gson GSON = new Gson();

    private static final String PATIENT_ID = "p1";

    private static final String GROUP_ID = "g1";

    /** Holds every authority, used only to write the fixture data. */
    private static final String ADMIN_TOKEN = "admin-token";

    /** The caller from the issue: export plus read access to Patient, but not to Group. */
    private static final String PATIENT_READER_TOKEN = "patient-reader-token";

    /** The same caller with read access to Group added. */
    private static final String GROUP_READER_TOKEN = "group-reader-token";

    /** A caller that can read Observation but not Patient. */
    private static final String OBSERVATION_READER_TOKEN = "observation-reader-token";

    /** Whether the fixture data has been written, which no test changes. */
    private static boolean fixtureWritten;

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setUp() {
      // The mocked decoder maps each test token to a JWT carrying its authorities. Everything below
      // the decoder in the authorisation chain is exercised for real.
      stubToken(ADMIN_TOKEN, "pathling");
      stubToken(
          PATIENT_READER_TOKEN,
          "pathling:export",
          "pathling:sql-run",
          "pathling:sql-export",
          "pathling:read:Patient");
      stubToken(
          GROUP_READER_TOKEN,
          "pathling:export",
          "pathling:sql-run",
          "pathling:sql-export",
          "pathling:read:Patient",
          "pathling:read:Group");
      stubToken(OBSERVATION_READER_TOKEN, "pathling:sql-run", "pathling:read:Observation");

      // No test writes, so the fixture is written before the first test of the class only.
      if (!fixtureWritten) {
        writeFixture();
        fixtureWritten = true;
      }
    }

    private void writeFixture() {
      put(
          "Patient",
          PATIENT_ID,
          """
          { "resourceType": "Patient", "id": "%s" }
          """
              .formatted(PATIENT_ID));
      put(
          "Group",
          GROUP_ID,
          """
          {
            "resourceType": "Group",
            "id": "%s",
            "type": "person",
            "actual": true,
            "member": [ { "entity": { "reference": "Patient/%s" } } ]
          }
          """
              .formatted(GROUP_ID, PATIENT_ID));
      put(
          "Observation",
          "o1",
          """
          {
            "resourceType": "Observation",
            "id": "o1",
            "status": "final",
            "code": { "text": "test" },
            "subject": { "reference": "Patient/%s" }
          }
          """
              .formatted(PATIENT_ID));
    }

    // ---------------------------------------------------------------------------
    // Group-level $export.
    // ---------------------------------------------------------------------------

    // Before the fix this was accepted, and the output contained the group's member.
    @Test
    void groupExportOfExistingGroupIsForbiddenWithoutGroupRead() {
      groupExport(PATIENT_READER_TOKEN, GROUP_ID).expectStatus().isForbidden();
    }

    // Before the fix this was a 404 naming the group, which revealed that it does not exist.
    @Test
    void groupExportOfMissingGroupIsForbiddenWithoutGroupRead() {
      groupExport(PATIENT_READER_TOKEN, "nope").expectStatus().isForbidden();
    }

    // Positive control: adding read access to Group lets the export start.
    @Test
    void groupExportIsAcceptedWithGroupRead() {
      groupExport(GROUP_READER_TOKEN, GROUP_ID).expectStatus().isAccepted();
    }

    // ---------------------------------------------------------------------------
    // The group filter of $sql-run.
    // ---------------------------------------------------------------------------

    @Test
    void sqlRunGroupFilterIsForbiddenWithoutGroupRead() {
      sqlRun(PATIENT_READER_TOKEN, "Patient", referencePart("group", "Group/" + GROUP_ID))
          .expectStatus()
          .isForbidden();
    }

    // A group that does not exist is refused in the same way, rather than reported as not found.
    @Test
    void sqlRunGroupFilterOfMissingGroupIsForbiddenWithoutGroupRead() {
      sqlRun(PATIENT_READER_TOKEN, "Patient", referencePart("group", "Group/nope"))
          .expectStatus()
          .isForbidden();
    }

    // Positive control: the same caller can run the same view without the group filter.
    @Test
    void sqlRunWithoutGroupFilterIsAllowedWithoutGroupRead() {
      sqlRun(PATIENT_READER_TOKEN, "Patient").expectStatus().isOk();
    }

    // Positive control: adding read access to Group lets the group filter resolve.
    @Test
    void sqlRunGroupFilterIsAllowedWithGroupRead() {
      sqlRun(GROUP_READER_TOKEN, "Patient", referencePart("group", "Group/" + GROUP_ID))
          .expectStatus()
          .isOk();
    }

    // ---------------------------------------------------------------------------
    // The patient filter of $sql-run.
    // ---------------------------------------------------------------------------

    // A view over Observation needs no read access to Patient, but narrowing it by patient checks
    // that the patient exists, which does.
    @Test
    void sqlRunPatientFilterIsForbiddenWithoutPatientRead() {
      sqlRun(
              OBSERVATION_READER_TOKEN,
              "Observation",
              referencePart("patient", "Patient/" + PATIENT_ID))
          .expectStatus()
          .isForbidden();
    }

    // Positive control: the same caller can run the same view without the patient filter.
    @Test
    void sqlRunWithoutPatientFilterIsAllowedWithoutPatientRead() {
      sqlRun(OBSERVATION_READER_TOKEN, "Observation").expectStatus().isOk();
    }

    // ---------------------------------------------------------------------------
    // The group filter of $sql-export.
    // ---------------------------------------------------------------------------

    // The kick-off resolves the filters during validation, so the refusal comes before a job
    // starts.
    @Test
    void sqlExportGroupFilterIsForbiddenWithoutGroupRead() {
      sqlExport(PATIENT_READER_TOKEN, referencePart("group", "Group/" + GROUP_ID))
          .expectStatus()
          .isForbidden();
    }

    // Positive control: adding read access to Group lets the export start.
    @Test
    void sqlExportGroupFilterIsAcceptedWithGroupRead() {
      sqlExport(GROUP_READER_TOKEN, referencePart("group", "Group/" + GROUP_ID))
          .expectStatus()
          .isAccepted();
    }

    // ---- helpers ----

    private void stubToken(@Nonnull final String token, @Nonnull final String... authorities) {
      final Jwt jwt =
          Jwt.withTokenValue(token)
              .header("alg", "none")
              .subject(token)
              .claim("authorities", List.of(authorities))
              .issuedAt(Instant.now())
              .expiresAt(Instant.now().plusSeconds(3600))
              .build();
      when(jwtDecoder.decode(token)).thenReturn(jwt);
    }

    @Nonnull
    private WebTestClient client(@Nonnull final String token) {
      return webTestClient
          .mutate()
          .defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token)
          .responseTimeout(Duration.ofSeconds(60))
          .build();
    }

    private void put(
        @Nonnull final String resourceType, @Nonnull final String id, @Nonnull final String body) {
      client(ADMIN_TOKEN)
          .put()
          .uri("http://localhost:" + port + "/fhir/" + resourceType + "/" + id)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(body)
          .exchange()
          .expectStatus()
          .is2xxSuccessful();
    }

    @Nonnull
    private ResponseSpec groupExport(@Nonnull final String token, @Nonnull final String groupId) {
      return client(token)
          .get()
          .uri(
              "http://localhost:"
                  + port
                  + "/fhir/Group/"
                  + groupId
                  + "/$export?_type=Patient&_outputFormat=application/fhir+ndjson")
          .header("Accept", "application/fhir+json")
          .header("Prefer", "respond-async")
          .exchange();
    }

    /** Runs an inline ViewDefinition projecting the ids of the given type, with any filters. */
    @SafeVarargs
    @Nonnull
    private ResponseSpec sqlRun(
        @Nonnull final String token,
        @Nonnull final String resourceType,
        @Nonnull final Map<String, Object>... filters) {
      final List<Map<String, Object>> parameters = new ArrayList<>();
      parameters.add(Map.of("name", "subjectResource", "resource", idView(resourceType)));
      parameters.add(Map.of("name", "_format", "valueString", "ndjson"));
      parameters.addAll(List.of(filters));
      final Map<String, Object> body = new LinkedHashMap<>();
      body.put("resourceType", "Parameters");
      body.put("parameter", parameters);
      return client(token)
          .post()
          .uri("http://localhost:" + port + "/fhir/$sql-run")
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/x-ndjson")
          .bodyValue(GSON.toJson(body))
          .exchange();
    }

    /** Kicks off an export of an inline ViewDefinition over Patient, with any filters. */
    @SafeVarargs
    @Nonnull
    private ResponseSpec sqlExport(
        @Nonnull final String token, @Nonnull final Map<String, Object>... filters) {
      final List<Map<String, Object>> parameters = new ArrayList<>();
      parameters.add(
          Map.of(
              "name",
              "subject",
              "part",
              List.of(
                  Map.of("name", "name", "valueString", "patients"),
                  Map.of("name", "subjectResource", "resource", idView("Patient")))));
      parameters.addAll(List.of(filters));
      final Map<String, Object> body = new LinkedHashMap<>();
      body.put("resourceType", "Parameters");
      body.put("parameter", parameters);
      return client(token)
          .post()
          .uri("http://localhost:" + port + "/fhir/$sql-export")
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .header("Prefer", "respond-async")
          .bodyValue(GSON.toJson(body))
          .exchange();
    }

    /** A minimal ViewDefinition projecting the id of every resource of the given type. */
    @Nonnull
    private static Map<String, Object> idView(@Nonnull final String resourceType) {
      return Map.of(
          "resourceType",
          "ViewDefinition",
          "status",
          "active",
          "resource",
          resourceType,
          "select",
          List.of(Map.of("column", List.of(Map.of("name", "id", "path", "id")))));
    }

    @Nonnull
    private static Map<String, Object> referencePart(
        @Nonnull final String name, @Nonnull final String reference) {
      return Map.of("name", name, "valueReference", Map.of("reference", reference));
    }
  }

  /**
   * Integration test verifying that the bulk submit operations only act on submissions owned by the
   * caller when authorisation is enabled.
   *
   * @author John Grimes
   */
  @Nested
  class BulkSubmitOwnership {

    private static final String OWNER_TOKEN = "owner-token";
    private static final String OTHER_TOKEN = "other-token";

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    private String submissionId;

    @BeforeEach
    void setup() {
      // Both tokens hold only the bulk submit authority, and differ only in their subject.
      when(jwtDecoder.decode(OWNER_TOKEN)).thenReturn(jwt(OWNER_TOKEN, "hospital-user"));
      when(jwtDecoder.decode(OTHER_TOKEN)).thenReturn(jwt(OTHER_TOKEN, "mallory"));

      // A status request for a submission with no jobs waits about five seconds for one to start.
      webTestClient = webTestClient.mutate().responseTimeout(Duration.ofSeconds(30)).build();

      // The owner creates a submission with an in-progress notification that carries no manifest,
      // so that nothing is downloaded.
      submissionId = UUID.randomUUID().toString();
      bulkSubmit(OWNER_TOKEN, "in-progress").expectStatus().isOk();
    }

    @Test
    void statusOfAnotherUsersSubmissionIsNotFound() {
      // Another caller who knows the submitter and submission identifiers cannot read the status,
      // while the owner is told that processing has not started yet.
      bulkSubmitStatus(OTHER_TOKEN).expectStatus().isNotFound();
      bulkSubmitStatus(OWNER_TOKEN).expectStatus().isAccepted();
    }

    @Test
    void abortOfAnotherUsersSubmissionIsNotFound() {
      // Another caller cannot abort the submission, and the owner can still abort it afterwards,
      // which shows that it was left unaffected.
      bulkSubmit(OTHER_TOKEN, "aborted").expectStatus().isNotFound();
      bulkSubmit(OWNER_TOKEN, "aborted")
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.parameter[1].valueString")
          .isEqualTo("aborted");
    }

    @Test
    void updateOfAnotherUsersSubmissionIsNotFound() {
      // Another caller cannot add to the submission through an in-progress notification.
      bulkSubmit(OTHER_TOKEN, "in-progress").expectStatus().isNotFound();
    }

    private ResponseSpec bulkSubmit(final String token, final String status) {
      final String body =
          """
          {
            "resourceType": "Parameters",
            "parameter": [
              {"name": "submitter", "valueIdentifier": {"system": "urn:test", "value": "hospital-a"}},
              {"name": "submissionId", "valueString": "%s"},
              {"name": "submissionStatus", "valueCoding": {"code": "%s"}}
            ]
          }
          """
              .formatted(submissionId, status);
      return webTestClient
          .post()
          .uri("http://localhost:" + port + "/fhir/$bulk-submit")
          .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(body)
          .exchange();
    }

    private ResponseSpec bulkSubmitStatus(final String token) {
      final String body =
          """
          {
            "resourceType": "Parameters",
            "parameter": [
              {"name": "submitter", "valueIdentifier": {"system": "urn:test", "value": "hospital-a"}},
              {"name": "submissionId", "valueString": "%s"}
            ]
          }
          """
              .formatted(submissionId);
      return webTestClient
          .post()
          .uri("http://localhost:" + port + "/fhir/$bulk-submit-status")
          .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .header("Prefer", "respond-async")
          .bodyValue(body)
          .exchange();
    }

    private static Jwt jwt(final String token, final String subject) {
      return Jwt.withTokenValue(token)
          .header("alg", "none")
          .subject(subject)
          .claim("authorities", List.of("pathling:bulk-submit"))
          .issuedAt(Instant.now())
          .expiresAt(Instant.now().plusSeconds(3600))
          .build();
    }
  }
}
