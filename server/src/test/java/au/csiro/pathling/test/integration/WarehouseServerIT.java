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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.fail;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.async.JobRegistry;
import au.csiro.pathling.io.DynamicDeltaSource;
import au.csiro.pathling.io.ResourceEncoding;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.sink.FileInformation;
import au.csiro.pathling.library.io.source.DataSourceBuilder;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import au.csiro.pathling.mcp.McpTestClient;
import au.csiro.pathling.mcp.McpTestClient.ToolResult;
import au.csiro.pathling.operations.bulkexport.ExportExecutor;
import au.csiro.pathling.shaded.com.fasterxml.jackson.databind.JsonNode;
import au.csiro.pathling.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import au.csiro.pathling.util.DirectoryCleanup;
import au.csiro.pathling.util.ExportOperationUtil;
import au.csiro.pathling.util.TestDataSetup;
import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.parser.IParser;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.instance.model.api.IBaseResource;
import org.hl7.fhir.r4.model.Bundle;
import org.hl7.fhir.r4.model.Encounter;
import org.hl7.fhir.r4.model.InstantType;
import org.hl7.fhir.r4.model.Parameters;
import org.hl7.fhir.r4.model.Patient;
import org.hl7.fhir.r4.model.Resource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer.OrderAnnotation;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * Integration tests that share one server, started over a copy of the test warehouse. Each nested
 * class was a test class of its own, with a JVM, Spring context, Spark session and Tomcat of its
 * own. Before the first test of each nested class, the server is returned to the state those
 * classes started from: no jobs, the test data in the warehouse, and a view of the warehouse that
 * matches it. A nested class that started from an empty warehouse implements {@link
 * EmptyWarehouse}.
 *
 * @author John Grimes
 */
@Slf4j
@Tag("IntegrationTest")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ResourceLock(value = "wiremock", mode = ResourceAccessMode.READ_WRITE)
@ActiveProfiles({"integration-test"})
@TestPropertySource(
    properties = {
      "pathling.mcp.enabled=true",
      "pathling.mcp.maxSearchCount=20",
      "pathling.mcp.maxRows=200"
    })
class WarehouseServerIT {

  @TempDir static Path warehouseDir;

  /** The directory that imports are allowed to read from. */
  @TempDir static Path ndjsonDir;

  /** The nested class of the test that ran last, so that a change of class can be detected. */
  private static Class<?> lastTestClass;

  @Autowired JobRegistry jobRegistry;

  @Autowired SparkSession spark;

  @Autowired QueryableDataSource deltaLake;

  /** Marks a nested class whose tests start from a warehouse holding no tables. */
  interface EmptyWarehouse {}

  @DynamicPropertySource
  static void configureProperties(final DynamicPropertyRegistry registry) {
    TestDataSetup.copyTestDataToTempDir(warehouseDir);
    registry.add("pathling.storage.warehouseUrl", () -> "file://" + warehouseDir.toAbsolutePath());
    registry.add(
        "pathling.import.allowableSources", () -> "file://" + ndjsonDir.toAbsolutePath() + "/");
  }

  @BeforeEach
  void resetServerForNewClass(final TestInfo testInfo) throws IOException {
    final Class<?> testClass = testInfo.getTestClass().orElseThrow();
    if (testClass.equals(lastTestClass)) {
      return;
    }
    lastTestClass = testClass;
    ServerReset.stopJobs(jobRegistry, spark);
    // An earlier class may have emptied the warehouse or changed the schema of its tables, and the
    // server may still serve datasets analysed against the tables as they were.
    TestDataSetup.copyTestDataToTempDir(warehouseDir);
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
   * Integration test for the FHIR create operation.
   *
   * @author John Grimes
   */
  @Nested
  class CreateOperation {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setup() {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .responseTimeout(java.time.Duration.ofSeconds(60))
              .build();
    }

    @AfterEach
    void cleanup() throws IOException {
      FileUtils.cleanDirectory(warehouseDir.toFile());
    }

    @Test
    void testCreatePatientReturns201() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/Patient";
      final String requestBody =
          """
          {
            "resourceType": "Patient",
            "name": [
              {
                "family": "NewFamily",
                "given": ["NewGiven"]
              }
            ],
            "gender": "male"
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isCreated()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Patient")
          .jsonPath("$.id")
          .value(
              id -> {
                assertThat(isValidUuid(id.toString())).isTrue();
              })
          .jsonPath("$.name[0].family")
          .isEqualTo("NewFamily");

      log.info("Create operation completed successfully with 201 status");
    }

    @Test
    void testCreateGeneratesNewUuidIgnoringClientProvidedId() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String clientProvidedId = "client-provided-id-123";
      final String uri = "http://localhost:" + port + "/fhir/Patient";
      final String requestBody =
          String.format(
              """
              {
                "resourceType": "Patient",
                "id": "%s",
                "name": [
                  {
                    "family": "TestFamily"
                  }
                ]
              }
              """,
              clientProvidedId);

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isCreated()
          .expectBody()
          .jsonPath("$.id")
          .value(
              id -> {
                // The server should generate a new UUID, not use the client-provided ID.
                assertThat(id.toString()).isNotEqualTo(clientProvidedId);
                assertThat(isValidUuid(id.toString())).isTrue();
              });

      log.info("Create correctly ignored client-provided ID and generated new UUID");
    }

    @Test
    void testCreateReturnsLocationHeader() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/Patient";
      final String requestBody =
          """
          {
            "resourceType": "Patient",
            "name": [
              {
                "family": "LocationTest"
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isCreated()
          .expectHeader()
          .exists("Location")
          .expectHeader()
          .value(
              "Location",
              location -> {
                assertThat(location).contains("/fhir/Patient/");
              });

      log.info("Create operation returned Location header");
    }

    @Test
    void testCreatedResourceCanBeRead() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String createUri = "http://localhost:" + port + "/fhir/Patient";
      final String requestBody =
          """
          {
            "resourceType": "Patient",
            "name": [
              {
                "family": "Readable",
                "given": ["Test"]
              }
            ],
            "gender": "female"
          }
          """;

      // Create the resource and extract the generated ID.
      final String createdId =
          webTestClient
              .post()
              .uri(createUri)
              .header("Content-Type", "application/fhir+json")
              .header("Accept", "application/fhir+json")
              .bodyValue(requestBody)
              .exchange()
              .expectStatus()
              .isCreated()
              .returnResult(String.class)
              .getResponseBody()
              .blockFirst();

      // Extract the ID from the response body.
      assertThat(createdId).contains("\"id\"");
      final String generatedId = extractIdFromJson(createdId);
      assertThat(isValidUuid(generatedId)).isTrue();

      // Read the resource back to verify it was persisted.
      final String readUri = "http://localhost:" + port + "/fhir/Patient/" + generatedId;
      webTestClient
          .get()
          .uri(readUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.id")
          .isEqualTo(generatedId)
          .jsonPath("$.name[0].family")
          .isEqualTo("Readable")
          .jsonPath("$.gender")
          .isEqualTo("female");

      log.info("Created resource can be read back successfully");
    }

    @Test
    void testCreateWithMissingResourceReturnsError() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/Patient";

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .is4xxClientError();

      log.info("Create with missing resource correctly returned error");
    }

    @Test
    void testCreateMultipleResourcesGeneratesUniqueIds() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/Patient";

      // Create first resource.
      final String firstId = createAndGetId(uri, "First");

      // Create second resource.
      final String secondId = createAndGetId(uri, "Second");

      // Verify both have valid UUIDs and are different.
      assertThat(isValidUuid(firstId)).isTrue();
      assertThat(isValidUuid(secondId)).isTrue();
      assertThat(firstId).isNotEqualTo(secondId);

      log.info("Multiple creates generated unique IDs");
    }

    private String createAndGetId(final String uri, final String familyName) {
      final String requestBody =
          String.format(
              """
              {
                "resourceType": "Patient",
                "name": [
                  {
                    "family": "%s"
                  }
                ]
              }
              """,
              familyName);

      final String response =
          webTestClient
              .post()
              .uri(uri)
              .header("Content-Type", "application/fhir+json")
              .header("Accept", "application/fhir+json")
              .bodyValue(requestBody)
              .exchange()
              .expectStatus()
              .isCreated()
              .returnResult(String.class)
              .getResponseBody()
              .blockFirst();

      return extractIdFromJson(response);
    }

    private boolean isValidUuid(final String str) {
      try {
        UUID.fromString(str);
        return true;
      } catch (final IllegalArgumentException e) {
        return false;
      }
    }

    private String extractIdFromJson(final String json) {
      // Simple extraction of ID from JSON response.
      final int idStart = json.indexOf("\"id\"") + 6;
      final int idEnd = json.indexOf("\"", idStart);
      return json.substring(idStart, idEnd);
    }
  }

  /**
   * Integration tests for the FHIR delete operation.
   *
   * @author John Grimes
   */
  @Nested
  class DeleteOperation {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setup() {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .responseTimeout(java.time.Duration.ofSeconds(60))
              .build();
    }

    @AfterEach
    void cleanup() throws IOException {
      FileUtils.cleanDirectory(warehouseDir.toFile());
    }

    // -------------------------------------------------------------------------
    // Test successful delete operations
    // -------------------------------------------------------------------------

    @Test
    void deleteReturns204NoContent() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // First, create a patient to delete.
      final String createUri = "http://localhost:" + port + "/fhir/Patient";
      final String createBody =
          """
          {
            "resourceType": "Patient",
            "name": [{"family": "ToDelete"}]
          }
          """;

      // Create the patient and get the ID.
      final String location =
          webTestClient
              .post()
              .uri(createUri)
              .header("Content-Type", "application/fhir+json")
              .header("Accept", "application/fhir+json")
              .bodyValue(createBody)
              .exchange()
              .expectStatus()
              .isCreated()
              .returnResult(String.class)
              .getResponseHeaders()
              .getLocation()
              .toString();

      // Extract the patient ID from the location header.
      final String patientId = location.substring(location.lastIndexOf("/") + 1).split("\\?")[0];
      final String deleteUri = "http://localhost:" + port + "/fhir/Patient/" + patientId;

      // When: HTTP DELETE [base]/Patient/[id].
      // Then: Response is 204 No Content.
      webTestClient
          .delete()
          .uri(deleteUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isNoContent()
          .expectBody()
          .isEmpty();

      log.info("Delete returned 204 No Content successfully");
    }

    @Test
    void deleteNonExistentReturns404() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/Patient/non-existent-id";

      // When: HTTP DELETE [base]/Patient/nonexistent-id.
      // Then: Response is 404 Not Found.
      webTestClient
          .delete()
          .uri(uri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isNotFound();

      log.info("Delete non-existent resource returned 404 correctly");
    }

    // -------------------------------------------------------------------------
    // Test batch operations with DELETE
    // -------------------------------------------------------------------------

    @Test
    void batchWithDeleteEntry() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // First, create a patient to delete via batch.
      final String createUri = "http://localhost:" + port + "/fhir/Patient";
      final String createBody =
          """
          {
            "resourceType": "Patient",
            "id": "batch-delete-patient",
            "name": [{"family": "ToDelete"}]
          }
          """;

      webTestClient
          .put()
          .uri(createUri + "/batch-delete-patient")
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(createBody)
          .exchange()
          .expectStatus()
          .isOk();

      // Now delete via batch.
      final String batchUri = "http://localhost:" + port + "/fhir";
      final String batchBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "request": {
                  "method": "DELETE",
                  "url": "Patient/batch-delete-patient"
                }
              }
            ]
          }
          """;

      // When: POST bundle with DELETE entry.
      // Then: Bundle response contains 204 for that entry.
      webTestClient
          .post()
          .uri(batchUri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(batchBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.type")
          .isEqualTo("batch-response")
          .jsonPath("$.entry[0].response.status")
          .isEqualTo("204");

      log.info("Batch with DELETE entry completed successfully");
    }

    @Test
    void batchWithMixedOperationsIncludingDelete() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // First, create a patient to delete.
      final String baseUri = "http://localhost:" + port + "/fhir";
      final String createBody =
          """
          {
            "resourceType": "Patient",
            "id": "mixed-delete-patient",
            "name": [{"family": "ToDelete"}]
          }
          """;

      webTestClient
          .put()
          .uri(baseUri + "/Patient/mixed-delete-patient")
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(createBody)
          .exchange()
          .expectStatus()
          .isOk();

      // Now perform batch with mixed CREATE, UPDATE, and DELETE.
      final String batchBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "resource": {
                  "resourceType": "Patient",
                  "name": [{"family": "NewPatient"}]
                },
                "request": {
                  "method": "POST",
                  "url": "Patient"
                }
              },
              {
                "request": {
                  "method": "DELETE",
                  "url": "Patient/mixed-delete-patient"
                }
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(baseUri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(batchBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.type")
          .isEqualTo("batch-response")
          .jsonPath("$.entry.length()")
          .isEqualTo(2)
          .jsonPath("$.entry[0].response.status")
          .isEqualTo("201")
          .jsonPath("$.entry[1].response.status")
          .isEqualTo("204");

      log.info("Batch with mixed operations including DELETE completed successfully");
    }
  }

  /**
   * Integration test for the FHIR update operation.
   *
   * @author John Grimes
   */
  @Nested
  class UpdateOperation {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setup() {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .responseTimeout(java.time.Duration.ofSeconds(60))
              .build();
    }

    @AfterEach
    void cleanup() throws IOException {
      FileUtils.cleanDirectory(warehouseDir.toFile());
    }

    @Test
    void testUpdateExistingPatient() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri =
          "http://localhost:" + port + "/fhir/Patient/121503c8-9564-4b48-9086-a22df717948e";
      final String requestBody =
          """
          {
            "resourceType": "Patient",
            "id": "121503c8-9564-4b48-9086-a22df717948e",
            "name": [
              {
                "family": "UpdatedFamily",
                "given": ["UpdatedGiven"]
              }
            ]
          }
          """;

      webTestClient
          .put()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Patient")
          .jsonPath("$.id")
          .isEqualTo("121503c8-9564-4b48-9086-a22df717948e")
          .jsonPath("$.name[0].family")
          .isEqualTo("UpdatedFamily");

      log.info("Update operation completed successfully");
    }

    @Test
    void testUpdateCreatesNewPatient() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String newPatientId = "new-patient-123";
      final String uri = "http://localhost:" + port + "/fhir/Patient/" + newPatientId;
      final String requestBody =
          String.format(
              """
              {
                "resourceType": "Patient",
                "id": "%s",
                "name": [
                  {
                    "family": "NewFamily",
                    "given": ["NewGiven"]
                  }
                ]
              }
              """,
              newPatientId);

      webTestClient
          .put()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Patient")
          .jsonPath("$.id")
          .isEqualTo(newPatientId);

      log.info("Update (create) operation completed successfully");
    }

    @Test
    void testUpdateWithMismatchedIdReturnsError() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/Patient/correct-id";
      final String requestBody =
          """
          {
            "resourceType": "Patient",
            "id": "wrong-id",
            "name": [
              {
                "family": "Test"
              }
            ]
          }
          """;

      webTestClient
          .put()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .is4xxClientError()
          .expectBody()
          .jsonPath("$.issue[0].diagnostics")
          .value(diagnostics -> assertThat(diagnostics.toString()).contains("ID"));

      log.info("Update with mismatched ID correctly returned error");
    }

    @Test
    void testUpdateWithMissingResourceReturnsError() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/Patient/test-id";

      webTestClient
          .put()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .is4xxClientError();

      log.info("Update with missing resource correctly returned error");
    }

    // The stored Patient table holds no generalPractitioner, as no test Patient has one. An update
    // that introduces it must widen the table, and the new element must be visible to read and
    // search
    // straight away, without a restart.
    @Test
    void testUpdateIntroducingUnseenElementIsReadableAndSearchable() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String patientId = "121503c8-9564-4b48-9086-a22df717948e";
      final String baseUri = "http://localhost:" + port + "/fhir/Patient";
      final String requestBody =
          """
          {
            "resourceType": "Patient",
            "id": "%s",
            "gender": "female",
            "generalPractitioner": [{"reference": "Practitioner/gp-1"}]
          }
          """
              .formatted(patientId);

      webTestClient
          .put()
          .uri(baseUri + "/" + patientId)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isOk();

      webTestClient
          .get()
          .uri(baseUri + "/" + patientId)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.generalPractitioner[0].reference")
          .isEqualTo("Practitioner/gp-1");

      webTestClient
          .get()
          .uri(baseUri + "?general-practitioner=Practitioner/gp-1")
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.total")
          .isEqualTo(1)
          .jsonPath("$.entry[0].resource.id")
          .isEqualTo(patientId);
    }
  }

  /**
   * Integration test for the FHIR batch operation.
   *
   * @author John Grimes
   */
  @Nested
  class BatchOperation implements EmptyWarehouse {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setup() {
      // Set up the warehouse once per test. The matching @AfterEach empties it, so each test runs
      // against a clean copy of the test data.
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .responseTimeout(java.time.Duration.ofSeconds(60))
              .build();
    }

    @AfterEach
    void cleanup() throws IOException {
      FileUtils.cleanDirectory(warehouseDir.toFile());
    }

    @Test
    void testBatchUpdateSinglePatient() {

      final String uri = "http://localhost:" + port + "/fhir";
      final String requestBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "fullUrl": "urn:uuid:test-patient-1",
                "resource": {
                  "resourceType": "Patient",
                  "id": "batch-patient-1",
                  "name": [
                    {
                      "family": "BatchFamily",
                      "given": ["BatchGiven"]
                    }
                  ]
                },
                "request": {
                  "method": "PUT",
                  "url": "Patient/batch-patient-1"
                }
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.type")
          .isEqualTo("batch-response")
          .jsonPath("$.entry[0].response.status")
          .isEqualTo("200")
          .jsonPath("$.entry[0].resource.resourceType")
          .isEqualTo("Patient")
          .jsonPath("$.entry[0].resource.id")
          .isEqualTo("batch-patient-1");

      log.info("Batch update single patient completed successfully");
    }

    @Test
    void testBatchUpdateMultiplePatients() {
      // Seed a patient before the batch runs, so we can confirm the batch update merges into the
      // existing table rather than replacing it.
      final String preExistingPatientId = "pre-existing-patient";
      seedPatient(preExistingPatientId, "PreExisting");

      final String uri = "http://localhost:" + port + "/fhir";
      final String requestBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "resource": {
                  "resourceType": "Patient",
                  "id": "batch-patient-1",
                  "name": [{"family": "Family1"}]
                },
                "request": {
                  "method": "PUT",
                  "url": "Patient/batch-patient-1"
                }
              },
              {
                "resource": {
                  "resourceType": "Patient",
                  "id": "batch-patient-2",
                  "name": [{"family": "Family2"}]
                },
                "request": {
                  "method": "PUT",
                  "url": "Patient/batch-patient-2"
                }
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.type")
          .isEqualTo("batch-response")
          .jsonPath("$.entry.length()")
          .isEqualTo(2)
          .jsonPath("$.entry[0].response.status")
          .isEqualTo("200")
          .jsonPath("$.entry[1].response.status")
          .isEqualTo("200");

      // Both updated patients are retrievable afterwards.
      assertPatientFamily("batch-patient-1", "Family1");
      assertPatientFamily("batch-patient-2", "Family2");

      // The patient seeded before the batch is still present, confirming the merge preserved the
      // existing rows rather than overwriting the table.
      assertPatientFamily(preExistingPatientId, "PreExisting");

      log.info("Batch update multiple patients completed successfully");
    }

    /**
     * Asserts that a patient with the given ID can be read back from the server and has the
     * expected family name.
     *
     * @param id the patient ID to read
     * @param expectedFamily the expected family name
     */
    private void assertPatientFamily(final String id, final String expectedFamily) {
      webTestClient
          .get()
          .uri("http://localhost:" + port + "/fhir/Patient/" + id)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.id")
          .isEqualTo(id)
          .jsonPath("$.name[0].family")
          .isEqualTo(expectedFamily);
    }

    /**
     * Creates a patient with the given ID and family name via a PUT, so it exists before a
     * subsequent operation runs.
     *
     * @param id the patient ID to create
     * @param family the family name to set
     */
    private void seedPatient(final String id, final String family) {
      final String body =
          """
          {
            "resourceType": "Patient",
            "id": "%s",
            "name": [{"family": "%s"}]
          }
          """
              .formatted(id, family);
      webTestClient
          .put()
          .uri("http://localhost:" + port + "/fhir/Patient/" + id)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(body)
          .exchange()
          .expectStatus()
          .isOk();
    }

    @Test
    void testBatchUpdateMixedResourceTypes() {

      final String uri = "http://localhost:" + port + "/fhir";
      final String requestBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "resource": {
                  "resourceType": "Patient",
                  "id": "mixed-patient-1",
                  "name": [{"family": "PatientFamily"}]
                },
                "request": {
                  "method": "PUT",
                  "url": "Patient/mixed-patient-1"
                }
              },
              {
                "resource": {
                  "resourceType": "Observation",
                  "id": "mixed-obs-1",
                  "status": "final",
                  "code": {
                    "coding": [{"system": "http://loinc.org", "code": "8867-4"}]
                  }
                },
                "request": {
                  "method": "PUT",
                  "url": "Observation/mixed-obs-1"
                }
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.type")
          .isEqualTo("batch-response")
          .jsonPath("$.entry.length()")
          .isEqualTo(2)
          .jsonPath("$.entry[0].response.status")
          .isEqualTo("200")
          .jsonPath("$.entry[1].response.status")
          .isEqualTo("200");

      log.info("Batch update mixed resource types completed successfully");
    }

    @Test
    void testBatchCreateGeneratesUuid() {

      final String uri = "http://localhost:" + port + "/fhir";
      final String requestBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "resource": {
                  "resourceType": "Patient",
                  "name": [{"family": "Test"}]
                },
                "request": {
                  "method": "POST",
                  "url": "Patient"
                }
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.type")
          .isEqualTo("batch-response")
          .jsonPath("$.entry[0].response.status")
          .isEqualTo("201")
          .jsonPath("$.entry[0].resource.resourceType")
          .isEqualTo("Patient")
          .jsonPath("$.entry[0].resource.id")
          .isNotEmpty();

      log.info("Batch create with POST correctly generated UUID");
    }

    @Test
    void testBatchWithUnsupportedMethodReturnsError() {

      final String uri = "http://localhost:" + port + "/fhir";
      final String requestBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "resource": {
                  "resourceType": "Patient",
                  "id": "test-patient",
                  "name": [{"family": "Test"}]
                },
                "request": {
                  "method": "GET",
                  "url": "Patient/test-patient"
                }
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .is4xxClientError()
          .expectBody()
          .jsonPath("$.issue[0].diagnostics")
          .value(diagnostics -> assertThat(diagnostics.toString()).containsIgnoringCase("create"));

      log.info("Batch with unsupported method correctly returned error");
    }

    @Test
    void testBatchWithInvalidUrlFormatReturnsError() {

      final String uri = "http://localhost:" + port + "/fhir";
      final String requestBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "resource": {
                  "resourceType": "Patient",
                  "id": "test-patient",
                  "name": [{"family": "Test"}]
                },
                "request": {
                  "method": "PUT",
                  "url": "InvalidUrl"
                }
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .is4xxClientError()
          .expectBody()
          .jsonPath("$.issue[0].diagnostics")
          .value(diagnostics -> assertThat(diagnostics.toString()).containsIgnoringCase("URL"));

      log.info("Batch with invalid URL format correctly returned error");
    }

    @Test
    void testBatchWithMismatchedResourceTypeReturnsError() {

      final String uri = "http://localhost:" + port + "/fhir";
      final String requestBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [
              {
                "resource": {
                  "resourceType": "Patient",
                  "id": "test-patient",
                  "name": [{"family": "Test"}]
                },
                "request": {
                  "method": "PUT",
                  "url": "Observation/test-patient"
                }
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .is4xxClientError()
          .expectBody()
          .jsonPath("$.issue[0].diagnostics")
          .value(
              diagnostics -> assertThat(diagnostics.toString()).containsIgnoringCase("resource"));

      log.info("Batch with mismatched resource type correctly returned error");
    }

    @Test
    void testBatchWithEmptyBundleReturnsEmptyResponse() {

      final String uri = "http://localhost:" + port + "/fhir";
      final String requestBody =
          """
          {
            "resourceType": "Bundle",
            "type": "batch",
            "entry": []
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.type")
          .isEqualTo("batch-response")
          // Empty bundles may omit the entry array entirely in FHIR JSON.
          .jsonPath("$.entry")
          .doesNotExist();

      log.info("Batch with empty bundle returned empty response");
    }
  }

  /**
   * Integration tests for standard FHIR search parameter support. Exercises the full HTTP stack
   * from URL query parameters through to Bundle responses.
   *
   * @author John Grimes
   */
  @Nested
  class StandardSearch {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setup() {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .responseTimeout(java.time.Duration.ofSeconds(60))
              .build();
    }

    @AfterEach
    void cleanup() throws IOException {
      FileUtils.cleanDirectory(warehouseDir.toFile());
    }

    @Test
    void standardSearchByGenderReturnsFilteredResults() {
      // Reinitialise test data after cleanup.
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // Search for male patients using the standard gender search parameter.
      final String searchUri = "http://localhost:" + port + "/fhir/Patient?gender=male";

      webTestClient
          .get()
          .uri(searchUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          // Verify that results were returned and total is positive.
          .jsonPath("$.total")
          .isNotEmpty();

      log.info("Standard search by gender returned results successfully");
    }

    @Test
    void fhirPathSearchContinuesToWork() {
      // Reinitialise test data after cleanup.
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // FHIRPath-based search should continue to work via _query=fhirPath.
      webTestClient
          .get()
          .uri(
              uriBuilder ->
                  uriBuilder
                      .scheme("http")
                      .host("localhost")
                      .port(port)
                      .path("/fhir/Patient")
                      .queryParam("_query", "fhirPath")
                      .queryParam("filter", "gender = 'male'")
                      .build())
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.total")
          .isNotEmpty();

      log.info("FHIRPath search continues to work");
    }

    @Test
    void unknownSearchParameterReturns400() {
      // Reinitialise test data after cleanup.
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // An unknown search parameter should result in a 400 Bad Request.
      final String searchUri = "http://localhost:" + port + "/fhir/Patient?nonexistent-param=value";

      webTestClient
          .get()
          .uri(searchUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isBadRequest()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("OperationOutcome");

      log.info("Unknown search parameter correctly returned 400 Bad Request");
    }

    @Test
    void searchWithNoParametersReturnsAllResources() {
      // Reinitialise test data after cleanup.
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // A search with no parameters should return all resources.
      final String searchUri = "http://localhost:" + port + "/fhir/Patient";

      webTestClient
          .get()
          .uri(searchUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.total")
          .isNotEmpty();

      log.info("Search with no parameters returned all resources");
    }

    @Test
    void combinedStandardAndFhirPathSearchWorks() {
      // Reinitialise test data after cleanup.
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // Combine standard search parameters with FHIRPath filters.
      webTestClient
          .get()
          .uri(
              uriBuilder ->
                  uriBuilder
                      .scheme("http")
                      .host("localhost")
                      .port(port)
                      .path("/fhir/Patient")
                      .queryParam("_query", "fhirPath")
                      .queryParam("filter", "active = true")
                      .queryParam("gender", "male")
                      .build())
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.total")
          .isNotEmpty();

      log.info("Combined standard and FHIRPath search returned results");
    }

    @Test
    void capabilityStatementDeclaresSearchParameters() {
      // Reinitialise test data after cleanup.
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // The CapabilityStatement should declare standard search parameters.
      final String metadataUri = "http://localhost:" + port + "/fhir/metadata";

      webTestClient
          .get()
          .uri(metadataUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("CapabilityStatement")
          // Verify that the Patient resource has search parameters declared.
          .jsonPath("$.rest[0].resource[?(@.type=='Patient')].searchParam[?(@.name=='gender')]")
          .isNotEmpty()
          .jsonPath("$.rest[0].resource[?(@.type=='Patient')].searchParam[?(@.name=='filter')]")
          .isNotEmpty();

      log.info("CapabilityStatement declares search parameters");
    }
  }

  /**
   * Integration test that verifies the update operation can create a new resource type not present
   * in the initial dataset, and that the search operation can subsequently find it.
   *
   * @author John Grimes
   */
  @Nested
  class UpdateAndSearch {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setup() {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .responseTimeout(java.time.Duration.ofSeconds(60))
              .build();
    }

    @AfterEach
    void cleanup() throws IOException {
      FileUtils.cleanDirectory(warehouseDir.toFile());
    }

    @Test
    void testUpdateCreatesNewResourceTypeThenSearchFindsIt() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String resourceId = "test-related-person-1";

      // Step 1: Create a new RelatedPerson via PUT (update/upsert)
      // RelatedPerson is not present in the test dataset, so this creates a new Delta table
      final String updateUri = "http://localhost:" + port + "/fhir/RelatedPerson/" + resourceId;
      final String relatedPersonJson =
          """
          {
            "resourceType": "RelatedPerson",
            "id": "%s",
            "patient": {
              "reference": "Patient/121503c8-9564-4b48-9086-a22df717948e"
            },
            "relationship": [
              {
                "coding": [
                  {
                    "system": "http://terminology.hl7.org/CodeSystem/v3-RoleCode",
                    "code": "MTH",
                    "display": "mother"
                  }
                ]
              }
            ],
            "name": [
              {
                "family": "TestFamily",
                "given": ["TestGiven"]
              }
            ]
          }
          """
              .formatted(resourceId);

      webTestClient
          .put()
          .uri(updateUri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(relatedPersonJson)
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("RelatedPerson")
          .jsonPath("$.id")
          .isEqualTo(resourceId);

      log.info("Created RelatedPerson via update operation");

      // Step 2: Search for RelatedPerson resources
      final String searchUri = "http://localhost:" + port + "/fhir/RelatedPerson";

      webTestClient
          .get()
          .uri(searchUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("Bundle")
          .jsonPath("$.total")
          .isEqualTo(1)
          .jsonPath("$.entry[0].resource.resourceType")
          .isEqualTo("RelatedPerson")
          .jsonPath("$.entry[0].resource.id")
          .isEqualTo(resourceId)
          .jsonPath("$.entry[0].resource.name[0].family")
          .isEqualTo("TestFamily");

      log.info("Search found the created RelatedPerson");
    }
  }

  /**
   * Integration tests that verify ETag cache invalidation after resource modifications (create,
   * update, delete). Each test revalidates a search with the ETag it held before the write,
   * straight after the write returns, as a client refreshing its view of the data would.
   *
   * @author John Grimes
   */
  @Nested
  class CacheInvalidation {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setup() {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .responseTimeout(java.time.Duration.ofSeconds(60))
              .build();
    }

    @AfterEach
    void cleanup() throws IOException {
      FileUtils.cleanDirectory(warehouseDir.toFile());
    }

    @Test
    void etagChangesAfterUpdate() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // Step 1: Make a search request and capture the ETag.
      final String searchUri = "http://localhost:" + port + "/fhir/Patient";
      final AtomicReference<String> originalEtag = new AtomicReference<>();

      webTestClient
          .get()
          .uri(searchUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectHeader()
          .exists("ETag")
          .expectHeader()
          .value(
              "ETag",
              etag -> {
                log.info("Original ETag: {}", etag);
                originalEtag.set(etag);
              });

      assertThat(originalEtag.get()).isNotNull();

      // Step 2: Update a Patient resource.
      final String resourceId = "121503c8-9564-4b48-9086-a22df717948e";
      final String updateUri = "http://localhost:" + port + "/fhir/Patient/" + resourceId;
      final String patientJson =
          """
          {
            "resourceType": "Patient",
            "id": "%s",
            "name": [
              {
                "family": "UpdatedFamily",
                "given": ["UpdatedGiven"]
              }
            ]
          }
          """
              .formatted(resourceId);

      webTestClient
          .put()
          .uri(updateUri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(patientJson)
          .exchange()
          .expectStatus()
          .isOk();

      log.info("Updated Patient resource");

      // Step 3: Revalidate the search with the original ETag and verify that it is now stale.
      assertSearchRevalidatesAsModified(searchUri, originalEtag.get());
    }

    @Test
    void etagChangesAfterCreate() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // Step 1: Make a search request and capture the ETag.
      final String searchUri = "http://localhost:" + port + "/fhir/Patient";
      final AtomicReference<String> originalEtag = new AtomicReference<>();

      webTestClient
          .get()
          .uri(searchUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectHeader()
          .exists("ETag")
          .expectHeader()
          .value(
              "ETag",
              etag -> {
                log.info("Original ETag: {}", etag);
                originalEtag.set(etag);
              });

      assertThat(originalEtag.get()).isNotNull();

      // Step 2: Create a new Patient resource.
      final String createUri = "http://localhost:" + port + "/fhir/Patient";
      final String patientJson =
          """
          {
            "resourceType": "Patient",
            "name": [
              {
                "family": "NewPatient",
                "given": ["Test"]
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(createUri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(patientJson)
          .exchange()
          .expectStatus()
          .isCreated();

      log.info("Created new Patient resource");

      // Step 3: Revalidate the search with the original ETag and verify that it is now stale.
      assertSearchRevalidatesAsModified(searchUri, originalEtag.get());
    }

    @Test
    void etagChangesAfterDelete() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      // Step 1: Create a patient to delete.
      final String baseUri = "http://localhost:" + port + "/fhir/Patient";
      final String createBody =
          """
          {
            "resourceType": "Patient",
            "name": [{"family": "ToDelete"}]
          }
          """;

      final AtomicReference<String> resourceId = new AtomicReference<>();
      webTestClient
          .post()
          .uri(baseUri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          .bodyValue(createBody)
          .exchange()
          .expectStatus()
          .isCreated()
          .expectHeader()
          .exists("Location")
          .expectHeader()
          .value(
              "Location",
              location -> {
                final String id = location.substring(location.lastIndexOf("/") + 1);
                log.info("Created patient with ID: {}", id);
                resourceId.set(id);
              });

      assertThat(resourceId.get()).isNotNull();

      // Step 2: Make a search request and capture the ETag.
      final AtomicReference<String> originalEtag = new AtomicReference<>();

      webTestClient
          .get()
          .uri(baseUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isOk()
          .expectHeader()
          .exists("ETag")
          .expectHeader()
          .value(
              "ETag",
              etag -> {
                log.info("Original ETag: {}", etag);
                originalEtag.set(etag);
              });

      assertThat(originalEtag.get()).isNotNull();

      // Step 3: Delete the Patient resource.
      final String deleteUri = baseUri + "/" + resourceId.get();

      webTestClient
          .delete()
          .uri(deleteUri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isNoContent();

      log.info("Deleted Patient resource");

      // Step 4: Revalidate the search with the original ETag and verify that it is now stale.
      assertSearchRevalidatesAsModified(baseUri, originalEtag.get());
    }

    /**
     * Revalidates a search with an ETag obtained before a write, and asserts that the server
     * returns the search afresh with a new ETag rather than 304 Not Modified. This is sent as soon
     * as the write returns, without polling, so it fails if the cache key is refreshed after the
     * response to the write has been sent.
     *
     * @param searchUri the URI of the search to revalidate
     * @param originalEtag the ETag returned by the search before the write
     */
    private void assertSearchRevalidatesAsModified(
        final String searchUri, final String originalEtag) {
      final AtomicReference<String> newEtag = new AtomicReference<>();
      webTestClient
          .get()
          .uri(searchUri)
          .header("Accept", "application/fhir+json")
          .header("If-None-Match", originalEtag)
          .exchange()
          .expectStatus()
          .isOk()
          .expectHeader()
          .value("ETag", newEtag::set);
      log.info("New ETag: {}", newEtag.get());
      assertThat(newEtag.get()).isNotNull().isNotEqualTo(originalEtag);
    }
  }

  /**
   * @author Felix Naumann
   */
  @Nested
  class ExportOperation {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @Autowired private TestDataSetup testDataSetup;

    @Autowired private FhirContext fhirContext;

    @Autowired private PathlingContext pathlingContext;

    private IParser parser;

    @SuppressWarnings("unused")
    @Autowired
    private QueryableDataSource deltaLake;

    @SuppressWarnings("unused")
    @Autowired
    private SparkSession sparkSession;

    @SuppressWarnings("unused")
    @Autowired
    private ExportExecutor exportExecutor;

    @BeforeEach
    void setup() {
      parser = fhirContext.newJsonParser();

      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .build(); // 100 MB
    }

    @AfterEach
    void cleanup() throws IOException {
      // Only clean up the jobs directory, preserving the delta tables for reuse. Cancelling a job
      // deletes its directory asynchronously, so the cleanup must tolerate entries disappearing
      // underneath it (issue #2711).
      final Path jobsDir = warehouseDir.resolve("delta").resolve("jobs");
      DirectoryCleanup.cleanDirectoryTolerantly(jobsDir);
    }

    @Test
    void testMissingRespondAsyncHeaderLenientRuns() {
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since=2017-01-01T00:00:00Z";
      webTestClient
          .get()
          .uri(uri)
          .header("Accept", "application/fhir+json")
          .header("Prefer", "handling=lenient")
          .exchange()
          .expectStatus()
          .is2xxSuccessful();
    }

    @Test
    void testMissingRespondAsyncHeaderStrictReturnsError() {
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since=2017-01-01T00:00:00Z";
      webTestClient
          .get()
          .uri(uri)
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .is4xxClientError()
          .expectBody();
    }

    @Test
    void testCancellingRequestReturns202() {
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since=2017-01-01T00:00:00Z";
      final String pollUrl = kickOffRequest(webTestClient, uri);

      // Send a DELETE request after a brief delay to allow the operation to start.
      await().pollDelay(500, TimeUnit.MILLISECONDS).atMost(2, TimeUnit.SECONDS).until(() -> true);

      webTestClient.delete().uri(pollUrl).exchange().expectStatus().isEqualTo(202);
    }

    @Test
    void testPollingCancelledRequestReturns404() {
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since=2017-01-02T00:00:00Z";
      final String pollUrl = kickOffRequest(webTestClient, uri);

      // Send DELETE after a brief delay to allow the operation to start.
      await().pollDelay(500, TimeUnit.MILLISECONDS).atMost(2, TimeUnit.SECONDS).until(() -> true);

      webTestClient.delete().uri(pollUrl).exchange().expectStatus().isAccepted();

      // Now wait for the GET to return 404 (polls until condition is met)
      await()
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(500, TimeUnit.MILLISECONDS)
          .untilAsserted(
              () -> webTestClient.get().uri(pollUrl).exchange().expectStatus().isEqualTo(404));
    }

    @Test
    void testInvalidKickoffRequest() {
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since=2017-01-01T00:00:00Z&_type=Patient,Encounter";
      webTestClient
          .get()
          .uri(uri)
          .header("Accept", "INVALID")
          .header("Prefer", "respond-async")
          .exchange()
          .expectStatus()
          .isBadRequest();
    }

    @Test
    void bulkExportKickOffBodyRemainsOperationOutcome() {
      // The SQL on FHIR kick-off body change (a Parameters acknowledgement) applies only to the
      // redirect-on-complete operations; the FHIR Bulk Data $export kick-off body is unchanged and
      // remains an OperationOutcome.
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_type=Patient";
      webTestClient
          .get()
          .uri(uri)
          .header("Accept", "application/fhir+json")
          .header("Prefer", "respond-async")
          .exchange()
          .expectStatus()
          .isAccepted()
          .expectBody()
          .jsonPath("$.resourceType")
          .isEqualTo("OperationOutcome");
    }

    @Test
    void testExportValid() {
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since=2017-01-01T00:00:00Z&_type=Patient,Encounter&_elements=identifier,Patient.name,Encounter.subject";
      final String pollUrl = kickOffRequest(webTestClient, uri);
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(
              () ->
                  doPolling(
                      webTestClient,
                      pollUrl,
                      result -> {
                        try {
                          assertNotNull(result.getResponseBody());
                          assertCompleteResult(
                              uri, result.getResponseBody(), result.getResponseHeaders());
                        } catch (final IOException e) {
                          throw new RuntimeException(e);
                        }
                      }));
    }

    @SuppressWarnings("unchecked")
    private void assertCompleteResult(
        final String originalRequestUri, final String responseBody, final HttpHeaders headers)
        throws IOException {
      final ObjectMapper objectMapper = new ObjectMapper();
      final JsonNode node = objectMapper.readTree(responseBody);

      log.trace("Response headers:");
      headers.forEach((name, values) -> log.trace("  {}: {}", name, String.join(", ", values)));

      assertThat(headers).containsKey("Expires");
      assertThat(headers.getFirst("Content-Type")).isNotNull().startsWith("application/fhir+json");

      // Response is a FHIR Parameters resource.
      assertThat(node.get("resourceType").asText()).isEqualTo("Parameters");
      final JsonNode parameters = node.get("parameter");
      assertThat(parameters).isNotNull();

      // Verify required parameters are present.
      assertThat(findParameter(parameters, "transactionTime")).isNotNull();
      assertThat(getParameterStringValue(parameters, "request")).isEqualTo(originalRequestUri);
      assertThat(getParameterBooleanValue(parameters, "requiresAccessToken")).isFalse();

      // Extract output file information from the output parameters.
      final List<FileInformation> actualFileInfos =
          ExportOperationUtil.extractFileInfos(parameters);

      assertThat(actualFileInfos).isNotEmpty();

      // Check that both Patient and Encounter resource types are present.
      final Set<String> resourceTypes =
          actualFileInfos.stream()
              .map(FileInformation::fhirResourceType)
              .collect(java.util.stream.Collectors.toSet());
      assertThat(resourceTypes).containsExactlyInAnyOrder("Patient", "Encounter");

      final Map<String, List<? extends IBaseResource>> downloadedResources = new HashMap<>();
      actualFileInfos.forEach(
          fileInfo -> {
            final EntityExchangeResult<byte[]> result =
                webTestClient
                    .get()
                    .uri(fileInfo.absoluteUrl())
                    .exchange()
                    .expectStatus()
                    .isOk()
                    .expectBody()
                    .returnResult();
            final byte[] responseBytes = result.getResponseBodyContent();
            assertThat(responseBytes).isNotNull();
            final String fileContent =
                new String(responseBytes, java.nio.charset.StandardCharsets.UTF_8);
            final List<Resource> resources =
                ExportOperationUtil.parseNdjson(parser, fileContent, fileInfo.fhirResourceType());
            downloadedResources.put(fileInfo.fhirResourceType(), resources);
          });
      assertThat(downloadedResources).isNotEmpty();

      // It's hard to assert that all other columns are not returned. I carefully checked that the
      // test-data (Patient.ndjson and Encounter.ndjson)
      // have a Patient.active, Encounter.reasonCode, Encounter.serviceProvider values. Now it is
      // checked that they
      // are not present in the returned ndjson

      downloadedResources.forEach(
          (string, iBaseResources) -> {
            switch (string) {
              case "Patient" -> {
                final List<Patient> patients = (List<Patient>) iBaseResources;
                patients.forEach(
                    patient -> {
                      assertThat(patient.hasIdentifier()).isTrue();
                      assertThat(patient.hasName()).isTrue();
                      assertThat(patient.hasGender()).isFalse();
                    });
              }
              case "Encounter" -> {
                final List<Encounter> encounters = (List<Encounter>) iBaseResources;
                encounters.forEach(
                    encounter -> {
                      assertThat(encounter.hasSubject()).isTrue();
                      assertThat(encounter.hasReasonCode()).isFalse();
                      assertThat(encounter.hasServiceProvider()).isFalse();
                    });
              }
              default -> //noinspection ResultOfMethodCallIgnored
                  fail("Unexpected resource type %s".formatted(string));
            }
          });

      // Also verify that pathling can read in the downloaded ndjson files
      // Usually the user does not have access to the files on the filesystem directly, instead
      // they can request them through the ExportResultProvider where the contents of the files are
      // returned
      // in the request.
      actualFileInfos.forEach(
          fileInfo -> {
            final Map<String, String> queryParams =
                UriComponentsBuilder.fromUriString(fileInfo.absoluteUrl())
                    .build()
                    .getQueryParams()
                    .toSingleValueMap();
            final String fullFilepath =
                warehouseDir
                    .resolve("delta")
                    .resolve("jobs")
                    .resolve(queryParams.get("job"))
                    .resolve(queryParams.get("file"))
                    .toString();
            assertTrue(
                new File(fullFilepath).exists(),
                "Failed to find %s for pathling ndjson input.".formatted(fullFilepath));
            final String parentPath = Paths.get(fullFilepath).getParent().toString();
            assertThatCode(
                    () ->
                        new DataSourceBuilder(pathlingContext)
                            .ndjson(parentPath)
                            .read(fileInfo.fhirResourceType()))
                .doesNotThrowAnyException();
          });
    }

    /** Finds a parameter by name in a FHIR Parameters resource's parameter array. */
    @Nullable
    private JsonNode findParameter(final JsonNode parameters, final String name) {
      for (final JsonNode param : parameters) {
        if (name.equals(param.get("name").asText())) {
          return param;
        }
      }
      return null;
    }

    /** Gets a string value from a named parameter (checks valueUri, valueString, valueCode). */
    @Nullable
    private String getParameterStringValue(final JsonNode parameters, final String name) {
      final JsonNode param = findParameter(parameters, name);
      if (param == null) {
        return null;
      }
      if (param.has("valueUri")) {
        return param.get("valueUri").asText();
      }
      if (param.has("valueString")) {
        return param.get("valueString").asText();
      }
      if (param.has("valueCode")) {
        return param.get("valueCode").asText();
      }
      return null;
    }

    /** Gets a boolean value from a named parameter. */
    private boolean getParameterBooleanValue(final JsonNode parameters, final String name) {
      final JsonNode param = findParameter(parameters, name);
      if (param == null) {
        return false;
      }
      if (param.has("valueBoolean")) {
        return param.get("valueBoolean").asBoolean();
      }
      return false;
    }

    // _typeFilter integration tests.

    /**
     * Kicks off an export request using the URI builder to properly handle URL encoding of
     * _typeFilter values (which contain '?' and '=' characters).
     */
    private String kickOffExportWithTypeFilter(
        final String basePath, final String typeFilter, @Nullable final String type) {
      final String pollUrl =
          webTestClient
              .get()
              .uri(
                  uriBuilder -> {
                    uriBuilder
                        .path(basePath)
                        .queryParam("_outputFormat", "application/fhir+ndjson")
                        .queryParam("_since", "2017-01-01T00:00:00Z")
                        .queryParam("_typeFilter", typeFilter);
                    if (type != null) {
                      uriBuilder.queryParam("_type", type);
                    }
                    return uriBuilder.build();
                  })
              .header("Accept", "application/fhir+json")
              .header("Prefer", "respond-async")
              .exchange()
              .expectStatus()
              .is2xxSuccessful()
              .expectHeader()
              .exists("Content-Location")
              .returnResult(String.class)
              .getResponseHeaders()
              .getFirst("Content-Location");
      assertNotNull(pollUrl);
      return pollUrl;
    }

    @Test
    void testExportWithTypeFilterOnSystemLevel() {
      // A system-level export with _typeFilter should only return resources matching the search
      // criteria. Using gender=male to filter Patient resources.
      final String pollUrl =
          kickOffExportWithTypeFilter("/fhir/$export", "Patient?gender=male", "Patient");
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(
              () ->
                  doPolling(
                      webTestClient,
                      pollUrl,
                      result -> {
                        assertNotNull(result.getResponseBody());
                        assertTypeFilterResult(result.getResponseBody(), "Patient", "male");
                      }));
    }

    @Test
    void testExportWithTypeFilterOnPatientLevel() {
      // A patient-level export with _typeFilter should also filter resources appropriately.
      final String pollUrl =
          kickOffExportWithTypeFilter("/fhir/Patient/$export", "Patient?gender=male", "Patient");
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(
              () ->
                  doPolling(
                      webTestClient,
                      pollUrl,
                      result -> {
                        assertNotNull(result.getResponseBody());
                        assertTypeFilterResult(result.getResponseBody(), "Patient", "male");
                      }));
    }

    @Test
    void testExportWithTypeFilterInvalidFormatReturnsError() {
      // A _typeFilter without a '?' separator should be rejected in strict mode.
      webTestClient
          .get()
          .uri(
              uriBuilder ->
                  uriBuilder
                      .path("/fhir/$export")
                      .queryParam("_outputFormat", "application/fhir+ndjson")
                      .queryParam("_since", "2017-01-01T00:00:00Z")
                      .queryParam("_typeFilter", "InvalidFormat")
                      .build())
          .header("Accept", "application/fhir+json")
          .header("Prefer", "respond-async")
          .exchange()
          .expectStatus()
          .isBadRequest();
    }

    @Test
    void testExportWithTypeFilterInvalidFormatLenientAlsoFails() {
      // Format validation (missing '?') is always strict, even in lenient mode.
      webTestClient
          .get()
          .uri(
              uriBuilder ->
                  uriBuilder
                      .path("/fhir/$export")
                      .queryParam("_outputFormat", "application/fhir+ndjson")
                      .queryParam("_since", "2017-01-01T00:00:00Z")
                      .queryParam("_typeFilter", "InvalidFormat")
                      .build())
          .header("Accept", "application/fhir+json")
          .header("Prefer", "respond-async, handling=lenient")
          .exchange()
          .expectStatus()
          .isBadRequest();
    }

    @Test
    void testExportResultRejectsPathTraversal() {
      // Kick off a valid export and wait for completion.
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since=2017-01-01T00:00:00Z&_type=Patient";
      final String pollUrl = kickOffRequest(webTestClient, uri);
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(
              () ->
                  doPolling(
                      webTestClient,
                      pollUrl,
                      result -> {
                        assertNotNull(result.getResponseBody());
                      }));

      // Attempt to download a file using path traversal.
      final String traversalUrl =
          UriComponentsBuilder.fromUriString("http://localhost:" + port + "/fhir/$result")
              .queryParam("job", extractJobIdFromPollUrl(pollUrl))
              .queryParam("file", "../../secret.txt")
              .toUriString();

      webTestClient.get().uri(traversalUrl).exchange().expectStatus().isNotFound();
    }

    @Nullable
    private String extractJobIdFromPollUrl(final String pollUrl) {
      return UriComponentsBuilder.fromUriString(pollUrl).build().getPathSegments().getLast();
    }

    @Test
    void testExportWithTypeFilterImplicitTypeInclusion() {
      // When _type is absent but _typeFilter is present, resource types should be implicitly
      // included
      // from the _typeFilter values.
      final String pollUrl =
          kickOffExportWithTypeFilter("/fhir/$export", "Patient?gender=male", null);
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(
              () ->
                  doPolling(
                      webTestClient,
                      pollUrl,
                      result -> {
                        assertNotNull(result.getResponseBody());
                        // Only Patient should be in the output since _typeFilter implicitly sets
                        // the type.
                        assertTypeFilterResult(result.getResponseBody(), "Patient", "male");
                      }));
    }

    /**
     * Asserts that a completed export response contains only the specified resource type and that
     * all Patient resources have the expected gender.
     */
    private void assertTypeFilterResult(
        final String responseBody, final String expectedType, final String expectedGender) {
      try {
        final ObjectMapper objectMapper = new ObjectMapper();
        final JsonNode node = objectMapper.readTree(responseBody);

        assertThat(node.get("resourceType").asText()).isEqualTo("Parameters");
        final JsonNode parameters = node.get("parameter");

        // Extract output file information.
        final List<FileInformation> fileInfos = ExportOperationUtil.extractFileInfos(parameters);

        assertThat(fileInfos).isNotEmpty();
        // All output should be for the expected resource type.
        assertThat(fileInfos).allMatch(fi -> fi.fhirResourceType().equals(expectedType));

        // Download and verify the content.
        for (final FileInformation fileInfo : fileInfos) {
          final EntityExchangeResult<byte[]> fileResult =
              webTestClient
                  .get()
                  .uri(fileInfo.absoluteUrl())
                  .exchange()
                  .expectStatus()
                  .isOk()
                  .expectBody()
                  .returnResult();
          final byte[] bytes = fileResult.getResponseBodyContent();
          assertThat(bytes).isNotNull();
          final String content = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
          final List<Resource> resources =
              ExportOperationUtil.parseNdjson(parser, content, expectedType);
          assertThat(resources).isNotEmpty();
          // Verify all patients have the expected gender.
          for (final Resource resource : resources) {
            assertThat(resource).isInstanceOf(Patient.class);
            assertThat(((Patient) resource).getGender().toCode()).isEqualTo(expectedGender);
          }
        }
      } catch (final IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  /**
   * @author Felix Naumann
   */
  @Nested
  class ExportOperationCache implements EmptyWarehouse {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @AfterEach
    void cleanup() throws IOException {
      // Only clean up the jobs directory, preserving the delta tables for reuse. The cleanup
      // tolerates entries disappearing underneath it (issue #2711).
      final Path jobsDir = warehouseDir.resolve("delta").resolve("jobs");
      DirectoryCleanup.cleanDirectoryTolerantly(jobsDir);
    }

    @Test
    void test() {
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since=2017-01-01T00:00:00Z&_type=Patient,Encounter&_elements=identifier,Patient.name,Encounter.subject";
      final String pollUrl = kickOffRequest(webTestClient, uri);
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(() -> doPolling(webTestClient, pollUrl, result -> {}));
    }
  }

  /**
   * End-to-end coverage for the {@code $jobs} list operation and the job cancellation round trip.
   *
   * @author John Grimes
   */
  @Nested
  class JobList {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @AfterEach
    void cleanup() throws IOException {
      // Only clean up the jobs directory, preserving the delta tables for reuse. Cancelling a job
      // deletes its directory asynchronously, so the cleanup must tolerate entries disappearing
      // underneath it (issue #2711).
      final Path jobsDir = warehouseDir.resolve("delta").resolve("jobs");
      DirectoryCleanup.cleanDirectoryTolerantly(jobsDir);
    }

    @Test
    void listsKickedOffExportJob() {
      // Quickstart scenario 1: kick off an async export and confirm it appears in the job list.
      final String uri = exportUri();
      final String pollUrl = kickOffRequest(webTestClient, uri);
      final String jobId = extractJobId(pollUrl);

      // The job is registered synchronously during kick-off, so it should appear on the list. Poll
      // briefly to avoid any incidental timing sensitivity.
      await()
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .untilAsserted(() -> assertJobListed(jobId));
    }

    @Test
    void cancelledJobLeavesTheList() {
      // Quickstart scenario 3: cancel a job and confirm it disappears, then a repeat delete is 404.
      final String pollUrl = kickOffRequest(webTestClient, exportUri());
      final String jobId = extractJobId(pollUrl);

      // Wait until the job is listed before cancelling it.
      await()
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .untilAsserted(() -> assertJobListed(jobId));

      // Deleting the job as its owner (auth disabled in this profile) is accepted.
      webTestClient.delete().uri(pollUrl).exchange().expectStatus().isAccepted();

      // The job no longer appears in the list.
      await()
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .untilAsserted(
              () -> {
                final JsonNode job = findJob(getJobs(), jobId);
                assertThat(job).as("Cancelled job %s should not be listed", jobId).isNull();
              });

      // Repeating the delete on the now-removed job returns 404.
      webTestClient.delete().uri(pollUrl).exchange().expectStatus().isNotFound();
    }

    private void assertJobListed(final String jobId) throws IOException {
      final String body = getJobs();
      final JsonNode job = findJob(body, jobId);
      assertThat(job).as("Job %s should appear in the job list", jobId).isNotNull();

      assertThat(partValue(job, "operation")).isEqualTo("export");
      // Status is either in-progress or completed depending on how quickly the export finished.
      assertThat(partValue(job, "status")).isIn("in-progress", "completed");
      assertThat(partValue(job, "startTime")).isNotNull();
      assertThat(partValue(job, "url")).endsWith("/$job?id=" + jobId);
    }

    private String getJobs() {
      final String body =
          webTestClient
              .get()
              .uri("http://localhost:" + port + "/fhir/$jobs")
              .header("Accept", "application/fhir+json")
              .exchange()
              .expectStatus()
              .isOk()
              .expectBody(String.class)
              .returnResult()
              .getResponseBody();
      assertThat(body).isNotNull();
      return body;
    }

    private String exportUri() {
      return "http://localhost:"
          + port
          + "/fhir/$export?_outputFormat=application/fhir+ndjson&_type=Patient";
    }

    @Nullable
    private JsonNode findJob(final String body, final String jobId) throws IOException {
      final JsonNode root = objectMapper.readTree(body);
      assertThat(root.get("resourceType").asText()).isEqualTo("Parameters");
      final JsonNode parameters = root.get("parameter");
      if (parameters == null) {
        return null;
      }
      for (final JsonNode param : parameters) {
        if ("job".equals(param.path("name").asText()) && jobId.equals(partValue(param, "id"))) {
          return param;
        }
      }
      return null;
    }

    @Nullable
    private String partValue(final JsonNode jobParam, final String name) {
      final JsonNode parts = jobParam.get("part");
      if (parts == null) {
        return null;
      }
      for (final JsonNode part : parts) {
        if (name.equals(part.path("name").asText())) {
          for (final String valueField :
              new String[] {
                "valueString", "valueCode", "valueUri", "valueInstant", "valueInteger"
              }) {
            if (part.has(valueField)) {
              return part.get(valueField).asText();
            }
          }
        }
      }
      return null;
    }

    private String extractJobId(final String pollUrl) {
      final String id =
          UriComponentsBuilder.fromUriString(pollUrl).build().getQueryParams().getFirst("id");
      assertThat(id).as("Poll URL should carry a job id").isNotNull();
      return id;
    }
  }

  /**
   * Integration test for the $import operation, testing both JSON manifest (SMART Bulk Data Import)
   * and FHIR Parameters request formats.
   *
   * @author John Grimes
   */
  @Nested
  class ImportOperation {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    private String patientFileUrl;

    @BeforeEach
    void setup() throws IOException {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .build();
      setupNdjsonFiles();
    }

    @AfterEach
    void cleanup() throws IOException {
      FileUtils.cleanDirectory(warehouseDir.toFile());
    }

    /** Creates NDJSON files in the temporary directory for use by the import tests. */
    private void setupNdjsonFiles() throws IOException {
      final String patientNdjson =
          """
          {"resourceType":"Patient","id":"patient1","name":[{"family":"Smith","given":["John"]}]}
          {"resourceType":"Patient","id":"patient2","name":[{"family":"Jones","given":["Jane"]}]}
          """;
      final Path patientFile = ndjsonDir.resolve("Patient.ndjson");
      Files.writeString(patientFile, patientNdjson, StandardCharsets.UTF_8);
      patientFileUrl = patientFile.toUri().toString();

      final String observationNdjson =
          """
          {"resourceType":"Observation","id":"obs1","status":"final","code":{"coding":[{"system":"http://loinc.org","code":"8867-4"}]}}
          """;
      final Path observationFile = ndjsonDir.resolve("Observation.ndjson");
      Files.writeString(observationFile, observationNdjson, StandardCharsets.UTF_8);

      log.info("Created NDJSON test files in: {}", ndjsonDir);
    }

    @Test
    void testImportWithFhirParametersFormat() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/$import";
      final String requestBody =
          String.format(
              """
              {
                "resourceType": "Parameters",
                "parameter": [
                  {
                    "name": "inputSource",
                    "valueString": "https://example.org/source"
                  },
                  {
                    "name": "input",
                    "part": [
                      {
                        "name": "resourceType",
                        "valueCode": "Patient"
                      },
                      {
                        "name": "url",
                        "valueUrl": "%s"
                      }
                    ]
                  }
                ]
              }
              """,
              patientFileUrl);

      final var result =
          webTestClient
              .post()
              .uri(uri)
              .header("Content-Type", "application/fhir+json")
              .header("Accept", "application/fhir+json")
              .header("Prefer", "respond-async")
              .bodyValue(requestBody)
              .exchange()
              .expectStatus()
              .isAccepted()
              .expectHeader()
              .exists(HttpHeaders.CONTENT_LOCATION)
              .returnResult(String.class);

      final String contentLocation =
          result.getResponseHeaders().getFirst(HttpHeaders.CONTENT_LOCATION);
      assertThat(contentLocation).isNotNull();
      assertThat(contentLocation).contains("$job");

      log.info("Import job created with Content-Location: {}", contentLocation);

      // Poll the job status until completion.
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(2, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                webTestClient
                    .get()
                    .uri(contentLocation)
                    .header("Accept", "application/fhir+json")
                    .exchange()
                    .expectStatus()
                    .isOk();
              });

      log.info("Import job completed successfully with FHIR Parameters format");
    }

    @Test
    void testImportWithJsonManifestFormat() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/$import";

      // JSON manifest format (SMART Bulk Data Import specification).
      final String requestBody =
          String.format(
              """
              {
                "inputFormat": "application/fhir+ndjson",
                "inputSource": "https://example.org/source",
                "input": [
                  {
                    "type": "Patient",
                    "url": "%s"
                  }
                ],
                "saveMode": "overwrite"
              }
              """,
              patientFileUrl);

      final var result =
          webTestClient
              .post()
              .uri(uri)
              .header(
                  "Content-Type",
                  "application/json") // Note: application/json, not application/fhir+json
              .header("Accept", "application/fhir+json")
              .header("Prefer", "respond-async")
              .bodyValue(requestBody)
              .exchange()
              .expectStatus()
              .isAccepted()
              .expectHeader()
              .exists(HttpHeaders.CONTENT_LOCATION)
              .returnResult(String.class);

      final String contentLocation =
          result.getResponseHeaders().getFirst(HttpHeaders.CONTENT_LOCATION);
      assertThat(contentLocation).isNotNull();
      assertThat(contentLocation).contains("$job");

      log.info("Import job created with Content-Location: {}", contentLocation);

      // Poll the job status until completion.
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(2, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                webTestClient
                    .get()
                    .uri(contentLocation)
                    .header("Accept", "application/fhir+json")
                    .exchange()
                    .expectStatus()
                    .isOk();
              });

      log.info("Import job completed successfully with JSON manifest format");
    }

    @Test
    void testImportMissingRespondAsyncHeader() {
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/$import";
      final String requestBody =
          """
          {
            "resourceType": "Parameters",
            "parameter": [
              {
                "name": "inputSource",
                "valueString": "https://example.org/source"
              },
              {
                "name": "input",
                "part": [
                  {
                    "name": "resourceType",
                    "valueCode": "Patient"
                  },
                  {
                    "name": "url",
                    "valueUrl": "http://example.org/data/Patient.ndjson"
                  }
                ]
              }
            ]
          }
          """;

      webTestClient
          .post()
          .uri(uri)
          .header("Content-Type", "application/fhir+json")
          .header("Accept", "application/fhir+json")
          // Missing Prefer: respond-async header
          .bodyValue(requestBody)
          .exchange()
          .expectStatus()
          .is4xxClientError();
    }

    @Test
    void testImportMissingInputSourceSucceeds() {
      // inputSource is optional per the SMART Bulk Data Import spec.
      TestDataSetup.copyTestDataToTempDir(warehouseDir);

      final String uri = "http://localhost:" + port + "/fhir/$import";
      final String requestBody =
          String.format(
              """
              {
                "resourceType": "Parameters",
                "parameter": [
                  {
                    "name": "input",
                    "part": [
                      {
                        "name": "resourceType",
                        "valueCode": "Patient"
                      },
                      {
                        "name": "url",
                        "valueUrl": "%s"
                      }
                    ]
                  }
                ]
              }
              """,
              patientFileUrl);

      final var result =
          webTestClient
              .post()
              .uri(uri)
              .header("Content-Type", "application/fhir+json")
              .header("Accept", "application/fhir+json")
              .header("Prefer", "respond-async")
              .bodyValue(requestBody)
              .exchange()
              .expectStatus()
              .isAccepted()
              .expectHeader()
              .exists(HttpHeaders.CONTENT_LOCATION)
              .returnResult(String.class);

      final String contentLocation =
          result.getResponseHeaders().getFirst(HttpHeaders.CONTENT_LOCATION);
      assertThat(contentLocation).isNotNull();
      assertThat(contentLocation).contains("$job");

      // Poll the job status until completion.
      await()
          .atMost(30, TimeUnit.SECONDS)
          .pollInterval(2, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                webTestClient
                    .get()
                    .uri(contentLocation)
                    .header("Accept", "application/fhir+json")
                    .exchange()
                    .expectStatus()
                    .isOk();
              });

      log.info("Import job without inputSource completed successfully");
    }
  }

  /**
   * End-to-end coverage for the system-level $export path that narrows the output by the _since
   * parameter. The standard test data carries no meta.lastUpdated values, so this test stamps
   * distinct timestamps onto known partitions of the Patient table before exporting, and then
   * asserts the exact set of resources that crosses the cut-off - including that resources with no
   * lastUpdated value are always exported.
   *
   * @author John Grimes
   */
  @Nested
  class ExportSinceFilter implements EmptyWarehouse {

    /** The _since value used in the export request, between the two stamped timestamps. */
    private static final String SINCE_CUTOFF = "2020-01-01T00:00:00Z";

    /** Stamped onto the first partition: well before the cut-off, in any time zone. */
    private static final String BEFORE_CUTOFF_TIMESTAMP = "2015-06-15T00:00:00Z";

    /** Stamped onto the second partition: well after the cut-off, in any time zone. */
    private static final String AFTER_CUTOFF_TIMESTAMP = "2025-06-15T00:00:00Z";

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @Autowired private FhirContext fhirContext;

    @Autowired private SparkSession sparkSession;

    @Autowired private QueryableDataSource deltaLake;

    @Autowired private PathlingContext pathlingContext;

    private IParser parser;

    // The ID partitions are computed once for the class. Static state is safe here because the
    // tests of a nested class run one after another, and no other class reads it.
    private static Set<String> beforeCutoffIds;
    private static Set<String> afterCutoffIds;
    private static Set<String> nullLastUpdatedIds;

    @BeforeEach
    void setup() {
      stampLastUpdatedValues();
      parser = fhirContext.newJsonParser();
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .build();
    }

    private void stampLastUpdatedValues() {
      // The stamping runs once for the class; a static guard is used because the autowired Spark
      // session is not available in a static @BeforeAll method.
      if (beforeCutoffIds != null) {
        return;
      }
      // Only the Patient table is needed; the test partitions it by lastUpdated value.
      TestDataSetup.copyTestDataToTempDir(warehouseDir.resolve("delta"), "Patient");
      final String tablePath =
          "file://" + warehouseDir.resolve("delta").resolve("Patient.parquet").toAbsolutePath();

      // Partition the patient IDs deterministically into three groups: updated before the cut-off,
      // updated after the cut-off, and never stamped (lastUpdated remains null).
      final List<String> ids =
          sparkSession
              .read()
              .format("delta")
              .load(tablePath)
              .select("id")
              .orderBy("id")
              .as(Encoders.STRING())
              .collectAsList();
      assertThat(ids).hasSizeGreaterThanOrEqualTo(3);
      final int third = ids.size() / 3;
      beforeCutoffIds = new HashSet<>(ids.subList(0, third));
      afterCutoffIds = new HashSet<>(ids.subList(third, 2 * third));
      nullLastUpdatedIds = new HashSet<>(ids.subList(2 * third, ids.size()));

      stampLastUpdated(tablePath, beforeCutoffIds, BEFORE_CUTOFF_TIMESTAMP);
      stampLastUpdated(tablePath, afterCutoffIds, AFTER_CUTOFF_TIMESTAMP);

      // The table was modified outside the server's own write path, so the server's dataset for the
      // type is refreshed to make sure it observes the stamped timestamps.
      ((DynamicDeltaSource) deltaLake).refresh("Patient");
    }

    @AfterEach
    void cleanup() throws IOException {
      // Only clean up the jobs directory, preserving the delta tables for reuse.
      final Path jobsDir = warehouseDir.resolve("delta").resolve("jobs");
      if (jobsDir.toFile().exists()) {
        FileUtils.cleanDirectory(jobsDir.toFile());
      }
    }

    /**
     * Sets meta.lastUpdated on the given resources of the Patient table. The table is in the
     * Parquet on FHIR layout, whose schema carries meta.lastUpdated only once some resource has it,
     * so the resources are decoded, stamped and written back rather than updated in place with SQL.
     */
    private void stampLastUpdated(
        final String tablePath, final Set<String> ids, final String timestamp) {
      final List<IBaseResource> patients =
          ResourceEncoding.decode(
              pathlingContext, "Patient", sparkSession.read().format("delta").load(tablePath));
      patients.stream()
          .filter(patient -> ids.contains(patient.getIdElement().getIdPart()))
          .forEach(
              patient ->
                  ((Resource) patient).getMeta().setLastUpdatedElement(new InstantType(timestamp)));
      ResourceEncoding.encode(pathlingContext, "Patient", patients)
          .write()
          .format("delta")
          .mode(SaveMode.Overwrite)
          .option("overwriteSchema", "true")
          .save(tablePath);
    }

    @Test
    void sinceExportExcludesResourcesUpdatedBeforeCutoff() {
      // A system-level export with _since must export exactly the resources whose lastUpdated is on
      // or after the cut-off, plus those with no lastUpdated value at all. The equality assertion
      // below is self-controlling: if the stamped timestamps had not taken effect, every patient
      // would be exported and the comparison would fail.
      final String uri =
          "http://localhost:"
              + port
              + "/fhir/$export?_outputFormat=application/fhir+ndjson&_since="
              + SINCE_CUTOFF;
      final String pollUrl = kickOffRequest(webTestClient, uri);
      await()
          .atMost(60, TimeUnit.SECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .until(
              () ->
                  doPolling(
                      webTestClient,
                      pollUrl,
                      result -> {
                        assertNotNull(result.getResponseBody());
                        assertSinceFilteredResult(result.getResponseBody());
                      }));
    }

    /**
     * Asserts that the completed export contains exactly the patients stamped after the cut-off
     * plus the patients that carry no lastUpdated value.
     */
    private void assertSinceFilteredResult(final String responseBody) {
      final JsonNode node;
      try {
        node = new ObjectMapper().readTree(responseBody);
      } catch (final IOException e) {
        throw new RuntimeException(e);
      }

      assertThat(node.get("resourceType").asText()).isEqualTo("Parameters");
      final JsonNode parameters = node.get("parameter");
      assertThat(parameters).isNotNull();

      final List<FileInformation> fileInfos = ExportOperationUtil.extractFileInfos(parameters);
      assertThat(fileInfos).isNotEmpty();
      assertThat(fileInfos).allMatch(fileInfo -> "Patient".equals(fileInfo.fhirResourceType()));

      // Download every output file and collect the IDs of the exported patients.
      final Set<String> exportedIds = new HashSet<>();
      for (final FileInformation fileInfo : fileInfos) {
        final EntityExchangeResult<byte[]> result =
            webTestClient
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
        resources.forEach(resource -> exportedIds.add(resource.getIdPart()));
      }

      // The export must contain exactly the resources at or after the cut-off, plus the resources
      // with no lastUpdated value, and none of the resources updated before the cut-off.
      final Set<String> expectedIds = new HashSet<>(afterCutoffIds);
      expectedIds.addAll(nullLastUpdatedIds);
      assertThat(exportedIds).containsExactlyInAnyOrderElementsOf(expectedIds);
      assertThat(exportedIds).doesNotContainAnyElementsOf(beforeCutoffIds);
    }
  }

  /**
   * End-to-end tests for the {@code $invalidate-cache} operation. The tests change the Patient
   * Delta table in the warehouse in the way that an external process, such as a Spark job using the
   * library API, would. The server keeps serving its cached view of the data, and answering
   * conditional requests with {@code 304 Not Modified}, until the operation is called.
   *
   * <p>An external write cannot be made through the server's own Spark session, because Delta
   * refreshes the session's cached plans for a table when it writes to it, which would hide the
   * staleness these tests depend on. Instead, each write is made to a copy of the table, and the
   * files it creates are then copied into the warehouse at the file system level.
   *
   * <p>The tests share one server and one warehouse, so each writes a Patient with its own id and
   * makes no assumption about the ETag left by the others.
   *
   * @author John Grimes
   */
  @TestMethodOrder(OrderAnnotation.class)
  @Nested
  class InvalidateCache {

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    @Autowired PathlingContext pathlingContext;

    @Autowired FhirContext fhirContext;

    @BeforeEach
    void setUp() {
      webTestClient =
          webTestClient
              .mutate()
              .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
              .responseTimeout(Duration.ofSeconds(120))
              .build();
    }

    // An external append is invisible to the server, and conditional requests are answered with
    // 304,
    // until the operation is called. Afterwards the old ETag no longer validates, the response
    // carries the ETag that the operation returned, and the new resource can be read.
    @Test
    @Order(1)
    void externallyAppendedResourceIsServedAfterInvalidation() {
      // Arrange: warm the cache and capture the current ETag.
      final String patientId = "externally-appended-patient";
      final String originalEtag = searchPatients(null).getResponseHeaders().getETag();
      assertThat(originalEtag).startsWith("W/\"");
      assertThat(readPatientStatus(patientId)).isEqualTo(HttpStatus.NOT_FOUND);

      // Act: write a new Patient into the warehouse without going through the server.
      writeExternally(patientDataset(patientId), false);

      // Assert: the server does not see the change yet.
      assertThat(searchPatients(originalEtag).getStatus()).isEqualTo(HttpStatus.NOT_MODIFIED);
      assertThat(readPatientStatus(patientId)).isEqualTo(HttpStatus.NOT_FOUND);

      // Act: invalidate the cache.
      final String returnedEtag = invalidateCache();

      // Assert: the returned ETag is new, and is the one subsequent responses carry.
      assertThat(returnedEtag).startsWith("W/\"").isNotEqualTo(originalEtag);
      final EntityExchangeResult<byte[]> fresh = searchPatients(originalEtag);
      assertThat(fresh.getStatus()).isEqualTo(HttpStatus.OK);
      assertThat(fresh.getResponseHeaders().getETag()).isEqualTo(returnedEtag);
      assertThat(searchPatients(returnedEtag).getStatus()).isEqualTo(HttpStatus.NOT_MODIFIED);
      assertThat(readPatientStatus(patientId)).isEqualTo(HttpStatus.OK);
    }

    // Calling the operation when nothing has changed leaves the ETag as it was, so HTTP caches that
    // hold valid responses keep them.
    @Test
    @Order(2)
    void invalidationWithoutChangesKeepsTheEtag() {
      // Arrange: bring the server up to date with whatever earlier tests wrote.
      final String currentEtag = invalidateCache();

      // Act: invalidate again with no intervening write.
      final String returnedEtag = invalidateCache();

      // Assert: the ETag is unchanged and still validates.
      assertThat(returnedEtag).isEqualTo(currentEtag);
      assertThat(searchPatients(currentEtag).getStatus()).isEqualTo(HttpStatus.NOT_MODIFIED);
    }

    // An external process writing with a newer encoder can widen the table. The server must serve
    // the widened table after invalidation rather than failing on, or answering from, the plan it
    // cached before. This runs last because it leaves the table wider than the encoder.
    @Test
    @Order(3)
    void externallyWidenedTableIsServedAfterInvalidation() {
      // Arrange: warm the cache.
      final String patientId = "externally-widened-patient";
      final String originalEtag = searchPatients(null).getResponseHeaders().getETag();
      assertThat(readPatientStatus(patientId)).isEqualTo(HttpStatus.NOT_FOUND);

      // Act: append a row carrying an element that no Patient in the table has, evolving the table
      // schema.
      final Patient patient = new Patient();
      patient.setId(patientId);
      patient.setActive(true);
      writeExternally(ResourceEncoding.encode(pathlingContext, "Patient", List.of(patient)), true);

      // Assert: the server does not see the change yet.
      assertThat(searchPatients(originalEtag).getStatus()).isEqualTo(HttpStatus.NOT_MODIFIED);
      assertThat(readPatientStatus(patientId)).isEqualTo(HttpStatus.NOT_FOUND);

      // Act: invalidate the cache.
      final String returnedEtag = invalidateCache();

      // Assert: the new resource is served, and searches succeed.
      assertThat(returnedEtag).isNotEqualTo(originalEtag);
      assertThat(readPatientStatus(patientId)).isEqualTo(HttpStatus.OK);
      assertThat(searchPatients(null).getStatus()).isEqualTo(HttpStatus.OK);
    }

    // The operation changes server state, so it is not offered over GET.
    @Test
    @Order(4)
    void getIsRejected() {
      webTestClient
          .get()
          .uri("http://localhost:" + port + "/fhir/$invalidate-cache")
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .is4xxClientError();
    }

    // A caller that does not ask for FHIR JSON, such as curl with its default Accept header, gets
    // the
    // ETag as a plain JSON property instead of a Parameters resource.
    @Test
    @Order(5)
    void plainJsonIsReturnedWithoutFhirAcceptHeader() {
      final String currentEtag = invalidateCache();

      webTestClient
          .post()
          .uri("http://localhost:" + port + "/fhir/$invalidate-cache")
          .exchange()
          .expectStatus()
          .isOk()
          .expectHeader()
          .contentTypeCompatibleWith("application/json")
          .expectBody()
          .jsonPath("$.etag")
          .isEqualTo(currentEtag);
    }

    // A table deleted from the warehouse by another process leaves the server holding a dataset
    // that
    // can no longer be queried. After invalidation the resource type is served as empty, as it
    // would
    // be following a restart, and responses cached while the table existed no longer validate. This
    // runs after the other tests because it removes a table from the warehouse that they share.
    @Test
    @Order(6)
    void externallyDeletedTableIsServedAsEmptyAfterInvalidation() throws IOException {
      // Arrange: warm the cache for a resource type other than the one most recently written, so
      // that its deletion leaves the latest update time across the warehouse unchanged.
      final String originalEtag = invalidateCache();
      assertThat(countResources("Condition")).isPositive();

      // Act: delete the table without going through the server, then invalidate the cache.
      FileUtils.deleteDirectory(
          warehouseDir.resolve("delta").resolve("Condition.parquet").toFile());
      final String returnedEtag = invalidateCache();

      // Assert: the resource type is served as empty rather than failing.
      assertThat(countResources("Condition")).isZero();
      webTestClient
          .get()
          .uri("http://localhost:" + port + "/fhir/Condition/any-id")
          .header("Accept", "application/fhir+json")
          .exchange()
          .expectStatus()
          .isNotFound();

      // Assert: the ETag has changed, so a response cached before the deletion is not revalidated.
      assertThat(returnedEtag).isNotEqualTo(originalEtag);
      assertThat(searchPatients(originalEtag).getStatus()).isEqualTo(HttpStatus.OK);

      // Assert: the other resource types are still served.
      assertThat(countResources("Patient")).isPositive();
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers.
    // ---------------------------------------------------------------------------------------------

    /** Calls the operation with an empty POST and returns its {@code etag} output parameter. */
    @Nonnull
    private String invalidateCache() {
      final byte[] body =
          webTestClient
              .post()
              .uri("http://localhost:" + port + "/fhir/$invalidate-cache")
              .header("Accept", "application/fhir+json")
              .exchange()
              .expectStatus()
              .isOk()
              .expectBody()
              .returnResult()
              .getResponseBody();
      final Parameters parameters =
          fhirContext
              .newJsonParser()
              .parseResource(
                  Parameters.class,
                  new String(Objects.requireNonNull(body), StandardCharsets.UTF_8));
      return parameters.getParameterValue("etag").primitiveValue();
    }

    /** Counts the resources of a type with a {@code _summary=count} search, which must succeed. */
    private int countResources(@Nonnull final String resourceType) {
      final byte[] body =
          webTestClient
              .get()
              .uri("http://localhost:" + port + "/fhir/" + resourceType + "?_summary=count")
              .header("Accept", "application/fhir+json")
              .exchange()
              .expectStatus()
              .isOk()
              .expectBody()
              .returnResult()
              .getResponseBody();
      return fhirContext
          .newJsonParser()
          .parseResource(
              Bundle.class, new String(Objects.requireNonNull(body), StandardCharsets.UTF_8))
          .getTotal();
    }

    /** Searches for all Patients, optionally sending a conditional {@code If-None-Match} header. */
    @Nonnull
    private EntityExchangeResult<byte[]> searchPatients(@Nullable final String ifNoneMatch) {
      final WebTestClient.RequestHeadersSpec<?> request =
          webTestClient
              .get()
              .uri("http://localhost:" + port + "/fhir/Patient")
              .header("Accept", "application/fhir+json");
      if (ifNoneMatch != null) {
        request.header("If-None-Match", ifNoneMatch);
      }
      return request.exchange().expectBody().returnResult();
    }

    @Nonnull
    private HttpStatus readPatientStatus(@Nonnull final String id) {
      return HttpStatus.valueOf(
          webTestClient
              .get()
              .uri("http://localhost:" + port + "/fhir/Patient/" + id)
              .header("Accept", "application/fhir+json")
              .exchange()
              .expectBody()
              .returnResult()
              .getStatus()
              .value());
    }

    /** Encodes a Patient with only an ID, whose columns are a subset of the table's. */
    @Nonnull
    private Dataset<Row> patientDataset(@Nonnull final String id) {
      final Patient patient = new Patient();
      patient.setId(id);
      return ResourceEncoding.encode(pathlingContext, "Patient", List.of(patient));
    }

    /**
     * Appends rows to the Patient table as a process outside the server would. The rows are written
     * to a copy of the table, and the files that this adds are copied into the warehouse table,
     * data files before the transaction log entry that refers to them.
     *
     * @param rows the rows to append
     * @param mergeSchema whether to let the write evolve the table schema
     */
    private void writeExternally(@Nonnull final Dataset<Row> rows, final boolean mergeSchema) {
      final Path table = warehouseDir.resolve("delta").resolve("Patient.parquet");
      try {
        final Path staging =
            Files.createTempDirectory("external-writer").resolve("Patient.parquet");
        FileUtils.copyDirectory(table.toFile(), staging.toFile());
        rows.write()
            .format("delta")
            .mode(SaveMode.Append)
            .option("mergeSchema", mergeSchema)
            .save("file://" + staging);

        final List<Path> added;
        try (final Stream<Path> files = Files.walk(staging)) {
          added =
              files
                  .filter(Files::isRegularFile)
                  .filter(file -> !Files.exists(table.resolve(staging.relativize(file))))
                  .sorted(Comparator.comparing(file -> file.toString().contains("_delta_log")))
                  .toList();
        }
        for (final Path file : added) {
          final Path target = table.resolve(staging.relativize(file));
          Files.createDirectories(target.getParent());
          Files.copy(file, target);
        }
        FileUtils.deleteDirectory(staging.getParent().toFile());
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  /**
   * Exercises the MCP endpoint through the Streamable HTTP transport, with authorisation disabled,
   * against the server's test warehouse of 125 patients (70 male, 55 female).
   *
   * @author John Grimes
   */
  @Nested
  class McpServer {

    private static final String PATIENT_ID = "72df0f76-2758-fac4-67cd-de33c4a2c95e";

    private static final String LIBRARY_TYPE_SYSTEM =
        "https://sql-on-fhir.org/ig/CodeSystem/LibraryTypesCodes";

    private static final String PATIENT_VIEW_URL = "https://example.org/ViewDefinition/patients";

    @LocalServerPort int port;

    @Autowired WebTestClient webTestClient;

    McpTestClient mcp;

    @BeforeEach
    void setUp() {
      mcp = new McpTestClient(webTestClient, port, null);
    }

    // -- Protocol --

    @Test
    void initializeIdentifiesTheServerAndOffersTools() {
      final com.fasterxml.jackson.databind.JsonNode result =
          mcp.request(
              "initialize",
              Map.of(
                  "protocolVersion",
                  "2025-06-18",
                  "capabilities",
                  Map.of(),
                  "clientInfo",
                  Map.of("name", "test", "version", "1.0")));

      assertThat(result.path("serverInfo").path("name").asText()).isEqualTo("Pathling");
      assertThat(result.path("capabilities").has("tools")).isTrue();
      assertThat(result.path("instructions").asText()).isNotBlank();
    }

    @Test
    void listsTheReadOnlyTools() {
      final com.fasterxml.jackson.databind.JsonNode tools =
          mcp.request("tools/list", Map.of()).path("tools");

      final List<String> names =
          StreamSupport.stream(tools.spliterator(), false)
              .map(t -> t.path("name").asText())
              .toList();
      assertThat(names)
          .containsExactlyInAnyOrder(
              "list_resource_types",
              "read_resource",
              "search",
              "run_view_definition",
              "run_sql_query");
      // Every tool is advertised as read-only, so that clients need not seek confirmation for it.
      assertThat(tools)
          .allSatisfy(
              tool -> {
                assertThat(tool.path("description").asText()).isNotBlank();
                assertThat(tool.path("annotations").path("readOnlyHint").asBoolean()).isTrue();
              });
    }

    @Test
    void transportErrorsDoNotExposeStackTraces() {
      // A request the transport refuses, here for lacking text/event-stream in Accept, is answered
      // with an error that carries its message but none of the server's internals.
      final String body =
          webTestClient
              .post()
              .uri("http://localhost:" + port + "/mcp")
              .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
              .header("Accept", "application/json")
              .bodyValue(Map.of("jsonrpc", "2.0", "id", 1, "method", "tools/list"))
              .exchange()
              .expectStatus()
              .isBadRequest()
              .expectBody(String.class)
              .returnResult()
              .getResponseBody();

      assertThat(body).contains("text/event-stream").doesNotContain("stackTrace");
    }

    // -- list_resource_types --

    @Test
    void listResourceTypesReportsTheTypesHoldingData() {
      final ToolResult result = mcp.callTool("list_resource_types", Map.of());

      assertThat(result.isError()).isFalse();
      final List<String> types =
          StreamSupport.stream(result.json().path("resourceTypes").spliterator(), false)
              .map(com.fasterxml.jackson.databind.JsonNode::asText)
              .toList();
      assertThat(types).contains("Patient", "Observation", "Condition").isSorted();
    }

    // -- read_resource --

    @Test
    void readResourceReturnsTheResource() {
      final ToolResult result =
          mcp.callTool("read_resource", Map.of("resourceType", "Patient", "id", PATIENT_ID));

      assertThat(result.isError()).isFalse();
      assertThat(result.json().path("resourceType").asText()).isEqualTo("Patient");
      assertThat(result.json().path("id").asText()).isEqualTo(PATIENT_ID);
    }

    @Test
    void readResourceReportsAMissingResourceAsAToolError() {
      final ToolResult result =
          mcp.callTool("read_resource", Map.of("resourceType", "Patient", "id", "does-not-exist"));

      assertThat(result.isError()).isTrue();
      assertThat(result.text()).contains("not found");
    }

    @Test
    void readResourceRejectsAnUnknownResourceType() {
      final ToolResult result =
          mcp.callTool("read_resource", Map.of("resourceType", "Spaceship", "id", "1"));

      assertThat(result.isError()).isTrue();
      assertThat(result.text()).contains("Spaceship");
    }

    @Test
    void readResourceRequiresItsArguments() {
      // The input schema marks both arguments as required, so the call is refused before execution.
      final ToolResult result = mcp.callTool("read_resource", Map.of("resourceType", "Patient"));

      assertThat(result.isError()).isTrue();
    }

    // -- search --

    @Test
    void searchAppliesStandardSearchParameters() {
      final ToolResult result =
          mcp.callTool(
              "search", Map.of("resourceType", "Patient", "params", "gender=male", "count", 5));

      assertThat(result.isError()).isFalse();
      final com.fasterxml.jackson.databind.JsonNode bundle = result.json();
      assertThat(bundle.path("resourceType").asText()).isEqualTo("Bundle");
      assertThat(bundle.path("type").asText()).isEqualTo("searchset");
      assertThat(bundle.path("total").asInt()).isEqualTo(70);
      assertThat(bundle.path("entry")).hasSize(5);
      assertThat(bundle.path("entry"))
          .allSatisfy(
              entry ->
                  assertThat(entry.path("resource").path("gender").asText()).isEqualTo("male"));
    }

    @Test
    void searchAppliesFhirPathFilters() {
      final ToolResult result =
          mcp.callTool(
              "search",
              Map.of(
                  "resourceType", "Patient", "filters", List.of("gender = 'female'"), "count", 3));

      assertThat(result.isError()).isFalse();
      assertThat(result.json().path("total").asInt()).isEqualTo(55);
    }

    @Test
    void searchCombinesParametersAndFiltersWithAnd() {
      // No patient is both male and female, so the conjunction matches nothing.
      final ToolResult result =
          mcp.callTool(
              "search",
              Map.of(
                  "resourceType",
                  "Patient",
                  "params",
                  "gender=male",
                  "filters",
                  List.of("gender = 'female'")));

      assertThat(result.isError()).isFalse();
      assertThat(result.json().path("total").asInt()).isZero();
      assertThat(result.json().path("entry").isMissingNode()).isTrue();
    }

    @Test
    void searchDecodesPercentEncodedParameterValues() {
      // A value may arrive percent-encoded, as it would in a URL. The encoded comma separates two
      // alternatives, so every patient matches; left encoded, it would match none.
      final ToolResult result =
          mcp.callTool(
              "search", Map.of("resourceType", "Patient", "params", "gender=male%2Cfemale"));

      assertThat(result.isError()).isFalse();
      assertThat(result.json().path("total").asInt()).isEqualTo(125);
    }

    @Test
    void searchReturnsTenResourcesByDefault() {
      final ToolResult result = mcp.callTool("search", Map.of("resourceType", "Patient"));

      assertThat(result.json().path("total").asInt()).isEqualTo(125);
      assertThat(result.json().path("entry")).hasSize(10);
    }

    @Test
    void searchCapsTheCountAtTheConfiguredMaximum() {
      final ToolResult result =
          mcp.callTool("search", Map.of("resourceType", "Patient", "count", 50));

      assertThat(result.json().path("entry")).hasSize(20);
    }

    @Test
    void searchReportsAnInvalidFilterAsAToolError() {
      final ToolResult result =
          mcp.callTool(
              "search", Map.of("resourceType", "Patient", "filters", List.of("gender = = 'x'")));

      assertThat(result.isError()).isTrue();
    }

    // -- run_view_definition --

    @Test
    void runViewDefinitionReturnsRowsAndReportsTruncation() {
      final ToolResult result =
          mcp.callTool(
              "run_view_definition", Map.of("viewDefinition", patientView(null), "limit", 5));

      assertThat(result.isError()).isFalse();
      final com.fasterxml.jackson.databind.JsonNode json = result.json();
      assertThat(json.path("truncated").asBoolean()).isTrue();
      assertThat(json.path("rows")).hasSize(5);
      assertThat(json.path("rows").get(0).has("id")).isTrue();
      assertThat(json.path("rows").get(0).has("gender")).isTrue();
    }

    @Test
    void runViewDefinitionReportsACompleteResultAsNotTruncated() {
      final ToolResult result =
          mcp.callTool(
              "run_view_definition", Map.of("viewDefinition", patientView(null), "limit", 150));

      assertThat(result.json().path("truncated").asBoolean()).isFalse();
      assertThat(result.json().path("rows")).hasSize(125);
    }

    @Test
    void runViewDefinitionReturnsOneHundredRowsByDefault() {
      final ToolResult result =
          mcp.callTool("run_view_definition", Map.of("viewDefinition", patientView(null)));

      assertThat(result.json().path("rows")).hasSize(100);
      assertThat(result.json().path("truncated").asBoolean()).isTrue();
    }

    @Test
    void runViewDefinitionCapsTheLimitAtTheConfiguredMaximum() {
      final ToolResult result =
          mcp.callTool(
              "run_view_definition", Map.of("viewDefinition", observationView(), "limit", 500));

      assertThat(result.json().path("rows")).hasSize(200);
      assertThat(result.json().path("truncated").asBoolean()).isTrue();
    }

    @Test
    void runViewDefinitionAppliesTheViewsWhereClause() {
      final ToolResult result =
          mcp.callTool(
              "run_view_definition",
              Map.of("viewDefinition", patientView("gender = 'female'"), "limit", 200));

      assertThat(result.json().path("rows")).hasSize(55);
    }

    @Test
    void runViewDefinitionReportsAnInvalidViewAsAToolError() {
      final Map<String, Object> view = patientView(null);
      view.remove("resource");

      final ToolResult result = mcp.callTool("run_view_definition", Map.of("viewDefinition", view));

      assertThat(result.isError()).isTrue();
    }

    @Test
    void runViewDefinitionRejectsASqlQuery() {
      final ToolResult result =
          mcp.callTool(
              "run_view_definition",
              Map.of("viewDefinition", sqlQuery("SELECT id FROM pat", List.of())));

      assertThat(result.isError()).isTrue();
      assertThat(result.text()).contains("ViewDefinition");
    }

    // -- run_sql_query --

    @Test
    void runSqlQueryOverAnInlineView() {
      final ToolResult result =
          mcp.callTool(
              "run_sql_query",
              Map.of(
                  "query",
                  sqlQuery(
                      "SELECT gender, COUNT(*) AS n FROM pat GROUP BY gender ORDER BY gender",
                      List.of()),
                  "views",
                  List.of(patientView(null))));

      assertThat(result.isError()).isFalse();
      final com.fasterxml.jackson.databind.JsonNode rows = result.json().path("rows");
      assertThat(result.json().path("truncated").asBoolean()).isFalse();
      assertThat(rows).hasSize(2);
      assertThat(rows.get(0).path("gender").asText()).isEqualTo("female");
      assertThat(rows.get(0).path("n").asInt()).isEqualTo(55);
      assertThat(rows.get(1).path("gender").asText()).isEqualTo("male");
      assertThat(rows.get(1).path("n").asInt()).isEqualTo(70);
    }

    @Test
    void runSqlQueryAcceptsPlainTextSql() {
      // The SQL may be given as plain text rather than as Base64 data within the Library, which
      // models are prone to encode incorrectly.
      final Map<String, Object> library = sqlQuery("SELECT 1 AS ignored FROM pat", List.of());
      library.remove("content");

      final ToolResult result =
          mcp.callTool(
              "run_sql_query",
              Map.of(
                  "query",
                  library,
                  "sql",
                  "SELECT COUNT(*) AS n FROM pat WHERE gender = 'male'",
                  "views",
                  List.of(patientView(null))));

      assertThat(result.isError()).isFalse();
      assertThat(result.json().path("rows").get(0).path("n").asInt()).isEqualTo(70);
    }

    @Test
    void runSqlQueryPrefersPlainTextSqlOverLibraryContent() {
      final ToolResult result =
          mcp.callTool(
              "run_sql_query",
              Map.of(
                  "query",
                  sqlQuery("SELECT no_such_column FROM pat", List.of()),
                  "sql",
                  "SELECT COUNT(*) AS n FROM pat",
                  "views",
                  List.of(patientView(null))));

      assertThat(result.isError()).isFalse();
      assertThat(result.json().path("rows").get(0).path("n").asInt()).isEqualTo(125);
    }

    @Test
    void runSqlQueryBindsDeclaredParameters() {
      final Map<String, Object> parameters =
          Map.of(
              "resourceType",
              "Parameters",
              "parameter",
              List.of(Map.of("name", "g", "valueString", "female")));

      final ToolResult result =
          mcp.callTool(
              "run_sql_query",
              Map.of(
                  "query",
                  sqlQuery(
                      "SELECT COUNT(*) AS n FROM pat WHERE gender = :g",
                      List.of(Map.of("name", "g", "use", "in", "type", "string"))),
                  "views",
                  List.of(patientView(null)),
                  "parameters",
                  parameters));

      assertThat(result.isError()).isFalse();
      assertThat(result.json().path("rows").get(0).path("n").asInt()).isEqualTo(55);
    }

    @Test
    void runSqlQueryReportsTruncation() {
      final ToolResult result =
          mcp.callTool(
              "run_sql_query",
              Map.of(
                  "query",
                  sqlQuery("SELECT id FROM pat", List.of()),
                  "views",
                  List.of(patientView(null)),
                  "limit",
                  3));

      assertThat(result.json().path("rows")).hasSize(3);
      assertThat(result.json().path("truncated").asBoolean()).isTrue();
    }

    @Test
    void runSqlQueryReportsInvalidSqlAsAToolError() {
      final ToolResult result =
          mcp.callTool(
              "run_sql_query",
              Map.of(
                  "query",
                  sqlQuery("SELECT no_such_column FROM pat", List.of()),
                  "views",
                  List.of(patientView(null))));

      assertThat(result.isError()).isTrue();
      assertThat(result.text()).contains("no_such_column");
    }

    @Test
    void runSqlQueryReportsAnUnresolvableViewAsAToolError() {
      // The query depends on a view that is neither stored nor supplied.
      final ToolResult result =
          mcp.callTool("run_sql_query", Map.of("query", sqlQuery("SELECT id FROM pat", List.of())));

      assertThat(result.isError()).isTrue();
      assertThat(result.text()).contains(PATIENT_VIEW_URL);
    }

    @Test
    void runSqlQueryRejectsAViewDefinition() {
      final ToolResult result = mcp.callTool("run_sql_query", Map.of("query", patientView(null)));

      assertThat(result.isError()).isTrue();
      assertThat(result.text()).contains("SQLQuery");
    }

    // -- Helpers --

    /** A ViewDefinition over Patient projecting id and gender, optionally filtered. */
    private static Map<String, Object> patientView(final String where) {
      final Map<String, Object> view = new LinkedHashMap<>();
      view.put("resourceType", "ViewDefinition");
      view.put("url", PATIENT_VIEW_URL);
      view.put("name", "patients");
      view.put("status", "active");
      view.put("resource", "Patient");
      view.put(
          "select",
          List.of(
              Map.of(
                  "column",
                  List.of(
                      Map.of("name", "id", "path", "id"),
                      Map.of("name", "gender", "path", "gender")))));
      if (where != null) {
        view.put("where", List.of(Map.of("path", where)));
      }
      return view;
    }

    /** A ViewDefinition over Observation projecting id, which has far more rows than any cap. */
    private static Map<String, Object> observationView() {
      return Map.of(
          "resourceType",
          "ViewDefinition",
          "name",
          "observations",
          "status",
          "active",
          "resource",
          "Observation",
          "select",
          List.of(Map.of("column", List.of(Map.of("name", "id", "path", "id")))));
    }

    /** A SQLQuery Library reading the patient view under the label {@code pat}. */
    private static Map<String, Object> sqlQuery(
        final String sql, final List<Map<String, Object>> parameters) {
      final Map<String, Object> library = new LinkedHashMap<>();
      library.put("resourceType", "Library");
      library.put("status", "active");
      library.put(
          "type",
          Map.of("coding", List.of(Map.of("system", LIBRARY_TYPE_SYSTEM, "code", "sql-query"))));
      library.put(
          "relatedArtifact",
          List.of(Map.of("type", "depends-on", "label", "pat", "resource", PATIENT_VIEW_URL)));
      if (!parameters.isEmpty()) {
        library.put("parameter", new ArrayList<>(parameters));
      }
      library.put(
          "content",
          List.of(
              Map.of(
                  "contentType",
                  "application/sql",
                  "data",
                  java.util.Base64.getEncoder()
                      .encodeToString(sql.getBytes(java.nio.charset.StandardCharsets.UTF_8)))));
      return library;
    }
  }
}
