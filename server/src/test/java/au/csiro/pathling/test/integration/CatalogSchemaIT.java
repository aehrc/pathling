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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * Integration tests for a server whose resource tables are kept in a Spark catalog schema, set
 * through {@code pathling.storage.catalogSchema}, rather than under the warehouse path.
 *
 * <p>The schema is the {@code default} schema of the Spark session catalog, with its managed tables
 * located in a temporary directory. The warehouse path points at a separate temporary directory, so
 * that the tests can tell which of the two each operation writes to.
 *
 * @author John Grimes
 */
@Tag("IntegrationTest")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"integration-test"})
class CatalogSchemaIT {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  @LocalServerPort int port;

  @Autowired WebTestClient webTestClient;

  @Autowired SparkSession sparkSession;

  /** The warehouse path, which holds job output but no tables when a catalog schema is set. */
  @TempDir private static Path warehouseDir;

  /** The location of the managed tables in the session catalog. */
  @TempDir private static Path catalogDir;

  @TempDir private static Path ndjsonDir;

  @DynamicPropertySource
  static void configureProperties(final DynamicPropertyRegistry registry) {
    registry.add("pathling.storage.warehouseUrl", () -> "file://" + warehouseDir.toAbsolutePath());
    registry.add("pathling.storage.catalogSchema", () -> "default");
    registry.add("spark.sql.warehouse.dir", () -> catalogDir.toUri().toString());
    registry.add(
        "pathling.import.allowableSources", () -> "file://" + ndjsonDir.toAbsolutePath() + "/");
  }

  @BeforeEach
  void setup() {
    webTestClient =
        webTestClient
            .mutate()
            .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
            .responseTimeout(Duration.ofSeconds(60))
            .build();
  }

  @AfterEach
  void cleanup() {
    // Each test starts from an empty schema.
    sparkSession
        .sql("SHOW TABLES IN default")
        .collectAsList()
        .forEach(row -> sparkSession.sql("DROP TABLE default." + row.getString(1)));
  }

  // A resource can be created, read, updated, searched for and deleted, with each write landing in
  // a table in the catalog schema and none under the warehouse path.
  @Test
  void resourceLifecycleUsesTheCatalogSchema() throws IOException {
    // Create.
    final String location =
        webTestClient
            .post()
            .uri(url("/Patient"))
            .header("Content-Type", "application/fhir+json")
            .header("Accept", "application/fhir+json")
            .bodyValue(
                """
                {"resourceType": "Patient", "gender": "male", "name": [{"family": "Catalog"}]}
                """)
            .exchange()
            .expectStatus()
            .isCreated()
            .returnResult(String.class)
            .getResponseHeaders()
            .getFirst(HttpHeaders.LOCATION);
    assertThat(location).isNotNull();
    final String id = location.substring(location.lastIndexOf("/Patient/") + 9).split("/")[0];

    assertThat(sparkSession.catalog().tableExists("default.patient")).isTrue();
    assertThat(sparkSession.table("default.patient").count()).isEqualTo(1);

    // Read.
    webTestClient
        .get()
        .uri(url("/Patient/" + id))
        .header("Accept", "application/fhir+json")
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.name[0].family")
        .isEqualTo("Catalog");

    // Update.
    webTestClient
        .put()
        .uri(url("/Patient/" + id))
        .header("Content-Type", "application/fhir+json")
        .header("Accept", "application/fhir+json")
        .bodyValue(
            """
            {"resourceType": "Patient", "id": "%s", "gender": "female",
             "name": [{"family": "Catalog"}]}
            """
                .formatted(id))
        .exchange()
        .expectStatus()
        .isOk();

    // Search sees the updated resource, and only that one.
    await()
        .atMost(30, TimeUnit.SECONDS)
        .untilAsserted(
            () ->
                webTestClient
                    .get()
                    .uri(url("/Patient?gender=female"))
                    .header("Accept", "application/fhir+json")
                    .exchange()
                    .expectStatus()
                    .isOk()
                    .expectBody()
                    .jsonPath("$.total")
                    .isEqualTo(1)
                    .jsonPath("$.entry[0].resource.id")
                    .isEqualTo(id));
    assertThat(sparkSession.table("default.patient").count()).isEqualTo(1);

    // Delete.
    webTestClient.delete().uri(url("/Patient/" + id)).exchange().expectStatus().isNoContent();
    webTestClient
        .get()
        .uri(url("/Patient/" + id))
        .header("Accept", "application/fhir+json")
        .exchange()
        .expectStatus()
        .isNotFound();
    assertThat(sparkSession.table("default.patient").count()).isZero();

    // No table was written under the warehouse path.
    assertThat(tableDirectoriesUnderWarehouse()).isEmpty();
  }

  // The entity tag that conditional requests are validated against is derived from the tables in
  // the catalog schema, so it changes when one of them is written to.
  @Test
  void entityTagChangesAfterAWrite() {
    createPatient("etag-1");
    final String before = awaitEntityTag(null);

    createPatient("etag-2");

    assertThat(awaitEntityTag(before)).isNotEqualTo(before);
  }

  // An import writes to the catalog schema, and an export reads from it. The export files are
  // written under the warehouse path, which is the only thing it is used for.
  @Test
  void importAndExportUseTheCatalogSchema() throws IOException {
    final Path patientFile = ndjsonDir.resolve("Patient.ndjson");
    Files.writeString(
        patientFile,
        """
        {"resourceType":"Patient","id":"imported-1","name":[{"family":"Smith"}]}
        {"resourceType":"Patient","id":"imported-2","name":[{"family":"Jones"}]}
        """,
        StandardCharsets.UTF_8);

    // Import.
    final String importJob =
        webTestClient
            .post()
            .uri(url("/$import"))
            .header("Content-Type", "application/json")
            .header("Accept", "application/fhir+json")
            .header("Prefer", "respond-async")
            .bodyValue(
                """
                {
                  "inputFormat": "application/fhir+ndjson",
                  "inputSource": "https://example.org/source",
                  "input": [{"type": "Patient", "url": "%s"}],
                  "saveMode": "overwrite"
                }
                """
                    .formatted(patientFile.toUri()))
            .exchange()
            .expectStatus()
            .isAccepted()
            .returnResult(String.class)
            .getResponseHeaders()
            .getFirst(HttpHeaders.CONTENT_LOCATION);
    assertThat(importJob).isNotNull();
    awaitJob(importJob);

    assertThat(sparkSession.table("default.patient").count()).isEqualTo(2);
    webTestClient
        .get()
        .uri(url("/Patient/imported-1"))
        .header("Accept", "application/fhir+json")
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.name[0].family")
        .isEqualTo("Smith");

    // Export.
    final String exportJob =
        webTestClient
            .get()
            .uri(url("/$export?_type=Patient"))
            .header("Accept", "application/fhir+json")
            .header("Prefer", "respond-async")
            .exchange()
            .expectStatus()
            .isAccepted()
            .returnResult(String.class)
            .getResponseHeaders()
            .getFirst(HttpHeaders.CONTENT_LOCATION);
    assertThat(exportJob).isNotNull();
    final JsonNode manifest = OBJECT_MAPPER.readTree(awaitJob(exportJob));

    final String exported = downloadOutputs(manifest);
    assertThat(exported).contains("imported-1").contains("imported-2");

    // The export files are under the warehouse path, and there are still no tables there.
    assertThat(warehouseDir.resolve("delta").resolve("jobs")).isDirectory();
    assertThat(tableDirectoriesUnderWarehouse()).isEmpty();
  }

  // ---- helpers ----

  @Nonnull
  private String url(@Nonnull final String path) {
    return "http://localhost:" + port + "/fhir" + path;
  }

  private void createPatient(@Nonnull final String id) {
    webTestClient
        .put()
        .uri(url("/Patient/" + id))
        .header("Content-Type", "application/fhir+json")
        .header("Accept", "application/fhir+json")
        .bodyValue("{\"resourceType\": \"Patient\", \"id\": \"%s\"}".formatted(id))
        .exchange()
        .expectStatus()
        .is2xxSuccessful();
  }

  /**
   * Waits for a search response to carry an entity tag other than the given one. The tag is
   * refreshed asynchronously after a write.
   */
  @Nonnull
  private String awaitEntityTag(final String other) {
    final AtomicReference<String> tag = new AtomicReference<>();
    await()
        .atMost(30, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              final EntityExchangeResult<byte[]> result =
                  webTestClient
                      .get()
                      .uri(url("/Patient"))
                      .header("Accept", "application/fhir+json")
                      .exchange()
                      .expectStatus()
                      .isOk()
                      .expectBody()
                      .returnResult();
              final String current = result.getResponseHeaders().getETag();
              assertThat(current).isNotNull().isNotEqualTo("0").isNotEqualTo(other);
              tag.set(current);
            });
    return tag.get();
  }

  /** Polls a job until it completes, and returns the body of the completed response. */
  @Nonnull
  private String awaitJob(@Nonnull final String jobUrl) {
    final AtomicReference<String> body = new AtomicReference<>();
    await()
        .atMost(60, TimeUnit.SECONDS)
        .pollInterval(1, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              final EntityExchangeResult<String> result =
                  webTestClient
                      .get()
                      .uri(jobUrl)
                      .header("Accept", "application/fhir+json")
                      .exchange()
                      .expectBody(String.class)
                      .returnResult();
              assertThat(result.getStatus()).isEqualTo(HttpStatus.OK);
              body.set(result.getResponseBody());
            });
    return body.get();
  }

  /** Downloads every output file named in an export manifest, and returns their contents. */
  @Nonnull
  private String downloadOutputs(@Nonnull final JsonNode manifest) {
    final StringBuilder contents = new StringBuilder();
    for (final JsonNode parameter : manifest.get("parameter")) {
      if (!"output".equals(parameter.get("name").asText())) {
        continue;
      }
      for (final JsonNode part : parameter.get("part")) {
        if ("url".equals(part.get("name").asText())) {
          contents.append(
              webTestClient
                  .get()
                  .uri(part.get("valueUri").asText())
                  .exchange()
                  .expectStatus()
                  .isOk()
                  .expectBody(String.class)
                  .returnResult()
                  .getResponseBody());
        }
      }
    }
    return contents.toString();
  }

  /** Lists the table directories under the warehouse path, of which there should be none. */
  @Nonnull
  private static java.util.List<Path> tableDirectoriesUnderWarehouse() throws IOException {
    try (final Stream<Path> paths = Files.walk(warehouseDir)) {
      return paths.filter(path -> path.getFileName().toString().endsWith(".parquet")).toList();
    }
  }
}
