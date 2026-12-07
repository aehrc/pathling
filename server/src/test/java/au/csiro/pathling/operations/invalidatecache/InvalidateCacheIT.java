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

package au.csiro.pathling.operations.invalidatecache;

import static org.assertj.core.api.Assertions.assertThat;

import au.csiro.pathling.io.ResourceEncoding;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.util.TestDataSetup;
import ca.uhn.fhir.context.FhirContext;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;
import org.apache.commons.io.FileUtils;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.hl7.fhir.r4.model.Bundle;
import org.hl7.fhir.r4.model.Parameters;
import org.hl7.fhir.r4.model.Patient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer.OrderAnnotation;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * End-to-end tests for the {@code $invalidate-cache} operation. The tests change the Patient Delta
 * table in the warehouse in the way that an external process, such as a Spark job using the library
 * API, would. The server keeps serving its cached view of the data, and answering conditional
 * requests with {@code 304 Not Modified}, until the operation is called.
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
@Tag("IntegrationTest")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"integration-test"})
@TestMethodOrder(OrderAnnotation.class)
class InvalidateCacheIT {

  @TempDir private static Path warehouseDir;

  @LocalServerPort int port;

  @Autowired WebTestClient webTestClient;

  @Autowired PathlingContext pathlingContext;

  @Autowired FhirContext fhirContext;

  @DynamicPropertySource
  static void configureProperties(final DynamicPropertyRegistry registry) {
    TestDataSetup.copyTestDataToTempDir(warehouseDir);
    registry.add("pathling.storage.warehouseUrl", () -> "file://" + warehouseDir.toAbsolutePath());
  }

  @BeforeEach
  void setUp() {
    webTestClient =
        webTestClient
            .mutate()
            .codecs(configurer -> configurer.defaultCodecs().maxInMemorySize(100 * 1024 * 1024))
            .responseTimeout(Duration.ofSeconds(120))
            .build();
  }

  // An external append is invisible to the server, and conditional requests are answered with 304,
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

  // A caller that does not ask for FHIR JSON, such as curl with its default Accept header, gets the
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

  // A table deleted from the warehouse by another process leaves the server holding a dataset that
  // can no longer be queried. After invalidation the resource type is served as empty, as it would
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
    FileUtils.deleteDirectory(warehouseDir.resolve("delta").resolve("Condition.parquet").toFile());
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
                Parameters.class, new String(Objects.requireNonNull(body), StandardCharsets.UTF_8));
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
   * to a copy of the table, and the files that this adds are copied into the warehouse table, data
   * files before the transaction log entry that refers to them.
   *
   * @param rows the rows to append
   * @param mergeSchema whether to let the write evolve the table schema
   */
  private void writeExternally(@Nonnull final Dataset<Row> rows, final boolean mergeSchema) {
    final Path table = warehouseDir.resolve("delta").resolve("Patient.parquet");
    try {
      final Path staging = Files.createTempDirectory("external-writer").resolve("Patient.parquet");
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
