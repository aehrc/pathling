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

package au.csiro.pathling.security;

import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.errors.AccessDeniedError;
import au.csiro.pathling.operations.invalidatecache.InvalidateCacheProvider;
import au.csiro.pathling.util.FhirServerTestConfiguration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/**
 * Security tests for the {@code $invalidate-cache} operation. The operation reads and writes no
 * resources, so its operation authority alone is sufficient, and no data authority grants it.
 *
 * <p>The provider is obtained from the Spring context, because the operation authority check is
 * applied by AspectJ advice that only fires when the provider is a Spring bean.
 *
 * @author John Grimes
 */
@TestPropertySource(
    properties = {
      "pathling.auth.enabled=true",
      "pathling.auth.issuer=https://pathling.acme.com/fhir"
    })
@MockitoBean(types = OidcConfiguration.class)
@MockitoBean(types = JwtDecoder.class)
@MockitoBean(types = JwtAuthenticationConverter.class)
@Import({FhirServerTestConfiguration.class, InvalidateCacheProvider.class})
class SecurityEnabledInvalidateCacheTest extends SecurityTest {

  @Autowired private InvalidateCacheProvider provider;

  @Test
  @DisplayName("The operation authority alone permits cache invalidation")
  @WithMockJwt(
      username = "user",
      authorities = {"pathling:invalidate-cache"})
  void allowedWithOperationAuthority() {
    assertThatNoException().isThrownBy(provider::invalidateCache);
  }

  @Test
  @DisplayName("The root authority permits cache invalidation")
  @WithMockJwt(
      username = "user",
      authorities = {"pathling"})
  void allowedWithRootAuthority() {
    assertThatNoException().isThrownBy(provider::invalidateCache);
  }

  @Test
  @DisplayName("Data authorities do not permit cache invalidation")
  @WithMockJwt(
      username = "user",
      authorities = {"pathling:read", "pathling:write"})
  void deniedWithoutOperationAuthority() {
    assertThatThrownBy(provider::invalidateCache)
        .isExactlyInstanceOf(AccessDeniedError.class)
        .hasMessage("Missing authority: 'pathling:invalidate-cache'");
  }
}
