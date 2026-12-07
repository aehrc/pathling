---
sidebar_position: 5
description: Pathling can perform the role of a resource server within the OpenID Connect framework.
---

# Authorization

Pathling can perform the role of a resource server within the
[OpenID Connect framework](https://openid.net/connect/).

When authorization is enabled through configuration, Pathling will refuse any
requests which are not accompanied by a valid
[bearer token](https://tools.ietf.org/html/rfc6750). The following requirements
must be met:

- Token is a [JSON Web Token](https://tools.ietf.org/html/rfc7519)
- Token contains an
  [audience claim](https://tools.ietf.org/html/rfc7519#section-4.1.3) that
  matches the configured value
- Token contains
  an [issuer claim](https://tools.ietf.org/html/rfc7519#section-4.1.1)
  that matches the configured value
- Issuer provides
  an [OpenID Connect Discovery endpoint](https://openid.net/specs/openid-connect-discovery-1_0.html)
  that provides information about how to validate the token, including a link to
  a
  [JSON Web Key Set](https://tools.ietf.org/html/rfc7517) containing the signing
  key. This endpoint needs to be accessible to the Pathling server.

## Authorities

Pathling supports a set of authorities that control access to resources and
operations. Authorities must be provided within the `authorities` claim within
the JWT bearer token provided with each request.

```mermaid
%%{init: {'themeVariables': {'fontSize': '14px'}, 'flowchart': {'nodeSpacing': 30, 'rankSpacing': 40}}}%%
graph TB
    operation["pathling:[operation]"]
    pathling[pathling]

    subgraph Resources[" "]
        direction LR
        read-type["pathling:read:[resource type]"]
        read[pathling:read]
        write[pathling:write]
        write-type["pathling:write:[resource type]"]
    end

    pathling --> operation
    pathling --> read
    pathling --> write
    read --> read-type
    write --> write-type
```

→ includes

Note that `pathling:read-resource`, which gates the read interaction, is an
operation authority and so belongs to the `pathling:[operation]` family above.
It is distinct from the `pathling:read` data authority: neither implies the
other, and only the root `pathling` authority implies both.

| Authority                        | Description                                                                     |
| -------------------------------- | ------------------------------------------------------------------------------- |
| `pathling`                       | Provides access to all operations and resources, implies all other authorities. |
| `pathling:read`                  | Provides read access to all resource types.                                     |
| `pathling:read:[resource type]`  | Provides read access to only a specified resource type.                         |
| `pathling:write`                 | Provides write access to all resource types.                                    |
| `pathling:write:[resource type]` | Provides write access to only a specified resource type.                        |
| `pathling:read-resource`         | Provides access to the read interaction.                                        |
| `pathling:import`                | Provides access to the import operation.                                        |
| `pathling:import-pnp`            | Provides access to the ping and pull import operation.                          |
| `pathling:search`                | Provides access to the search operation.                                        |
| `pathling:create`                | Provides access to the create operation.                                        |
| `pathling:update`                | Provides access to the update operation.                                        |
| `pathling:delete`                | Provides access to the delete operation.                                        |
| `pathling:batch`                 | Provides access to the batch operation.                                         |
| `pathling:bulk-submit`           | Provides access to the bulk submit operation.                                   |
| `pathling:export`                | Provides access to the export operation.                                        |
| `pathling:sql-run`               | Provides access to the $sql-run operation.                                      |
| `pathling:sql-export`            | Provides access to the $sql-export operation.                                   |
| `pathling:jobs`                  | Provides access to the [jobs](operations/jobs) list operation.                  |
| `pathling:invalidate-cache`      | Provides access to the $invalidate-cache operation.                             |

In order to enable access to an operation, an operation authority (e.g.
`pathling:search`) must be provided along with a `read` or `write` authority
(e.g. `pathling:read:Patient`). The exceptions are the jobs list and invalidate
cache operations, which read and write no resources and require only their
operation authority.

Where expressions within a request reference multiple different resource types
(e.g. through resource references), authority for read access to all those
resources must be present within the token.

The read interaction follows this pattern like any other: reading a resource by
id requires the `pathling:read-resource` operation authority, plus read
authority for the type being read (`pathling:read:[resource type]`, or
`pathling:read` for all types). A token holding only `pathling:read` can no
longer perform an instance read, which is a breaking change introduced in
version 3.0.0 of the server.

The import, delete, batch, and bulk submit operations require `write` authority
for all resource types that are referenced within the request.

The group-level export operation (`GET [base]/Group/[id]/$export`) also
requires `pathling:read:Group` authority, because resolving the group reveals
whether it exists and which patients are its members. The authority is checked
before the group is read, so a caller without it receives `403 Forbidden`
whether or not the group exists.

The SQL on FHIR data operations (`sql-run` and `sql-export`) require `read`
authority for the resource type a ViewDefinition subject projects, named in its
`resource` element. For example, a ViewDefinition targeting `Patient` resources
requires `pathling:read:Patient` authority in addition to the operation
authority.

The `patient` and `group` filters of the SQL on FHIR data operations read
stored data to resolve their values, so each requires `read` authority for the
type it names: the `patient` filter requires `pathling:read:Patient`, which is
needed to check that each named patient exists, and the `group` filter requires
`pathling:read:Group`. This applies whatever resource type the subject
projects. As with group-level export, the authority is checked before anything
is read, so a caller without it receives `403 Forbidden` rather than an error
naming a value that does not exist.

A configured [external table](configuration#sql-query) referenced as a
dependency of a SQL subject requires only the operation authority. It is
operator configuration rather than FHIR data, so no resource-type `read`
authority applies to it and none is checked when it is read. The FHIR-backed
dependencies alongside it are unaffected: a ViewDefinition or SQLView joined to
an external table keeps its own resource-type read requirements, and the
storage read checks below.

A [value set](sql-on-fhir#value-sets) referenced as a dependency of a
SQL subject likewise requires only the operation authority. Its membership
comes from the terminology layer, or from a ValueSet supplied in the request's
`context`, rather than from FHIR data held by the server, so no resource-type
`read` authority is checked for it: a token holding `pathling:sql-run` alone can
run a SQLQuery whose only dependency is a value set. The value set neither adds
to nor waives the requirements of the dependencies alongside it; a ViewDefinition
joined to a value set still requires `read` authority for the resource type it
projects.

A [concept map](sql-on-fhir#concept-maps) referenced as a dependency of
a SQL subject also requires only the operation authority. Its mappings come
from the terminology layer, or from a ConceptMap supplied in the request's
`context`, and never from FHIR data held by the server, so no resource-type
`read` authority is checked for it: a token holding `pathling:sql-run` alone can
run a SQLQuery whose only dependency is a concept map. Like a value set, the
concept map neither adds to nor waives the requirements of the dependencies
alongside it; a ViewDefinition translated through a concept map still requires
`read` authority for the resource type it projects, and a token without the
operation authority is refused as for any other request.

### Job ownership

Asynchronous jobs are owned by the token subject (the `sub` claim) that started
them. When authorisation is enabled, the [jobs](operations/jobs) list operation
(`pathling:jobs`) returns only the caller's own jobs, and both polling a job's
status and cancelling it (via `GET` and `DELETE` on the job's URL) require the
caller to be the job's owner and to hold the authority for the operation that
started the job. Retrieving a job's result, including downloading its output
files, also requires the caller to be the job's owner. A request to cancel a job
owned by a different subject is refused with an access-denied error and the job
is left unaffected.

A caller whose token has no `sub` claim, as some identity providers issue for
the client credentials grant, owns no jobs. Such a caller cannot poll, cancel or
retrieve the result of any asynchronous job, including one it started itself,
and any `$sql-export` or `$import-pnp` job it starts fails with an access-denied
error. Configure the identity provider to include a `sub` claim in access tokens
used for asynchronous operations.

Bulk submit submissions are owned in the same way. A `$bulk-submit` or
`$bulk-submit-status` request for a submission created by a different subject
receives a `404` response, and the submission is left unaffected. See
[bulk submit](operations/bulk-submit#submission-ownership).

### Reading subjects and dependencies from storage

Resolving a metadata resource from server storage requires `read` authority on
that resource type, in addition to the per-projected-resource checks above:

- Resolving a `ViewDefinition` from storage requires `pathling:read:ViewDefinition`.
  This applies to a `subjectCanonical` or `subjectReference` that names one, and
  to a `ViewDefinition` referenced as a dependency of a SQL subject.
- Resolving a `SQLQuery` or `SQLView` (both `Library` resources) from storage
  requires `pathling:read:Library`. This applies to a `subjectCanonical` or
  `subjectReference` that names one, and to a `SQLView` referenced as a
  dependency.

A resource supplied inline in the request body - a `subjectResource` or a
`context` entry - is not read from storage and is therefore not subject to
these metadata read checks, though the per-projected-resource read checks still
apply.

## SMART configuration

When authorisation is enabled, Pathling exposes a
[SMART configuration document](https://hl7.org/fhir/smart-app-launch/conformance.html)
at `/.well-known/smart-configuration`. This document advertises the OAuth
endpoints and capabilities supported by the server.

Pathling automatically fetches and merges the issuer's OIDC discovery document
from `{issuer}/.well-known/openid-configuration`. Fields from the OIDC discovery
document are included in the SMART configuration response, with SMART-specific
fields taking precedence. This provides clients with comprehensive metadata
about supported scopes, response types, and other OAuth capabilities without
requiring explicit configuration.

The following fields can be configured explicitly and will override any values
from the OIDC discovery document:

- `authorization_endpoint` (via `pathling.auth.authUrl`)
- `token_endpoint` (via `pathling.auth.tokenUrl`)
- `revocation_endpoint` (via `pathling.auth.revokeUrl`)
- `capabilities` (via `pathling.auth.capabilities`)
- `grant_types_supported` (via `pathling.auth.grantTypesSupported`)
- `code_challenge_methods_supported` (via
  `pathling.auth.codeChallengeMethodsSupported`)

## Model Context Protocol

The [Model Context Protocol](mcp) endpoint is authorized separately from the
FHIR API: it accepts tokens from the MCP issuer, which may differ from the FHIR
API's issuer, only when they were issued for the MCP endpoint itself. It also
publishes the metadata that MCP clients use to find that issuer.
The authorities in its tokens are applied as described above. See
[Authorization](mcp#authorization) on the MCP page.
