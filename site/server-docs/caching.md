---
sidebar_position: 7
description: Pathling implements ETag-based cache validation, which enables clients to skip processing of queries when the underlying data has not changed.
---

# Caching

Pathling implements
[ETag](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/ETag)-based
cache validation, which enables clients to skip processing of queries when the
underlying data has not changed.

To use ETags, simply take the content of the `ETag` header that is returned with
a Pathling response. You can then accompany a subsequent request with the
[If-None-Match](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/If-None-Match),
using the previously received ETag as the value. If the result of the query
would not have changed, Pathling will respond
with [304 Not Modified](https://developer.mozilla.org/en-US/docs/Web/HTTP/Status/304),
and will skip re-processing of the query.

```mermaid
sequenceDiagram
    participant Client
    participant Cache
    participant Pathling

    Client->>Cache: Request
    Cache->>Pathling: Forward request
    Pathling->>Cache: 200 OK + ETag: "abc123"
    Note over Cache: Store response
    Cache->>Client: 200 OK + ETag: "abc123"

    Client->>Cache: Request + If-None-Match: "abc123"
    Cache->>Pathling: Validate ETag
    alt Data unchanged
        Pathling->>Cache: 304 Not Modified
        Cache->>Client: 304 Not Modified
    else Data changed
        Pathling->>Cache: 200 OK + ETag: "def456"
        Note over Cache: Update stored response
        Cache->>Client: 200 OK + ETag: "def456"
    end
```

Web browsers already implement this behaviour, and if your application runs in
the browser you will get the benefits without any extra implementation effort.
Cacheable responses are returned with `Cache-Control: must-revalidate,max-age=0`,
so the browser revalidates a stored response on every request rather than
reusing it without asking the server.

The current limitation of this implementation within Pathling is that caching is
done over the entire database, not scoped to individual resource types. This
means that updates to any resource will invalidate the cache for the entire
database.

The cache key is updated before the response to a create, update or delete is
sent, so a request that revalidates a cached response after the write returns
receives the new data rather than `304 Not Modified`.

Cache keys persist across restarts of the server, as they are derived from state
that is persisted along with the data.

## Changes made outside the server

The cache key is recalculated after every write that goes through the server.
If the Delta tables in the warehouse are changed by another process, such as a
Spark job that uses the Pathling library to write to the same location, the
server does not see the change. It continues to return `304 Not Modified` for
the previous ETag and to query the datasets it has cached.

The process that changed the data can call the
[invalidate cache](operations/invalidate-cache) operation to bring the server up
to date without a restart:

```
POST [FHIR endpoint]/$invalidate-cache
```

## Intermediate caching

For production deployments, an intermediate HTTP cache can significantly improve
performance by storing responses closer to clients and reducing load on the
Pathling server. Pathling provides a ready-to-use
[Varnish](https://varnish-cache.org/) configuration in the
[deployment/cache](https://github.com/aehrc/pathling/tree/main/deployment/cache)
directory.

The Varnish configuration:

- Forwards requests to the Pathling backend
- Respects `Cache-Control` headers (passes through `no-cache`, `no-store`, and
  `private` responses)
- Stores cacheable responses with ETag-based revalidation
- Compresses responses with gzip

To use it, set the following environment variables:

- `PATHLING_HOST`: The hostname of the Pathling server
- `PATHLING_PORT`: The port number exposed by the Pathling server

A [Helm chart](https://artifacthub.io/packages/helm/pathling/pathling-cache) is also provided for Kubernetes deployments.

## Asynchronous endpoint caching

The `$job`, `$job-result` and `$result` endpoints use a different caching
strategy from other Pathling endpoints. Instead of ETag-based revalidation,
these endpoints use simple TTL-based caching with `Cache-Control: max-age=X`,
and do not return an `ETag` header.

This approach ensures that:

- Polling the `$job` endpoint returns fresh job status without stale cached
  responses from previous jobs
- Fetching from `$job-result` returns the result of the requested job, rather
  than a cached response for another job or an earlier "not yet complete"
  error
- Download URLs from `$result` remain cacheable for an appropriate duration

### How async operations determine request equivalence

When an async operation (such as `$export`) is initiated, Pathling constructs a
cache key from the following components:

1. **Request URL** - The complete URL including all query parameters
2. **Salient headers** - Headers from the `Vary` list, excluding those in
   `pathling.async.varyHeadersExcludedFromCacheKey` (default: `Accept`,
   `Accept-Encoding`)
3. **Database state** - A hash of the current database state
4. **Operation-specific parameters** - For operations that support POST with a
   request body, parameters from the body are included. For `$sql-export` this
   covers the resolved content of every dependency the job's subjects reach -
   ViewDefinitions, SQLViews and external tables alike - so two kick-offs that
   inline different definitions at the same canonical URL are not equivalent.
   Each value taken from the request, such as SQL text or a canonical URL, is
   percent-encoded before it is added to the key, so no value can be written to
   make the key of one request match that of a structurally different request.

If two requests produce the same cache key, they are considered equivalent and
will share the same async job. This allows multiple clients making identical
requests to receive results from the same job, improving efficiency.

The `varyHeadersExcludedFromCacheKey` setting allows you to exclude headers that
don't affect the result (like `Accept-Encoding`) from the cache key, so that
requests differing only in these headers will still share jobs.

### Server restart handling

Async jobs are stored in memory and are lost when the server restarts. To
prevent clients from polling stale job IDs from cached 202 responses, Pathling
includes a server instance identifier in the ETag of async responses.

Each server instance generates a unique ID at startup. The 202 Accepted response
for an async operation includes an ETag with a compact format:

```
W/"~{instanceId}.{hash}"
```

The `~` prefix identifies async ETags, `{instanceId}` is the 8-character server
instance ID, and `{hash}` is an 8-character truncated SHA-256 hash of the job
ID. This format keeps ETags short while avoiding exposure of the full job UUID.

When the server restarts:

1. A new instance ID is generated
2. Clients with cached 202 responses send `If-None-Match` with the old ETag
3. The server detects the mismatched instance ID and returns a fresh response
   with a new job ID, rather than 304 Not Modified

This ensures clients always receive valid job IDs, even when using cached
responses from before a server restart.

### Configuring cache duration

The cache duration is controlled by `pathling.async.cacheMaxAge` (default: 1
second). This value should be aligned with your job file retention strategy:

- **S3 lifecycle policies**: If you configure S3 to delete job files after 24
  hours, set `cacheMaxAge` to `86400` (24 hours) or less
- **Manual cleanup**: Match the cache duration to your cleanup schedule
- **No cleanup**: Use a longer duration to maximise cache efficiency

Example configuration for 24-hour retention:

```yaml
pathling:
    async:
        cacheMaxAge: 86400
```

When using an intermediate cache like Varnish, the cache will serve responses
until the TTL expires, then fetch fresh responses from Pathling. This avoids
the revalidation issues that can occur with ETag-based caching for async
operations.
