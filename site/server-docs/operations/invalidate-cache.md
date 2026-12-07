---
sidebar_position: 10
description: The invalidate-cache operation tells the server that data in the warehouse has been changed by another process, so that subsequent requests see the new data.
---

# Invalidate cache

This operation tells the server that the data in the warehouse has been changed
by something other than the server, such as a Spark job that uses the
[Pathling library](/docs/libraries) to write to the same location.

The server caches resource datasets within Spark, and derives the
[ETag](../caching) it returns from the time of the latest update to the Delta
tables in the warehouse and from which tables exist. Both are refreshed after
every write that goes through the server, but a change made by another process
is not seen until the server is restarted. Until then the server keeps querying
its cached datasets, and keeps answering conditional requests with
`304 Not Modified`.

Calling this operation brings the server up to date with the warehouse without a
restart.

```
POST [FHIR endpoint]/$invalidate-cache
Accept: application/fhir+json
```

The request has no parameters, and no request body is required. The operation
is only available through `POST`, as it changes the state of the server.

The operation:

1. Reloads the dataset served for each resource type from its Delta table, so
   that queries use the current schema of the table, including any elements
   added by another process. A resource type whose table has been deleted is
   served as empty from then on, in the same way as a resource type that has
   never had a table.
2. Clears the Spark cache, including cached resource datasets and search
   results.
3. Recalculates the cache key from the latest update time across all Delta
   tables in the warehouse, and from which tables exist. Creating or deleting a
   table therefore changes the ETag, even if it was not the most recently
   updated table.

The response is returned once all of this is complete, so any request made
after the response has been received sees the current contents of the
warehouse.

## Response

When the request carries `Accept: application/fhir+json`, the response is a
`Parameters` resource with an `etag` parameter. It holds the ETag that responses
from the server will now carry, in the same form as the `ETag` response header,
so it can be used directly in an `If-None-Match` header.

```json
{
    "resourceType": "Parameters",
    "parameter": [
        {
            "name": "etag",
            "valueString": "W/\"mi3k2x0g-1k9xq2f\""
        }
    ]
}
```

The `etag` parameter is omitted if the warehouse contains no Delta tables.

With any other `Accept` header, or none, the response is plain JSON instead:

```json
{ "etag": "W/\"mi3k2x0g-1k9xq2f\"" }
```

If the data in the warehouse has not changed since the last write or
invalidation, the returned ETag is the same as the previous one. HTTP caches
holding responses with that ETag can continue to use them.

## Asynchronous jobs

Asynchronous operations such as [export](export) use the cache key to decide
whether a new request can reuse an existing job (see
[caching](../caching#how-async-operations-determine-request-equivalence)). Once
the cache key has changed, a new request starts a new job against the current
data. Jobs that have already completed are not affected, and their results
remain available for download.

## Authorisation

When [authorisation](../authorization) is enabled, the caller must hold the
`pathling:invalidate-cache` authority. No `read` or `write` authority is
required.

## Configuration

The operation can be disabled with the
`pathling.operations.invalidateCacheEnabled` setting (see
[configuration](../configuration#operations)).
