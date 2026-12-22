---
sidebar_position: 3
title: Streaming queries
description: Examples of running streaming queries over FHIR data using the Pathling libraries.
---

# Streaming queries

<iframe width="560" height="315" src="https://www.youtube.com/embed/e-hFKckQITw?si=fzgfFzdB8C0X4RIX" title="YouTube video player" frameborder="0" allow="accelerometer; autoplay; clipboard-write; encrypted-media; gyroscope; picture-in-picture; web-share" referrerpolicy="strict-origin-when-cross-origin" allowfullscreen></iframe>

Pathling can encode a stream of FHIR resources as it arrives, and its query
operations, including terminology functions, FHIRPath columns and SQL on FHIR
views, can run continuously across the encoded stream.

## Encoding a stream

A stream is encoded with a schema: the schema of each resource type, given to
`encode` or `encode_bundle` with the `schema` argument (`encodeWithSchema` and
`encodeBundleWithSchema` in Java). Without one, resources are stored with a
schema fitted to the data they contain, which a stream cannot provide, so
encoding a stream without a schema fails with an error. A schema can be taken
from an existing table, or from a sample of the data, and saved to a file, as
described under [Defined schemas](../io/schema.md#defined-schemas).

Content that the schema has no field for is dropped from the stream silently.
Give a schema that names every element the data could populate to keep it all.

Write each micro-batch of the encoded stream through a Pathling sink within
`foreachBatch`, as the examples below do, to Delta and to Parquet. A write with
Spark's own streaming writer, such as `writeStream.format("delta")`, skips the
checks that a Pathling sink makes on what it writes.

A merge matches rows on `id`. Where a micro-batch holds more than one version of
a resource, the merge fails if the table already has that `id`, and inserts every
version if it does not. If the stream can carry several versions, reduce each
micro-batch to one row per `id` before merging it.

import Tabs from "@theme/Tabs";
import TabItem from "@theme/TabItem";

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext, read_schemas

pc = PathlingContext.create()

# The schema of Patient, saved earlier from an existing table.
schema = read_schemas("/usr/share/schemas.json")["Patient"]

# A stream of NDJSON files, with one Patient resource on each line.
patients = pc.encode(
    pc.spark.readStream.text("/usr/share/staging/patients"),
    "Patient",
    schema=schema,
)


def write_batch(batch, batch_id):
    # Persist the micro-batch so that the two writes do not each read and encode it again.
    batch.persist()
    data = pc.read.datasets({"Patient": batch})
    data.write.delta("/usr/share/warehouse/delta", save_mode="merge")
    data.write.parquet("/usr/share/warehouse/parquet", save_mode="append")
    batch.unpersist()


query = (
    patients.writeStream.option("checkpointLocation", "/usr/share/checkpoints")
    .foreachBatch(write_batch)
    .start()
)
```

</TabItem>
<TabItem value="java" label="Java">

```java
PathlingContext pc = PathlingContext.create();

// The schema of Patient, saved earlier from an existing table.
StructType schema = SchemaSets.fromJson(Files.readString(Path.of("/usr/share/schemas.json")))
        .get("Patient");

// A stream of NDJSON files, with one Patient resource on each line.
Dataset<Row> patients = pc.encodeWithSchema(
        pc.getSpark().readStream().text("/usr/share/staging/patients"),
        "Patient", PathlingContext.FHIR_JSON, schema);

StreamingQuery query = patients.writeStream()
        .option("checkpointLocation", "/usr/share/checkpoints")
        .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, batchId) -> {
            // Persist the micro-batch so that the two writes do not each read and encode it again.
            batch.persist();
            DatasetSource data = pc.read().datasets().dataset("Patient", batch);
            data.write().saveMode("merge").delta("/usr/share/warehouse/delta");
            data.write().saveMode("append").parquet("/usr/share/warehouse/parquet");
            batch.unpersist();
        })
        .start();
```

</TabItem>
</Tabs>

`encode_bundle` encodes a stream of bundles in the same way, and both encode
XML as well as JSON. sparklyr offers no `foreachBatch`, so R can encode a
stream with a schema but has no way to write it through a Pathling sink.

## Encoding each micro-batch

A stream can also be encoded one micro-batch at a time, within `foreachBatch`,
where each micro-batch is an ordinary dataset. This needs no schema, and each
micro-batch is stored with a schema fitted to its own data.

The following demonstrates consuming FHIR bundles
from [Kafka](https://kafka.apache.org/), encoding each micro-batch, and
performing terminology operations using Python:

```python
from pathling import PathlingContext, Coding, subsumes, to_snomed_coding

pc = PathlingContext.create()

# Subscribe to a stream of FHIR Bundles from a Kafka topic.
df = (
    pc.spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "some-topic")
    .load()
    .selectExpr("CAST(value AS STRING) as json_bundle")
)


def process_batch(batch, batch_id):
    # Pull out the MedicationAdministration resources and put them into a data source.
    data = pc.read.datasets({
        "MedicationAdministration": pc.encode_bundle(batch, "MedicationAdministration")
    })

    # Flatten them into one row for each SNOMED CT medication code.
    med_administrations = data.view(
        "MedicationAdministration",
        select=[
            {
                "column": [
                    {"name": "id", "path": "getResourceKey()"},
                    {"name": "status", "path": "status"},
                ]
            },
            {
                "forEachOrNull": "medication.ofType(CodeableConcept).coding"
                                 ".where(system = 'http://snomed.info/sct')",
                "column": [{"name": "code", "path": "code"}],
            },
        ],
    )

    # Perform a subsumes operation on the medication code to determine whether it is a type
    # of anti-coagulant.
    result = med_administrations.select(
        "id",
        "status",
        "code",
        subsumes(
            # 372862008 |Anticoagulant|
            left_coding=Coding("http://snomed.info/sct", "372862008"),
            right_coding=to_snomed_coding(med_administrations.code),
        ).alias("is_anticoagulant"),
    )
    result.write.mode("append").parquet("/path/to/anticoagulants")


query = df.writeStream.foreachBatch(process_batch).start()
```

For more information about Spark's Kafka integration, see
the [Structured Streaming + Kafka Integration Guide](https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html).

# Worked example: FHIR ETL pipeline with SQL on FHIR

This implementation shows an ETL (Extract, Transform, Load) pipeline that
consumes FHIR resources from Kafka, transforms them using SQL on FHIR queries
with terminology operations, and stores the results to PostgreSQL. This
example illustrates how Pathling enables streaming analytics over clinical data.
Each micro-batch is encoded and transformed within `foreachBatch`, so no schema
is needed.

## Overview

The pipeline processes data in real time by:

1. Consumes FHIR bundles from Kafka topics
2. Extracting and encoding specific resource types (Patient, Encounter,
   Condition) from each micro-batch
3. Transforming the data using SQL on FHIR views with [FHIRPath](/docs/fhirpath)
   expressions
4. Performing terminology operations including code translation and concept
   subsumption
5. Storing the transformed data to PostgreSQL using an upsert strategy (
   inserting new records or updating existing ones)

## Setting up the Spark environment

The initial step involves configuring Spark with the required dependencies for
FHIR
processing, Kafka connectivity, and database integration:

```python
from pathling import PathlingContext, DataSource
from pyspark.sql import DataFrame, SparkSession
from pathling._version import __java_version__, __scala_version__
from pyspark import __version__ as __spark_version__


def _get_or_create_spark() -> SparkSession:
    """Create a Spark session configured for FHIR data processing."""
    spark_builder = SparkSession.builder.config(
        "spark.jars.packages",
        f"org.apache.spark:spark-sql-kafka-0-10_{__scala_version__}:{__spark_version__},"
        f"au.csiro.pathling:library-runtime:{__java_version__},"
        f"org.postgresql:postgresql:42.2.18",
    ).config("spark.sql.streaming.checkpointLocation", "/path/to/checkpoints")
    return spark_builder.getOrCreate()
```

This configuration incorporates:

- **Kafka connector**: For consuming streaming data
- **Pathling library**: For FHIR encoding and SQL on FHIR operations
- **PostgreSQL driver**: For database persistence
- **Checkpoint location**: For fault-tolerant streaming (enabling recovery from
  failures)

## Consuming FHIR bundles from Kafka

The pipeline subscribes to a Kafka topic containing FHIR bundles, and converts
each micro-batch into datasets of resources of each type:

```python
def _subscribe_to_kafka_topic(spark: SparkSession,
                              bootstrap_servers: str,
                              topic: str) -> DataFrame:
    """Subscribe to a Kafka topic as a streaming source."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )


def _to_resources(kafka_batch: DataFrame,
                  resource_type: str,
                  pc: PathlingContext) -> DataFrame:
    """Convert a micro-batch of Kafka messages into a dataset of FHIR resources."""
    from pyspark.sql.functions import explode, from_json

    resources = (
        kafka_batch.selectExpr("CAST(value AS STRING) AS bundle")
        .select(
            explode(
                from_json(
                    "bundle",
                    "STRUCT<entry:ARRAY<STRUCT<resource:STRING>>>",
                ).entry.resource
            ).alias("resource")
        )
        .filter(
            from_json(
                "resource",
                "STRUCT<resourceType:STRING>",
            ).resourceType == resource_type
        )
    )
    return pc.encode(resources, resource_type)
```

This conversion process:

1. Reads a micro-batch of raw messages from Kafka
2. Parses FHIR bundles from JSON
3. Extracts individual resources from bundle entries
4. Filters by resource type
5. Encodes resources using Pathling for FHIRPath query support

## Defining SQL on FHIR views

The pipeline defines three views that transform raw FHIR resources into
analytical datasets. Each view uses FHIRPath expressions (a path-based query
language for FHIR) to extract and
transform clinical data.

### Patient demographics view

```python
def view_patient(data: DataSource) -> DataFrame:
    """Create a view of Patient resources with demographics."""
    return data.view(
        "Patient",
        select=[{
            "column": [
                {
                    "description": "Patient ID",
                    "path": "getResourceKey()",
                    "name": "id",
                    "type": "string",
                },
                {
                    "description": "Gender",
                    "path": "gender",
                    "name": "gender",
                    "type": "code",
                },
            ],
        }],
    )
```

### Diagnosis view with terminology operations

This view illustrates terminology processing capabilities:

```python
def view_diagnosis(data: DataSource) -> DataFrame:
    """Create a view of Condition resources with terminology operations."""
    return data.view(
        "Condition",
        select=[{
            "column": [
                {
                    "description": "Condition ID",
                    "path": "getResourceKey()",
                    "name": "id",
                },
                {
                    "description": "Patient ID",
                    "path": "subject.getReferenceKey()",
                    "name": "patient_id",
                },
                {
                    "description": "SNOMED CT diagnosis code",
                    "path": "code.coding.where(system = 'http://snomed.info/sct').code",
                    "name": "sct_id",
                },
                {
                    "description": "ICD 10-AM diagnosis code",
                    "path": "code.translate('http://aehrc.com/fhir/ConceptMap/aehrc-snomap-starter', false, 'wider').first().code",
                    "name": "icd10am_code",
                },
                {
                    "description": "Viral infection",
                    "path": "code.subsumedBy(http://snomed.info/sct|34014006 | http://snomed.info/sct|438508001)",
                    "name": "viral_infection",
                    "type": "boolean",
                },
            ],
        }],
    )
```

Key features:

- **Code extraction**: Filters codings by system to extract SNOMED CT codes
- **Code translation**: Uses [`translate`](/docs/fhirpath/extension-functions#translate) to map
  SNOMED CT to ICD-10-AM via a ConceptMap
- **Concept subsumption**: Uses [`subsumedBy`](/docs/fhirpath/fhir-functions#subsumedby) to
  detect if a condition is a viral infection by checking against parent concepts

### Encounter view with complex nested data

```python
def view_encounter(data: DataSource) -> DataFrame:
    """Create a comprehensive view of Encounter resources."""
    return data.view(
        "Encounter",
        select=[{
            "column": [
                {
                    "path": "getResourceKey()",
                    "name": "id",
                },
                {
                    "path": "subject.getReferenceKey()",
                    "name": "patient_id",
                },
                {
                    "path": "period.start",
                    "name": "start_time",
                    "type": "dateTime",
                },
            ],
            "select": [
                {
                    "forEachOrNull": "type.coding.where(system = 'http://occio.qh/data/typeofvisit')",
                    "column": [
                        {
                            "path": "code",
                            "name": "type_of_visit_code",
                        },
                        {
                            "path": "display",
                            "name": "type_of_visit_desc",
                        },
                    ],
                },
                {
                    "forEachOrNull": "priority.coding.where(system = 'http://occio.qh/data/ats')",
                    "column": [
                        {
                            "path": "code",
                            "name": "ats_code",
                        },
                    ],
                },
                {
                    "forEachOrNull": "diagnosis.where(use.coding.exists(system = 'Admission diagnosis'))",
                    "column": [
                        {
                            "path": "condition.getReferenceKey()",
                            "name": "admission_diagnosis_id",
                        },
                    ],
                },
            ],
        }],
    )
```

This view demonstrates:

- **Nested selections**: Using `forEachOrNull` to handle optional complex types
- **Filtered extractions**: Extracting specific codings based on system URLs
- **Conditional logic**: Finding admission diagnoses using FHIRPath predicates

## Connecting to a terminology server

The pipeline connects to a terminology server for real-time code validation and
translation:

```python
pc = PathlingContext.create(
    spark,
    terminology_server_url="https://terminology-service/fhir",
)
```

This enables:

- Live code validation as each micro-batch is processed
- Dynamic concept map translations
- Subsumption testing against terminology hierarchies

## Persisting to PostgreSQL

The pipeline implements an upsert pattern to maintain up-to-date views in
PostgreSQL:

```python
def write_postgresql(df: DataFrame, db_name: str, schema: str, view_name: str,
                     host: str, user: str, password: str):
    """Persist DataFrame to PostgreSQL using upsert strategy."""
    import psycopg2

    columns = df.columns
    insert_columns = ", ".join(columns)
    insert_values = ", ".join(["%s"] * len(columns))
    # Exclude 'id' from update to avoid changing primary key
    update_set = ", ".join(
        [f"{col} = EXCLUDED.{col}" for col in columns if col != "id"]
    )

    sql = f"""
    INSERT INTO {schema}.{view_name} ({insert_columns})
    VALUES ({insert_values})
    ON CONFLICT (id) DO UPDATE SET {update_set}
    """

    def upsert_partition(partition):
        conn = psycopg2.connect(
            host=host, database=db_name, user=user, password=password
        )
        cursor = conn.cursor()
        data = list(partition)
        if data:
            cursor.executemany(sql, data)
            conn.commit()
        cursor.close()
        conn.close()

    df.foreachPartition(upsert_partition)
```

This method:

- Inserts new records
- Updates existing records when IDs match
- Maintains data consistency across streaming updates
- Processes data in partitions for efficiency

## Orchestrating the complete pipeline

The main consumer function brings all components together. Each micro-batch is
encoded, passed through the views, and written to PostgreSQL:

```python
def start_consumer(kafka_topic: str, kafka_bootstrap_servers: str,
                   db_name: str, schema: str, host: str,
                   user: str, password: str):
    """Start the FHIR resource ETL pipeline from Kafka."""

    spark = _get_or_create_spark()
    pc = PathlingContext.create(
        spark,
        terminology_server_url="http://velonto-ontoserver-service/fhir",
    )

    # Subscribe to Kafka
    update_stream = _subscribe_to_kafka_topic(
        spark, kafka_bootstrap_servers, kafka_topic
    )

    # Define views
    all_views = [view_patient, view_encounter, view_diagnosis]

    def process_batch(kafka_batch: DataFrame, batch_id: int):
        # Encode the resources of each type that the micro-batch carries.
        data = pc.read.datasets({
            resource_type: _to_resources(kafka_batch, resource_type, pc)
            for resource_type in ["Patient", "Encounter", "Condition"]
        })
        for view_f in all_views:
            write_postgresql(view_f(data), db_name, schema, view_f.__name__,
                             host, user, password)

    query = update_stream.writeStream.foreachBatch(process_batch).start()

    # Block until termination
    query.awaitTermination()
```

## Key benefits

This architecture enables:

1. **Real-time processing**: Continuous processing of FHIR data as it arrives
2. **Complex transformations**: SQL on FHIR queries with FHIRPath expressions
3. **Terminology integration**: Live code validation and translation
4. **Fault tolerance**: Spark checkpointing enables recovery from failures
5. **Scalability**: Distributed processing across Spark clusters
6. **Data persistence**: Maintains current analytical views in PostgreSQL

## Deployment considerations

When deploying this pipeline in production:

- **Checkpointing**: Configure checkpoint directories on reliable storage (HDFS,
  S3)
- **Error handling**: Implement dead letter queues for malformed messages
- **Monitoring**: Set up metrics for lag, throughput, and error rates
- **Scaling**: Adjust Spark executor counts based on data volume
- **Schema evolution**: Plan for FHIR profile changes and version updates
- **Security**: Secure Kafka connections with SSL/SASL and database credentials

This example shows how Pathling enables real-time analytics
over FHIR data streams by combining SQL on FHIR query capabilities with
Apache Spark and Kafka scalability.
