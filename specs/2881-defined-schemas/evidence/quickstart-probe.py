"""Scenarios 1 to 3 of specs/2881-defined-schemas/quickstart.md, run for T056.

It uses the fixtures of lib/python/tests/conftest.py. See full-build-and-quickstart.md for how it
is run from a scratch copy.
"""

import json
import os
from uuid import uuid4

from pytest import raises

from pathling import read_schemas, write_schemas
from tests.schema_equality import same_schema_set

TYPES = ["Patient", "Condition"]


def _narrow(schema):
    """The first four top-level fields of a schema, so the day's data carries more than the lake."""
    return type(schema)(schema.fields[:4])


def test_1_daily_ndjson_append_to_delta_lake(pathling_ctx, test_data_dir, tmp_path):
    ndjson = os.path.join(test_data_dir, "ndjson")
    lake = str(tmp_path / "lake")
    full = pathling_ctx.read.ndjson(ndjson)
    narrow = {t: _narrow(full.read(t).schema) for t in TYPES}
    pathling_ctx.read.ndjson(ndjson, schemas=narrow).write.delta(lake)

    schemas = {
        t: s for t, s in pathling_ctx.read.delta(lake).schemas().items() if t in TYPES
    }
    path = str(tmp_path / "lake-schemas.json")
    write_schemas(schemas, path)

    schemas = read_schemas(path)
    day = pathling_ctx.read.ndjson(ndjson, schemas=schemas)
    day.write.delta(lake, save_mode="merge")

    after = pathling_ctx.read.delta(lake).schemas()
    assert same_schema_set({t: after[t] for t in TYPES}, schemas)
    print(
        "Scenario 1:", {t: pathling_ctx.read.delta(lake).read(t).count() for t in TYPES}
    )


def test_2_bundle_stream_through_pathling_sink(pathling_ctx, test_data_dir, tmp_path):
    spark = pathling_ctx.spark
    bundles = os.path.join(test_data_dir, "bundles")
    seed = str(tmp_path / "seed")
    pathling_ctx.read.bundles(bundles, ["Patient"]).write.delta(seed)
    schema_path = str(tmp_path / "lake-schemas.json")
    write_schemas(
        {"Patient": pathling_ctx.read.delta(seed).schemas()["Patient"]}, schema_path
    )
    expected = pathling_ctx.read.delta(seed).read("Patient").count()

    # Kafka stands in as a file stream of one bundle per line, one file per micro-batch.
    source = tmp_path / "stream"
    source.mkdir()
    for name in sorted(os.listdir(bundles)):
        with open(os.path.join(bundles, name)) as f:
            (source / f"{name}.txt").write_text(json.dumps(json.load(f)) + "\n")
    stream = (
        spark.readStream.option("maxFilesPerTrigger", 1)
        .text(str(source))
        .selectExpr("CAST(value AS STRING) AS value")
    )

    schema = read_schemas(schema_path)["Patient"]
    patients = pathling_ctx.encode_bundle(stream, "Patient", schema=schema)
    assert patients.isStreaming

    lake = str(tmp_path / "lake")
    lake_parquet = str(tmp_path / "lake-parquet")

    def write_batch(df, _):
        ds = pathling_ctx.read.datasets({"Patient": df})
        ds.write.delta(lake, save_mode="merge")
        ds.write.parquet(lake_parquet, save_mode="append")

    query = (
        patients.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", str(tmp_path / "chk" / "patient"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    delta_count = pathling_ctx.read.delta(lake).read("Patient").count()
    parquet_count = pathling_ctx.read.parquet(lake_parquet).read("Patient").count()
    print(
        "Scenario 2:",
        query.lastProgress["batchId"],
        expected,
        delta_count,
        parquet_count,
    )
    assert delta_count == expected
    assert parquet_count == expected


def test_3_streaming_without_schema_is_refused(pathling_ctx, tmp_path):
    source = tmp_path / f"stream-{uuid4().hex}"
    source.mkdir()
    (source / "p.ndjson").write_text('{"resourceType":"Patient","id":"p1"}\n')
    stream = pathling_ctx.spark.readStream.text(str(source))
    with raises(Exception) as error:
        pathling_ctx.encode(stream, "Patient")
    print("Scenario 3:", str(error.value).splitlines()[0][:400])
    assert "schema" in str(error.value)
    assert "foreachBatch" in str(error.value)
