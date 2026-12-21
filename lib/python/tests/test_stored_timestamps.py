#
# Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
# Organisation (CSIRO) ABN 41 687 119 230.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""
Tests that the range annotations are stored at microseconds, as the Parquet on
FHIR layout requires, when the session the user supplied writes timestamps as
INT96.
"""

import glob
import os
from typing import List

import pyarrow.parquet as pq
import pytest

from pathling import PathlingContext
from pathling._spark_defaults import OUTPUT_TIMESTAMP_TYPE_KEY

RANGE_COLUMNS = ("__start", "__end")


@pytest.fixture(name="int96_ctx")
def int96_ctx_fixture(pathling_ctx):
    """
    A PathlingContext over a session that the user supplied with INT96 as its
    Parquet timestamp type, restored to its earlier setting afterwards.
    """
    spark = pathling_ctx.spark
    original = spark.conf.get(OUTPUT_TIMESTAMP_TYPE_KEY, None)
    spark.conf.set(OUTPUT_TIMESTAMP_TYPE_KEY, "INT96")
    try:
        yield PathlingContext.create(spark)
    finally:
        if original is None:
            spark.conf.unset(OUTPUT_TIMESTAMP_TYPE_KEY)
        else:
            spark.conf.set(OUTPUT_TIMESTAMP_TYPE_KEY, original)


def _range_leaves(root: str, resource: str) -> List[pq.ParquetSchema]:
    """
    Reads the range annotation leaf columns from the footers of the Parquet
    files of a resource type, which a sink writes with the resource type as the
    start of the file name, or as a table directory.

    :param root: the directory that the sink wrote to.
    :param resource: the resource type code.
    :return: the leaf column schemas whose name is a range annotation field.
    """
    files = [
        file
        for file in glob.glob(os.path.join(root, "**", "*.parquet"), recursive=True)
        if os.path.isfile(file) and os.path.relpath(file, root).startswith(resource)
    ]
    assert files, f"No Parquet files for {resource}: {list(os.walk(root))}"
    leaves = []
    for file in files:
        schema = pq.ParquetFile(file).schema
        leaves.extend(
            schema.column(i)
            for i in range(len(schema))
            if schema.column(i).path.split(".")[-1] in RANGE_COLUMNS
        )
    return leaves


def _assert_micros(leaves: List[pq.ParquetSchema]) -> None:
    """
    Asserts that every leaf is an INT64 TIMESTAMP(isAdjustedToUTC=true, MICROS).

    :param leaves: the leaf column schemas to check.
    """
    assert leaves, "No range annotation columns were written"
    for leaf in leaves:
        assert leaf.physical_type == "INT64", leaf.path
        logical = leaf.logical_type.to_json()
        assert '"Type": "Timestamp"' in logical, leaf.path
        assert '"isAdjustedToUTC": true' in logical, leaf.path
        assert '"timeUnit": "microseconds"' in logical, leaf.path


def test_user_session_writes_int96(int96_ctx, temp_dir):
    """
    Control: a plain Spark write from the supplied session stores INT96, so the
    assertions on Pathling's sinks are meaningful.
    """
    spark = int96_ctx.spark
    path = os.path.join(temp_dir, "control")
    spark.sql("SELECT TIMESTAMP '2020-01-01 00:00:00' AS __start").write.parquet(path)
    leaves = _range_leaves(path, "")
    assert [leaf.physical_type for leaf in leaves] == ["INT96"]


def test_sinks_store_range_annotations_at_microseconds(
    int96_ctx, test_data_dir, temp_dir
):
    """
    The Parquet and Delta sinks store the range annotations at microseconds
    from a session whose Parquet timestamp type is INT96, and leave the session
    as it was.
    """
    data = int96_ctx.read.ndjson(os.path.join(test_data_dir, "ndjson"))
    parquet_dir = os.path.join(temp_dir, "stored-parquet")
    delta_dir = os.path.join(temp_dir, "stored-delta")

    data.write.parquet(parquet_dir)
    data.write.delta(delta_dir)

    for root in (parquet_dir, delta_dir):
        for resource in ("Patient", "Condition"):
            _assert_micros(_range_leaves(root, resource))

    assert int96_ctx.spark.conf.get(OUTPUT_TIMESTAMP_TYPE_KEY) == "INT96"
