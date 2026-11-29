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

import fcntl
import logging
import os
from contextlib import contextmanager
from tempfile import TemporaryDirectory, gettempdir

from pyspark import SparkContext
from pyspark.sql import SparkSession
from pytest import fixture

from pathling import PathlingContext
from pathling._version import (
    __delta_version__,
    __java_version__,
    __scala_version__,
)
from tests.mockserver import MockServer

HERE = os.path.abspath(os.path.dirname(__file__))
LIB_API_DIR = os.path.normpath(os.path.join(HERE, "..", "..", "..", "library-api"))
TEST_DATA_DIR = os.path.join(LIB_API_DIR, "src", "test", "resources", "test-data")


@fixture(scope="module")
def test_data_dir():
    return TEST_DATA_DIR


@fixture(scope="module", autouse=True)
def temp_dir():
    temp_dir = TemporaryDirectory()
    yield temp_dir.name
    temp_dir.cleanup()


@fixture(scope="session")
def derby_home():
    """
    A directory for the Derby database behind the Hive metastore, which lives
    for the whole test session, so that every run starts with an empty
    metastore and leaves nothing in the working directory.
    """
    derby_home = TemporaryDirectory(prefix="derby")
    yield derby_home.name
    derby_home.cleanup()


@fixture(scope="module", autouse=True)
def temp_warehouse_dir(temp_dir):
    temp_warehouse_dir = TemporaryDirectory(dir=temp_dir, prefix="warehouse")
    yield temp_warehouse_dir.name
    temp_warehouse_dir.cleanup()


# noinspection PyProtectedMember
@contextmanager
def jvm_launch_lock():
    """
    Serialises the launch of the JVM across test processes.

    Spark resolves its packages into the shared Ivy cache when it launches the
    JVM, and processes that resolve at the same time, as parallel test workers
    do, overwrite each other's downloads. A process whose JVM is already running
    resolves nothing, so it does not wait.
    """
    if SparkContext._gateway is not None:
        yield
        return
    with open(
        os.path.join(gettempdir(), "pathling-tests-jvm-launch.lock"), "w"
    ) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


# noinspection PyProtectedMember
@fixture(scope="module")
def pathling_ctx(request, temp_warehouse_dir, derby_home):
    """
    Fixture for creating a Spark Session available for all tests in this
    testing session.
    """
    gateway_log = logging.getLogger("java_gateway")
    gateway_log.setLevel(logging.ERROR)

    # Get the shaded JAR for testing purposes.
    with jvm_launch_lock():
        spark = (
            SparkSession.builder.appName("pathling-test")
            .master("local[1]")
            .config("spark.driver.memory", "4g")
            .config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
            .config(
                "spark.jars.packages",
                f"au.csiro.pathling:library-runtime:{__java_version__},"
                f"io.delta:delta-spark_{__scala_version__}:{__delta_version__}",
            )
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.catalogImplementation", "hive")
            .config("spark.sql.warehouse.dir", temp_warehouse_dir)
            # Skip Delta work that the tiny test tables do not need: snapshots over
            # 50 partitions, checksum files and file statistics.
            .config("spark.databricks.delta.snapshotPartitions", "1")
            .config("spark.databricks.delta.writeChecksumFile.enabled", "false")
            .config("spark.databricks.delta.stats.collect", "false")
            # Derby otherwise keeps the metastore in the working directory, where
            # a run inherits the databases and warehouse locations of the last.
            .config(
                "spark.driver.extraJavaOptions", f"-Dderby.system.home={derby_home}"
            )
            .getOrCreate()
        )
    # The option above takes effect only where this session launches the JVM,
    # and another test module may have launched it first. Derby reads the
    # property when it boots, on the first use of the metastore, which only
    # this session makes, so setting it here covers that case too.
    spark._jvm.java.lang.System.setProperty("derby.system.home", derby_home)
    # noinspection SqlNoDataSourceInspection
    spark.sql("CREATE DATABASE IF NOT EXISTS test")

    request.addfinalizer(lambda: spark.stop())

    jvm = spark._jvm
    encoders = (
        jvm.au.csiro.pathling.encoders.FhirEncoders.forR4()
        .withMaxNestingLevel(0)
        .withExtensionsEnabled(False)
        .withOpenTypes(jvm.java.util.Collections.emptySet())
        .getOrCreate()
    )
    terminology_service_factory = (
        jvm.au.csiro.pathling.terminology.mock.MockTerminologyServiceFactory()
    )
    pathling_context = jvm.au.csiro.pathling.library.PathlingContext.createInternal(
        spark._jsparkSession, encoders, terminology_service_factory
    )
    return PathlingContext(spark, pathling_context)


@fixture(scope="function")
def mock_server():
    # Parallel test workers each need their own port.
    worker = os.environ.get("PYTEST_XDIST_WORKER", "gw0")
    return MockServer(__name__, "localhost", 9876 + int(worker.removeprefix("gw")))


@fixture(scope="function")
def ftp_default_fs(pathling_ctx):
    """
    Points the default Hadoop file system at an FTP server for the duration of a
    test, so that local `file:` paths lie outside the default file system. No
    connection is made unless an operation runs against the FTP file system.
    """
    hadoop_conf = pathling_ctx.spark._jsc.hadoopConfiguration()
    original = hadoop_conf.get("fs.defaultFS")
    hadoop_conf.set("fs.defaultFS", "ftp://localhost:1")
    yield
    hadoop_conf.set("fs.defaultFS", original)
