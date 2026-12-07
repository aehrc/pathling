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

import logging
import os
from tempfile import TemporaryDirectory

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

# The packages of every test session, for which see get_or_create_session.
SPARK_PACKAGES = (
    f"au.csiro.pathling:library-runtime:{__java_version__},"
    f"io.delta:delta-spark_{__scala_version__}:{__delta_version__}"
)

try:
    import fcntl
except ImportError:
    # Windows has no fcntl. The tests only run in parallel in the Maven build,
    # which runs them from a Unix virtual environment, so the lock is not needed.
    fcntl = None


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
def get_or_create_session(builder):
    """
    Gets or creates the session that a builder describes, with the packages that
    every test session needs, launching the JVM in turn with any other test
    process.

    A test worker runs several test modules in one JVM, and the packages are
    fixed when it launches, so every session names all of them, whichever
    module comes first.

    Spark resolves the packages into the Ivy cache when it launches the JVM, and
    processes that resolve at the same time, as parallel test workers do,
    overwrite each other's downloads. Every session is created here, so that a
    launch always waits for any other worker's. A process whose JVM is already
    running resolves nothing, so it does not wait. The lock is kept in the build
    directory, so that runs from other checkouts, which have their own Ivy cache
    under an isolated build, do not wait on it.

    :param builder: the builder of the session.
    :return: the session.
    """
    builder = builder.config("spark.jars.packages", SPARK_PACKAGES)
    if SparkContext._gateway is not None or fcntl is None:
        return builder.getOrCreate()
    lock_path = os.path.join(HERE, "..", "target", "jvm-launch.lock")
    os.makedirs(os.path.dirname(lock_path), exist_ok=True)
    with open(lock_path, "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return builder.getOrCreate()


# noinspection PyProtectedMember
@fixture(scope="module")
def pathling_ctx(request, temp_warehouse_dir, derby_home):
    """
    Fixture for creating a Spark Session available for all tests in this
    testing session.
    """
    gateway_log = logging.getLogger("java_gateway")
    gateway_log.setLevel(logging.ERROR)

    spark = get_or_create_session(
        SparkSession.builder.appName("pathling-test")
        .master("local[1]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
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
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={derby_home}")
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
