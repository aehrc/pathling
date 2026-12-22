---
sidebar_position: 4
description: Instructions for configuring Apache Spark to use the Pathling library.
---

# Spark configuration

## Supported versions

Pathling is built and tested against **Apache Spark 4.1.0**, the version that
Databricks Runtime 18 LTS runs. The Python library requires PySpark 4.1.0 or
4.1.1: Spark 4.1.2 removed a class that Delta 4.2.0 uses, so Delta operations
fail on later patch releases. The R library requires sparklyr 1.9.5 or later,
with Spark 4.1.0. Earlier sparklyr releases either cannot run Spark 4.1 or fail
with dbplyr 2.6.0.

## ANSI mode

Pathling evaluates FHIRPath expressions and ViewDefinitions identically and
correctly whether `spark.sql.ansi.enabled` is set to `true` or `false`. Spark 4
enables ANSI mode by default, and Pathling works correctly on a stock session: a
value that does not conform to a declared type, an out-of-range decimal, or a
decimal arithmetic result that overflows yields an empty result for that value
rather than aborting the query.

Because the setting is session-wide, you may keep it disabled
(`spark.sql.ansi.enabled=false`) to support portable, vendor-neutral transform
SQL that relies on lenient casts, without affecting how Pathling behaves.
Pathling neither sets nor requires any particular value for this flag.

## Session configuration

When you create a `PathlingContext` within your Spark application, it will
detect the presence of an existing `SparkSession` and use it. If there is no
existing session, it will create one for you with some sensible default
configuration. The default session in Python and R has Delta Lake configured.
The default session in Java and Scala does not; to use Delta Lake there, build
the session yourself as shown below.

In Python, you can override the default configuration with the `spark_conf`
parameter of `PathlingContext.create`. R, Java and Scala have no equivalent
parameter: configure the session yourself and pass it in.

This can be useful if you want to set other Spark configuration, for example to
increase the available memory for a local terminology store:

```python
from pathling import PathlingContext

pc = PathlingContext.create(
    spark_conf={"spark.driver.memory": "8g"},
    terminology_mode="local",
    terminology_storage_path="/data/tx-store",
)
```

:::note
Settings such as `spark.driver.memory` and `spark.jars.packages` are fixed when
the driver JVM launches. `spark_conf` takes effect because
`PathlingContext.create` launches that JVM when it builds the session. If a JVM
is already running in the process - because a session was created earlier (even
one that has since been stopped), or because the code runs in a notebook, the
`pyspark` shell or under `spark-submit` - `create` raises an error rather than
silently ignoring the configuration. In those environments, set driver memory at
launch instead, for example with the `SPARK_DRIVER_MEMORY` environment variable
or `spark-submit --driver-memory`.
:::

If you need full control over how the session is set up, you can still build
the `SparkSession` yourself and pass it to `PathlingContext.create`.

Pathling requires `spark.sql.legacy.sizeOfNull` to be `false`, which is the
Spark default. Creating a `PathlingContext` fails if it is `true`.

The session that you provide must have the Pathling library API on the
classpath. You can also optionally enable [Delta Lake](https://delta.io/)
support. Here is an example of how to programmatically configure a session that
has Delta enabled:

import Tabs from "@theme/Tabs";
import TabItem from "@theme/TabItem";

<!--suppress CheckEmptyScriptTag -->
<Tabs>
<TabItem value="python" label="Python">

```python
from pathling import PathlingContext
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.config(
        "spark.jars.packages",
        "au.csiro.pathling:library-runtime:10.0.0," +
        "io.delta:delta-spark_2.13:4.2.0"
    )
    .config(
        "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    ).getOrCreate()
)

pc = PathlingContext.create(spark)
```

</TabItem>
<TabItem value="r" label="R">

```r
library(sparklyr)
library(pathling)

sc <- spark_connect(master = "local",
                    packages = c(paste0("au.csiro.pathling:library-runtime:", pathling_version()),
                                 "io.delta:delta-spark_2.13:4.2.0"),
                    config = list("sparklyr.shell.conf" = c(
                            "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
                            "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"
                    )), version = "4.1.0")

pc <- pathling_connect(sc)
```

</TabItem>
<TabItem value="scala" label="Scala">

```scala
import au.csiro.pathling.library.PathlingContext
import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder
        .config("spark.jars.packages", "au.csiro.pathling:library-runtime:10.0.0," +
                "io.delta:delta-spark_2.13:4.2.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()

val pc = PathlingContext.create(spark)
```

</TabItem>
<TabItem value="java" label="Java">

```java
import au.csiro.pathling.library.PathlingContext;
import org.apache.spark.sql.SparkSession;

class MyApp {

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .config("spark.jars.packages",
                        "au.csiro.pathling:library-runtime:10.0.0," +
                                "io.delta:delta-spark_2.13:4.2.0")
                .config("spark.sql.extensions",
                        "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog",
                        "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .getOrCreate();
        PathlingContext pc = PathlingContext.create(spark);
    }
}
```

</TabItem>
</Tabs>

## Cluster configuration

If you are running your own Spark cluster, or using a Docker image (such
as [jupyter/all-spark-notebook](https://hub.docker.com/r/jupyter/all-spark-notebook)),
you will need to configure Pathling as a Spark package.

You can do this by adding the following to your `spark-defaults.conf` file:

```
spark.jars.packages au.csiro.pathling:library-runtime:[some version]
```

See the [Configuration](https://spark.apache.org/docs/latest/configuration.html)
page of the Spark documentation for more information about `spark.jars.packages`
and other related configuration options.

To create a Pathling notebook Docker image, your `Dockerfile` might look like
this:

```dockerfile
FROM jupyter/all-spark-notebook

USER root
RUN echo "spark.jars.packages au.csiro.pathling:library-runtime:[some version]" >> /usr/local/spark/conf/spark-defaults.conf

USER ${NB_UID}

RUN pip install --quiet --no-cache-dir pathling && \
    fix-permissions "${CONDA_DIR}" && \
    fix-permissions "/home/${NB_USER}"
```
