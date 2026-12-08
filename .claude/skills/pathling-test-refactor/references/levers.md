# Levers

Each lever cuts the work the tests do. Searches run from the repository root.

## Fixture scope

A fixture is paid once per scope: method, class, or fork. A fork is one JVM, or one pytest or R
process. Move each fixture to the widest scope its state allows:

- **Method to class**: `@BeforeEach` to `@BeforeAll`, with `@TestInstance(Lifecycle.PER_CLASS)`
  where the fixture is an instance field.
- **Class to fork**: a lazily initialised static holder, or a Spring context that the classes
  share (see [Spring context cache](#spring-context-cache)). A core module fork runs many classes
  in turn. A server Failsafe class has a JVM to itself, so for it the class is the widest scope.

Spark sessions are the costliest case. A class that builds a session in `@BeforeAll` and stops it
in `@AfterAll` makes the next class in the fork build its own:

```bash
rg -l 'SparkSession\s*\.builder\(\)' -g '**/src/test/**'
rg -l 'spark\.stop\(\)' -g '**/src/test/**'
```

Share one session per fork and stop none. `UnitTestDependencies` in `fhirpath` is the existing
model. Sharing has limits:

- Static settings (`master`, `spark.sql.extensions`, the catalog, the warehouse directory) are
  fixed by the first builder in the JVM. A later builder's static settings are ignored, so
  classes that need different ones cannot share. Runtime SQL settings such as
  `spark.sql.codegen.wholeStage` can be set by a class and must be restored after it, as
  `ExpressionsInterpretedTest` does.
- State left on a shared session reaches every later class: temporary views, cached datasets,
  tables in the warehouse directory and registered UDFs. The terminology UDFs capture the
  `TerminologyServiceFactory` given to `TerminologyUdfRegistrar.registerUdfs`, so the last class
  to register them decides which terminology service every later class calls.

The same applies outside Java:

- **Python**: a fixture with `scope="module"` that builds and stops a session pays a Spark
  start-up, and a `spark.jars.packages` resolution, per test file. One `scope="session"` fixture
  in `conftest.py` pays it once. Search `rg -n 'scope="module"' lib/python/tests`.
- **R**: `helper_*.R` runs once per process. A test file that connects on its own pays another
  start-up, unless what it tests is connecting.

Other fixtures with the same shape: `FhirContext`, `FhirEncoders`, mock HTTP servers (WireMock,
MockWebServer), loaded test datasets and built terminology indexes.

## Spring context cache

Spring caches each test application context per JVM and gives it to every later class with an
identical context configuration. The cache key covers the configuration classes, active profiles,
property sources, `@DynamicPropertySource` methods and bean overrides such as `@MockitoBean`. Each
distinct combination builds every bean again. The cache holds 32 contexts by default
(`spring.test.context.cache.maxSize`), and evicts the least recently used.

```bash
rg -l '@MockitoBean|@MockitoSpyBean|@TestPropertySource|@DynamicPropertySource|@DirtiesContext|@ActiveProfiles' -g '**/src/test/**'
```

To count the contexts built, set the `org.springframework.test.context.cache` logger to `DEBUG`
and read the hit and miss statistics it logs.

Give classes that differ only by incidental configuration the same configuration: a shared base
class or composed annotation carrying the profiles, properties and mocks. Declare each
`@DynamicPropertySource` method once, in the base class. Identical copies declared in each class
are different methods, and so different keys. Keep `@DirtiesContext` only where a test leaves the
context unusable.

Server integration classes each run in a new JVM, so the cache never carries a context from one to
the next. See [Merged integration classes](#merged-integration-classes).

## Merged integration classes

Each server integration class starts a JVM, a Spring context, a Spark session and Tomcat.
`reuseForks` is `false` there to keep Spark's and Tomcat's URL stream handlers apart (see the
comment in `server/pom.xml`), and stays so.

Classes with identical context configuration can become `@Nested` classes of one outer class,
which runs in one JVM and shares one context. Where the configurations differ, merging saves
nothing until they are unified as in [Spring context cache](#spring-context-cache).

A merged class can expose state one class left behind and another assumed absent: resources in
the database, files in the warehouse directory, jobs in the job registry.

## Spark jobs per test

Every action (`collect`, `collectAsList`, `count`, `first`, `isEmpty`, `show`, a write) runs a
Spark job: analysis, optimisation, code generation and scheduling. That costs tens to hundreds of
milliseconds even on a few rows.

```bash
rg -c 'collectAsList\(\)|\.collect\(\)|\.count\(\)|\.first\(\)|\.isEmpty\(\)' -g '**/src/test/**/*.{java,scala}' | sort -t: -k2 -nr | head -20
```

- Collect once and assert on the rows in memory, rather than `count()` followed by `collect()`.
- Evaluate many cases in one job: parameterised cases as rows of one dataset, or many expressions
  as columns of one `select`. Build dynamic tests from the one result, so that each case still
  reports its own failure.
- `cache()` a dataset only when two or more actions read it.

A case that throws during evaluation fails every case in its batch. Keep error cases in jobs of
their own.

## Data size

Spark's cost grows with rows, columns and files, and the encoders' cost with the number of
resource types and the depth of nested elements.

```bash
du -sh */src/test/resources/* server/src/test/resources/* | sort -hr | head -20
```

Load only the resource types a test queries. Replace a directory of bundles with the few resources
the assertions name. Keep every partition the test covers: empty, singular and repeating elements,
and more than one resource.

## Assertion level

A behaviour tested through a full query or an HTTP round trip can often be asserted on the
function, expression or service directly. Keep one end-to-end test per wiring path and move the
partition cases down. A test that writes Parquet or Delta and reads it back is testing I/O. Where
I/O is not the behaviour under test, use an in-memory dataset. Both are removals, and
[redundancy](../SKILL.md#redundancy) applies.

## Timers

A passing test pays each fixed sleep and poll interval in full. A test of an error path pays the
timeout or retry backoff it waits for. A test whose time sits just above a round number of seconds
(2, 5, 10, 30) is usually waiting on one.

```bash
rg -n 'Thread\.sleep|pollInterval|pollDelay' -g '**/src/test/**'
```

- Replace a fixed sleep with an Awaitility wait on the condition the sleep stands in for.
- Set the poll interval well below the time the operation takes. A 2 s interval on a job that
  finishes in 300 ms costs about 2 s per wait. `atMost` costs nothing on a pass, so leave it
  generous.
- Shorten a client timeout, retry backoff or expiry that a test waits on through the test
  configuration: `src/test/resources` or the test's own properties.

## Logging

Each log event costs formatting and I/O on the test thread. A `DEBUG` or `TRACE` logger on a busy
category can cost more than the test.

```bash
rg -n 'level="(DEBUG|TRACE)"' -g '**/src/test/resources/logback*.xml'
rg -l 'ListAppender|OutputCaptureExtension|CapturedOutput' -g '**/src/test/**'
```

A large log file under `target` is the other signal. Raise the level of loggers that no test
reads. The second search finds tests that read log output. Leave the loggers they read alone.

## Coverage instrumentation

The JaCoCo agent instruments every class outside the bootstrap and platform class loaders unless
`includes` narrows it, so Spark, Scala, Hadoop and Spring classes are instrumented as they load.
Narrow it to the packages under `src/main`, in the `prepare-agent` execution of both the root and
the server POM:

```xml
<configuration>
  <includes>
    <include>au.csiro.pathling.*</include>
  </includes>
</configuration>
```

Entries are class names, and `*` matches across dots. List every top-level package with main
sources:

```bash
fd -e java -e scala --full-path '/src/main/' | sed -E 's#.*/src/main/(java|scala)/##' | cut -d/ -f1-3 | sort -u
```

`coverage_diff.py` must still exit 0. The saving is spread across every class of a module, so
measure it on the module's whole suite.
