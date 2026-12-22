# How to contribute

Thanks for your interest in contributing to Pathling.

You can find out a bit more about Pathling by reading the [README](README.md)
file within this repository.

## Module structure

The core of Pathling consists of the following modules, which inherit from the
main `pom.xml` in the root of the repository:

- `utilities` - Utility functions used by different components of Pathling.
- `fhir-schema` - An abstraction over the FHIR definitions, and the derivation
  of the Spark schemas of the stored layout from them. It may use only the Spark
  SQL API, not internal Catalyst API.
- `encoders` - Encoders for transforming [FHIR](https://hl7.org/fhir/) data into
  Spark Datasets.
- `io` - Reading and writing FHIR JSON and XML, as resources or bundles, in the
  [Parquet on FHIR](https://github.com/aehrc/parquet-on-fhir) storage layout, as
  dataset transformations. `FhirReader` and `FhirWriter` are its public
  surface. Like `fhir-schema`, it may not use internal Catalyst API.
- `terminology` - Terminology operations from Spark, either through
  a [FHIR terminology server](https://hl7.org/fhir/terminology-service.html)
  or a locally imported terminology store.
- `fhirpath` - A library that can
  translate [FHIRPath expressions](https://hl7.org/fhirpath/) into Spark
  queries.
- `library-api` - An API that exposes Pathling functionality to language
  libraries.
- `library-runtime` - A Spark package that bundles the Pathling Library API and
  its runtime dependencies for cluster deployment.

These modules build upon the core libraries, and are released and versioned
together with the core. They are also child modules of the main `pom.xml`.

- `lib/python` - Python language bindings for Pathling.
- `lib/R` - R language bindings for Pathling.
- `site` - A website that contains documentation for Pathling.
- `benchmark` - A benchmark for evaluating the performance of Pathling query
  execution.
- `legacy-export` - A component and command-line tool that converts tables in
  the legacy layout, written by the `encoders` module, to FHIR NDJSON for
  re-import into the Parquet on FHIR layout. It depends on `encoders` and on
  nothing newer in the core chain, and is not part of `library-runtime`.

The following modules are versioned independently and are **not** children of
the main `pom.xml`:

- `server` - A FHIR server implementation built on top of the core libraries.
  See the server [CONTRIBUTING.md](server/CONTRIBUTING.md) for build, test, and
  deployment instructions.
- `ui` - A React-based administration interface for Pathling servers, built and
  rolled into the server Docker image. See the UI
  [CONTRIBUTING.md](ui/CONTRIBUTING.md) for coding conventions and build
  instructions.
- `test-data` - Test data generation utilities used during development.

```mermaid
graph TD
    utilities[utilities<br/>Utility functions]
    fhir-schema[fhir-schema<br/>FHIR definitions and schemas]
    encoders[encoders<br/>FHIR data encoders]
    io[io<br/>Parquet on FHIR layout]
    terminology[terminology<br/>FHIR terminology server]
    fhirpath[fhirpath<br/>FHIRPath engine]
    library-api[library-api<br/>Language library API]
    library-runtime[library-runtime<br/>Spark package bundle]
    python[lib/python<br/>Python bindings]
    r[lib/R<br/>R bindings]
    site[site<br/>Documentation website]
    benchmark[benchmark<br/>Performance benchmarks]
    legacy-export[legacy-export<br/>Legacy layout export]
    server[server<br/>FHIR server]
    ui[ui<br/>Admin UI]
    test-data[test-data<br/>Test data generation]

    fhir-schema --> utilities
    encoders --> utilities
    io --> fhir-schema
    terminology --> utilities
    terminology --> encoders
    fhirpath --> terminology
    fhirpath --> fhir-schema
    library-api --> utilities
    library-api --> encoders
    library-api --> terminology
    library-api --> fhirpath
    library-api --> io
    library-runtime --> library-api
    library-runtime --> fhir-schema
    library-runtime --> io
    python --> library-runtime
    r --> library-runtime
    server --> library-runtime
    server --> test-data
    server --> ui
    site --> library-api
    site --> python
    site --> r
    benchmark --> test-data
    legacy-export --> encoders
```

The "public API" of Pathling is defined as the public API of the library API
module.

## Core libraries

The core libraries are defined as the modules that contribute to building the
library runtime artifact. These are:

- `utilities`
- `fhir-schema`
- `encoders`
- `io`
- `terminology`
- `fhirpath`
- `library-api`
- `library-runtime`

The Python and R libraries are built on top of this API, as well as the server.
This API is also provided for users to build their own applications using the
Pathling functionality.

You will need the following software to build the core libraries:

- Java 21
- Maven 3.9+
- Python 3.10+
- uv (Python package manager)
- R 3.5+

To build and install locally, run:

```
mvn clean install -pl library-runtime -am
```

### Test execution time

Around 90% of a core library build is spent running the tests, so that is where
any effort to shorten the build belongs.

The tests are run in parallel across Surefire forks, one fork per available
processor. This is controlled by the `pathling.testForkCount` property, which
accepts either an absolute number of forks or a multiple of the processor count:

```bash
mvn install -pl library-runtime -am -Dpathling.testForkCount=4
```

One fork per processor is the fastest setting measured for a build that has the
machine to itself. Raising it is counterproductive, because each fork holds its
own Spark session: doubling the fork count makes the `fhirpath` suite around 70%
slower. Lower it when the build has to share the machine.

The `terminology` module is the exception: its POM sets the fork count to 2,
because each of its forks fills its 4 GB heap and uses more memory off-heap, so
memory rather than processors is the limit. Setting `pathling.testForkCount` on
the command line overrides this too, so keep it at 2 or below for `terminology`
on a 16 GB machine.

Because forks are allocated a whole test class at a time, a module's test suite
can never finish faster than its slowest single class. On a machine with eight or
more processors this, rather than the total amount of work, is what sets the
build time for every core module. If you add a long-running test class, consider
whether it can be split.

## Language libraries

### Python library

The Python library is built on top of the core library API and provides Python
bindings for Pathling functionality. It is designed to be used in Python
applications that want to leverage Pathling's capabilities for working with FHIR
data.

You will need the following software to build the Python library:

- Python 3.10+
- uv (Python package manager)

To build and install the Python library locally, run:

```bash
mvn clean install -pl lib/python -am
```

### R library

The R library is built on top of the core library API and provides R bindings
for Pathling functionality. It uses [sparklyr](https://sparklyr.tidyverse.org/)
to provide an interface for working with Spark and FHIR data in R.

You will need R 3.5+ to build the R library.

To build and install the R library locally, run:

```bash
mvn clean install -pl lib/R -am
```

### Clearing the Ivy cache

When rebuilding after making changes to upstream modules, you need to clear the
local Ivy state before the changes will be picked up by the Python and R
libraries. This is not needed for anything run through `scripts/isolated.sh` or
`scripts/mvn-isolated.sh`, described in [Isolated builds](#isolated-builds),
which keep their own Ivy cache. Running pytest, the R tests or a script directly,
without either, uses the shared Ivy cache again.

Spark resolves `--packages` through Ivy, which keeps two directories per Ivy
version: `cache` (the resolved module metadata and artifacts) and `jars` (the
jars retrieved for the run). Both must be cleared. Removing only `cache` leaves
`au.csiro.pathling_library-runtime-<version>-SNAPSHOT.jar` in `jars`, and
because the SNAPSHOT filename never changes, Ivy reports `0 artifacts copied, N
already retrieved` and silently reuses the stale build. The tests still run and
pass; they just do not exercise the new code.

Spark also uses a home directory suffixed with its bundled Ivy version (for
example `~/.ivy2.5.2`) in addition to the conventional `~/.ivy2`, so both trees
need to be cleared:

```bash
rm -rf ~/.ivy2/cache ~/.ivy2/jars ~/.ivy2.5.2/cache ~/.ivy2.5.2/jars
mkdir -p ~/.ivy2/cache ~/.ivy2/jars ~/.ivy2.5.2/cache ~/.ivy2.5.2/jars
```

Run `ls -d ~/.ivy2*` to confirm which version-suffixed directories exist on your
machine, as the suffix follows the Spark version in use.

The `mkdir` step matters. With the `jars` directory missing, Ivy fails to
retrieve `delta-spark`, `delta-storage` and `antlr4-runtime` from the local
Maven resolver, and the run fails with `JAVA_GATEWAY_EXITED`.

After clearing the cache, rebuild the libraries:

```bash
mvn clean install -pl lib/python -am
mvn clean install -pl lib/R -am
```

### Isolated builds

Every checkout on a machine otherwise shares the Maven local repository
(`~/.m2/repository`) and Spark's Ivy cache (`~/.ivy2*`), so an `install` in one
git worktree replaces the SNAPSHOT artifacts that the others build and test
against. To build a checkout in isolation, run Maven through the wrapper script
in place of `mvn`:

```bash
scripts/mvn-isolated.sh install -pl lib/python -am
```

It runs Maven through `scripts/isolated.sh`, which can run any other command,
such as a single test file, in the same isolation, as described in
[Running Python and R directly](#running-python-and-r-directly).

The script gives the checkout its own Maven local repository in
`.private/mvn-isolated/m2`, with the shared repository as a read-only fallback for
everything the checkout has not built itself. That fallback includes Pathling
modules, so a build of one module without `-am` may compile and test against
another checkout's install of its upstream modules. Set
`MVN_ISOLATED_SHARED_REPO` if your shared repository is not `~/.m2/repository`.
The script also points `SPARK_CONF_DIR` at
a Spark configuration that keeps the Python and R tests' Ivy cache in
`.private/mvn-isolated/ivy` and resolves Pathling modules only from the isolated
repository. Ivy checks the modification time of the jars there, for release
versions as well as SNAPSHOTs, so a rebuilt `library-runtime` is picked up
without clearing any cache.

The tests resolve `library-runtime` from the isolated repository, so it must be
installed there first, by building with `install` and `-am` as shown above.
If you set `SPARK_CONF_DIR` yourself, the files in it are carried over to these
test runs, and your `spark-defaults.conf` keeps its settings, except that the
script's `spark.jars.ivy` and `spark.jars.ivySettings` take precedence. Options
in a `MAVEN_ARGS` of your own still reach Maven, and an option given on the
command line still overrides the script's.

#### Running Python and R directly

`scripts/mvn-isolated.sh` is a shortcut for `scripts/isolated.sh mvn`, which runs
any command in the same isolation. Every Maven the command starts uses the
isolated repository (from Maven 3.9, which reads it from `MAVEN_ARGS`), and
every Spark session it starts, as the Python and R libraries do, resolves
`library-runtime` from it. This lets you run a single
test file, a script or an interactive session against the checkout's own build,
without a Maven run each time. Run the commands below from the root of the
checkout, because the paths in them are relative to it.

Prepare the checkout once, and again after any change to the Java code or to
the version:

```bash
scripts/mvn-isolated.sh install -pl lib/python,lib/R -am -DskipTests
```

This installs `library-runtime` into the isolated repository. For Python it also
generates `lib/python/pathling/_version.py`, which holds the version of
`library-runtime` to load. For R it generates `lib/R/DESCRIPTION` and copies the
test data into `lib/R/tests/testthat/testdata` from the test resources of
`library-api` and `encoders`, so prepare R again after changing those too. The
Python tests read that test data where it is. The R tests load the package from
source, so a change to the R code needs no rebuild. Build only `lib/python` or
only `lib/R` if you need only one of them.

Then run a single test file:

```bash
scripts/isolated.sh uv run --project lib/python pytest lib/python/tests/test_context_configuration.py
scripts/isolated.sh Rscript -e 'library(sparklyr); devtools::test("lib/R", filter = "udfs-member_of")'
```

Or evaluate an expression against the checkout's build, with the `pathling
fhirpath` command or with `PathlingContext.evaluate_fhirpath` in a script:

```bash
scripts/isolated.sh uv run --project lib/python pathling fhirpath patient.json -e "name.given.first()"
scripts/isolated.sh uv run --project lib/python python explore.py
```

Each run starts a Spark session, which takes several seconds, so evaluate several
expressions in one script rather than one command each. Before you push, run the
tests that cover your change. You do not need to run the full Python and R suites,
because CI runs them on every pull request that affects them.

## Server

The server module is a FHIR server implementation built on top of the core
libraries. It provides a FHIR-compliant API for querying and manipulating FHIR
data using Pathling's capabilities.

The `server` module is versioned independently and has its own
[CONTRIBUTING.md](server/CONTRIBUTING.md) with detailed build, test, and
deployment instructions.

## Admin UI

The `ui` module is a React-based administration interface for managing Pathling
FHIR servers. It is built and rolled into the server Docker image. The module
has its own [CONTRIBUTING.md](ui/CONTRIBUTING.md) with coding conventions,
testing guidelines, and build instructions.

## Benchmarks

The `benchmark` module contains JMH benchmarks. The
[Benchmark workflow](.github/workflows/benchmark.yml) is run manually with the
ID of a successful build, and runs `PathlingBenchmark` against that build's
JARs. It can instead be given the version of a release on Maven Central, in
which case the current `PathlingBenchmark` is built against that release, so
that releases are compared on the same workload.

GitHub-hosted runners differ in speed by more than a factor of two, which is
larger than most changes in performance. Every run therefore also benchmarks a
fixed reference release, set by `REFERENCE_VERSION` in the workflow, on the
same runner, and scores are reported as a multiple of the reference score. The
reference is 9.1.0, the earliest release in which every view in
`PathlingBenchmark` gives the same results as today. Changing it makes earlier
runs incomparable with later ones, so they would need to be run again. Releases
before 9.1.0 ignore the `repeat` clause of the `QuestionnaireResponseFlat`
view, so the workflow excludes the benchmarks of that view
(`-e QuestionnaireResponseFlat`) when it runs one of them.

`PathlingBenchmark` must compile against every release that is benchmarked,
from 8.0.0 onwards, so it can only use API that all of them have. Only classes
whose names start with `PathlingBenchmark` are built for a release.

Unless `publish` is unset, the workflow then publishes the results to the
`gh-pages` branch, under `benchmarks/data`:

- `runs/<workflow run ID>.json` - the JMH JSON output of the run.
- `runs/<workflow run ID>-reference.json` - the JMH JSON output of the
  reference release from the same run.
- `index.json` - every run, with the commit and version it benchmarked and a
  summary of its results. The version is the release, or for a build the
  version in its POM, such as `11.0.0-SNAPSHOT`. The page labels runs with it,
  naming a release by its tag, such as `v10.0.0`.

The [benchmarks page](https://pathling.csiro.au/benchmarks)
(`site/src/pages/benchmarks.js`) reads this data in the browser, so new runs
appear without rebuilding the site. The site deployment preserves
`benchmarks/data` when it replaces the contents of `gh-pages`. The page shows
each benchmark over time, the details of each run, and comparisons of two runs.
Comparisons use a two-sided Welch's t-test on the per-iteration scores divided
by the reference score, with a significance level of 0.05.

Above the individual benchmarks, the page shows an overall combined score and
one for each phase (`encode`, `decode`, `plan` and `execute`, taken from the
leading word of the method name). A combined score is the geometric mean of the
scores relative to the reference, and its error is propagated from the errors
of those scores assuming that they are independent. Only the benchmarks present
in every published run are combined, so adding a benchmark does not shift the
combined score. The scores are computed by the page
(`site/src/benchmarks/combined.js`), not stored with the results.

The timelines are annotated with releases and with changes that affected
performance, such as the switch to the ucumate UCUM library. Unlike the
results, the annotations are part of the site source, in
`site/src/benchmarks/annotations.json`, so a new annotation appears when the
site is next deployed. Each annotation has a `date` (an ISO 8601 time in UTC),
a `kind` (`release` or `change`), a short `label` shown on the charts, and an
optional `description` and `url`. Date a release by the commit of its tag, and
a change by its merge:

```bash
TZ=UTC git log -1 --date=format-local:%Y-%m-%dT%H:%M:%SZ --format=%cd 'v10.0.0^{commit}'
```

```json
{
    "date": "2025-10-27T21:20:04Z",
    "kind": "change",
    "label": "UCUM engine",
    "description": "Replaced Ucum-java with ucumate for UCUM unit conversion and comparison.",
    "url": "https://github.com/aehrc/pathling/pull/2511"
}
```

To publish a run by hand, for example to add a run whose artifact is still
available:

```bash
cd site
bun scripts/publishBenchmark.js --results benchmark-abc1234567.json \
  --reference-results benchmark-abc1234567-reference.json --reference 9.1.0 \
  --data-dir ../gh-pages/benchmarks/data --run-id <workflow run ID> \
  --commit <full commit SHA> --version <version> --date 2026-01-01T00:00:00Z
```

To preview the page locally, build the site, copy a data directory to
`site/target/site/benchmarks/data`, and run `bun run serve`. The tests for the
page's data handling and statistics run with `bun test` in the `site` directory.

## Coding conventions

### Comments

- All comments must use correct grammar and be written as complete sentences.
- Every comment, including single-line comments, must be terminated with a
  period.
- Comments should clearly explain the purpose or logic of the code they
  annotate.
- Avoid redundant comments that restate obvious code; focus on intent,
  rationale, or non-obvious behaviour.
- Update comments when code changes to keep them accurate and relevant.
- TODOs should not be present in code that is being submitted for review.
  If you have a task that you want to complete in the future, please create an
  issue for it.

### Java

Java code should conform to
the [Google Java Style Guide](https://google.github.io/styleguide/javaguide.html).
Use [google-java-format](https://github.com/google/google-java-format) to format
Java code.

In addition to the style guide, follow these project-specific conventions:

- Avoid the use of inner classes, records and enums - having each class defined
  in its own file is preferred and avoids any implicit dependencies on code
  within the enclosing scope.
- Use `final` for variables, parameters, and methods that should not change.
- Use logging frameworks instead of `System.out` or `System.err` for output.
- Write unit tests for all public methods and critical logic.
- Avoid hardcoding file paths, URLs, or credentials; use configuration files or
  environment variables.
- Use nullability annotations (`jakarta.annotation.Nonnull` and
  `jakarta.annotation.Nullable`) on method parameters, return values, and class
  or record fields.
- Ensure code is free of major bugs, vulnerabilities, and code smells as
  reported by SonarQube.

### Scala

- Use meaningful and descriptive names
  following [Scala conventions](https://docs.scala-lang.org/style/).
- Follow standard Scala naming conventions:
    - Classes and traits: PascalCase (e.g., `MyClass`)
    - Methods and variables: camelCase (e.g., `myVariable`, `calculateTotal`)
    - Constants: UPPER_SNAKE_CASE (e.g., `MAX_SIZE`)
- Prefer immutable data structures and functional programming patterns.
- Use `val` instead of `var` whenever possible.
- Leverage pattern matching instead of complex conditional statements.
- Use case classes for data containers.
- Handle errors with `Option`, `Either`, or `Try` instead of exceptions where
  appropriate.
- Use appropriate collection methods (`map`, `filter`, `fold`) instead of loops.
- Keep methods short and focused on a single responsibility.

### Python

- Follow [PEP 8](https://peps.python.org/pep-0008/) style guidelines.
- Use meaningful and descriptive names with snake_case convention.
- Use type hints for function parameters and return values.
- Use docstrings for all public functions, classes, and modules.
- Prefer list comprehensions over loops where appropriate.
- Use context managers (`with` statements) for resource management.
- Handle exceptions explicitly; avoid bare `except` clauses.
- Write unit tests using [pytest framework](https://pytest.org/).
- Keep imports organized: standard library, third-party, local imports.

### R

- Follow [tidyverse style guide](https://style.tidyverse.org/) conventions.
- Use snake_case for variable and function names.
- Use meaningful and descriptive names.
- Prefer vectorized operations over loops.
- Use the pipe operator (`%>%` or `|>`) for readable data transformations.
- Use appropriate data structures (data.frames, tibbles, lists).
- Document functions with roxygen2 comments.
- Use testthat for unit testing.
- Handle missing values (`NA`) appropriately.
- Use consistent indentation (2 spaces recommended).

### Formatting

This repository uses multiple code formatters:

- [Prettier](https://prettier.io/) for JavaScript/TypeScript code, JSON and YAML
- [Ruff](https://docs.astral.sh/ruff/) for Python code
- [google-java-format](https://github.com/google/google-java-format) for Java
  code
- [styler](https://styler.r-lib.org/) for R code
- [EditorConfig](https://editorconfig.org/) for all other languages

A pre-commit hook is provided in the `.githooks` directory that automatically
formats staged files before each commit. To enable it, configure git to use the
hooks directory:

```bash
git config core.hooksPath .githooks
```

This only needs to be run once per clone.

### Commit messages

Write commit messages that capture the **objective** of the change, not the
specific implementation details that can be obtained from the diff.

**Structure**:

```
<type>: <succinct description of the objective>

<optional body explaining the why and context>
```

**Types**:

- `fix:` - Bug fixes or resolving warnings/errors
- `feat:` - New features or enhancements
- `refactor:` - Code restructuring without changing behavior
- `docs:` - Documentation updates
- `test:` - Test-related changes
- `chore:` - Build, tooling, or dependency updates

**Guidelines**:

- Focus on **why** the change was needed and **what problem** it solves
- Avoid mentioning specific files, line numbers, or implementation details
- Keep the first line concise (under 72 characters when possible)
- Use the body to provide context if the objective isn't obvious

**Examples**:

Good:

```
fix: Suppress Mockito dynamic agent loading warnings in Java 21

Added JVM flag to suppress warnings about Mockito's inline mock maker
self-attaching. Updated documentation to record Maven test configuration.
```

Poor:

```
fix: Added -XX:+EnableDynamicAgentLoading to pom.xml line 637

Changed the argLine in maven-surefire-plugin configuration.
Updated CLAUDE.md with new section at lines 102-120.
```

### Versioning and branching

All versioning
follows [Semantic Versioning 2.0.0](https://semver.org/spec/v2.0.0.html).

**Note on major version increments**: In addition to the standard semantic
versioning rules, Pathling will increment the major version number when moving
to a new major version of Apache Spark. This is because Spark major version
changes introduce potential incompatibilities to the environment on which
Pathling is designed to run, affecting deployment, dependencies, and runtime
requirements.

Modules outside of the core list are versioned independently of the library
API, but should still follow the principles of Semantic Versioning based upon
their public, user-facing interfaces.

The branching strategy is very simple and is based on
[GitHub Flow](https://guides.github.com/introduction/flow/). There are no
long-lived branches, all changes are made via pull requests and will be the
subject of an issue branch that is created from and targeting `main`.

We aim to release on the third Tuesday of each month, unless an urgent
security update necessitates an earlier release. We use a short-lived
`release/`-prefixed branch to aggregate more than one PR into a new version.

The POM versions of the core modules should be on a SNAPSHOT version when
developing on a release branch. Successful builds of the release branch
will be published to the Maven Central repository as SNAPSHOT versions.

Maven POM versions on `main` are always release versions. Builds are always
verified to be green within CI before merging to main. Merging to main
automatically triggers publishing of artifacts and deployment of the software to
production environments such as the Pathling website and sandbox instance.

## Reporting issues

Issues can be used to:

- Report a defect
- Request a new feature or enhancement
- Ask a question

New issues will be automatically populated with a template that highlights the
information that needs to be submitted with an issue that describes a defect. If
the issue is not related to a defect, please just delete the template and
replace it with a detailed description of the problem you are trying to solve.

## Creating a pull request

Please communicate with us (preferably through creation of an issue) before
embarking on any significant work within a pull request. This will prevent
situations where people are working at cross-purposes.

Your branch should be named `issue/[GitHub issue #]`.

An issue should be closed once the pull request that resolves it has been merged
to `main` or to a `release/` branch. GitHub only closes linked issues
automatically when a pull request is merged to `main`, so issues resolved by a
merge to a release branch need to be closed manually.

## Protected test files

Some files are protected, and `.github/protected-paths.yml` lists them at three levels:

- **frozen** files are never changed by hand. The fhirpath.js conformance cases and resources are
  copied from the upstream project, and the `sql-on-fhir` submodule points at an upstream commit.
  To change how a conformance case is treated, add an exclusion to its `config.yaml` instead. An
  upstream sync is the only change to these files, and it is a pull request of its own.
- **ask-first** files, such as the exclusion baselines and the workflows, change only with a
  maintainer's agreement to the specific change, which should be reached before the work is done.
  The exception is an exclusion that a YAML suite reports as obsolete, with "Excluded test passed":
  remove it, or narrow it to the cases that still fail, and list the change in the pull request
  description.
- **review-at-merge** files, the existing Java tests, can change freely, but list any test you
  modify or delete in the pull request description.

A CI check reads the list from the base branch, fails a pull request that changes a frozen file,
and lists the ask-first and review-at-merge changes in its summary.

## Code of conduct

Before making a contribution, please read the
[code of conduct](CODE_OF_CONDUCT.md).
