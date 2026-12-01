# The full Python and R build, and the quickstart scenarios

Taken for T055 and T056 of [tasks.md](../tasks.md) (FR-020, SC-006) on 2026-11-30, at
`cf189c9a0119e69f97f88fe47ff65333fe5d14a4` (`issue/2881`), with Java 21.0.3, R 4.3.3 and the
build's own Spark 4.1.0 on an 11-processor arm64 Mac.

## T055: every existing test passes

The first run, from the root of the checkout:

```bash
scripts/mvn-isolated.sh install -pl lib/python,lib/R -am
```

It took 28:04 min. Every Java module passed. Python stopped at its only failure (`pytest -x`),
`tests/cli/test_session.py::test_verbose_mode_surfaces_pathling_info_logging`, so R was skipped.
The failure came from the machine, not the change: the shell's `SPARK_CONF_DIR` held a
`log4j2.xml` whose console appender writes to `SYSTEM_OUT`, and `mvn-isolated.sh` carries that
file over to the test runs. The probe's INFO record went to stdout, while the test looks for it in
stderr. Without that file, the test passed on its own.

The second run left out `SPARK_CONF_DIR`, used the modules installed by the first run, and was
limited to two forks because another build was running:

```bash
env -u SPARK_CONF_DIR scripts/mvn-isolated.sh install -pl lib/python,lib/R \
  -Dpathling.testForkCount=2
```

It ended in `BUILD SUCCESS` after 15:55 min. Python: `692 passed in 607.03s`. R:
`[ FAIL 0 | WARN 0 | SKIP 0 | PASS 492 ]`, so the sparklyr gateway started.

## T056: the quickstart scenarios

Scenarios 1 to 3 are run by [quickstart-probe.py](quickstart-probe.py), which uses the test data
and fixtures of `lib/python/tests`. Scenario 4 is the test
`test_schemas_round_trip_through_a_file_into_every_source` of `lib/python/tests/test_defined_schemas.py`,
which passed in the second run above for every source, including bulk.

- **1.** A Delta lake of Patient and Condition was written with a schema set narrower than the
  data (the first four top-level fields of each type). Its schemas were saved with
  `write_schemas`, read back with `read_schemas`, and used to read the full NDJSON data, which was
  merged into the lake. The lake's schema set was the same after the merge by `same_schema_set`
  (9 Patients, 71 Conditions).
- **2.** Kafka is not available locally, so a file stream stood in for it: a `readStream.text`
  source with one bundle per line, one file per micro-batch, over the 10 bundles of the test data.
  It was encoded with `encode_bundle(..., schema=...)` and written in `foreachBatch` through a
  Pathling sink, merged into Delta and appended to Parquet, with an available-now trigger. The
  query ran 10 micro-batches, and both locations read back through Pathling with all 10 Patients.
- **3.** `encode(stream, "Patient")` without a schema was refused with: "Encoding a streaming
  dataset needs a schema: resources are otherwise stored with a schema inferred from the data,
  which a stream cannot provide. Pass a schema, for example one taken from an existing table's
  schemas(), or encode each batch within foreachBatch instead."

The probe ran in 61 s with `3 passed`.

## Reproduction

After the second run above, copy `conftest.py`, `schema_equality.py`, `mockserver.py` and the
probe (as `test_quickstart.py`) into a `tests` directory of a scratch directory, set
`LIB_API_DIR` in the copied `conftest.py` to the checkout's `library-api`, and from the scratch
directory run, with `$W` the checkout:

```bash
SPARK_CONF_DIR=<a directory with only the spark.jars.ivy settings of .private/mvn-isolated/spark-conf> \
  PYTHONPATH=$W/lib/python:. $W/lib/python/.venv/bin/python -m pytest -v -s \
  tests/test_quickstart.py
```
