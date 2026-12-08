# Full suites (T048)

Every run used `scripts/mvn-isolated.sh` in the `issue/2884-4` worktree at `07d2b985f1`. The commits after
it on the branch change only documentation and comments.

## Core libraries

`install -pl library-runtime -am`, once with ANSI on (the default) and once with
`-Dpathling.test.ansiEnabled=false`. Both gave BUILD SUCCESS, with the same counts and no failures:

| Module      | Tests | Skipped | Failures |
| ----------- | ----: | ------: | -------: |
| utilities   |    52 |       0 |        0 |
| encoders    |   118 |       0 |        0 |
| fhir-schema |   633 |       0 |        0 |
| io          |  1221 |       1 |        0 |
| terminology |   940 |       0 |        0 |
| fhirpath    |  8819 |     872 |        0 |
| library-api |   624 |       0 |        0 |

The `fhirpath` count includes the YAML conformance suites and the SQL on FHIR compliance suite.

No suite takes a primitive-metadata option: the tests cover primitive metadata stored and not stored
within themselves.

## Python and R

- **Python**: 744 passed. `tests/cli/test_session.py::test_verbose_mode_surfaces_pathling_info_logging`
  failed locally, its stderr holding only the JDK incubator warning, and was deselected for the rerun. It
  is a CLI logging test unrelated to #2884, and CI's Python job passes it. The isolated Spark
  configuration directory is the probable cause, which is not confirmed.
- **R**: 489 passed, no failures.

## Server

Not built: it depends on library 10.0.0, so its uses of `DatasetSource.dataset` are checked when it moves
to this release.
