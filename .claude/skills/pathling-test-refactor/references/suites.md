# Suites

Download a CI artifact with `gh run download <run-id> -n <artifact> -D $W/ci`.

## Every Maven suite

- **JaCoCo appends to an existing execution data file**, so a report after a second run still
  holds what the first covered and a comparison never shows a loss. Keep the `rm` below.
- **Report directories keep the reports of earlier runs**, which is why whole suite runs `clean`.
- `-Dtest` selects Surefire classes and `-Dit.test` Failsafe classes, comma-separated.
- Random order, for methods and for classes including `@Nested` ones:
  `'-Djunit.jupiter.testmethod.order.default=org.junit.jupiter.api.MethodOrderer$Random' '-Djunit.jupiter.testclass.order.default=org.junit.jupiter.api.ClassOrderer$Random' -Dsurefire.runOrder=random`.

## Core library modules

|                      |                                                                                           |
| -------------------- | ----------------------------------------------------------------------------------------- |
| CI artifact          | `reports-<module>`, holding a tar to extract                                              |
| Before the first run | `mvn install -DskipTests -pl <module> -am`                                                |
| Whole suite          | `rm -f */target/jacoco*.exec && mvn clean verify -pl <module>`                            |
| Selected classes     | `rm -f <module>/target/jacoco.exec && mvn test jacoco:report -pl <module> -Dtest=<Class>` |
| Coverage report      | `<module>/target/site/jacoco/jacoco.xml`                                                  |
| Test reports         | `<module>/target/surefire-reports`                                                        |

That report counts only the module's own classes. Its tests may be the only ones reaching some
lines of the modules it depends on. After the whole suite, generate that second coverage report:

```bash
mvn jacoco:report-aggregate -pl <module> -am
```

It is written to `<module>/target/site/jacoco-aggregate/jacoco.xml`. Keep it as
`jacoco-aggregate.xml`. `verify` alone writes that file empty, and the command also reads the
execution data of the modules depended on, hence the `rm` across all modules.

## Server

|                              |                                                                                                                                                |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| CI artifacts                 | `server-surefire-reports`, `server-coverage-reports`                                                                                           |
| Whole suite                  | `mvn clean verify -f server/pom.xml`                                                                                                           |
| Selected unit classes        | `rm -f server/target/jacoco*.exec && mvn test jacoco:report -f server/pom.xml -Dtest=<Class>`                                                  |
| Selected integration classes | `rm -f server/target/jacoco*.exec && mvn verify -f server/pom.xml -Dit.test=<Class> -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false` |
| Coverage report              | `server/target/site/jacoco/jacoco.xml`, unit and integration merged                                                                            |
| Test reports                 | `server/target/surefire-reports`, `server/target/failsafe-reports`                                                                             |

- Classes tagged `IntegrationTest` run under Failsafe, each in a new JVM with its own Spring
  context.
- The CI artifact has no Failsafe reports. Integration class times come from the job log, and
  their method times only from a local run.

## Python library

|                 |                                                       |
| --------------- | ----------------------------------------------------- |
| CI artifact     | `python-coverage-reports`                             |
| Whole suite     | `mvn install -pl lib/python`                          |
| Coverage report | `lib/python/target/coverage/coverage.xml`, lines only |

No test times are recorded. Set `PYTEST_ADDOPTS=--durations=30` to have pytest print the slowest.

## R library

`mvn install -pl lib/R`. No coverage is measured.

## Admin UI

|                  |                                                                          |
| ---------------- | ------------------------------------------------------------------------ |
| Unit tests       | `bun run test:coverage` in `ui`, which prints the time of each test file |
| Coverage report  | `ui/coverage/lcov.info`                                                  |
| End-to-end tests | `bun run test:e2e`, which measures no coverage                           |
