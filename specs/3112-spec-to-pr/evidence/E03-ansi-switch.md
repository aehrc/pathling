# E03: The ANSI-off switch and where it is used

- **Claim:** Tests run with ANSI on unless the JVM property `-Dpathling.test.ansiEnabled=false` is given. Test code in four modules reads it: `encoders`, `io`, `fhirpath`, `library-api`. No CI workflow passes it, so CI never runs with ANSI off. Nothing in `lib/python` or `lib/R` refers to it, and neither module's POM forwards it to pytest or `devtools::test`.
- **Status:** verified
- **Source:** `origin/issue/2884-sync` at `ea01f16c28`, 2026-12-08.
- **How to check:**
    - `git grep -l "pathling.test.ansiEnabled\|AnsiTestSupport" -- '*.java'` lists files in `encoders` (7), `fhirpath` (2), `io` (1), `library-api` (13).
    - `git grep -n ansiEnabled -- .github` returns nothing.
    - `git grep -n -i ansi -- lib/python lib/R` finds no reference to the setting.
    - The property reaches the forked test JVM: after `scripts/mvn-isolated.sh test -pl fhirpath -Dtest=ColumnTest -Dpathling.test.ansiEnabled=false`, the Surefire XML report lists `pathling.test.ansiEnabled` with value `false`.
- **Related:** issue #3068 (Run the core test suites with ANSI off in CI) is open and proposes an ANSI-off leg. It cites a defect that only the ANSI-off run exposed: a projection in `io` rebuilding a nullable struct, failing with `DATATYPE_MISMATCH.DATA_DIFF_TYPES`.
- **Does not show:** whether `utilities`, `fhir-schema`, `terminology` or `legacy-export` have ANSI-sensitive behaviour that their tests cannot vary. Whether the `encoders` switch has ever caught a defect.
