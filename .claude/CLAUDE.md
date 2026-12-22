# Pathling

Two independently versioned projects in one repository:

- **The library** — root `pom.xml`. FHIR analytics on Apache Spark. Build order matters:
  `utilities → encoders → terminology → fhirpath → library-api → library-runtime`, with
  `fhir-schema` between `utilities` and `fhirpath`, `io` built on `fhir-schema` and bundled
  directly by `library-runtime`, and `lib/python` and `lib/R` wrapping `library-runtime`.
- **The server** — `server/pom.xml`. A FHIR server, **not** a child of the root POM. It depends on
  `library-runtime` as a published artifact, so library changes reach it only after
  `mvn install -pl library-runtime -am`.

Module descriptions and contribution conventions are in `CONTRIBUTING.md`,
`server/CONTRIBUTING.md`, and `ui/CONTRIBUTING.md`. Do not restate them here.

Version numbers move every release — read them with
`mvn help:evaluate -Dexpression=project.version -q -DforceStdout` rather than trusting any
document.

## Local checks

Before opening a pull request, all of these must pass on the commit you push:

1. Formatting and compilation.
2. The tests you changed, and those that cover your change.
3. The SQL on FHIR view tests, if you changed `fhirpath` or a module it depends on (`utilities`,
   `fhir-schema`, `encoders`, `io` or `terminology`):
   `mvn test -pl fhirpath -Dtest='au.csiro.pathling.views.**.*,AnsiSqlTypeParserTest'`.
4. The relevant Python or R tests, if you changed the wrappers or a Java class they call.

After that, before each push, repeat the checks that your new changes affect. If CI failed on a
test, reproduce the failure and see it pass locally first.

Do not run full suites locally; CI does that. The one exception, until CI runs the suites with ANSI
off (#3068): before opening the pull request, run the suites of the affected modules once with
`-Dpathling.test.ansiEnabled=false`. The affected modules are those you changed and those that
depend on them, out of `encoders`, `io`, `fhirpath` and `library-api`; the others ignore the
property.

To rebuild upstream modules first, use `mvn install -DskipTests -pl <module> -am`. Without
`-DskipTests`, `-am` runs their suites too.

## Gotchas

Build:

- **Format before compiling.** `spotless:check` runs ahead of compilation, so an unformatted file
  fails the build as an error, not a warning. `mvn spotless:apply -pl <module>`.
- **`cannot access java.util.List`** and similar nonsense errors from `-pl <module>` mean the
  upstream modules are stale, not that the code is broken. Rebuild them with `-am`. An IDE build
  running against the same tree can leave worse behind: classes compiled without Lombok, which pass
  `-am` and then fail at runtime with `Unresolved compilation problem: log cannot be resolved`. That
  one needs `clean`.
- **`sql-on-fhir/` is a git submodule.** It needs `git submodule update --init` before the
  SQL-on-FHIR compliance tests can run.

Tooling:

- **In a linked git worktree, run Maven through `scripts/mvn-isolated.sh`** in place of `mvn`, or
  its installs replace the SNAPSHOT artifacts every other checkout builds against.
- **Check Python and R changes with single direct runs, not Maven.** Prepare once, and again after
  a Java or version change: `scripts/mvn-isolated.sh install -pl lib/python,lib/R -am -DskipTests`.
  Then, from the checkout root, run one test file with
  `scripts/isolated.sh uv run --project lib/python pytest lib/python/tests/<file>`, or for R
  `scripts/isolated.sh Rscript -e 'library(sparklyr); devtools::test("lib/R", filter = "<name>")'`.
  Leave the full suites to CI. A bare `pytest` or `Rscript` silently uses another checkout's
  `library-runtime` and still passes. Both rules are explained under "Isolated builds" in
  CONTRIBUTING.md.

- **Specifications live under `specs/`**, tracked, one `<issue>-short-name` directory per spec,
  named by its GitHub issue, with `archive/` holding the implemented ones. Write specs there, not
  in an untracked directory, whatever a spec-writing skill defaults to. Each spec carries an
  `evidence/` subdirectory with the measurements its decisions rest on and runnable reproductions,
  because requirements that exist only because a measurement ruled out the obvious alternative
  cannot be revisited once the evidence is lost. `specs/README.md` documents the layout. This
  supersedes `openspec/`.
- **Behaviour is judged against the norms in `docs/`**: principles, ADRs, rulings and deviations,
  described in `docs/README.md`. Read it before deciding whether a departure from a rule is a
  defect or a deviation. Never record a departure as a deviation yourself: only the owner accepts
  one, and until then it is an issue labelled `bug` and `conformance`. After changing anything in
  `docs/`, run `python3 scripts/check-norms.py`.

Tests:

- **The YAML exclusion baseline polices itself.** Excluded conformance cases are still executed and
  asserted to fail in the recorded way. After implementing a feature,
  `Excluded test passed when expected outcome was error` is the expected, correct signal that an
  exclusion is now obsolete — not a test failure to work around. See the `pathling-yaml-exclusions`
  skill.
- **Two exclusion-config fields and one system property do nothing**: an exclude block's `glob` (so
  every block applies to every case file), a rule's `desc` matcher, and the `exclusionsOnly` system
  property. Do not rely on them. A rule's `disabled` flag, and the `disabledExclusions` property,
  do work.
- **Some files are protected.** Before changing a file, check `.github/protected-paths.yml`.
  **frozen**: never change them; use an exclusion instead, and ask the owner if that is not enough.
  **ask-first**: get the owner's approval for the specific change before editing, at planning time
  where there is a plan. The file states one exception, for exclusions the build shows to be
  obsolete. **review-at-merge**: change freely, and list the changes in the PR description. This
  applies to all work in this repository, including subagents and fix-ups, with or without a skill.
  CI fails a pull request that changes a frozen path. Never skip git hooks with `--no-verify`.

## FHIRPath work

The `fhirpath` module translates FHIRPath into Spark queries. Two facts shape most of the work:

- Every expression evaluates to a `Collection`, which must behave correctly for empty, singleton,
  and multi-item input. Empty propagates through most operations; singleton coercion errors on
  multi-item input rather than taking the first.
- Singular FHIR elements are **scalar** Spark columns and non-singular elements are **array**
  columns. Code correct on one can fail on the other, so both cardinalities need test coverage.

To see what an expression returns on this checkout's build, run it rather than reasoning about it:
`scripts/isolated.sh uv run --project lib/python pathling fhirpath <resource.json> -e "<expr>"`,
after the one-time preparation above. Each run starts a Spark session, so for several expressions
write one script that calls `PathlingContext.evaluate_fhirpath` for each.

Most new functions are a single `@FhirPathFunction` method on a class in
`fhirpath/.../function/provider/`, registered automatically via `MethodDefinedFunction.mapOf` in
`StaticFunctionRegistry`. Operators, the parser, the evaluation context, and the type system are a
different matter — changes there are inherited by every later feature.

Use these skills rather than duplicating their content here:

| Skill                      | For                                                                                                         |
| -------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `implement-pathling`       | Driving a FHIRPath issue to a PR (`/implement-pathling <issue>`)                                            |
| `fhirpath-spec`            | The FHIRPath spec and its FHIR bindings — the ground truth on semantics                                     |
| `cache-github-repo`        | Pin and locally cache a GitHub repo, e.g. the fhirpath.js reference implementation `fhirpath-spec` consults |
| `fhirpath`                 | Quick reference for writing expressions; defers to `fhirpath-spec` on semantics                             |
| `fhirpath-test-designer`   | Test matrices and the DSL test surface                                                                      |
| `pathling-yaml-exclusions` | The conformance exclusion baselines                                                                         |
| `pathling-fhirpath-review` | Correctness review of a FHIRPath change                                                                     |
| `fhir-search-spec`         | FHIR RESTful search parameters, prefixes, and modifiers                                                     |
| `sql-on-fhir`              | The SQL-on-FHIR view specification                                                                          |
| `spark-catalyst`           | Spark internals when touching column generation                                                             |

## Conventions

Write code that reads like the surrounding code: match its comment density, naming, and idiom.

Beyond `CONTRIBUTING.md`, two project-specific leanings:

- Prefer `Optional` and `Stream` composition over imperative null checks and loops, breaking a chain
  after three or four calls so it stays readable.
- Keep substantial logic in a dedicated `*Logic` class rather than inline in a function provider, as
  `ConversionFunctions` does with `ConversionLogic`.

A change that extends the FHIRPath framework itself needs its design reviewed before code exists.
The `implement-pathling` skill stops for that review when its design gate fires.
