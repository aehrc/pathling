# E12: Which paths hold protected expectations

- **Claim:** The protected expectations of H2 live under `fhirpath/src/test/resources/fhirpath-js/`, `fhirpath/src/test/resources/fhirpath-ptl/`, `fhirpath/src/test/resources/viewTests/`, `fhirpath/src/test/java/`, and the `sql-on-fhir` submodule pointer.
- **Status:** assumed
- **Basis:** directory names on `origin/issue/2884-sync`, and the wording of the rule in E05. Each of the first two directories has a `config.yaml` holding the exclusions for a YAML conformance corpus. A ticket of an earlier spec (`specs/001-parquet-on-fhir/issues/53-system-coding-without-id.md`) also listed a `library-api` test and Python and R tests as protected expectations for that ticket.
- **Does not show:** the owner's own list. Whether "FHIRPath-layer" means every test under `fhirpath/src/test/java/` or only the DSL tests.
