# Quickstart: validating the decimal annotation

Run Maven through `scripts/mvn-isolated.sh` in a linked worktree.

## 1. The rounding rule and its mirror

```bash
scripts/mvn-isolated.sh test -pl fhir-schema -am -Dtest='DecimalNumericKindTest,QuantityCanonicalKindTest' -Dsurefire.failIfNoSpecifiedTests=false
```

Expect every corpus case to agree three ways: Spark's plan, the `BigDecimal` mirror and the
independent reference. Spot values: `1.123456785` → annotation `1.12345679`; `0.123456495` →
System.Decimal `0.123457`; 31 integer digits → null; `1.234567891 mg` → canonical value 123456789,
scale 11.

## 2. Written tables comply

```bash
scripts/mvn-isolated.sh test -pl io -am -Dtest='DecimalTransformTest,DefinedSchemaReadTest' -Dsurefire.failIfNoSpecifiedTests=false
```

Expect `__numeric` at `DECIMAL(38,8)` on a decimal element, on a quantity's `_value`, and in a
defined schema.

## 3. Every read path agrees

```bash
scripts/mvn-isolated.sh test -pl fhirpath -am -Dtest='AnnotatedTypesParityTest,StoredNumericAnnotationTest,QuantityNumericAnnotationTest,ConversionFunctionsDslTest,NumericQuantityCanonicalTest,SearchValueSystemDecimalTest,UcumQuantityRangeSearchTest' -Dsurefire.failIfNoSpecifiedTests=false
```

Expect identical results over annotated data, unannotated data and data with the numeric annotation
disabled, `toDecimal()` of `'0.123456495'` to give `0.123457`, and a search for
`1.234567891||mg` to match the stored `0.00123456789 g`.

## 4. Nothing else moved

```bash
scripts/mvn-isolated.sh install -pl library-runtime -am
```

Expect the full core build to pass, with no conformance exclusion added and no
`Excluded test passed` failure. Arithmetic results are unchanged.

## 5. Documents

Check that the storage-layout contract, the engine-semantics contract, `specs/001-parquet-on-fhir`
FR-002, FR-035 and FR-059, `data-model.md`, the site's schema page and ADR 0003 name `DECIMAL(38,8)`
for the annotation and the half-up divergence, and that none names `DECIMAL(38,6)` as its type:

```bash
grep -rn "38, *6" site/docs docs/adr specs/001-parquet-on-fhir/spec.md \
  specs/001-parquet-on-fhir/data-model.md specs/001-parquet-on-fhir/contracts \
  | grep -i "numeric\|annotation"
```

Expect no line giving `DECIMAL(38,6)` as the annotation's type: the remaining lines name
System.Decimal, or the type the annotation had before this change. The evidence records, issues
and dated design documents under `specs/001-parquet-on-fhir/` are history and are not checked; the
two design documents carry a note pointing here.
