# Quickstart: validating the decimal annotation

Run Maven through `scripts/mvn-isolated.sh` in a linked worktree, after
`scripts/mvn-isolated.sh spotless:apply -pl <modules>`, and always with `-am`.

Revised 2026-12-02 for ADR-0009: System.Decimal is `DECIMAL(38,8)`.

## 1. The rounding rule and its mirror

```bash
scripts/mvn-isolated.sh test -pl fhir-schema -am -Dtest='DecimalNumericKindTest,QuantityCanonicalKindTest' -Dsurefire.failIfNoSpecifiedTests=false
```

Expect every corpus case to agree three ways: Spark's plan, the `BigDecimal` mirror and the
independent reference. Spot values: `1.123456785` → annotation and System.Decimal `1.12345679`;
`0.123456495` → `0.12345650` (rounded once); 31 integer digits → null; `1.234567891 mg` → canonical
value 123456789, scale 11.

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
disabled, and `toDecimal()` of `'0.123456495'` to give `0.12345650`. For a stored `1.0000001 g`:
`valueQuantity = 1 'g'` and `valueQuantity.toQuantity() = 1 'g'` are false,
`valueQuantity.toQuantity() = valueQuantity` is true, and
`'1.0000001 \'g\''.toQuantity().toQuantity('mg') = 1000.0001 'mg'` is true.

## 3a. Arithmetic precision

```bash
scripts/mvn-isolated.sh test -pl fhirpath -am -Dtest='DecimalArithmeticPrecisionTest' -Dsurefire.failIfNoSpecifiedTests=false
```

Expect each operator's result to be System.Decimal, with the digits Spark keeps: for `x =
1.00000001`, `x + 0` is `1.00000000`; for `x = 1.12345679`, `x * 1` is `1.12345700` and `x / 2` is
`0.56172800`, as the integer is converted to System.Decimal first. The class name is the one the arithmetic phase of `tasks.md` gives it.

## 4. Nothing else moved

```bash
scripts/mvn-isolated.sh install -pl library-runtime -am
```

Expect the full core build to pass, with no conformance exclusion added other than the eight-place
arithmetic block that names #3050, and no `Excluded test passed` failure. Then run the Python and R
tests with `scripts/mvn-isolated.sh install -pl lib/python,lib/R -am`.

## 5. Documents

Check that the storage-layout contract, the engine-semantics contract, `specs/001-parquet-on-fhir`
FR-002, FR-035 and FR-059, `data-model.md`, the site's schema and FHIRPath pages and ADR 0003 name
`DECIMAL(38,8)` for the annotation and for System.Decimal, the half-up divergence and the precision
of arithmetic, and that none names `DECIMAL(38,6)` as either type:

```bash
grep -rn "38, *6" site/docs docs/adr specs/001-parquet-on-fhir/spec.md \
  specs/001-parquet-on-fhir/data-model.md specs/001-parquet-on-fhir/contracts \
  | grep -i "numeric\|annotation\|system.decimal"
```

Expect no line giving `DECIMAL(38,6)` as the annotation's or System.Decimal's current type: the
remaining lines name the type either had before this change. The evidence records, issues
and dated design documents under `specs/001-parquet-on-fhir/` are history and are not checked; the
two design documents carry a note pointing here.
