# Annotations are optional fast paths, chosen per schema

An annotation (a decimal's numeric value, a date's range bounds, a quantity's
canonical form) is a derived value stored with an element: in a primitive's
metadata group, or in a complex element's own structure. The engine computes
correctly when any or all annotations are absent, and uses one only as a fast
path. Whether to use it is decided from the schema at analysis time, never per
row. Each annotation kind is emitted by default and individually disableable.

Quantities carry two canonical annotations: the Parquet on FHIR specification's
own, at its fixed-point `DECIMAL(38,6)`, so that other consumers find it under
the specification's name; and immediately after it an exact one with the
canonicalised unit, because the fixed-point type makes quantities that differ by
orders of magnitude compare equal, which no engine can compare on. _Amended by
decision 137 (2026-10-26)_: quantities carry only the exact canonical
annotation, `__canonical_exact`. Nothing reads the specification's fixed-point
form, and because annotations are optional, leaving it out stays conformant.
Other consumers no longer find a canonical form under the specification's name.
_Amended by decision 149 (ticket 42)_: the exact canonical annotation is stored
as two flat fields, `__canonical_code` and `__canonical_value_exact`.

_Amended by #2893 (2026-12-01; the narrowing superseded on 2026-12-02 by
[ADR-0009](0009-system-decimal-eight-places-spark-arithmetic.md))_: a decimal's
numeric annotation, `__numeric`, is stored at the specification's
`DECIMAL(38,8)`, and the engine's System.Decimal is the same type, so the
engine reads a stored annotation unchanged and decodes unannotated text by the
same cast that computes the annotation. The fast path and the computation give
one eight-place value. The annotation rounds half away from zero, not half to
even as the specification does, so that it is a native cast; this is a
documented divergence (aehrc/parquet-on-fhir#17). The canonical quantity is
converted from the same eight-place value. The amendment as first written kept
System.Decimal at `DECIMAL(38,6)` and narrowed the stored value to six
fractional digits when reading it; ADR-0009 records why that was reversed.

## Consequences

- Data from any producer of the PoF layout, annotated or not, gives the same
  answers. The suite is run with every annotation disabled to prove it.
- The layout could ship before any annotation existed, and each kind lands
  independently.
- Every annotated operation has two implementations that must agree.
