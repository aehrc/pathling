# Contract: Engine semantics

What FHIRPath evaluation guarantees over the new layout. Everything here is
additional to the FHIRPath specification and its FHIR bindings, which are
unchanged.

## Absent elements

An element the FHIR definitions describe but the stored schema does not carry
evaluates to an **empty collection**. It is not an error: the definitions
describe it, this dataset does not populate it.

An element the definitions do not describe remains an **error**. That distinction
is the point of deriving schemas from definitions: "in the definitions but not in
this schema" means absent from the data, and "not in the definitions" is a
modelling error.

Selecting a choice variant absent from the schema yields empty. Where only one
variant was ever populated, selecting another by type returns empty rather than
failing.

Combining an absent element with a populated one succeeds. Union, combination,
conditional selection and comparison all work across the two.

### When absence is decided, and how it is represented

Presence is decided from the **resolved input schema**, not when the expression is
built. An expression is still converted to a column with no reference to any
dataset, and the resulting column is valid over every schema that conforms to the
definitions — fitted or dense, written by Pathling or by any other conformant
writer. Applied to two datasets holding the same resources under different
schemas, one column gives equal results.

An absent element is a null typed by one principle: **the definitions' type where
that type is unambiguous, the bottom type where a concrete shape would
over-constrain later combination.**

| Absent element      | Type                             |
| ------------------- | -------------------------------- |
| Singular primitive  | the type the definitions give it |
| Repeating primitive | an array of that type            |
| Singular complex    | the bottom type                  |
| Repeating complex   | an array of the bottom type      |

A concrete minimal structure is _not_ used for complex elements. It looks
harmless and is not: only the bottom type widens against an arbitrary structure,
so a minimal structure fails the moment an absent complex element has to be
combined with a populated one.

## Cardinality

Singular elements are scalar columns, repeating elements are array columns, and
this follows the definitions rather than the data. A repeating element that
happens to carry one value in every row is still an array, in both schema modes.

Empty propagates through most operations. Singleton coercion errors on
multi-item input rather than taking the first.

## Annotations

Annotations are optional in the specification, so a conformant file may carry
none. **The engine computes from the annotated element when an annotation is
absent**, and uses the annotation only as a fast path when present.

This is not a hypothetical case. The layout ships annotation-free at the flip and
each kind lands afterwards in M5, so for that period the computed path is the
only path, and every statement below about an annotation being present describes
M5 onward.

An engine that required annotations could read only files Pathling itself wrote,
which would defeat adopting the format. The full test suite therefore passes over
files written with every annotation disabled.

Which path is taken is decided from the schema, not per row, so the choice is
made at planning time.

## Result types

| Result                                                  | Type behaviour                                                                                 |
| ------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| Primitive, element present                              | The Spark type for its FHIR type.                                                              |
| Primitive, element absent from the schema               | The same type, with a null value.                                                              |
| Complex, element present                                | Reflects the stored schema, which is fitted to the data.                                       |
| `System.Quantity`, built by the engine                  | One fixed shape, whatever produced it (see [Quantities](#quantities)).                         |
| `System.Coding`, built by the engine                    | One fixed shape, whatever produced it (see [Coding and terminology](#coding-and-terminology)). |
| Complex, element absent                                 | The bottom type, which never reaches a view column.                                            |
| View column declaring a FHIR type                       | That type, present or absent.                                                                  |
| View column declaring no type, primitive element absent | The definitions' type for the element.                                                         |
| Search filter                                           | Boolean, always.                                                                               |
| Single-resource evaluation                              | Materialised values with FHIRPath type names; no Spark type is exposed.                        |

So no untyped column reaches a caller for an absent primitive, and the type a
caller sees does not depend on whether the dataset happens to populate the
element. A view column that declares no type over an absent element therefore
succeeds, where an earlier draft of this design had it fail.

Deriving an output type still fails, with a message naming the column, its path
and the remedy, for a column that genuinely carries no type information. An
element absent from the schema is no longer such a column.

## Decimals

Stored as text and computed at the documented cap, the engine's System.Decimal,
`DECIMAL(38,8)`: eight fractional digits and 30 integer digits (FR-035,
[ADR-0009](../../../docs/adr/0009-system-decimal-eight-places-spark-arithmetic.md),
"System.Decimal holds eight fractional digits; arithmetic follows Spark"). It
was `DECIMAL(32,6)` before ticket 41 and `DECIMAL(38,6)` before #2893,
"Consider 8 fractional digits for System.Decimal". System.Decimal is the type of
the stored `numeric` annotation, so a decimal has one value: stored values,
decoded text, literals, comparison and equality, ordering and canonical
quantities all use it.

Every conversion of a decimal's text to a System.Decimal is the cast that
computes the annotation: the text rounded half-up to eight fractional digits,
once, or null where the rounded value has more than 30 integer digits (see the
storage-layout contract). This holds for a stored decimal read from its
annotation or decoded from its text, for `toDecimal()` and the other
conversions of a string, for a quantity parsed from text, and for the values of
search parameters, so annotated and unannotated data give the same result:
`0.123456495` gives `0.12345650`. A number that is not text, such as an integer
or a computed decimal, is cast to the System.Decimal with a safe cast. A
decimal literal allows at most eight fractional digits and 30 integer digits,
and one beyond either limit is an error when the expression is built, as is a
quantity literal of `1e30` or more. Any other value of `1e30` or more, stored,
decoded or computed, is null, and the decimal is empty. An annotation stored at
another decimal type is cast to the System.Decimal, but results over such data
are not supported.

**Known deviation: the precision of arithmetic.** FHIRPath asks for eight
fractional digits from arithmetic. The engine uses Spark's own decimal
operators, with `spark.sql.decimalOperations.allowPrecisionLoss` at its default,
and casts each result back to System.Decimal. Spark keeps at least six
fractional digits where a result would need more than 38 digits, so with
operands at `DECIMAL(38,8)` an operator keeps fewer than eight, rounded half
away from zero. A decimal literal, a computed decimal and a stored decimal are
all `DECIMAL(38,8)`, and an integer operand of decimal arithmetic is converted
to System.Decimal first, as FHIRPath's implicit conversion requires, so each
operator keeps one precision whatever its operands:

| Operator          | Fractional digits kept | Example, `x = 1.12345678`   |
| ----------------- | ---------------------- | --------------------------- |
| `+`, `-`          | 7                      | `x + 0.7` is `1.82345680`   |
| `*`               | 6                      | `x * 2` is `2.24691400`     |
| `/`               | 6                      | `x / 2` is `0.56172800`     |
| `mod`             | 8                      | `x mod 0.7` is `0.42345678` |
| Integer / Integer | 8                      | `1 / 3` is `0.33333333`     |

Integer division keeps eight places because only its numerator is converted to
System.Decimal (owner, 2026-12-02). Every result is System.Decimal, and one of
`1e30` or more is empty. So `x + 0 = x` and `x * 1 = x` are false where `x` has
a nonzero seventh or eighth fractional digit. The FHIRPath conformance cases
that need eight-place arithmetic are excluded in one block, and
[#3050](https://github.com/aehrc/pathling/issues/3050), "Make FHIRPath decimal
arithmetic exact at eight fractional digits", removes the deviation. Unary minus
on a value with more than 34 significant digits loses digits, because Spark
negates a decimal in its DECIMAL128 context; this predates System.Decimal at
eight places.

The result of a unit conversion is rounded once, to eight fractional digits.

The stored text is not the source's lexical form (decision 68). Ingest reads a
number with standard JSON inference, which yields a double, and stores its
text; a value beyond a double's precision is therefore stored at a double's
precision rather than exactly. Computation is unaffected — it reads the
annotation, or decodes the text through the same cast — so what changed is how
much precision reaches storage, not how much survives a calculation.

`sum()`, `avg()`, `round()` and `truncate()` are not implemented, nor is
arithmetic on quantities. Whoever adds one follows the rule for decimal
arithmetic (FR-014 of `specs/archive/2893-decimal-annotation-scale/spec.md`,
ADR-0009): compute with Spark's own decimal operators, cast the result back to
System.Decimal with a safe cast, and pin and document the fractional digits the
operation keeps.

## Quantities

A quantity read from the data keeps the fitted shape of the data it came from,
with its extensions. A `System.Quantity` — one the engine builds itself, such as
a literal, a number promoted to a quantity, the result of `toQuantity()`, or a
stored quantity combined with one of these — has the fields its literal can set,
whatever produced it (FR-059, decision 150):

| Field    | Type          | Holds                                                                                                                                                                   |
| -------- | ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `value`  | decimal(38,8) | The value as the engine's System.Decimal. A stored quantity's value is its `_value.__numeric`, or else its text decoded by the same cast that computes that annotation. |
| `unit`   | string        | The unit as written, such as `days` in `4 days`. The exact-unit match reads it.                                                                                         |
| `code`   | string        | The unit's code, such as `day`.                                                                                                                                         |
| `system` | string        | The system of the unit's code. A literal implies it: a quoted unit is UCUM, a calendar keyword is a calendar duration, and no unit is UCUM `'1'`.                       |

There is no `id`, no `comparator` and no `_value` group. A stored quantity with a
comparator has no System form, and converting it gives empty. A System quantity
has no extensions, and no field identifier, so an engine-built quantity never
looks like a previous-layout one.

Inside the engine, a System quantity also carries its canonical form as two flat
annotations beside these fields (decision 152), `__canonical_code` and
`__canonical_value_exact`, where they are available without computing: copied
from a stored quantity whose schema carries them, or constants for a literal.
Otherwise they are computed where a comparison reads them, by the quantity kind
that ingest stores them with (decision 135), from the most exact source: the
stored text, rounded to the eight places of the numeric annotation, for a stored
quantity; the literal's value for a literal; and the System.Decimal value for
arithmetic or a quantity converted before it is compared. All of these are the
same eight-place value (#2893, ADR-0009), so a carried and a computed canonical
form agree. A quantity literal of `1e30` or more is an error when the
expression is built.

**The canonical annotations do not leave the engine (owner, 2026-11-10).** A
`System.Quantity` returned to a caller as a column has only the four fields
above. This reverses the owner decision of 2026-10-26, which kept the annotation
on a returned quantity, and is marked for review in ticket 40. A stored quantity
returned in its fitted shape keeps the annotations it is stored with. JSON and
XML egress leave out every `__` field, and so does the rendering of a
single-resource evaluation. The annotation switches govern only what ingest
stores (decision 135, part 1), so they do not change this shape. The shape of
SQL output is specified by ticket 40.

**Built by ticket 50 (2026-11-11).** The shape above, its lazy canonical
annotations and the four-field return replace the interim shape of ticket 42,
in which a `System.Quantity` carried `id`, `value` as text, `_value` and
`comparator` beside its canonical annotations, always filled. Every computation
on a quantity works on its System.Decimal value, its `value` at
`DECIMAL(38,8)` (decision 153, owner, 2026-11-12, at the scale of ADR-0009), and
`toQuantity(unit)` converts that value, rounding the result once, to eight
fractional digits. A quantity is compared by its canonical form, which is
converted from the same value, the value of its numeric annotation, whether
stored by ingest or computed where it is read. A search value of a quantity
search parameter is canonicalised the same way. A stored quantity converted to a
System quantity, by `toQuantity()`, a union or `distinct()`, carries the stored
canonical form where its schema has it, and that form is the one computed from
its value, so the result is the same over annotated and unannotated data. So for
a stored `1.0000001 g`, `valueQuantity = 1 'g'` and
`valueQuantity.toQuantity() = 1 'g'` are false,
`valueQuantity.toQuantity() = valueQuantity` is true, and
`(valueQuantity | 1 'g').count()` is 2. Only `toString()` gives the stored
text. A stored value outside the System.Decimal's range is not
available, so the quantity is not compared or converted, and its `toString()` is
empty. A
`System.Quantity` parsed from a string by `toQuantity()` carries its canonical
annotations, computed from its value at eight fractional digits as a literal's
are, so that it is canonicalised as a literal of the same text is (#2893, owner,
2026-12-02). Any other `System.Quantity` a function builds from anything but a
stored quantity, such as `toQuantity(unit)` or `toQuantity()` of a number,
carries no canonical annotations (rule A).

Comparison across units uses the canonical annotations when present and
computes the canonicalisation when not. Their precision preserves magnitude, so
quantities differing by orders of magnitude do not compare equal. The
specification's fixed-scale canonical value, whose fixed scale loses that
magnitude, is neither stored nor carried (decision 137).

## Coding and terminology

Coding-valued structures are decoded **by field name**, resolved once per schema
rather than per row. Fields absent from a narrower structure decode as null. A
structure carrying no recognisable field is rejected with an error naming the
expected and the actual fields.

Terminology operations work on a Coding column narrower than the canonical
layout, since a fitted schema commonly carries only the fields the data
populates.

A Coding read from the data keeps the fitted shape of the data it came from,
with its extensions. A `System.Coding` — one the engine builds itself, such as a
Coding literal, the result of a terminology function such as `translate()` or
`property()`, or the Coding a quantity's coded unit is taken as — has one fixed,
complete shape, whatever produced it (FR-059):

| Field          | Type    | Holds                                                  |
| -------------- | ------- | ------------------------------------------------------ |
| `id`           | string  | The element id, null unless the source Coding had one. |
| `system`       | string  | The code system.                                       |
| `version`      | string  | The version of the code system.                        |
| `code`         | string  | The code.                                              |
| `display`      | string  | The display text.                                      |
| `userSelected` | boolean | Whether the Coding was chosen directly by the user.    |

These are the elements of a FHIR Coding other than `extension`, in definition
order, and every one is present. A System Coding has no extensions and no field
identifier: it no longer carries the previous layout's `_fid`, so an
engine-built Coding never looks like a previous-layout one. Telling
`System.Coding` apart from `FHIR.Coding` in the type system is
[#2804](https://github.com/aehrc/pathling/issues/2804); until then, a stored
Coding combined with an engine-built one is reconciled with it by name and keeps
its extensions (decision 79's addendum).

## References

`resolve()` returns the referenced resources, joined by resource key computed
from the conformant identifier elements. It does not depend on a stored
versioned-key column. If a precomputed key proves necessary for join
performance, it returns as an annotation, and the engine still works without it.

An unresolvable reference, a reference to a resource type absent from the data,
and an absent reference all yield empty rather than raising.

## Primitive ids and extensions

Navigable, for the first time. A primitive element's id and extensions resolve
from the metadata group stored beside it, and yield empty where the source
carried neither.

**Delivered in M5, not at the flip.** Neither the writing nor the reading lands
with the layout switch: the previous layout cannot represent this content and the
engine cannot navigate it today, so deferring both regresses nothing. Until then
the metadata group is not written, and the content it would carry is an
exception to the round-trip guarantee (FR-016), dropped silently.

## Combining collections whose shapes differ

Two collections of the same FHIR type reached by different paths — `Patient.name`
and `Patient.contact.name`, say — have the same FHIR type but, under a fitted
schema, different SQL shapes, because the data populates different elements in
each place. Every operation that needs both sides to share a type reconciles them
first: `combine`, `|`, equality and comparison of complex values, conditional
selection, and membership.

Reconciliation projects each side **by name** into the merged type, which is the
recursive field-wise union of the input types. Fields a side lacks become null.
The result holds every element of both sides and can be traversed exactly as
either side could.

Reconciliation is never a cast. A struct cast of differing arity is refused, but a
cast between structures of equal arity **reorders fields positionally and ignores
their names**, which would compare or combine the wrong fields with no error at
all. This is the same class of defect as positional Coding decoding.

The FHIR-type promotion that already exists — integer to decimal, for instance —
is unchanged and remains a separate, definition-driven step. Shape reconciliation
happens after it.

## Canonical field order

Wherever a structure type is produced — schema derivation, the merge of two
element types, the merge of divergent file schemas, reconciliation — fields
appear in **definition order**, restricted to those present.

This is load-bearing, not cosmetic. Field order is part of a structure's type, so
two orderings of the same fields have no common type and cannot be combined. Worse,
they _can_ be compared: structure equality coerces positionally and ignores field
names, so two values whose schemas order fields differently compare equal when
they are not. Canonical order makes that unreachable within Pathling. Data written
elsewhere may still be ordered differently, which is why reconciliation projects
by name rather than trusting the order it is given.

## Constraint: how unnesting is implemented

Unnesting a repeating element **must** operate on whole elements, and must never
be reshaped so that the read is reduced to a single leaf of the element.

This is not a style preference. Where files within a table differ — the steady
state once schemas are fitted to data — a read reduced to a leaf that some file
lacks returns _no rows at all_ for that file's resources, silently, because the
array's shape is reconstructed from the repetition levels of the leaves actually
read. Whole-element access keeps those levels available.

The engine satisfies this today. It is pinned by a regression test over a
fixture whose files deliberately disagree, so a future optimisation that pushes
leaf selection into the read fails the build rather than silently losing
clinical data.
