---
sidebar_position: 1
description: Pathling implements FHIRPath functionality to aid in querying and constructing views over FHIR data.
---

# FHIRPath

Pathling leverages the [FHIRPath](https://hl7.org/fhirpath/)
language in order to abstract away some of the complexity of navigating and
interacting with FHIR data structures.

Pathling implements the FHIRPath subset within
the [Sharable View Definition](https://sql-on-fhir.org/ig/latest/StructureDefinition-ShareableViewDefinition.html#required-fhirpath-expressionsfunctions)
profile of
the [SQL on FHIR view definition](https://sql-on-fhir.org/ig/latest/StructureDefinition-ViewDefinition.html),
plus additional terminology and utility functions.

## Supported language features

### Path navigation

Pathling supports standard
FHIRPath [path navigation](https://hl7.org/fhirpath/#path-selection) using dot
notation:

```
Patient.name.given
Observation.code.coding.system
```

Array indexing is supported using bracket notation:

```
Patient.name[0].given
```

The `$this` special variable is supported for referring to the current context
within expressions.

An element with a choice of types, such as `Observation.value[x]`, must be
narrowed to one type with `ofType()` before navigating further.
`Observation.value.ofType(Quantity).unit` is valid, and
`Observation.value.unit` is an error.

### Literals

Pathling supports the
following [literal types](https://hl7.org/fhirpath/#literals):

| Type     | Syntax                     | Examples               |
| -------- | -------------------------- | ---------------------- |
| Boolean  | `true`, `false`            | `active = true`        |
| String   | Single quotes with escapes | `'hello'`, `'it\'s'`   |
| Integer  | Whole numbers              | `123`, `-45`           |
| Decimal  | Numbers with decimal point | `3.14`, `-0.5`         |
| Date     | `@` prefix, ISO 8601       | `@2023-01-15`          |
| DateTime | `@` prefix, ISO 8601       | `@2023-01-15T14:30:00` |
| Time     | `@T` prefix                | `@T14:30:00`           |
| Quantity | Number with unit           | `10 'mg'`, `4 days`    |
| Empty    | `{}`                       | `{}`                   |

### Environment variables

Pathling supports the following environment variables:

| Variable            | Value                                            |
| ------------------- | ------------------------------------------------ |
| `%context`          | The input of the expression                      |
| `%resource`         | The resource that contains the input             |
| `%rootResource`     | The same as `%resource`                          |
| `%ucum`             | `http://unitsofmeasure.org`                      |
| `%loinc`            | `http://loinc.org`                               |
| `%sct`              | `http://snomed.info/sct`                         |
| `` %`vs-[name]` ``  | `http://hl7.org/fhir/ValueSet/[name]`            |
| `` %`ext-[name]` `` | `http://hl7.org/fhir/StructureDefinition/[name]` |

A name that contains a hyphen must be quoted, as in
`` %`vs-administrative-gender` `` or `%'vs-administrative-gender'`.
`%factory`, `%terminologies` and `%server` are not supported and raise an error.

Views can define further variables with
[constants](../libraries/running-queries.md#constants-and-filters) and provide
[`%rowIndex`](../libraries/running-queries.md#row-index), and
[single resource evaluation](../libraries/fhirpath.md#single-resource-evaluation)
accepts variables.

### Operators

See [Operators](https://hl7.org/fhirpath/#operators) in the FHIRPath
specification for detailed semantics.

#### Comparison operators

| Operator | Description              |
| -------- | ------------------------ |
| `=`      | Equality                 |
| `!=`     | Inequality               |
| `<`      | Less than                |
| `<=`     | Less than or equal to    |
| `>`      | Greater than             |
| `>=`     | Greater than or equal to |

A [Quantity](https://hl7.org/fhir/R4/datatypes.html#Quantity) that carries a
`comparator` records a bound rather than a known value, so comparing it with a
single value returns an empty result. For example, if `Observation.value` is
`<5 mg`, then `Observation.value.ofType(Quantity) = 5 'mg'` and
`Observation.value.ofType(Quantity) < 6 'mg'` are both empty. Such a quantity
is never equal to another value, so collections that contain one are not
equal, it is not removed as a duplicate by `union` or `distinct`, and it is not
found by `in` or `contains`.

`=` and `!=` are not supported for complex types such as `HumanName` or
`CodeableConcept`, and raise an error. Compare their primitive elements instead.
Coding and Quantity values can be compared.

#### Boolean operators

| Operator  | Description         |
| --------- | ------------------- |
| `and`     | Logical AND         |
| `or`      | Logical OR          |
| `xor`     | Exclusive OR        |
| `implies` | Logical implication |

#### Arithmetic operators

| Operator | Description                     |
| -------- | ------------------------------- |
| `+`      | Addition / string concatenation |
| `-`      | Subtraction                     |
| `*`      | Multiplication                  |
| `/`      | Division                        |
| `mod`    | Modulus                         |

Unary `+` and `-` are also supported for numeric values.

#### Collection operators

| Operator   | Description                                                     |
| ---------- | --------------------------------------------------------------- |
| `\|`       | Union of two collections (equivalent to the `union()` function) |
| `in`       | Test if element is in collection                                |
| `contains` | Test if collection contains element                             |

:::note
The `|` operator must have whitespace on both sides. Without it, the operands
are read as a [Coding literal](./extension-functions.md#coding), so
`'a'|'b'` is a Coding with a system of `a` and a code of `b`, not a union of two
strings.
:::

#### Type operators

| Operator | Description   |
| -------- | ------------- |
| `is`     | Type checking |
| `as`     | Type casting  |

`is`, `as` and `ofType()` match the exact type and do not consider supertypes. A
`code` element such as `Patient.gender` is not a `string`, and
`Patient is DomainResource` is `false`. `is` and `as` raise an error if the input
has more than one item.

### Standard functions

The following standard FHIRPath functions are implemented. See
[Functions](https://hl7.org/fhirpath/#functions) in the FHIRPath specification
for detailed semantics.

#### Existence functions

| Function            | Description                                                                                       |
| ------------------- | ------------------------------------------------------------------------------------------------- |
| `exists(criteria?)` | Returns `true` if the collection has any elements, optionally filtered by criteria                |
| `empty()`           | Returns `true` if the collection is empty                                                         |
| `count()`           | Returns the integer count of items in the collection (0 if empty)                                 |
| `all(criteria)`     | Returns `true` if criteria evaluates to `true` for every element (`true` for an empty collection) |
| `allTrue()`         | Returns `true` if all Boolean items are `true` (`true` for an empty collection)                   |
| `anyTrue()`         | Returns `true` if any Boolean item is `true` (`false` for an empty collection)                    |
| `allFalse()`        | Returns `true` if all Boolean items are `false` (`true` for an empty collection)                  |
| `anyFalse()`        | Returns `true` if any Boolean item is `false` (`false` for an empty collection)                   |
| `isDistinct()`      | Returns `true` if all items in the collection are distinct, using FHIRPath equality (`=`)         |

#### Filtering and projection functions

| Function                | Description                                                                                  |
| ----------------------- | -------------------------------------------------------------------------------------------- |
| `where(criteria)`       | Filter collection by criteria expression                                                     |
| `select(projection)`    | Evaluate projection for each element, flattening results                                     |
| `ofType(type)`          | Filter collection by type                                                                    |
| `repeat(projection)`    | Recursively evaluate projection, deduplicating some results (see below)                      |
| `repeatAll(projection)` | Recursively evaluate projection without deduplication (see below)                            |
| `distinct()`            | Returns only the unique items, using FHIRPath equality (`=`); element order is not preserved |

`repeat` removes duplicates only from values of types that FHIRPath can compare,
such as strings, Codings and Quantities. Complex types such as `HumanName` or
`Questionnaire.item` are not deduplicated. `distinct()` and `isDistinct()` are not
supported for those complex types, and raise an error.

#### Subsetting functions

| Function  | Description                                 |
| --------- | ------------------------------------------- |
| `first()` | Returns the first element of the collection |

#### Combining functions

| Function         | Description                                                                              |
| ---------------- | ---------------------------------------------------------------------------------------- |
| `union(other)`   | Merge two collections, eliminating duplicates (equivalent to `\|`)                       |
| `combine(other)` | Merge two collections without eliminating duplicates                                     |

Both functions follow the type-reconciliation rules used by the `|` operator
(for example, Integer is promoted to Decimal when merging with a Decimal
collection), and neither introduces a new iteration context — arguments are
evaluated against the same focus that applies to the function's input, so
expressions like `name.select(use.union(given))` resolve `given` against the
current `name` element, matching `name.select(use | given)`.

Duplicates are determined by FHIRPath equality, except that complex types such
as `HumanName` are duplicates when their content is identical. Both functions
must be called on an input, as in `name.given.union(name.family)`. A call such
as `union(name)` is an error.

#### Boolean functions

| Function | Description      |
| -------- | ---------------- |
| `not()`  | Boolean negation |

#### String functions

| Function              | Description                                          |
| --------------------- | ---------------------------------------------------- |
| `join(separator?)`    | Join strings with optional separator                 |
| `startsWith(prefix)`  | Test whether the string starts with the given prefix |
| `endsWith(suffix)`    | Test whether the string ends with the given suffix   |
| `contains(substring)` | Test whether the string contains the given substring |

#### Type functions

| Function   | Description                                 |
| ---------- | ------------------------------------------- |
| `is(type)` | Type checking (equivalent to `is` operator) |
| `as(type)` | Type casting (equivalent to `as` operator)  |
| `type()`   | The type of each item, as described below   |

`type()` returns the `namespace`, `name` and `baseType` of each item. For
example, `Patient.name.type().name` is `HumanName` and `1.type().namespace` is
`System`. The `baseType` is always `System.Any`, `FHIR.Element` or
`FHIR.Resource`, so `Patient.type().baseType` is `FHIR.Resource` rather than
`FHIR.DomainResource`.

#### Conversion functions

| Function            | Description                                                  |
| ------------------- | ------------------------------------------------------------ |
| `toBoolean()`       | Convert to Boolean                                           |
| `toInteger()`       | Convert to Integer                                           |
| `toDecimal()`       | Convert to Decimal                                           |
| `toString()`        | Convert to String                                            |
| `toDate()`          | Convert to Date                                              |
| `toDateTime()`      | Convert to DateTime                                          |
| `toTime()`          | Convert to Time                                              |
| `toQuantity(unit?)` | Convert to Quantity with optional unit conversion using UCUM |

| Function                    | Description                      |
| --------------------------- | -------------------------------- |
| `convertsToBoolean()`       | Check if convertible to Boolean  |
| `convertsToInteger()`       | Check if convertible to Integer  |
| `convertsToDecimal()`       | Check if convertible to Decimal  |
| `convertsToString()`        | Check if convertible to String   |
| `convertsToDate()`          | Check if convertible to Date     |
| `convertsToDateTime()`      | Check if convertible to DateTime |
| `convertsToTime()`          | Check if convertible to Time     |
| `convertsToQuantity(unit?)` | Check if convertible to Quantity |

A FHIR [Quantity](https://hl7.org/fhir/R4/datatypes.html#Quantity) converts to
a FHIRPath Quantity or String only if it
[maps to a System.Quantity](https://hl7.org/fhir/R4/fhirpath.html#quantity):
it must have a `value` and a `code`, its `system` must be
`http://unitsofmeasure.org` (UCUM) or the FHIRPath calendar duration system
(`https://hl7.org/fhirpath/N1/calendar-duration`), and it must not carry a
`comparator`. For any other Quantity, `toQuantity()` and `toString()` return an
empty result, and `convertsToQuantity()` and `convertsToString()` return
`false`. For example, if `Observation.value` is `3 tab` with no system, or
`<5 mg`, then `Observation.value.ofType(Quantity).toQuantity()` is empty.

`toDecimal()` and `toBoolean()` accept some strings that FHIRPath does not,
because they use Spark's conversion of text. For example, `'.5'.toDecimal()` is
`0.5`, `'1e3'.toDecimal()` is `1000` and `' yes'.toBoolean()` is `true`, where
FHIRPath gives an empty result for each.

`convertsToDecimal()` applies the stricter FHIRPath rule, so it returns `false`
for `'.5'` and `'1e3'`. In the other direction, `convertsToInteger()` returns
`true` for a whole number outside the 32-bit range, such as `'3000000000'`, for
which `toInteger()` is empty.

A time, dateTime or instant with a leap second is read as the second before it,
so `'23:59:60'.toTime() = @T23:59:59` is `true`. `toString()` of a stored time
still gives `23:59:60`.

Times are compared to the microsecond, and any further digits are dropped:
`'14:34:28.123456789'.toTime() = @T14:34:28.123456` is `true`. A time with more
than nine fractional digits is not valid, so it converts to an empty result.

#### Utility functions

| Function                   | Description                                                                                          |
| -------------------------- | ---------------------------------------------------------------------------------------------------- |
| `trace(name, projection?)` | Log the current value under the given name and return it unchanged, optionally applying a projection |

The `name` argument must be a string literal.

:::info

A column returned by `fhirPathToColumn` (`fhirpath_to_column` in Python,
`pathling_fhirpath_to_column` in R) that contains `trace()` cannot be passed
directly to a Spark aggregate function such as `sum` or `collect_list`. Spark
treats the expression as non-deterministic because of its side effects and
rejects it with `AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION`. This
does not affect FHIRPath functions such as `count()`, `extract`, or
ViewDefinitions.

To aggregate over such a column, project it first and aggregate the projected
column. The trace still fires for every row.

```python
given_count = pc.fhirpath_to_column("Patient", "name.trace('t').given.count()")

# Fails.
patients.agg(F.sum(given_count))

# Works.
patients.withColumn("given_count", given_count).agg(F.sum("given_count"))
```

:::

### Limitations

The following FHIRPath features are **not currently supported**:

- **Equivalence operators**: `~` and `!~`
- **Other operators**: `div` and `&`
- **Aggregate functions**: `aggregate()`, `sum()`, `avg()`, `min()`, `max()`
- **Special variables**: `$index`, `$total`
- **Subset and set functions**: `last()`, `tail()`, `skip()`, `take()`,
  `single()`, `intersect()`, `exclude()`, `subsetOf()` and `supersetOf()`
- **Control and navigation functions**: `iif()`, `children()` and
  `descendants()`
- **Date and time functions**: `now()`, `today()` and `timeOfDay()`
- **Math functions**: `abs()`, `ceiling()`, `exp()`, `floor()`, `ln()`, `log()`,
  `power()`, `round()`, `sqrt()` and `truncate()`
- **String functions** other than `join()`, `startsWith()`, `endsWith()` and
  `contains()`, including `indexOf()`, `substring()`, `length()`, `matches()`,
  `replace()`, `upper()`, `lower()`, `split()` and `trim()`
- **Quantity arithmetic**: Math operations on Quantity types
- **DateTime arithmetic**: DateTime math operations
- **Full resource resolution**: The `resolve()` function extracts type
  information only and does not support field traversal

#### Decimal precision

Pathling holds a Decimal with eight fractional digits and up to 30 integer
digits. Decimal text, whether stored or converted with `toDecimal()`, is
rounded half away from zero to eight fractional digits, so `'0.123456495'.toDecimal()`
is `0.12345650`. A decimal or quantity literal may have up to eight fractional
digits and 30 integer digits, and a literal beyond either limit is an error.
Any other value whose magnitude, once rounded, is 10^30 or more, including the
result of arithmetic, is empty,
and `convertsToDecimal()` and `convertsToQuantity()` return `false` for text
whose value is out of range. A stored decimal out of range is still an element:
it exists and is counted, and is empty wherever it is converted, as an
[invalid value](#invalid-values) is.

`toString()` of a decimal gives the string of its number, so a stored `1.50`
gives `1.5`, as a computed `1.50` does.

#### Invalid values

A stored `date`, `dateTime`, `instant`, `time` or `decimal` whose text is not
valid for its type, such as a `birthDate` of `2020-02-30`, is an element: it
exists, is counted and keeps its position, and type tests treat it as a value of
its type. It has no FHIRPath value, so comparison, equality, arithmetic,
`toString()` and every `toX()` function give an empty result for it, and every
`convertsToX()` function gives `false`. It matches nothing in `in` and
`contains`, and it is never a duplicate in `distinct()`, `isDistinct()` or
`union`. No query fails on such a value. See
[Conformance](../libraries/io/schema.md#invalid-values) for the full rules,
including null items in arrays.

Arithmetic on decimals keeps fewer than the eight fractional digits that
FHIRPath requires. Pathling uses Spark's decimal arithmetic, which rounds a
result half away from zero to the number of fractional digits below, and then
holds it as a Decimal again. An Integer operand of a decimal operation is
converted to a Decimal first, so each operator keeps the same number of digits
whatever its operands. With `x` equal to `1.12345678`:

| Operator            | Fractional digits kept | Example                        |
| ------------------- | ---------------------- | ------------------------------ |
| `+`, `-`            | 7                      | `x + 0.7` gives `1.82345680`   |
| `*`, `/`            | 6                      | `x / 2` gives `0.56172800`     |
| `mod`               | 8                      | `x mod 0.7` gives `0.42345678` |
| Integer `/` Integer | 8                      | `1 / 3` gives `0.33333333`     |

As a result, `x + 0 = x` and `x * 1 = x` are `false` when `x` has a nonzero
seventh or eighth fractional digit, and a literal's eighth digit can be lost:
`0.00000001 + 0` gives `0`. Making decimal arithmetic exact at eight
fractional digits is tracked by
[#3050](https://github.com/aehrc/pathling/issues/3050). Unary minus on a value
with more than 34 significant digits also loses digits, because Spark negates a
decimal with 34 digits of precision.

The result of a unit conversion with `toQuantity(unit)` is rounded once, to
eight fractional digits.

#### Recursive traversal depth

Both `repeat` and `repeatAll` stop when a level of the traversal produces no
new items. The maximum depth guards against recursion that would never end on
its own: a projection that yields a value of the same SQL type as the level it
was applied to, such as `name.repeatAll(first())`. Each such same-type level
counts towards a configurable maximum depth, which defaults to 10. When the
maximum is reached, `repeatAll` and the `repeat` clause of a view raise an
error, except when traversing extensions, where they stop and return the results
collected up to that point. The `repeat` function never raises this error: it
stops and returns what it has collected.

Nested structures in the data, such as the `item` elements of a Questionnaire
or extensions nested within extensions, are stored with a different type at
each level, because each level contains the type of the level beneath it. Their
traversal therefore does not count towards the maximum depth, and stops where
the data does: every level the data carries is returned.

The maximum depth can be configured:

- In the **Pathling libraries**, via the `max_unbound_traversal_depth` parameter
  in Python and R, or `maxUnboundTraversalDepth` in the query configuration in
  Java and Scala. It applies to views and single resource evaluation. A column
  from `fhirPathToColumn` always uses the default of 10.
- In the **Pathling server**, via the `pathling.query.maxUnboundTraversalDepth`
  configuration property.

#### Navigation beyond the encoded depth

Navigating a recursive element, such as `item` within a Questionnaire, deeper
than it is encoded returns an empty collection, as if the data were absent, and
functions behave accordingly.

In the **Pathling libraries**, data is encoded to the depth that it reaches, and
with every extension and type that it holds. The `max_nesting_level`,
`enable_extensions` and `enabled_open_types` parameters (`maxNestingLevel`,
`enableExtensions` and `openTypes` in Java and Scala) are still accepted, but
have no effect on what is encoded.

In the **Pathling server**, recursive elements are only encoded to the maximum
nesting level, which defaults to 3 and is set with the
`pathling.encoding.maxNestingLevel` configuration property. With the default
level, four levels of `item` are encoded, so
`item.item.item.item.item.exists()` is `false` and
`item.item.item.item.item.count()` is `0`, even if the source data has a fifth
level of items. `repeat` and `repeatAll` stop at the deepest encoded level.

Selecting a type with `ofType()` that is not one of the open types encoded by the
server, such as an extension value type that has been left out of the encoding,
still raises an error. That indicates a configuration that omits the data, rather
than a depth limit. In the libraries it returns an empty collection.

## Additional functions

Pathling also supports additional functions beyond the standard FHIRPath
specification:

- [FHIR-specific functions](fhir-functions.md) - Functions defined in the FHIR
  specification for use with FHIR data, including `extension`, `resolve`,
  `memberOf`, `subsumes`, and `subsumedBy`.
- [SQL on FHIR functions](sql-on-fhir-functions.md) - Functions defined in the
  SQL on FHIR specification for joining views: `getResourceKey` and
  `getReferenceKey`.
- [Extension functions](extension-functions.md) - Functions unique to Pathling,
  including terminology functions like `designation`, `display`, `property`, and
  `translate`, plus the Coding literal data type.
