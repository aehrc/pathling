# Design: null positions in the engine

> **Not adopted.** On 2026-12-03 the owner reversed R27 by R31 in `research.md`: null positions are
> dropped on traversal at every level, as Pathling 10.x does at the top level and under a singular parent,
> and only a primitive whose value is null but whose stored metadata holds an id or extensions stays an
> item. Keeping every position needed a change to the engine's representation of items, analysed below,
> out of proportion to the benefit for non-conformant data. T039 is removed. This document is kept as the
> record of the options considered; its inventory of the places that drop nulls (section 3) still
> describes the code, including the inconsistencies that T042 and T043 fix.

**Task**: T039 | **Requirements**: FR-013, FR-014, US4 | **Decisions**: R26, R27 | **Plan**: open point 1

This document chooses how the engine holds a stored null position of an array apart from a child traversed
from it and from a null an operation computes. It lists every place the engine drops nulls today and what
each becomes. The owner's choice is recorded in `research.md` once this document is reviewed.

Paths of Java sources are given from `fhirpath/src/main/java/au/csiro/pathling/` unless they name another
module. A statement marked _(read)_ comes from reading the code and was not run. A statement marked
_(probed)_ was checked with plain Spark SQL on PySpark 4.1.1, outside the engine; Pathling builds against
Spark 4.1.0. The probes are listed in the appendix.

## 1. The problem

Take one Patient, stored as received, with the metadata option off:

```json
{
    "resourceType": "Patient",
    "name": [{ "given": ["Ann", null, "Peter"] }, null, { "family": "B" }]
}
```

R27 asks for these answers:

| Expression                    | Wanted    | Today _(read)_    |
| ----------------------------- | --------- | ----------------- |
| `name.count()`                | 3         | 2                 |
| `name[1].exists()`            | true      | true (wrong item) |
| `name[1].family`              | empty     | `'B'`             |
| `name[2].family`              | `'B'`     | empty             |
| `name.given.count()`          | 3         | 2                 |
| `name.given[2]`               | `'Peter'` | empty             |
| `name.given[1].exists()`      | true      | true (`'Peter'`)  |
| `name.given[1] = 'x'`         | empty     | false             |
| `name.family.count()`         | 1         | 1                 |
| `name.select(family).count()` | 1         | 1                 |

Today `ResourceRepresentation.traverse` removes the null `name` (`column/ResourceRepresentation.java:227`),
so every later index shifts, and `DefaultRepresentation.storedValues` removes the null `given`, because a
primitive without a value or metadata is no element (`column/DefaultRepresentation.java:333-338`).

In the engine a null in a collection's column means "no item". Three kinds of null meet there:

1. **A stored null position**, such as `name[1]` and `given[1]`. R27 makes it an item.
2. **A null reached from a parent**: the child of a null position (`name[1].family`), or a field a parent
   does not have (`name[0].family`). It is no item.
3. **A null an operation computes**: `select()` of an expression that is empty for an item, a choice
   with none of the requested variants, a reference that does not resolve, a conversion that fails. It
   is no item.

Removing the `removeNulls` calls does not separate them. If `ResourceRepresentation` kept the null
`name`, `name.count()` would be 3, but `name[1]` would be `get(name, 1)`, a scalar null, and a scalar null
is empty, so `name[1].exists()` would be false. `name.where($this.exists())` would give 2, because the
lambda's `$this` would be null. And if `Collection.project` stopped removing nulls, so as not to lose a
position, `name.select(family).count()` would be 3.

The question is therefore how an item that has no value is represented, so that it survives being taken
out of its array (`[i]`, `first()`, a lambda's `$this`), while the second and third kinds of null still
vanish.

## 2. What the engine already does

These facts shape every option.

- **Every FHIR primitive is already a structure.** The definition of every resource the engine resolves
  is wrapped with `PrimitiveMetadata` (decision 154,
  `fhirpath/evaluation/SingleResourceEvaluatorBuilder.java:220-224`). So `traverse(ElementDefinition)`
  reads every primitive through `traverseWithMetadata` (`column/ColumnRepresentation.java:219-224`) and
  `storedValues`, which pairs each value with its metadata group into a structure of `value`, the
  present metadata fields and the annotations (`column/StoredPrimitive.java:56-63`). This holds whether
  or not the metadata option stored the groups; where it did not, the structure holds the value and its
  annotations only _(read)_.
- **The pairing keeps every position.** `ResolveOrNone` pairs with `arrays_zip`
  (`encoders/src/main/scala/au/csiro/pathling/sql/ResolveOrNone.scala`), which pads the shorter array
  and gives a non-null structure at every position _(probed)_. So FR-014's longer-of-the-two pairing is
  already what the engine reads; only the filter after it drops positions.
- **A primitive item without a value already exists.** With metadata stored, a position whose value is
  null but whose group holds an id or extension is kept as a structure with a null `value` (decision
  141, D14; `column/DefaultRepresentation.java:259-272`). Comparison, conversion and output already
  take such an item as empty, through `Collection.toEngineForm` (`fhirpath/collection/Collection.java:1048-1054`),
  which converts to the System value and removes the nulls.
- **Child traversal already drops the second kind of null at the parent level, in one case.** For an
  array parent, `DefaultRepresentation.traverse` reads `parent.field`, an array with one entry per
  parent, then `removeNulls` and `flatten` (`column/DefaultRepresentation.java:155-162`). For a
  repeating child the entries are arrays, so `removeNulls` drops only the null inner arrays (a null
  parent, or a parent without the field) and the nulls inside the inner arrays survive `flatten`.
  Spark's `flatten` gives null for the whole result if any inner array is null _(probed)_, so this
  removal is required, not only a filter of items.
- **The same `removeNulls` is wrong for a singular parent.** For a structure parent with a repeating
  child, `parent.field` is the child array itself, and `removeNulls` filters its positions. The
  top-level `ResourceRepresentation.traverse` does the same. So today a nested complex null position
  under a repeating parent (`contact.telecom`) is kept as a null item, while one under a singular parent
  (`maritalStatus.coding`) or at the top level (`name`) is dropped _(read)_.
- **A count counts nulls.** `count()` and `empty()` take the size of `PresenceOf(array)`, which has as
  many elements as the array, nulls included (`encoders/src/main/scala/au/csiro/pathling/sql/PresenceOf.scala`).
  The engine relies on no null item reaching a collection.
- **Spark keeps nulls in most array functions.** `transform` passes a null element to its lambda,
  `GetArrayStructFields` gives null at a null structure, `size`, `slice`, `concat` and `explode` keep
  null elements, `array_distinct` and `array_union` keep one null, `get` gives null at a null element,
  `array_max` and `array_min` ignore nulls, and `exists` and `forall` give null where an element makes
  the predicate null _(probed)_. `DistinctOnKey` keeps one null element as `array_distinct` does.
- **Nested schema pruning does not cross a lambda on Spark 4.1.** `filter(name, x -> x is not null).family`,
  `transform(name, x -> coalesce(x, ...)).family` and `transform(name, x -> x.family)` each read the whole
  `name` structure, while `name.family` reads only `family` _(probed)_. The engine has no lambda-pruning
  rule installed (the rule of `specs/001-parquet-on-fhir/evidence/annotations-design-lambda-pruning-rule.md`
  was a spike) _(read)_. So today's top-level `removeNulls` before a child traversal already costs
  pruning, and an extra lambda costs nothing more on 4.1. On Spark 4.3, which prunes through `filter`
  and `transform` (`annotations-design-rewrites-layer1.md`), a lambda placed before a field read would
  cost pruning; whether 4.3 prunes through a `coalesce` with a structure literal is not known.

## 3. Every place that drops nulls

"Parent level" means the null stands for a parent that is not there or a field a parent lacks (kind 2).
"Computed" means the null stands for an empty result (kind 3). The last column is what the site becomes
under the recommended option, option C of section 4.

| Site                                                                                                                                                                                             | What it drops today                                                                                                                                                                                       | Kind                | Under option C                                                                                                                                                                                                                                   |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `fhirpath/column/ResourceRepresentation.java:227` (`traverse`)                                                                                                                                   | Null elements of a top-level repeating field, which are positions. A no-op on a singular field.                                                                                                           | 1                   | **Removed.** The field is read as stored, and a complex null position is replaced by an empty structure.                                                                                                                                         |
| `fhirpath/column/ResourceRepresentation.java:254-256` (`traverseStored`)                                                                                                                         | Through `storedValues`, positions without a value or metadata.                                                                                                                                            | 1                   | **Removed**, as `storedValues` below.                                                                                                                                                                                                            |
| `fhirpath/column/ResourceRepresentation.java:278` (`existing`)                                                                                                                                   | The whole field where the resource row does not exist (after `where()` on the resource).                                                                                                                  | 2                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/column/ResourceRepresentation.java:290-292` (`traverseExtension`)                                                                                                                      | Null positions of the resource's own `extension` array.                                                                                                                                                   | 1                   | **Removed**, with null positions replaced by empty structures.                                                                                                                                                                                   |
| `fhirpath/column/DefaultRepresentation.java:162` (`traverse`)                                                                                                                                    | Array parent: null inner arrays and absent singular values. Singular parent with a repeating child: the child's positions.                                                                                | 2, and 1 by mistake | **Moved into the array branch** of the `ifArray` at lines 155-160, so it acts on the per-parent results only. A singular parent's child array is left as stored. A complex null position of a repeating child is replaced by an empty structure. |
| `fhirpath/column/DefaultRepresentation.java:216-229` (`traverseStored`, singular decimal)                                                                                                        | Parents with no decimal element.                                                                                                                                                                          | 2                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/column/DefaultRepresentation.java:232-237` (`traverseStored`)                                                                                                                          | Null per-parent results: a parent without the field.                                                                                                                                                      | 2                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/column/DefaultRepresentation.java:212` (`underRepeating`, `keepAbsent`)                                                                                                                | Chooses between dropping a valueless position and keeping it as a null item.                                                                                                                              | 1                   | **Removed.** The `keepAbsent` parameter goes.                                                                                                                                                                                                    |
| `fhirpath/column/DefaultRepresentation.java:329` (`storedValues`, singular)                                                                                                                      | A singular primitive with neither value nor metadata.                                                                                                                                                     | 2                   | **Kept.** A stored singular null is absent, not a position.                                                                                                                                                                                      |
| `fhirpath/column/DefaultRepresentation.java:331-338` (`storedValues`, repeating)                                                                                                                 | Positions without a value or metadata (filter), or turns them into null items (`keepAbsent`).                                                                                                             | 1                   | **Removed.** Every paired structure is kept. `ResolveOrNone` already gives null where both the values and the groups are absent.                                                                                                                 |
| `fhirpath/column/DefaultRepresentation.java:327`, `fhirpath/column/StoredDecimal.java:73` (`decodable`)                                                                                          | Turns a decimal whose text does not decode into a null item.                                                                                                                                              | (US5)               | **Changed by T028**: the structure is kept with no number. Under option C this is required, as a null item would now be dropped by the next `removeNulls`.                                                                                       |
| `fhirpath/column/ColumnRepresentation.java:261` (`traverseExtension`)                                                                                                                            | As `DefaultRepresentation.java:162`, for extensions.                                                                                                                                                      | 2, and 1 by mistake | **Moved to the parent level**, with null positions replaced by empty structures.                                                                                                                                                                 |
| `fhirpath/column/ColumnRepresentation.java:418` (`applyTo`)                                                                                                                                      | Per-element null results of a mapping.                                                                                                                                                                    | 3                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/column/ColumnRepresentation.java:461-462` (`removeNulls`)                                                                                                                              | Null elements of an array.                                                                                                                                                                                | 3                   | **Kept.** Its Javadoc states the invariant of section 5.                                                                                                                                                                                         |
| `fhirpath/column/ColumnRepresentation.java:484-485` (`asCanonical`)                                                                                                                              | As `removeNulls`. It has no caller outside `EmptyRepresentation`.                                                                                                                                         | 3                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/column/ColumnRepresentation.java:852-864` (`traverseChoice`)                                                                                                                           | Nothing. A parent element with none of the selected variants gives a null that stays in the array _(read; not run, so it may be a latent bug today)_.                                                     | 3                   | **Add removal on output.** The null is computed.                                                                                                                                                                                                 |
| `fhirpath/column/ColumnRepresentation.java:315, 407, 431, 499, 514, 638, 832-837` (scalar branches of `toArray`, `plural`, `filter`, `transform`, `transformWithIndex`, `toBoolean`, `contains`) | A scalar null, which is empty.                                                                                                                                                                            | 2, 3                | **Kept.** Under option C a position is never null, so a scalar null is always empty.                                                                                                                                                             |
| `fhirpath/collection/Collection.java:408` (`filter`, used by `where`)                                                                                                                            | Elements whose criteria is false or empty.                                                                                                                                                                | 3                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/collection/Collection.java:426-431` (`project`, used by `select`)                                                                                                                      | Per-element empty results.                                                                                                                                                                                | 3                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/collection/Collection.java:821` (`testType`)                                                                                                                                           | Nothing: tests the filtered value for null.                                                                                                                                                               | -                   | **Kept.** A position is non-null, so `given[1] is String` is true, as FR-015.2 asks of an invalid value.                                                                                                                                         |
| `fhirpath/collection/Collection.java:1048-1054` (`toEngineForm`)                                                                                                                                 | Primitives without a value, on conversion to the System type.                                                                                                                                             | 1                   | **Kept.** This is where a null position becomes empty (FR-013).                                                                                                                                                                                  |
| `fhirpath/collection/Collection.java:746` (`getOutputColumn`)                                                                                                                                    | Through `toEngineForm`, null positions in a SQL on FHIR collection column.                                                                                                                                | 1                   | **Owner question 3.**                                                                                                                                                                                                                            |
| `fhirpath/collection/DecimalCollection.java:225-240` (`toEngineForm`)                                                                                                                            | Valueless structures; keeps null items as null items.                                                                                                                                                     | 1, (US5)            | **Changed** to drop every item with no number, as `Collection.toEngineForm` does. Null items no longer reach it.                                                                                                                                 |
| `fhirpath/collection/mixed/ChoiceElementCollection.java:117-126`                                                                                                                                 | Nothing; delegates to `traverseChoice`.                                                                                                                                                                   | 3                   | See `traverseChoice`.                                                                                                                                                                                                                            |
| `fhirpath/collection/ReferenceCollection.java:182` (`resolve`)                                                                                                                                   | References whose type cannot be found.                                                                                                                                                                    | 3                   | **Kept.** An empty `Reference` structure resolves to nothing.                                                                                                                                                                                    |
| `fhirpath/collection/ResolvedReferenceCollection.java:129` (`filterByType`)                                                                                                                      | References of other types.                                                                                                                                                                                | 3                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/function/provider/TypeFunctions.java:119` (`type()` on a choice)                                                                                                                       | Parents whose choice holds no value.                                                                                                                                                                      | 3                   | **Kept.**                                                                                                                                                                                                                                        |
| `fhirpath/function/provider/TerminologyFunctions.java:86, 146-147, 202-203`                                                                                                                      | Null results of the `display`, property and `designation` UDFs.                                                                                                                                           | 3                   | **Kept.** The UDFs then receive an all-null `Coding` structure for a null position, which must give null and not fail (test).                                                                                                                    |
| `projection/UnnestingSelection.java:64` (`forEach`, `forEachOrNull`)                                                                                                                             | Null per-element row arrays. `ColumnSelection` gives a non-null `array(struct(...))` for every element (`projection/ColumnSelection.java:62`), so only a nested selection that yields nothing gives null. | 3                   | **Kept.** A null position is a non-null element, so it gives a row.                                                                                                                                                                              |
| `projection/RepeatSelection.java:146`                                                                                                                                                            | Null per-node row arrays.                                                                                                                                                                                 | 3                   | **Kept.**                                                                                                                                                                                                                                        |
| `operator/CombiningLogic.java:223, 240`, `function/resolver/FunctionParameterResolver.java:250`                                                                                                  | Not removal sites, but they convert an operand through `toEngineForm` where a System value takes part, or where a parameter is a primitive collection.                                                    | 1                   | **Kept. Owner question 2.**                                                                                                                                                                                                                      |
| `search/filter/DateMatcher.java:138`, `NumericMatchingSupport.java:146`, `SearchFilter.java:107`                                                                                                 | Test converted values for null.                                                                                                                                                                           | 3                   | **Kept.** Search converts through `toEngineForm` (`search/SearchColumnBuilder.java`), so a null position matches nothing.                                                                                                                        |
| `encoders/.../sql/ResolveOrNone.scala`, `PresenceOf.scala`, `DistinctOnKey.scala`, `encoders/.../encoders/Expressions.scala` (`UnresolvedUnnest` as `Flatten`)                                   | Nothing; see section 2.                                                                                                                                                                                   | -                   | **No change**, except that `PresenceOf` may look through the new marker of section 4 to keep its pruning.                                                                                                                                        |

No call to `array_compact`, `explode`, `posexplode` or `explode_outer` exists under `fhirpath/src/main`;
a view's rows are made with `inline` over the result array (`projection/Projection.java:137`), which keeps
every element _(read)_.

## 4. Options

### Option A: a null in a traversed array is a position (the candidate)

Null parents are removed before a child is traversed, so every null left in a traversed array is a
stored position. Any operation whose element-wise output uses null for "no result" strips nulls from its
output.

- **What changes**: the traversal sites drop their filters; every computed-null site keeps or gains
  `removeNulls` on its output; `storedValues` keeps a valueless position as a null item.
- **It is not enough on its own.** Removing null parents first does not remove the null inner array of a
  parent that lacks a repeating field, and Spark's `flatten` then nulls the whole result _(probed)_. The
  per-parent removal after the read has to stay, and it already removes the null parents too.
- **Breaking cases**:
    - Taking an item out of its array: `given[1].exists()` is false, because `get` gives a scalar null
      _(probed)_ and a scalar null is empty. This fails US4 scenario 1. So do `first()`, `last()`,
      `single()`, `skip(1).first()` and `iif(given[1].exists(), ...)`. Keeping them as one-element arrays
      (`slice`) instead changes the cardinality of every indexing result.
    - Lambdas: `$this` is null for a null position, so `where($this.exists())`, `all($this.exists())`,
      `exists($this.empty())` and `select($this)` treat it as empty, and `select`'s own `removeNulls` then
      drops it: `given.select($this).count()` is 2.
    - Two encodings of one item: a valueless position with metadata is a structure, one without is a null.
    - A function written later that maps elements with `transform` and does not strip its output counts
      its empty results as items. The default is wrong, and silently so: a count goes up.
    - Spark's `exists` and `forall` give null over null elements _(probed)_, so each predicate needs a
      guard.
- **Cost**: fewest changes to traversal, the most to functions (every transform-based site, about 15
  today), and no way to fix the scalar case without changing cardinalities.

### Option B: a flag on the collection saying whether its nulls are positions

`Collection` or `ColumnRepresentation` carries whether a null in its array is a position. Traversal sets
it; every operation reads it, propagates it or clears it.

- **Breaking cases**: as option A for scalars and lambdas, since a flag cannot make a scalar null an item
  or a lambda variable non-null. Every operation on items (`where`, `first`, `combine`, `distinct`,
  `select`) must propagate the flag correctly, and the `Collection` API changes in every subclass.
- **Cost**: a change to every collection class and most functions.
- **Correct by default**: no. A new function that ignores the flag treats positions as absent or
  computed nulls as items, depending on the default.

### Option C: no null is an item; an item without a value is a non-null structure (recommended)

A null in a collection's column is never an item, as today. A position that holds no value is
represented by a non-null element:

- a **primitive** position by the structure the engine already reads it as (section 2): `storedValues`
  keeps every paired structure, so a null position is a structure whose `value` is null;
- a **complex** position by a structure with every field null, which FR-009 already defines as an
  existing element with no children (`{}`), substituted where the repeating field is traversed;
- a **singular** field is unchanged: a stored singular null is absent and stays a scalar null.

A child of an empty structure is null, as a child of a null is, so traversal needs no special case. The
substitution is a new Catalyst expression in `encoders`, resolved once the element type is known, whose
replacement is `transform(a, x -> if(x is null, <typed all-null structure literal>, x))` for an array of
structures, and the array itself otherwise.

- **What changes**: the traversal rows of section 3 (`ResourceRepresentation.traverse` and
  `traverseExtension`, `DefaultRepresentation.traverse` and `storedValues`,
  `ColumnRepresentation.traverseExtension`), the new expression, `traverseChoice`'s output,
  `DecimalCollection.toEngineForm`, and `decodable` with T028. No function provider changes.
  `UnnestingSelection` and `RepeatSelection` need no change: a null position reaches them as a non-null
  element and gives a row, so T043 becomes tests only.
- **Cases checked**:
    - `[i]`, `first()`, `last()`, `single()`, `tail()`, `skip()`, `take()`: the structure survives
      extraction, so `given[1].exists()` and `name[1].exists()` are true.
    - `where`, `select`, `exists(criteria)`, `all`, `aggregate`, `repeat`, `repeatAll`: `$this` is the
      non-null structure. `given.where($this = 'Ann')` compares by value through
      `StoredPrimitiveComparator`, so the null position is not kept; `given.select($this).count()` is 3.
    - `combine` (`concat`) and `distinct`, `isDistinct`, `union` between FHIR operands: the structures are
      kept, and `DistinctOnKey` keys them with ids and extensions stripped, so every primitive null
      position has the key `{value: null}`, one shared key, as R26 asks. Spark compares two structures
      whose fields are null as equal _(probed)_.
    - Comparison, equality, membership, arithmetic, `toString()`, `toX()` and search: they convert through
      `toEngineForm`, which drops the item, so it is empty there (FR-013, FR-015.3).
    - `is`, `as`, `ofType` on a primitive: the type is static, so a null position is of its type.
      `ofType` on a choice under a null complex position: every variant of `{}` is null, so it is empty,
      once `traverseChoice` removes its computed nulls.
    - `extension()` and `extension(url)`: a null primitive position without metadata has no extensions;
      with metadata, the group at its position supplies them (US4 scenario 2). A null extension position
      is `{}`, whose `url` is null, so `extension(url)` does not select it.
    - `resolve()`: `{}` has no reference, so it resolves to nothing.
    - `iif`, `trace`: pass the structure through.
    - `exists()` as a stand-in for `hasValue()`: true for a null position; `given[1].toString().exists()`
      is false. If `hasValue()` is added (plan open point 2), it is `value is not null` on the structure.
    - `forEach`, `forEachOrNull`: each position, null or not, gives a row; a column over the null position
      is NULL. `forEachOrNull` over `[null]` therefore gives the same single row of nulls as over an absent
      array; the two are told apart only by a column such as `%rowIndex` or `exists()`.
    - Primitive metadata stored: a position with metadata and no value, and one with neither, are both
      structures with a null `value`; the first also carries its id and extensions.
- **Breaking cases**:
    - A null complex position and a stored `{}` are the same item (owner question 1).
    - Where a FHIR operand is combined with a System value, or passed to a parameter of a primitive type,
      it is converted, and its null positions are dropped (owner question 2).
    - Code that tests a primitive's structure for null to mean "has a value" is wrong. Decision 141 made
      valueless structures possible already, so existing code tests `value`; a review of
      `isNotNull` call sites on primitive collections is part of T042.
    - Primitives read under a definition that is not wrapped (an arbitrary object, not a resource) stay
      bare values, and a null among them stays no item. FR-013 is about stored resources, all of which
      are wrapped.
    - The terminology UDFs receive an all-null `Coding` for a null position.
- **Cost**:
    - Primitives: one pass fewer than today, since the filter after the pairing goes.
    - Complex: one `transform` per traversal into a repeating complex field, over every row, though only
      non-conformant data holds a null position. At the top level it replaces today's `filter`, so the
      pass count is unchanged; under a parent it is one more pass. The literal adds one plan node, whose
      type can be large for a deep structure such as `QuestionnaireResponse.item`.
    - Pruning: unchanged on Spark 4.1, where neither form prunes. To keep a field read direct on the
      column, a child traversal can read through the marker (`marker(a).f` is `a.f`, because a field of
      `{}` and of null are both null), and `PresenceOf` can look through it (the marker keeps the size).
      Then `name.family` reads only `family`, which is better than today's `filter` first (owner question 4).
- **Correct by default**: yes. A function written later sees a null as "no item", the invariant every
  function already assumes, and a position as a non-null value. Only traversal code, which few
  contributors touch, must keep a position non-null.

### Option D: wrap every item

Every element of every collection is held in an envelope, such as `struct(item)` or a structure carrying
its position, so that an item is never null and a null is never an item. This is option C applied to all
data rather than to null positions. It is correct by construction, but it changes the representation of
every collection, every function provider, every encoder-facing expression and every output, adds a
`transform` to every operation, and loses the scalar form that singular elements rely on. It is listed to
be rejected.

## 5. Recommendation

Option C. It is the only option that keeps a null position an item when it is taken out of its array or
bound to `$this`, which US4 scenario 1 needs, and it does so by reusing the representation the engine
already has for a primitive with metadata and no value (decisions 141, 152, 154) and the meaning FR-009
already gives `{}`. Every computed-null site stays as it is, so the change is confined to traversal, and a
function written later is correct without knowing about positions.

The invariant to state in `ColumnRepresentation.removeNulls` and in the traversal Javadoc:

> A null in a collection's column is never an item. An item that has no value is a non-null structure:
> a primitive with a null `value`, or a complex element with every field null. Traversal keeps every
> position of a repeating field and drops a null only at the parent level.

### Questions for the owner

**1. Is a null complex position the same item as a stored `{}`?**
For `name: [{}, null]`: `name.count()` is 2, `name[1].exists()` is true, `name.distinct().count()` is 1,
and `name[0] ~ name[1]` is true. Telling them apart would need a marker field in every structure.
_Recommended: yes, they are the same item._ FHIRPath gives both an item with no children.

**2. Is a null position dropped where its collection is converted to System values?**
For `given: ["Ann", null, "Peter"]`: `(given | given).count()` is 3 and `given.combine(given).count()` is
6, because both operands are FHIR strings and keep their structures. But `(given | 'Zed').count()` is 3
(`'Ann'`, `'Peter'`, `'Zed'`) and `given.combine('Zed').count()` is 3, because a System operand makes
`CombiningLogic` convert both, and `given.join(',')` is `'Ann,Peter'`, because `join` takes a
`StringCollection` and `FunctionParameterResolver` converts it. Keeping a System null item instead would
break the invariant. _Recommended: yes, dropped, and documented as the conversion rule of FR-013. It is
what the engine does today for a primitive with an extension and no value (decision 142, D8)._

**3. Does a SQL on FHIR `collection: true` column keep a null at a null position?**
For the column `name.given` over the example of section 1, the output is `["Ann", null, "Peter"]` or
`["Ann", "Peter"]`. Today `getOutputColumn` converts through `toEngineForm`, which drops it.
_Recommended: keep the null, so that the array index in the output matches the FHIRPath index and the
rows of `forEach: name.given`._ This needs an output conversion that maps without removing nulls.

**4. Is one more pass over each repeating complex field acceptable, with the marker read through for
child traversal and counting?**
`Patient.name.family` would read `name.family` directly and drop nulls after, and `name.count()` would
count through the marker. `name.where(family = 'B')` would pay one `transform` over `name`. Without the
read-through, every expression over a repeating complex field pays the `transform` and, on Spark 4.3,
loses pruning. _Recommended: accept the pass, with the read-through in T042._

## 6. Tests that pin the behaviour

Data with null positions cannot come from a HAPI resource reliably, so the expressions below run over
T004's directly written Parquet and T003's ingested JSON, each with the metadata option on and off, in
`NonConformantQueryTest` (T036) and `NullPositionViewTest` (T037). Whether a DSL test's `withResource`
can hold a null position (a `StringType` without a value in a list) is not verified; where it can, the
primitive cases belong in the DSL suites as well.

Each case runs over these shapes, so that both column cardinalities are covered:

- a primitive array under a repeating parent (`name.given`), under a singular parent (`meta.profile`),
  and at the top level of a resource that has one;
- a complex array at the top level (`name`), under a repeating parent (`contact.telecom`) and under a
  singular parent (`maritalStatus.coding`);
- each value taken to a scalar (`[i]`, `first()`, `single()`, `$this`) and kept as an array;
- a singular null (`gender`, `name[0].family`) as the control that is not a position.

FHIRPath, over `given: ["Ann", null, "Peter"]` unless stated:

| Expression                                                                                                     | Expected                                  |
| -------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `given.count()`                                                                                                | 3                                         |
| `given[2]`                                                                                                     | `'Peter'`                                 |
| `given[1].exists()`, `given[1].empty()`                                                                        | true, false                               |
| `given[1] = 'x'`, `given[1] != 'x'`, `given[1] ~ 'x'`                                                          | empty, empty, false                       |
| `given[1].toString()`                                                                                          | empty                                     |
| `given[1] is String`, `given.ofType(String).count()`                                                           | true, 3                                   |
| `given.first().exists()` over `[null, "Ann"]`                                                                  | true                                      |
| `given.last()` over `["Ann", null]`, then `.exists()`                                                          | true                                      |
| `given.tail().count()`, `given.skip(1).first().exists()`, `given.take(2).count()`                              | 2, true, 2                                |
| `given.where($this.exists()).count()`, `given.where($this = 'Ann').count()`                                    | 3, 1                                      |
| `given.select($this).count()`, `given.select($this.toString()).count()`                                        | 3, 2                                      |
| `given.exists($this.empty())`, `given.all($this.exists())`                                                     | false, true                               |
| `given.aggregate($total + 1, 0)`                                                                               | 3                                         |
| `distinct().count()` over a repeating date holding `2020-13-45`, `2020-13-45`, `abc`, null, null, `2020-01-01` | 4 (FR-015.3)                              |
| `given.isDistinct()` over `[null, null]`                                                                       | false                                     |
| `(given \| given).count()`, `given.combine(given).count()`                                                     | 3, 6                                      |
| `(given \| 'Zed').count()`, `given.join(',')`                                                                  | as owner question 2 decides               |
| `iif(given[1].exists(), 'y', 'n')`                                                                             | `'y'`                                     |
| `given.trace('t').count()`                                                                                     | 3                                         |
| `given[1].extension.count()`                                                                                   | 0; 1 with the metadata of US4 scenario 2  |
| `name.count()`, `name[1].exists()`, `name[1].family`, `name[2].family` over section 1                          | 3, true, empty, `'B'`                     |
| `name.given.count()`, `name.given[2]`, `name.family.count()` over section 1                                    | 3, `'Peter'`, 1                           |
| `name.where($this.exists()).count()`, `name.where(family.exists()).count()`                                    | 3, 1                                      |
| `name.select(family).count()`, `name.select($this).count()`                                                    | 1, 3                                      |
| `name[1].given.count()`, `name[1].extension.count()`                                                           | 0, 0                                      |
| `name.distinct().count()` over `[{}, null]`                                                                    | as owner question 1 decides               |
| `Observation.component[1].value` with `component[1]` null                                                      | empty                                     |
| `extension.value.ofType(System.String).count()` with one string and one boolean extension                      | 1 (pins the `traverseChoice` fix)         |
| `generalPractitioner.resolve().count()` with a null position among references                                  | the resolvable ones only                  |
| `maritalStatus.coding.display()` with a null coding position                                                   | no error; the null position gives nothing |
| `gender.exists()` with `gender` stored null; `name[0].family.exists()`                                         | false; false                              |

SQL on FHIR views, over the same tables:

- `forEach: name.given` with column `$this`: three rows, the second NULL (US4 scenario 6).
- `forEachOrNull: name.given`: the same three rows; over `[null]`, one row with NULL; over an absent
  array, one row with NULL.
- `forEach: name` with columns `family` and `given.count()`: three rows, the second with NULL and 0.
- `forEach: name` then nested `forEach: given`: three rows (`Ann`, NULL, `Peter` from the first name,
  none from the null name, none from `{"family": "B"}`), and with `forEachOrNull` nested, five (one
  more each for the null name and for `{"family": "B"}`).
- `repeat: item` over a `QuestionnaireResponse` whose `item` is `[{"linkId": "1", "item": [null]}, null]`:
  three rows, `1` and two with NULL `linkId` for the null positions.
- a `collection: true` column `name.given`: as owner question 3 decides.

Each FHIRPath expression is also checked for the same answer with the metadata option on and off (the
US4 checkpoint of `tasks.md`), and with annotations stored and computed (FR-016).

## Appendix: Spark probes

Run with `lib/python/.venv/bin/python` (PySpark 4.1.1) in local mode. Results as observed:

| SQL                                                                                    | Result                            |
| -------------------------------------------------------------------------------------- | --------------------------------- |
| `flatten(array(array(1,2), null, array(3)))`                                           | `null`                            |
| `flatten(array(array(1,null), array(3)))`                                              | `[1, null, 3]`                    |
| `transform(array('a', null, 'b'), x -> x is null)`                                     | `[false, true, false]`            |
| `(array(named_struct('f','A'), null, named_struct('f','B'))).f`                        | `['A', null, 'B']`                |
| `get(array('a', null, 'b'), 1) is null`                                                | `true`                            |
| `size(array('a', null, 'b'))`                                                          | 3                                 |
| `array_distinct(array('a', null, null, 'b'))`                                          | `['a', null, 'b']`                |
| `array_union(array('a', null), array(null, 'b'))`                                      | `['a', null, 'b']`                |
| `exists(array('a', null), x -> x = 'x')`, `forall(array(true, null), x -> x)`          | `null`, `null`                    |
| `array_max(array(1, null, 3))`                                                         | 3                                 |
| `slice(array('a', null, 'b'), 2, 2)`, `concat(array('a', null), array('b'))`           | `[null, 'b']`, `['a', null, 'b']` |
| `explode(array('a', null, 'b'))`; over a null array; `explode_outer` over a null array | three rows; no row; one null row  |
| `arrays_zip(array('a', null, 'b'), array(null, named_struct('id','x')))`               | three non-null structures         |
| `arrays_zip(cast(null as array<string>), array(...))`                                  | `null`                            |
| `named_struct('v', null) = named_struct('v', null)`; `array_distinct` of two such      | `true`; one kept                  |

Pruning, over a Parquet column `name array<struct<family, given, text>>`, read schema of the scan:

| Query                                                         | Reads              |
| ------------------------------------------------------------- | ------------------ |
| `name.family`                                                 | `name.family` only |
| `transform(name, x -> coalesce(x, named_struct(...))).family` | all of `name`      |
| `transform(name, x -> x.family)`                              | all of `name`      |
| `filter(name, x -> x is not null).family`                     | all of `name`      |
