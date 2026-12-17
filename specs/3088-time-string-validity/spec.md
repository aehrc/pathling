# Spec: reject times that do not exist when converting a string to a time

Issue [#3088](https://github.com/aehrc/pathling/issues/3088). Decisions agreed on the issue
([comment](https://github.com/aehrc/pathling/issues/3088#issuecomment-7691797747)); evidence in
[`research.md`](research.md) and [`evidence/`](evidence/).

## Problem Statement

A FHIRPath user who converts a String to a Time gets a Time for text that names no time of day.
`'25:61:00'.convertsToTime()` is true and `'25:61:00'.toTime().exists()` is true, because the
conversion checks only that the text has two-digit groups. The Time that results is not one: it
converts to empty wherever it is used, so `toString()` and every comparison on it give empty, and
`'25:61:00'.toTime().convertsToTime()` is false. Since stored invalid times became elements that
convert to empty (#3079), nothing fails, so the user gets a silently wrong answer, such as a filter
that counts a row it should have rejected.

## Solution

A String converts to a Time only if it names a FHIRPath Time, which runs from `@T00:00:00.000` to
`@T23:59:59.999` and may be partial. For any other String, `toTime()` gives empty and
`convertsToTime()` gives false, as FHIRPath requires. Strings are judged by the same rule that already
judges stored times and Time literals, so the three agree, including the one accepted departure: a
leap second is read as the second before it (DEV-8).

## User Stories

1. As a FHIRPath user, I want `'25:61:00'.convertsToTime()` to be false, so that I can tell valid times
   from invalid text before converting.
2. As a FHIRPath user, I want `'25:61:00'.toTime()` to be empty, so that an invalid time does not look
   like a value that exists.
3. As a FHIRPath user, I want `'99:99'.toTime()` to be empty, so that text with out-of-range hours and
   minutes is not a time.
4. As a FHIRPath user, I want an hour above 23 to be rejected, so that `'24:00'` and `'24:00:00'` do not
   convert, because no FHIRPath Time has hour 24.
5. As a FHIRPath user, I want a minute above 59 to be rejected, so that `'23:60'` does not convert.
6. As a FHIRPath user, I want a second above 60 to be rejected, so that `'12:30:61'` does not convert.
7. As a FHIRPath user, I want a leap second to convert to the second before it, so that
   `'23:59:60'.toTime() = @T23:59:59` is true, as it is for a stored time and for the literal
   `@T23:59:60`.
8. Withdrawn. It asked for `'23:59:60'.toTime().toString()` to give `'23:59:60'`. A System value is
   canonical and `toString()` presents it (#3158), so it should give the canonical value; that is
   #3159, and this spec does not change `toString()`.
9. As a FHIRPath user, I want `'23:59:60'.convertsToTime()` to be true, so that it agrees with
   `toTime()`.
10. As a FHIRPath user, I want a partial time with only an hour, such as `'14'`, to convert to a partial
    time, so that partial times keep working.
11. As a FHIRPath user, I want a partial time with an hour and minute, such as `'00:00'`, to convert, so
    that the earliest time of day is accepted.
12. As a FHIRPath user, I want `'23:59:59.999'` to convert, so that the latest millisecond of the day is
    accepted.
13. As a FHIRPath user, I want a fraction of up to 9 digits, such as `'14:34:28.123456789'`, to convert,
    so that a precise time is accepted. It is compared to the microsecond, the precision of a
    System.Time (#3153), so `'14:34:28.123456789'.toTime() = @T14:34:28.123456` is true.
14. As a FHIRPath user, I want a fraction of more than 9 digits, such as `'14:34:28.1234567890'`, to be
    rejected, so that a String is judged as a stored time with the same text is. This holds until
    #3153, under whose ruling such a fraction is truncated to microseconds, for Strings and stored
    times alike.
15. As a FHIRPath user, I want `toTime()` and `convertsToTime()` always to agree, so that
    `s.convertsToTime()` is true exactly when `s.toTime()` is not empty.
16. As a FHIRPath user, I want the empty collection still to give empty for both functions, so that
    empty propagation is unchanged.
17. As a FHIRPath user, I want more than one item still to be an error for both functions, so that
    singleton rules are unchanged.
18. As a FHIRPath user, I want a String taken from a FHIR `string` element, not only a literal, to be
    judged the same way, so that the result does not depend on where the text came from.
19. As a FHIRPath user, I want a converted time to compare correctly with other times, so that
    `'14:30'.toTime() < @T15:00` keeps working.
20. As a SQL on FHIR view author, I want a column computed with `toTime()` to be NULL for invalid text,
    so that my tables do not hold times that do not exist.
21. As a SQL on FHIR view author, I want a `where` clause using `convertsToTime()` to exclude rows with
    invalid text, so that filters are correct.
22. As a Pathling maintainer, I want one parser to decide what a time is for stored times, literals and
    Strings, so that the three cannot drift apart.
23. As a Pathling maintainer, I want DEV-8 to say that it covers String conversion, so that the
    departure from FHIRPath is recorded where it applies.
24. As a Pathling maintainer, I want the behaviour to be the same with Spark's ANSI mode on and off, so
    that the result does not depend on the cluster's settings.
25. As a Pathling maintainer, I want a value used more than once in the conversion to be evaluated once,
    so that a traced value is not reported twice.

## Implementation Decisions

- **One definition of a time.** The String branches of the `toTime()` conversion and of the
  `convertsToTime()` check, in the `fhirpath` module's conversion and validation logic, keep the
  existing pattern check and also require that the time's low boundary, computed by the
  `LowBoundaryForTime` SQL function, is not null. That function parses with `FhirPathTime`, which
  already decides what a stored time or a Time literal is. This follows the date path, which checks a
  String through the date range parser as well as its pattern.
- **What `FhirPathTime` already gives.** Hours above 23 are rejected; minutes above 59 and seconds above
  60 fail to parse; second 60 is read as 59 (DEV-8); a fraction is limited to 9 digits by Java's time
  parser. No change to `FhirPathTime` is needed. Times compare through `TimestampType` boundaries, so
  to the microsecond.
- **`toString()` is not changed here.** `toTime()` on a String still returns the String's text as the
  Time, so `toString()` gives the text converted, including `23:59:60`. That is a defect by the ruling
  of #3158, fixed for every System.Time by #3159, so no test pins it.
- **Bind once.** The conversion binds the input column once, as it does today, so a traced value fires
  once.
- **Leap second is a recorded departure.** DEV-8 in the deviations register covers String conversion,
  with the example `'23:59:60'.toTime() = @T23:59:59 // true` (spec 3088, research R5). This is done on
  the branch.
- **No change** to other conversions, to the Time literal, to stored-time reading, or to any public API.

## Testing Decisions

- **A good test** states an expression and its result, through the FHIRPath DSL, without depending on
  how the conversion is built.
- **Seam 1, the highest: the FHIRPath DSL**, in the conversion function DSL tests, for each input as a
  String literal. These expectations were approved by the owner on the issue:

    | Input                                                                                              | `convertsToTime()` | `toTime()`                 |
    | -------------------------------------------------------------------------------------------------- | ------------------ | -------------------------- |
    | `'25:61:00'`, `'99:99'`, `'24:00'`, `'24:00:00'`, `'23:60'`, `'12:30:61'`, `'14:34:28.1234567890'` | `false`            | empty                      |
    | `'00:00'`, `'14'`, `'23:59:59.999'`, `'14:34:28.123456789'`                                        | `true`             | that time; `= @T…` is true |
    | `'23:59:60'`                                                                                       | `true`             | `= @T23:59:59` is true     |

    The 10-digit input gives `false` and empty until #3153 truncates it to microseconds. The 9-digit
    input is compared with a 6-digit literal, as a Time literal that cannot be represented exactly
    becomes an error under the same ruling.

- **Seam 2: the time boundary functions**, in the time boundary unit tests, for the same inputs, as
  internal tests at the developer's discretion.
- **Prior art.** The date and dateTime String cases in the conversion function DSL tests; the invalid
  time cases in the time boundary tests and in the non-conformant query tests added by #3079.
- **No existing expectation changes.** No existing test expects an out-of-range time String to convert.
  No conformance case covers one, in fhirpath.js 5.1.0 or in Pathling's copy, so the YAML baselines do
  not change.
- **The module** `fhirpath`, run with ANSI on and off.

## Out of Scope

- A leading `T` in a String, as in `'T14:34:28'.toTime()`. fhirpath.js accepts it and its suite tests
  it; Pathling rejects it; FHIRPath does not mention it. It gets its own `bug` + `conformance` issue
  (research O1).
- Accepting fractions longer than 9 digits, in Strings or in stored times.
- Changing how a stored `FHIR.time` is read, or what `toString()` gives for a stored or converted
  time (#3159).
- `toDate()`, `toDateTime()` and other conversions, which already check their values.

## Further Notes

- Target: a pull request into `release/11.0.0` (milestone v11.0.0, `PoF_line`).
- The defect predates #3079; #3079 made it silent. Found as finding F16 in the #3079 review loop.
