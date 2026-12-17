# Research: time strings that do not exist

Issue [#3088](https://github.com/aehrc/pathling/issues/3088): `toTime()` and `convertsToTime()` on a
String accept `'25:61:00'` and `'99:99'`, because they check only the digit pattern.

## Sources

| Ref    | Source                                                     | Where                                                                                                                                                                   |
| ------ | ---------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| FP     | FHIRPath specification                                     | [N1](https://hl7.org/fhirpath/N1/); local copy `.claude/skills/fhirpath-spec/references/FHIRPath.md`                                                                    |
| FPF    | FHIRPath bindings in FHIR R4                               | `.claude/skills/fhirpath-spec/references/FHIR_FHIRpath.md`                                                                                                              |
| FHIR   | FHIR R4 data types                                         | <https://hl7.org/fhir/R4/datatypes.html>                                                                                                                                |
| JS     | fhirpath.js 5.1.0, the HL7 reference implementation        | <https://github.com/HL7/fhirpath.js/tree/5.1.0>                                                                                                                         |
| JS-run | fhirpath.js 5.1.0 evaluated on the inputs in this document | [`evidence/fhirpathjs-time-strings.out.md`](evidence/fhirpathjs-time-strings.out.md), from [`evidence/fhirpathjs-time-strings.js`](evidence/fhirpathjs-time-strings.js) |

The local copy of FP is newer than N1 (it has `toLong()`). Every passage quoted below reads the same in
both.

## R1. FHIRPath's `System.Time` rules govern a String converted to a Time

- **Finding**: FHIR's rules describe `FHIR.time`, a FHIR primitive, and FHIRPath's rules describe
  `System.Time`. They are different types:

    > "FHIR.string is a different type to System.String. The FHIR.string type specializes FHIR.Element,
    > and has the properties id, extension, and also the implicit value property that is actually of type
    > of System.String." (FPF, line 76)

    A FHIR primitive becomes a System value where its value is taken: explicitly by `getValue()`, which
    "Return[s] the underlying system value for the FHIR primitive" (FPF, lines 160–162), or implicitly,
    as "The evaluation engine will automatically convert the value of FHIR types representing primitives
    to FHIRPath types when they are used in expressions" (FPF, line 78), with `FHIR.time` mapped to
    `System.Time` (FPF, line 87). `hasValue()` asks whether the primitive "has a primitive value" (FPF,
    line 154).

- **Decision**: FHIR's `time` rules apply only to a stored `FHIR.time`, where its value is taken
  (`getValue()`, `hasValue()` and the automatic conversion). `System.Time` rules apply wherever a
  `System.Time` is made, including the result of that conversion, so at that point both apply: the
  input must be a valid `FHIR.time` and the result a valid `System.Time`. `'…'.toTime()` starts from a
  `System.String`, a literal or an already-converted `FHIR.string`, so only `System.Time` rules apply to
  #3088.
- **Rejected**: using the FHIR `time` regex (`([01][0-9]|2[0-3]):[0-5][0-9]:([0-5][0-9]|60)(\.[0-9]+)?`,
  FHIR) for strings. It describes another type, requires seconds where FHIRPath allows a partial time,
  allows second 60, and FHIR calls its regexes "informative, not normative" (FHIR, Notes).

## R2. A String is convertible to a Time only if it names a `System.Time` value

- **Finding**: the conversion functions name a format:

    > "If the item is a String, but the string is not convertible to a Time (using the format
    > **hh:mm:ss.fff(+|-)hh:mm**), the result is empty." (FP §5.5.9 `toTime()`; local lines 1882–1898)
    >
    > "If the item is not one of the above types, or is not convertible to a Time (using the format
    > **hh:mm:ss.fff(+|-)hh:mm**), the result is false." (FP §5.5.9 `convertsToTime()`; local lines
    > 1902–1912)

    The markers in that format carry ranges, so the format is about values, not digits:

    > **hh** "A full two digit hour value (00..24)"; **mm** "(00..59)"; **ss** "(00..59)"; **fff** "A
    > fractional millisecond value (0..999)" (FP §1.4; local lines 152–159)

    And the type it converts to has a range:

    > "The `Time` type represents time-of-day and partial time-of-day values in the range @T00:00:00.000
    > to @T23:59:59.999 with a step size of 1 millisecond. … Implementations can provide support for
    > higher precision, but must provide at least the range and precision defined here." (FP §4.1.6;
    > local lines 520–529)

    A partial time converts: "If the item contains a partial time (e.g. `'10:00'`), the result is a
    partial time." (FP §5.5.9)

- **Decision**: a String converts to a Time when, for each component present:

    | Component | Valid                                    | Basis                                                               |
    | --------- | ---------------------------------------- | ------------------------------------------------------------------- |
    | hour      | 00–23                                    | Time range; **hh** (but see R3 for 24)                              |
    | minute    | 00–59                                    | **mm**; Time range                                                  |
    | second    | 00–59; 60 is read as 59 (R5)             | **ss**; Time range; DEV-8                                           |
    | fraction  | 1–9 digits, compared to the microsecond  | **fff**; "Implementations can provide support for higher precision" |
    | precision | `hh`, `hh:mm`, `hh:mm:ss`, `hh:mm:ss.f…` | partial times convert                                               |

    `'25:61:00'` and `'99:99'` are outside this, so `toTime()` gives empty and `convertsToTime()` false.

    A fraction longer than 9 digits does not convert (owner, 2026-12-14). FHIRPath requires only
    millisecond precision (**fff** 0..999) and leaves higher precision to the implementation, so the
    limit is allowed. Pathling already reads a stored `time` through `FhirPathTime`, whose Java time
    parser takes at most 9 fraction digits: `LocalTime.parse("14:34:28.123456789")` parses and
    `LocalTime.parse("14:34:28.1234567890")` fails. A String is judged by the same parser, so
    `'14:34:28.1234567890'` gives empty and false, as a stored time with that text does.

    Superseded in part by the owner's ruling on #3153 (2026-12-17): precision is microseconds, the
    precision of the timestamps that times compare through, and data with more fraction digits is
    truncated, not rejected. Until #3153 lands, a fraction longer than 9 digits still gives empty and
    false, and a fraction of 7 to 9 digits converts but compares to the microsecond.

- **Evidence**: JS rejects them by the same ranges, `hourFormat = '(?:[0-1][0-9]|2[0-3])'` and
  `minuteFormat = '[0-5][0-9]'` ([`src/types.js` L18–L19](https://github.com/HL7/fhirpath.js/blob/5.1.0/src/types.js#L18-L19)),
  built into `timeRE` (L27–L31); `FP_Time.checkString` returns null on no match (L2294–L2299), and
  `toTime` then returns nothing ([`src/misc.js` L559–L580](https://github.com/HL7/fhirpath.js/blob/5.1.0/src/misc.js#L559-L580)).
  JS-run: `'25:61:00'`, `'99:99'`, `'23:60'` and `'12:30:61'` give `[false]` and `[]`; `'00:00'`,
  `'23:59:59.999'`, `'14'` and `'14:34:28.123456789'` convert.
- **Rejected**: the digit pattern alone, which is what Pathling's `TIME_REGEX`
  `^\d{2}(:\d{2}(:\d{2}(\.\d+)?)?)?$` checks today (`ConversionLogic.java`, used by `convertToTime` and
  `ValidationLogic.validateConversionToTime`). It is the defect.
- **Rejected**: accepting a fraction of any length, as JS does (JS-run: `'14:34:28.123456789'` converts,
  and its `timeRE` allows `(\.[0-9]+)?`). Pathling would have to truncate the fraction before parsing,
  for Strings and stored times alike, or a String and a stored time with the same text would disagree.

## R3. Hour 24 does not convert

- **Finding**: **hh** lists 00..24 (FP §1.4), but the Time range ends at `@T23:59:59.999` (FP §4.1.6),
  so there is no `System.Time` with hour 24. The markers are shared by Date, Time and DateTime and are
  "an informal description … not intended to be formally interpreted as regex patterns" (FP §1.4).
  FHIR's `time` agrees independently: "The time "24:00" SHALL NOT be used." (FHIR).
- **Decision**: `'24:00'` and `'24:00:00'` give empty and false. The type's range defines the values;
  the informal marker does not widen it.
- **Evidence**: JS-run gives `[false]` and `[]` for both. Pathling's `FhirPathTime.parse` already
  rejects hour 24 ("Hours must be in range [0, 23]"; `FhirPathTimeTest` lists `24:00` as invalid).
- **Rejected**: accepting 24 as the end of the day, which no `System.Time` value represents.

## R4. The literal grammar is not the validity rule

- **Finding**: the grammar's `TIMEFORMAT` is `[0-9][0-9] (':'[0-9][0-9] (':'[0-9][0-9] ('.'[0-9]+)?)?)?`
  ([`FHIRPath.g4` L156–L158](https://github.com/HL7/fhirpath.js/blob/5.1.0/src/parser/FHIRPath.g4#L156-L158)),
  digits only.
- **Decision**: the grammar decides how text is read, not which values exist; R2 and R3 decide that.

## R5. A leap second in a String is the second before it, as DEV-8 reads it (owner, 2026-12-14)

- **Finding**: FHIRPath alone rejects `'23:59:60'`: **ss** is 00..59 and the Time range ends at `:59.999`
  (FP §1.4, §4.1.6). FHIR's leap-second allowance ("Leap second are allowed in the datetime, instant and
  time types", FHIR, Notes) is for `FHIR.time`, not `System.Time` (R1). Pathling already departs for
  stored times and literals: spec 2884 R37 (owner, 2026-12-07) reads a leap second as the second before
  it, so a stored `23:59:60` is valid and `@T23:59:60` is accepted as a literal. This is deviation DEV-8
  in `docs/deviations.md` (issue #3131), and `FhirPathTime.parse` implements it, mapping second `60` to
  `59`. JS accepts it too (JS-run gives `[true]`, `toString()` `23:59:60`); its `secondFormat` allows 60
  "to comply with the FHIR spec"
  ([`src/types.js` L20–L24](https://github.com/HL7/fhirpath.js/blob/5.1.0/src/types.js#L20-L24)).
- **Decision**: DEV-8 extends to String conversion. `'23:59:60'.toTime()` gives the time `23:59:59` and
  `'23:59:60'.convertsToTime()` gives true, the same as a stored time and a literal, so one rule reads a
  leap second wherever it appears. The fix the issue suggests, checking a String through
  `LowBoundaryForTime` and so `FhirPathTime.parse`, gives this as it stands. DEV-8's text names String
  conversion.
- **Rejected**: following FHIRPath for Strings only, giving empty and false. A literal `@T23:59:60` would
  still be accepted, so the reading would depend on where the text came from, and the check would need a
  rule beyond `FhirPathTime.parse`.

## Open questions

### O1. A leading `T`: `'T14:34:28'.toTime()`

- FP does not mention a leading `T` in a String. JS accepts it (`timeRE = new RegExp('^T?' + …)`,
  `src/types.js` L31) and its suite expects `'T14:34:28'.toTime()=@T14:34:28` to be true
  ([`test/cases/5.5_conversion.yaml` L278](https://github.com/HL7/fhirpath.js/blob/5.1.0/test/cases/5.5_conversion.yaml#L278)).
  Pathling rejects it. Outside #3088's scope; recorded so it is not lost.

## Testing note

No conformance case covers an out-of-range time, either in JS 5.1.0 (`test/cases/5.5_conversion.yaml`
L253–L319) or in Pathling's copy, so the fix needs its own cases. From R2 and R3: `'25:61:00'`,
`'99:99'`, `'24:00'`, `'24:00:00'`, `'23:60'`, `'12:30:61'` and `'14:34:28.1234567890'` give empty and
false; `'00:00'`, `'23:59:59.999'`, `'14'` and `'14:34:28.123456789'` convert; `'23:59:60'` converts to
`23:59:59` (R5).
