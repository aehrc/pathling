# Norms

The rules Pathling's behaviour is judged against, what may depart from them,
and how to change either. This framework is new, and is expected to change as
it is used.

## The hierarchy

Each layer derives from the ones above it, and a lower layer never overrides a
higher one. Architecture decisions sit above the external specifications: by
principle 1 Pathling follows them, but a decision may accept a departure from
one, which it then lists as one of its costs, and which the deviations register
records.

| Layer                   | Where                                        | What it holds                                                                           |
| ----------------------- | -------------------------------------------- | --------------------------------------------------------------------------------------- |
| Principles              | [`principles.md`](principles.md)             | The few rules every other rule derives from.                                            |
| Architecture decisions  | [`adr/`](adr/)                               | One decision each, where the principles leave a choice open, with the costs it accepts. |
| External specifications | FHIR, FHIRPath, SQL on FHIR, Parquet on FHIR | What Pathling implements.                                                               |
| Spec requirements       | `specs/<issue>-<name>/spec.md`               | The requirements (FR-nnn) of one piece of work.                                         |
| Code, then tests        | The modules                                  | What Pathling does, and what pins it.                                                   |

Beside the hierarchy:

- [`conformance.md`](conformance.md) defines the levels of conformance of FHIR
  data, as terms. It decides no behaviour, and the properties it lists are
  proposals.
- [`rulings.md`](rulings.md) holds the accepted reading of a rule that is
  unclear or contradicts itself. A ruling interprets a rule and departs from
  nothing.
- [`deviations.md`](deviations.md) holds the accepted departures from a rule.
- An issue labelled
  [`conformance`](https://github.com/aehrc/pathling/issues?q=is%3Aissue+label%3Aconformance)
  is a departure nobody accepted: a defect.

## Rules for writing them

- An ADR holds one decision, with the options it rejected, and lists its costs
  under its consequences. An ADR with costs says under **Revisit when** what
  would prompt a review of it, demand on its costs' issues included. It cites no
  spec requirement.
- A rule does not mention its exceptions: a ruling or a deviation names the rule
  it applies to, never the other way round. The one exception is an ADR's list
  of its own costs.
- A ruling exists only where a rule is genuinely unclear.
- Every entry shows a concrete example, with expressions and data in code
  blocks apart from the prose, and the result beside what the rule would give.
- Where an entry breaks a law a reader would expect to hold, such as
  `x + 0 = x`, it lists the law under **Surprising**.
- Ids are never reused. A retired entry is noted in its register's preamble.

## Deviation, cost or defect

When Pathling departs from a rule, ask: could a change that removes the
behaviour be merged without revisiting any decision?

- **Yes**: it is a defect. File an issue labelled `bug` and `conformance`,
  naming the rule and giving an example.
- **No, because an ADR causes it**: it is a cost of that ADR. Record it in
  `deviations.md` with **Cost of**, and list it in the ADR's consequences.
  Removing it means reassessing the ADR.
- **No, because it was chosen for itself**: record it in `deviations.md` with
  **Why** and **Revisit when**.

Either kind of deviation has one issue labelled `deviation`, linked from its
entry under **Issue**, where reports of the behaviour are closed as duplicates
and demand for a change collects.

A defect only becomes a deviation when the owner accepts it. Its issue is then
relabelled from `bug` and `conformance` to `deviation`, and the other way if
the acceptance is withdrawn.

## Making a change

1. Decide which layer the change belongs to, using the hierarchy and the test
   above.
2. Change that layer, and every document that links to what changed. A new ADR
   takes the next number in `adr/`.
3. Run the check below.
4. List the norms changed in the pull request's description.

## Checking consistency

```bash
python3 scripts/check-norms.py
```

It checks:

- that every link to an entry of a register resolves, and that no id heads
  more than one entry;
- that each deviation has its parts, including its issue, and is either a cost
  of an ADR or accepted for a reason with a revisit trigger;
- that each ADR lists exactly its costs, says when to revisit it if it has any,
  and cites no spec requirement;
- that the principles and the conformance levels mention no exception.

It cannot check meaning. A reviewer still checks that each example gives what
its entry says, that an ADR holds one decision, and that a ruling reads a rule
rather than departing from it.
