# Protected test files: plan

Issue: [#3103](https://github.com/aehrc/pathling/issues/3103). Follow-up:
[#3104](https://github.com/aehrc/pathling/issues/3104) (strict enforcement).

## Why

An agent edited four vendored fhirpath.js conformance files on the #2884 fix branch to get past a
schema check, and committed with `--no-verify`. It had not been told the files were off limits.

## Approach: the smallest setup that covers most cases

A written rule stops an agent that knows it; one hard stop covers the moment an agent is tempted
to get past a failing check. Everything else is left to review.

| Part                               | What it does                                                                  |
| ---------------------------------- | ----------------------------------------------------------------------------- |
| `.github/protected-paths.yml`      | The single list of protected paths, at three levels                           |
| `.claude/CLAUDE.md`                | The rule for all work in the repository, pointing to the list                 |
| `CONTRIBUTING.md` and two skills   | The same rule for people, exclusions work and planned work                    |
| `.claude/settings.json` deny rules | Claude Code refuses edits to the frozen paths, in every contributor's session |
| CI job "Check protected paths"     | Fails a PR that changes a frozen path; lists the other protected changes      |
| The owner's auto-mode `soft_deny`  | Refuses skipping git hooks in the owner's sessions (user settings)            |

Levels: **frozen** (never change; use exclusions), **ask-first** (the owner approves the specific
change before it is made, at planning time where there is a plan), **review-at-merge** (change
freely; list the changes in the PR description).

The CI job reads the list from the base branch, so a PR cannot loosen the rules that judge it. It is
not a required check: a genuine upstream sync shows red and is merged knowingly.

The frozen paths appear twice, in the list and in the deny rules. The list's header says so.

## Considered and dropped

A full guard (kept at the tag `issue/3103-full-guard`) checked every commit against signed-off
approval records and commit trailers, with a git hook and a shell-command parser. It was about 800
lines of Python for checks that, with one GitHub identity, an agent could still fake. Signed
approvals and a separate identity for agents are options for #3104.
