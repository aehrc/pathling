# Commit and pull request templates

Read at Step 9 (the feature commit), Step 10 (the review fix), Step 11 (push and PR), and Step 12
(CI) of `implement-pathling`.

Do not add attribution to an AI model or tool, such as a `Co-Authored-By` trailer or a "Generated
with" footer, to commits or the PR.

## Commit

CONTRIBUTING.md governs the shape: a type prefix, a short summary of the objective, and a body
explaining why the change was needed rather than restating the diff.

```bash
git add <specific files>
git commit -m "$(cat <<'EOF'
feat: Support <capability> (#<N>)

<why this was needed and what it enables, a few sentences>
EOF
)"
```

## Folding in a review fix

Review runs before the first push, so the history is still private and worth keeping clean. Fold
the fix into the commit it belongs to:

```bash
git add <specific files>
git commit --amend --no-edit          # when it belongs to the most recent commit
```

When the fix spans several commits, or the original commit message no longer describes what the
commit does, a separate commit is the better answer — rewriting further back buys little:

```bash
git commit -m "$(cat <<'EOF'
fix: Address review findings for #<N>

<what changed and why>
EOF
)"
```

## Push and open the pull request

Always open the PR as a draft. Its title is a plain description of the change in sentence case,
without the commit type prefix: "Support the join function", not "feat: Support the join function".

```bash
git push -u origin issue/<N>
gh pr create --draft --repo aehrc/pathling --title "<short title, no type prefix>" --body "$(cat <<'EOF'
- <what was implemented>
- <key design decisions>

Resolves #<N>.

## Verification

- <test classes added or extended, and the result>
- <each exclusion removed or narrowed, and the cases that now pass, or "no exclusions matched this feature">
EOF
)"
```

Keep the body short. Report what was verified and how, not a narrative of the work.

When Step 0 resolved `<base>` to something other than `origin/main` (a `--base` override), add
`--base <branch>` to the `gh pr create` command above, where `<branch>` is `<base>` with any
`origin/` prefix stripped (for example `fix/local_claude`, not `origin/fix/local_claude`). Without
it, `gh pr create` defaults to the repository's default branch (`main`) regardless of what ref the
branch was actually built from, and the opened PR's diff would include every commit unique to the
override base — not just this issue's work. Retarget with `gh pr edit --base main` once that
override base has merged into `main`, at which point the diff collapses to just the feature commits.

## Watch CI

```bash
gh pr checks <PR number> --repo aehrc/pathling --watch
gh run view <run ID> --repo aehrc/pathling --log-failed   # for a failed check
```

Checks take a short time to register after a push. "No checks reported" means that they have not
started, not that they have passed. After pushing a fix, confirm that the checks being watched are
for the new commit.
