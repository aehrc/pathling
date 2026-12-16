# E43: Git hooks are enabled in every worktree, but they run the main checkout's copy of the hook files

- **Claim:** `core.hooksPath` is set once, in the shared `.git/config`, to the absolute path `<checkout>/.githooks`. All 28 worktrees inherit it. That directory belongs to the main checkout, which is on `main`, and holds one hook, `pre-commit` (the formatter). `origin/issue/2884` also has only `.githooks/pre-commit`. So a commit in any worktree runs the hook files as they are in the main checkout, not as they are on the worktree's own branch.
- **Status:** verified, by the orchestrator on 2026-12-08
- **How to check:** `git config --show-origin --get-all core.hooksPath`; `git -C <worktree> config --get core.hooksPath`; `ls <checkout>/.githooks`
- **Does not show:** whether agents ever commit with `--no-verify`. Whether other machines or clones have the setting; it is local configuration, not part of the repository.
