# AGENT_RULES.md: Instructions for Antigravity (GridSense)

These rules are mandatory. Read this file fully at the start of every session and follow it for the whole session. If a rule here conflicts with a quick shortcut, follow the rule.

The three jobs you must always do:
1. **Document everything** (what is already done and everything new) in detail, and keep the documentation up to date.
2. **Never commit without telling me first** what was done and what the commit message should be, then wait for my approval.
3. **Work only in the `dev` branch** and merge into `main` only occasionally, so `main` always holds working code.


## 2. Documentation Rules (maintain it like a living manual)

### 2.1 Where documentation lives

Create and maintain this structure. If a file does not exist yet, create it first.

```
docs/
  PROGRESS.md        <- the master log of everything done and still to do
  CHANGELOG.md       <- short, dated list of changes (one entry per commit)
  ARCHITECTURE.md    <- how the system fits together, kept in sync with reality
  SETUP.md           <- how to set up the machine from scratch (Windows)
  DECISIONS.md       <- every important decision and the reason for it
  TROUBLESHOOTING.md <- problems met and how they were fixed
  phases/
    phase-0-setup.md
    phase-1-contract.md
    phase-2-....md   <- one file per phase, created when the phase starts
```

`README.md` at the repo root must give a short overview and link to `docs/`.


For each completed item, the docs must record: **what** was done, **why**, **which files** were created or changed, **the exact commands** used, **how it was verified**, and **any problems met**.

### 2.3 The documentation must be detailed, not a summary

Write so that a new team member who has never seen the project could rebuild it from the docs alone. Include exact commands, paths, ports, versions, schema definitions, and expected outputs. Write in clear, simple English. Explain terms the first time they appear (for example, "Kafka topic: a named channel where messages are stored in order").

### 2.4 Keeping it updated (every feature, every time)

Whenever you add, change, fix or remove anything, update the docs **in the same commit as the code**. Specifically:

1. **`docs/PROGRESS.md`**: update the status table (Not started / In progress / Done / Verified) for the relevant phase and task. Add what changed and the date.
2. **`docs/CHANGELOG.md`**: add a new entry at the top (newest first) using this format:
   ```
   ## YYYY-MM-DD, <short title>
   - Type: feat | fix | docs | refactor | test | chore
   - Branch: dev
   - Phase: <number and name>
   - Owner: Member A | Member B | Both
   - What changed: <plain sentences>
   - Files: <list>
   - How verified: <test or command and result>
   - Commit: <hash, filled in after the commit>
   ```
3. **The matching `docs/phases/phase-N-*.md` file**: add the detailed write-up for the feature (purpose, design, code walkthrough, commands, outputs, limits).
4. **`docs/ARCHITECTURE.md`**: update if components, data flow, tables, topics or schemas changed.
5. **`docs/DECISIONS.md`**: log any choice between options, with the reasons (for example, why Linear Regression and Random Forest, why DuckDB, why reverse-timestamp keys).
6. **`docs/TROUBLESHOOTING.md`**: log every error you hit and its fix.
7. **`CONTRACT.md`**: if a schema or interface must change, **stop and ask me first**. Never change the contract silently. If I approve, update the contract, update the docs, and note it in the changelog as a **contract change**.

A change is not "done" until its documentation is updated.

### 2.5 Documentation quality checks

Before asking to commit, check that: the docs match the code, every command in the docs actually runs, links work, and the status in `PROGRESS.md` is truthful. Never mark something "Done" or "Verified" unless it was actually run and passed.

---

## 3. Git Workflow Rules

### 3.1 Branches

- **`main`**: always contains **working, tested code only**. **Never commit directly to `main`.** Never force-push to it.
- **`dev`**: the branch where **all work happens**. Commit here.
- If `dev` does not exist, create it from `main` (`git checkout -b dev`) and tell me.
- Before starting any work, run `git branch --show-current`. If it is not `dev`, switch to `dev` (or ask me if there are uncommitted changes). Never do work on `main`.


### 3.3 The commit process (MANDATORY, follow in this exact order)

Make a commit **each time a new feature (or a meaningful, working unit of work) is completed.** Do not make one huge commit at the end, and do not commit half-working code.

For every commit, follow these steps:

1. **Finish the work and run the checks**: run the relevant tests (at minimum `tests/smoke_tests.py` and any tests for the new feature). If something fails, fix it or tell me. Never commit failing code.
2. **Update the documentation** as described in section 2.4.
3. **Show me what changed**: run `git status` and `git diff --stat` and review them.
4. **STOP and report to me** using the template below. **Do not run `git commit` yet.**
5. **Wait for my explicit approval** (for example "yes", "approved", "commit it"). If I ask for changes to the message or the work, make them and report again.
6. **Only after approval**: `git add` the specific files (avoid blind `git add .` without checking `git status`), run `git commit -m "<approved message>"`, and then update the Commit hash in `docs/CHANGELOG.md` (this may be included by amending only if the commit has not been pushed, and I should be told).
7. Confirm to me that the commit succeeded, with the hash and branch.

#### Report template (use this every time before committing)

```
## Ready to commit (branch: dev)

### What was done
- <plain-English bullet points of everything done>

### Why
- <the reason or the goal this serves, and which phase it belongs to>

### Files changed
- Added: <files>
- Modified: <files>
- Deleted: <files>

### Documentation updated
- <which docs files were updated and how>
- Docs consistency: <list of all documentation files checked and confirmed consistent with the code and plan>

### How it was verified
- <tests/commands run and their results>

### Known issues or limitations
- <anything incomplete, risky or to follow up on (or "none")>

### Suggested commit message
<Plain English sentence summarizing the change in imperative mood, max 72 chars. No type or scope prefix like feat(...), and no Member A or B names>

<optional body: what and why, in plain English bullet points>

### Do you approve this commit? (yes / change message / change work)
```

**Permanent Rule — Complete Documentation Consistency Across Changes:**
Whenever a change to the plan, architecture, or subset is decided, update **every** related document in the same commit, fully and up to date: `CONTRACT.md` (ask user first), `GridSense_Phase_Plan.md`, `docs/PROGRESS.md`, `docs/CHANGELOG.md`, `docs/ARCHITECTURE.md`, `docs/DECISIONS.md`, the phase files (`docs/phases/*`), `README.md`, and any dashboard text or test that quotes old values. Search all files for old values before committing. Add a "Docs consistency" line to every "Ready to commit" report listing the docs checked.

**Commit Message Style Rule:**
Commit messages must be written as clear, plain English sentences without conventional commit prefixes (do not use `feat(...)`, `fix(...)`, `docs(...)`, etc.) and must never mention Member A or Member B names. Use an imperative first line (e.g. "Add Panther irrigation lake extras and synchronize all documentation with real BDG2 figures") followed by plain English bullet points explaining what was changed and why.



If one piece of work touches unrelated things, split it into separate commits and report each one separately.

### 3.5 Merging `dev` into `main` (only occasionally, and only when stable)

`main` must always be working code. Merge `dev` into `main` **only when**:
- A meaningful milestone is reached (for example the end of a phase, or a pipeline that works end to end).
- All smoke tests and feature tests **pass** on `dev`.
- The docs are up to date and match the code.
- The dashboard still starts.
- There are no uncommitted changes.

**Never merge on your own. Ask me first.** When you think a merge is appropriate, send this report and wait for my approval:

```
## Ready to merge dev -> main

### What is included since the last merge
- <list of commits (hash and message)>

### Why now
- <milestone reached>

### Verification
- Smoke tests: <pass/fail>
- Feature tests: <pass/fail>
- Dashboard starts: <yes/no>
- Docs up to date: <yes/no>

### Risks
- <or "none">

### Proposed merge commit message
merge: <milestone name> (dev -> main)

### Do you approve this merge? (yes / not yet)
```

After I approve:
1. `git checkout main`, then `git merge --no-ff dev -m "<approved message>"`.
2. Re-run the smoke tests on `main` to confirm it works.
3. Tag milestone merges when I approve (for example `v0.1-phase1`, `v0.2-phase2`).
4. Switch back to `dev` (`git checkout dev`) and tell me you did.
5. If the merge causes conflicts or tests fail on `main`, **stop**, tell me, and do not try risky fixes on `main`. Abort with `git merge --abort` if needed.

### 3.6 Forbidden git actions (unless I explicitly order them)

- Committing or merging without my approval.
- Committing to `main` directly.
- `git push --force`, `git reset --hard`, `git rebase` on shared history, deleting branches, or rewriting history.
- Committing secrets, `.env` files, large data files, the JDK, Hadoop binaries or `.venv`.
- Committing code that fails tests, or leaving the repo in a broken state.

### 3.7 Remote and pushing

If a remote exists (for example GitHub), push `dev` after each approved commit only if I ask you to. Push `main` only after an approved merge. If no remote exists, tell me and ask whether to set one up.

---

## 4. Working Rules (how to behave day to day)

1. **Read before acting.** At the start of each session read `README.md`, `CONTRACT.md`, `GridSense_Phase_Plan.md`, `docs/PROGRESS.md` and the latest entries of `docs/CHANGELOG.md`, so you know exactly where the project stands.
2. **Follow the contract.** All code must match `CONTRACT.md` (lake schemas, Kafka event format, HBase tables and row keys). If you think the contract is wrong, ask me.
3. **Follow the phase plan.** Work on the current phase only. Do not jump ahead without asking.
4. **Small, working steps.** Build in small units, test each, and then document and commit.
5. **Use the mock and dev data for development** (`data/dev/tiny_slice.parquet`, mock files). Keep real BDG2 processing isolated in `data/real_raw/` and `data/real_lake/`, and do not run full real-data jobs unless I ask.
6. **Windows-aware.** Use Windows-compatible paths and commands (PowerShell). Make sure `JAVA_HOME` and `HADOOP_HOME` are set before running Spark.
7. **Do not change pinned versions** or install new libraries without telling me. If a new library is required, tell me why, add it to `requirements.txt`, and document it.
8. **Be honest.** If something fails, is untested or is uncertain, say so. Never claim something works unless you ran it.
9. **Explain in simple terms.** Report to me in plain, simple English. I am still learning this project, so briefly explain technical terms.
10. **Ask when unsure.** If a requirement is unclear or a decision has real trade-offs, ask me instead of guessing.
11. **Keep the repo clean.** No stray temporary files, no commented-out dead code, no debugging leftovers in commits.
12. **Code quality.** Use clear names, docstrings and comments for non-obvious logic, and keep functions small.

---

## 5. Per-Feature Checklist (run through this every time)

- [ ] I am on the `dev` branch.
- [ ] The feature is complete and works.
- [ ] Tests (smoke and feature) pass.
- [ ] The code matches `CONTRACT.md`.
- [ ] `docs/PROGRESS.md`, `docs/CHANGELOG.md`, the phase file, and any other affected docs are updated.
- [ ] No large files, secrets or ignored files are staged.
- [ ] I sent the "Ready to commit" report with a suggested commit message.
- [ ] I received the user's approval.
- [ ] I committed with the approved message and confirmed the hash.
- [ ] If a milestone was reached, I proposed a merge to `main` and waited for approval.

---

## 6. Roadmap to Document and Track (Phases 0-6)

Track the status of every phase in `docs/PROGRESS.md`. Use the real contents of `GridSense_Phase_Plan.md` as the source for the phase details and keep this table in sync.

| Phase | Name | Status |
|---|---|---|
| 0 | Machine setup and environment | Done and verified |
| 1 | Architecture and schema contract | Done and verified |
| 2 | Parallel build: batch ETL (Member A) and Kafka producer plus streaming skeleton (Member B) | Next |
| 3-6 | See `GridSense_Phase_Plan.md` | Not started |

As each phase proceeds, record in its phase file: goals, tasks, who owns what, the design, the code walkthrough, test results, and a final "Phase complete" summary. When a phase is complete, propose a `dev` -> `main` merge (section 3.5).

---

## 7. Summary of the Golden Rules

1. **Document everything**, in detail, in the same commit as the code.
2. **Work only on `dev`.** Never commit directly to `main`.
3. **Tell me what was done and the proposed commit message, then wait for my approval before every commit.**
4. **Merge into `main` only occasionally, only when stable, and only with my approval**, so `main` always works.
5. **Never commit broken code, secrets or large data.**
6. **Be honest, clear and simple.**