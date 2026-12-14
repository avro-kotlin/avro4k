# AGENTS.md

Instructions for AI coding agents working on avro4k. [CONTRIBUTING.md](CONTRIBUTING.md) is the reference: read it entirely before changing anything. This file only sums up what agents get wrong most often.

## Before writing code

- **An issue comes first.** Every pull request must be linked to an issue describing the problem and the intended solution (performance issues included). If there is none, tell the human you work with to open one; don't open it yourself.
- **Don't act autonomously on GitHub.** Don't open pull requests or issues, and don't reply to review comments: a human does it, in their own words.

## While writing code

- Keep the change focused on the issue: no unrelated refactoring, renaming or reformatting.
- Prefer the simplest solution. Optimize only with benchmark evidence (see [benchmark](benchmark/README.md)).
- Follow the [code conventions](CONTRIBUTING.md#code-conventions), in particular:
  - `private` by default, then `internal`; never widen visibility without a reason.
  - Delete code that your change leaves without production callers.
  - Name things for what they are, never relative to the previous code (no `deserializeDirect`, `newX`, `resolvedX` when nothing is resolved…).
  - Comments describe the current code and its non-obvious *why*. Never mention the previous implementation, the diff or benchmark comparisons in the code: that goes in the pull request description.
  - No magic values (use named constants), no `!!`, least privilege: pass the value or method reference a component needs, not a whole instance it barely uses.
  - Never reorder the parameters of classes, data classes, constructors or functions.
- Follow the [test conventions](CONTRIBUTING.md#tests): test the behavior, not the implementation; add cases to the existing test file of the feature (e.g. `ArrayEncodingTest`); don't re-run tests across configurations already covered elsewhere.

## Before handing over

- Run `./gradlew actionsBeforeCommit check` (formatting, API dumps, the full test suite of every module) and make sure it passes. Never disable, skip or weaken a test.
- Re-read the whole diff against the conventions above, as a reviewer would.
- Draft the pull request description by filling in [the template](.github/pull_request_template.md) entirely: linked issue, what and why (including the simpler alternatives considered), how it was tested, and the **AI assistance** section stating which tool was used and for what.
- Use a [Conventional Commits](https://www.conventionalcommits.org/) title, scoped by module when relevant, e.g. `perf(core): ...`.
