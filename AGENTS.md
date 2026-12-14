# AGENTS.md

Instructions for AI coding agents working on avro4k.

**Read [CONTRIBUTING.md](CONTRIBUTING.md) entirely before changing anything.** It holds every rule and convention for this project, and they apply to you as much as to humans. This file only adds what is specific to agents.

## Before writing code

- **An issue comes first.** If the change has no issue describing the problem and the intended solution, tell the human you work with to open one; don't open it yourself.
- **Don't act autonomously on GitHub.** Don't open pull requests or issues, and don't reply to review comments: a human does it, in their own words.

## Before handing over

- Run `./gradlew actionsBeforeCommit check` and make sure it passes.
- Re-read the whole diff against the [code conventions](CONTRIBUTING.md#code-conventions) and [test conventions](CONTRIBUTING.md#tests), as a reviewer would.
- Draft the pull request description by filling in [the template](.github/pull_request_template.md) entirely, including the **AI assistance** section stating which tool was used and for what.
