# Contributing to avro4k

Thanks for your interest in avro4k! Contributions are welcome: bug reports, feature requests, fixes, performance improvements and documentation.

avro4k is maintained by a small number of people on their free time. Reviewing a pull request takes real effort, so this guide explains what we expect **before** you open one. Pull requests that don't follow it may be closed without review.

## TL;DR

1. **Every pull request needs an issue.** Ideally, discuss it with a maintainer before writing code, but you can also open the issue and the pull request at the same time.
2. **One pull request = one concern**, linked to its issue.
3. **Disclose any AI assistance** in the pull request description.
4. **You must understand and own your change**: explain why you chose this approach over simpler alternatives, and answer review comments yourself, in your own words.
5. **Keep it simple**: the right balance between performance, readability and maintenance, not the most clever code.
6. **Run the whole test suite locally** with `./gradlew actionsBeforeCommit check` before pushing, and make sure it passes.

## Issues first

Every pull request must be linked to an issue describing the problem (or the feature) and the solution you have in mind. The issue is where we agree that:

- the problem is real and in scope for avro4k,
- the proposed approach fits the library design (public API, binary compatibility, Avro spec compliance, performance).

The recommended path is to open the issue (or comment on an existing one) and wait for a maintainer's feedback before writing code. This avoids wasted effort on both sides, especially for new features and public API changes.

If you already have a fix ready, you can open the issue and the pull request at the same time: good-faith contributions are welcome. Just be aware that a pull request without prior discussion is more likely to be asked for a different approach, or to be closed if the issue turns out to be out of scope.

Pull requests without a linked issue will be closed. The only exceptions are typo fixes, broken links and small documentation clarifications.

## Keep it simple

avro4k is maintained on free time, so every line of code has a maintenance cost. We look for the right compromise between performance, readability and maintainability, not the most optimized or clever code.

- **Prefer the straightforward solution**, using the standard library, kotlinx-serialization or Apache Avro, over custom helpers re-implementing what they already do.
- **Optimize only with evidence.** A micro-optimization is welcome when a [benchmark](benchmark/README.md) shows a real gain on a hot path. Otherwise, it's added complexity for nothing.
- **Don't add abstractions "for later".** Solve the problem at hand.

For example, a hand-written helper computing the UTF-8 byte length of a string, just to avoid `string.encodeToByteArray().size` and its short-lived array, is extra code to maintain and test (surrogate pairs, invalid characters, …) for a gain that the JVM mostly absorbs. Unless a benchmark proves the opposite, the one-liner wins.

In the pull request description, **explain the choices you made** and the simpler alternatives you considered. If you can't explain why the extra complexity is worth it, it probably isn't.

## Code conventions

Formatting is handled by Spotless and ktlint. Beyond that, reviews keep coming back to the same points:

- **Smallest visibility.** Make declarations `private` unless they need to be used elsewhere, then `internal`. Anything `public` is part of the API (see the `*.api` files).
- **Remove dead code.** If your change leaves a function, class or parameter without any production caller, delete it instead of keeping it around for tests or "just in case".
- **Name things for what they are now**, not for how they differ from the previous code. `deserialize`, not `deserializeDirect` because it replaces another call; `descriptor`, not `resolvedDescriptor` when nothing is resolved. When a field exists only for an optimization, say it in its name, e.g. `reusedArrayDecoder`.
- **Comments describe the code, not its history.** No "before this change…", "this used to…" or "measured X% faster than the previous version": that belongs to the pull request description. Don't add comments that only restate how Kotlin, kotlinx-serialization or Avro work. Comment the non-obvious *why*.
- **No magic values.** Sentinel values like `-1` get a named constant, e.g. `COLLECTION_SIZE_NOT_DECODED_YET`. Initialize state with its meaningful default value.
- **Least privilege.** When a component only needs one part of another instance, give it that part (a value, or a method reference like `parent::onCollectionSizeDecoded`) instead of the whole instance: it keeps the dependency explicit and prevents later misuse. Pass the whole instance only when the component really uses most of it.
- **Don't reorder parameters** of classes, data classes, constructors and functions. It breaks callers using positional arguments (silently when two parameters have the same type), changes the `componentN` functions of data classes, and makes the diff harder to review. Add new parameters without moving the existing ones.
- **Avoid `!!`.** Restructure the code so the compiler knows the value isn't null (e.g. compute the first value before the loop) instead of asserting it.
- **Caches must be keyed on all their inputs.** When reusing a computed state, check every input it was computed from, and add a test where only one of them changes.

## Tests

- **Test the behavior, not the implementation.** Tests show what avro4k does for users (this class, this schema, these bytes give this result). They shouldn't assert internal details like which decoder instance is reused; a refactoring that keeps the behavior must not break them.
- **Put tests in the existing file for the feature**, e.g. array cases in `ArrayEncodingTest`, map cases in `MapEncodingTest`, records in `RecordEncodingTest`. Create a new file only when no existing one fits, and name it after the feature (e.g. `NestedStructuresTest` for arrays, maps and records nested in each other), not after your implementation.
- **Don't duplicate test matrices.** Each configuration (e.g. `validateSerialization`) is covered by its own tests: don't re-run your tests for every configuration. Use the configuration your case is about.

## AI-assisted contributions

We don't ban AI tools: many of us use them. But we've seen a growing number of pull requests opened by autonomous agents or generated with little human involvement, and they cost maintainers a lot of time for little value. So the rules are:

- **Disclosure is mandatory.** If an AI tool (Copilot, Claude, ChatGPT, Cursor, an autonomous agent, …) wrote a meaningful part of the code, tests, docs or the pull request description, say so in the pull request template, with the tool and what it was used for. Simple autocompletion doesn't need to be disclosed.
- **A human is accountable.** The pull request must be opened by a human who has read, understood and tested every line of it. "The AI did it" is not an answer to a review comment.
- **Answer reviews yourself.** Review discussions are between humans. Don't paste AI-generated replies to review comments; we'd rather read short, imperfect answers in your own words.
- **No autonomous agents.** Pull requests, issues or comments opened by bots or agents acting without a human in the loop are not accepted. Accounts behaving like this may be blocked.
- **Keep it focused.** No drive-by refactorings, mass renames, reformatting, or "improvements" unrelated to the problem being solved.
- **Re-read the generated code.** AI tools tend to name things after the change they made, leave comments comparing with the previous code, widen visibility and add tests for their own implementation. Clean that up before asking for a review (see [Code conventions](#code-conventions) and [Tests](#tests)).
- **Agents must follow [AGENTS.md](AGENTS.md)**, which adds the rules specific to AI tools.

Undisclosed AI-generated contributions, or authors who can't explain their own change, will be closed without further review.

## Development

### Requirements

- JDK 17+ to run the build (libraries target JVM 11 through Gradle toolchains)
- No local Gradle installation needed, use the wrapper (`./gradlew`).

### Project layout

| Module                        | Description                                              |
|-------------------------------|----------------------------------------------------------|
| `core`                        | The avro4k library itself                                |
| `confluent-kafka-serializer`  | Kafka serializers/deserializers for the schema registry  |
| `kotlin-generator`            | Kotlin code generation from Avro schemas                 |
| `gradle-plugin`               | Gradle plugin wrapping the generator                     |
| `bom`                         | Bill of materials                                        |
| `benchmark`                   | JMH benchmarks                                           |
| `example`                     | Usage examples                                           |

### Before pushing

```shell
./gradlew actionsBeforeCommit check
```

`actionsBeforeCommit` formats the code (Spotless + ktlint) and updates the public API dumps (`apiDump`). `check` runs the tests and verifies the API dumps.

- **Public API changes** are visible in the `*.api` files. Commit them. Any change there is reviewed carefully: breaking changes require a strong justification and a discussion in the issue first.
- **Run the tests yourself, all of them.** `check` runs the full test suite of every module, not only the ones you touched: a change in `core` can break the generator, the gradle plugin or the Kafka serializer. Don't rely on CI to find failures for you, and don't open a pull request with failing tests. Never disable, skip or weaken an existing test to make the build green: if a test needs to change, explain why in the pull request.
- **Tests are required** for bug fixes (a test that fails without the fix) and new features.
- **Performance-sensitive changes** to encoding/decoding should come with benchmark results (see [benchmark](benchmark/README.md)).
- **Documentation**: update the README (or the module README) when you change user-facing behavior.

### Commits and pull requests

- Use [Conventional Commits](https://www.conventionalcommits.org/) for the pull request title, scoped by module when relevant, e.g. `feat(core): support kotlin.time.Instant` or `fix(gradle-plugin): ...`. The title is used for the squash-merge commit and the release notes.
- Fill in the pull request template entirely.
- Keep pull requests small. Large changes should be split, after agreeing on a plan in the issue.
- Once a review has started, push new commits instead of rewriting existing ones, so reviewers can see what changed. Force-pushing is fine when rebasing onto `main` to resolve conflicts or catch up.

## Reporting bugs

Use the [bug report template](.github/ISSUE_TEMPLATE/bug_report.md) and include a minimal reproducer: the Kotlin classes, the Avro schema and the avro4k / Kotlin / kotlinx-serialization versions. A reproducer as a failing test is the best bug report.

## Security issues

Please don't open a public issue for security vulnerabilities. Use [GitHub private vulnerability reporting](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability) on this repository instead.

## License

By contributing, you agree that your contributions are licensed under the [Apache License 2.0](LICENSE), the license of this project.
