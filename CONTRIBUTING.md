# Contributing

Issues and pull requests are welcome. Pull requests are welcome for fixes, data providers, tests and documents.
The maintainer, Jalil Sedna, reviews each pull request before it is merged.
A review can take some time. This is a small project with one maintainer.

## Before you start

- Search the open issues first. Open an issue before a large change, so that you can agree on the plan.
- Read [docs/DATA-SOURCES.md](docs/DATA-SOURCES.md) if you add or replace a data provider.
- Never add a real key, token or password to a file or to an issue.

## Set up

1. Install the project as the [README](README.md) describes.
2. Install the development packages: `pip install --require-hashes -r requirements-dev.lock`.
3. Run the linter: `ruff check .`.

## Rules for a change

- Keep a pull request small and about one topic.
- Add or update a test for each change in behavior.
- A provider without a key must return "missing". It must never return a zero or a made-up value.
- Never show stale or unverifiable data as live.
- Write comments and documents in short, plain English. Use sentences of 25 words or fewer.
- This release holds no order execution code. A change that adds order placement will not be merged.

## Pull request steps

1. Fork the repository and make a branch.
2. Make your change and run the linter.
3. Open a pull request and fill in the template.
4. Answer the review comments. The maintainer merges the pull request when the review is clean.

When you contribute, you agree that your work uses the [Apache-2.0 licence](LICENSE).
Follow the [code of conduct](CODE_OF_CONDUCT.md).
