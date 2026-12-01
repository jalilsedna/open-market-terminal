# Security policy

## Report a vulnerability

Do not open a public issue for a security problem.

1. Open the Security tab of this repository on GitHub.
2. Select "Report a vulnerability".
3. Describe the problem, the steps to repeat it and the version that you used.

The report stays hidden from the public until the maintainer publishes a fix.
Never put a real key or token in a report. Remove secrets from logs before you attach them.

## What to expect

The maintainer reads each report and replies as soon as possible. This is a small project, so a reply can take days.
You will hear when a fix is released.

## Supported versions

Only the latest release on the main branch receives fixes.

## Keys and tokens

This app reads vendor keys from the environment or from a `.env` file. Never commit a `.env` file.
If a key leaks, revoke it at the vendor first. Then make a new one.
