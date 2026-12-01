# Dependency management

Python 3.12 is the supported runtime.
The direct dependencies are in three manifests that people maintain by hand.

| Manifest | Environment |
|---|---|
| `requirements.txt` | Core application |
| `requirements-dev.txt` | Lint and tests |
| `requirements-stream.txt` | Streaming with Twelve Data, and the TickStream feed |

Each manifest has a `.lock` file next to it.
A lock file pins every transitive package and carries a SHA-256 hash for every accepted file.
A lock file works on Windows and on Linux.

## Install

Install from a lock file, never from a manifest.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip==26.2.1
python -m pip install --require-hashes -r requirements.lock
```

Use `requirements-dev.lock` for lint and tests.
Use `requirements-stream.lock` on top of the core lock when you turn streaming on.
The streaming lock keeps the exact versions of the core lock.

## Change a dependency

- Edit the `.txt` manifest of the environment.
- Compile the lock file again with a tool that writes SHA-256 hashes, for example `uv pip compile --generate-hashes`.
- Read the version changes of the direct and the transitive packages.
- Run the lint and the tests before you commit the manifest and the lock file together.

Do not edit a lock file by hand.
Do not mix an optional environment into the core environment only to make the resolver succeed.

## Licences

`THIRD-PARTY-LICENSES.md` lists the licence of each locked package.
Make that file again when a lock file changes.
