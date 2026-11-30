# Contributing to Agent Knowledge

Use plain English in issues, commits, documentation and code comments. Follow the
[Code of Conduct](CODE_OF_CONDUCT.md). Report vulnerabilities privately through
[SECURITY.md](SECURITY.md). Omit generated-by lines and tool attribution signatures.

## Issues and commits

Search existing issues first. Use the [issue template](.github/ISSUE_TEMPLATE/issue.md) to
describe one problem, its impact and how to verify the outcome. Assign one type: `bug`,
`feature`, `maintenance`, `docs` or `question`. Add `ci` for tooling and `good first issue`
for small, self-contained work. Link duplicates to the original issue and close declined work
as **not planned**.

Branch from `main`. For issue #42, name the branch `42`. Use a short descriptive name for
work without an issue. Write a one-line commit message such as
`#42: reuse a ready index for duplicate Markdown` or `clarify the graph setup`. Check the
staged diff and include any changelog fragment with its change.

## Local checks

Use stable Rust with rustfmt and Clippy, Python 3.13, uv and just. Run `just setup` to
install the Python dependencies. The native API and graph worker use Cargo. From the root:

| Command | Checks |
|---|---|
| `just lint` | Rust formatting and Clippy, Python formatting and Ruff |
| `just type` | Python types |
| `just test` | Rust tests and Python integration tests against the release binaries |
| `just build` | Native API build and distributions for the Python passage worker |

Use `just format` to apply formatting and `just --list` to see the other commands.
The [CI workflow](.github/workflows/ci.yml) exercises the catalog with PostgreSQL.
The integration tests default to temporary SQLite databases locally.
Use synthetic Markdown and a controlled model response when testing extraction.
Changes to indexing should exercise the affected HTTP or MCP contract, including
duplicate uploads, interrupted jobs, scope and source citations as applicable.

## Pull requests and reviews

Open a draft [pull request](.github/pull_request_template.md) against `main`. Describe
the change, how to verify it and any migration steps. Use `Closes #42` to link a completed
issue. Mark the PR ready and request review from [@deyna256](https://github.com/deyna256) or
another maintainer. Request another look after addressing feedback.

Put line-specific findings inline. For each blocker explain the consequence and a fix or
check. Mark optional feedback with `Nit:` or `Question:`. Use **Summary**, **Blocking**,
**Non-blocking** and **Checked** in the review when relevant. Resolve blockers before
merging and file unrelated work separately.

Keep the [API contracts](README.md#private-index-api) and [architecture](ARCHITECTURE.md)
current in the same change. Check links for documentation changes. Keep research notes
and drafts in the ignored `.local/` directory. Shared documentation should stand on its own.

## Changelog and releases

For a change visible to users, add a short towncrier fragment in `changelog.d/`. Types
are `added`, `changed`, `deprecated`, `removed`, `fixed` and `security`. For example:

```sh
uv run towncrier create 42.fixed.md --content 'Keep citations scoped to the selected materials.'
```

Without an issue, use `+<name>.<type>.md`. Tests and internal refactoring need no fragment.
Use `just changelog` to preview the next entry.

To publish the three images and a GitHub Release:

1. On `main`, align the version in [Cargo.toml](api/Cargo.toml), [pyproject.toml](pyproject.toml)
   and [OpenAPI](api/openapi.json). Refresh the lockfiles if the version changed. Run
   `just changelog` to preview the notes and `just release-notes` to write them to
   [CHANGELOG.md](CHANGELOG.md). Commit the release preparation and push it to `main`.
2. Tag that commit and push the tag. For version `0.1.1`:

   ```sh
   git tag v0.1.1
   git push origin v0.1.1
   ```

3. The [release workflow](.github/workflows/release.yml) runs CI on the tagged commit,
   publishes the Linux/amd64 catalog (`0.1.1`), passage index (`0.1.1-chunks`) and graph index
   (`0.1.1-graph`) in the same GHCR package and lists their pull commands on GitHub Releases. A
   prerelease tag such as `v1.0.0-rc.1` is marked as a prerelease. If a run is
   interrupted, re-run the failed jobs on the same tag. An existing image from that
   commit is reused.

The workflow authenticates with GitHub's built-in token. For anonymous pulls, set the
container package visibility to **Public** in its GitHub package settings after the first
push. If a package was created manually, grant the repository Actions write access to it.
[GitHub Container registry documentation](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)

The Dockerfile has separate `catalog`, `chunks` and `graph` targets. The default target is the catalog. Include the
[Microsoft license](api/src/bin/graph/MICROSOFT-LICENSE) when distributing the graph binary.
