# Elekto.Mcp.Sql

Read-only MCP server for SQL Server, written in C# (.NET 10), distributed as a .NET tool on NuGet
(`Elekto.Mcp.Sql`) and listed in the MCP Registry as `io.github.elekto-com-br/elekto-mcp-sql`.

## Language

Everything in this repository is in English: code, comments, test names, commit messages,
documentation and the text the tools return. This holds even when the conversation with the
maintainer is in Portuguese. The only Portuguese is deliberate test data (accented extended
property values in `tests/Infrastructure/TestDatabase.cs`), which exercises Unicode text.

Do not use en or em dashes in prose written for this repository; use commas, colons, parentheses
or separate sentences.

## Line endings

LF everywhere (`.gitattributes`: `* text=auto eol=lf`). Never introduce CRLF.

## Layout

- `src/Program.cs`: host setup, stdio transport, server instructions.
- `src/Configuration/`: where connections come from (`ConnectionConfig`), the registry that lets
  the server start without any (`ConnectionRegistry`), and the guidance returned when none is
  configured (`SetupGuide`).
- `src/Tools/SqlTools.cs`: the 30 MCP tools. `ToolResponse` turns failures into `ok: false`
  content; `ServerInstructions` is what clients show the model on connecting.
- `src/Data/`: `SchemaReader` holds all SQL; every query is read-only, and `get_estimated_plan`
  only compiles, under `SET SHOWPLAN_XML ON` (`SchemaReader.EstimatedPlan.cs`). `ClauseValidator`
  parses `query_table`'s free-text `where` and `order_by` with ScriptDom before anything is sent, and
  the assembled command as one SELECT, and `get_estimated_plan`'s `query` as one SELECT and its
  `parameters` as literal values; any new free-text SQL must go through it, and through the check
  that asks SQL Server, on the connection, whether it reads any name in it as a refused function.
  Under SHOWPLAN a SELECT returns its plan, not its rows, so every check that reads runs before it is
  turned on. The plan cache and live activity tools (`SchemaReader.PlanCache.cs`,
  `SchemaReader.ActiveRequests.cs`) check VIEW SERVER STATE before reading: without it the session
  DMVs show only the caller's own session, without an error.
- `src/.mcp/server.json`: MCP manifest packed into the NuGet package; `$version$` is replaced at
  pack time, so it needs no edit for a release.

## Tools are the product

What a tool publishes in `tools/list` is all an agent has to choose it by, and Glama scores it
(TDQS). Every tool must keep its title, the read-only annotations, a described parameter list, and
a description that says what it does, when to use it and which sibling to use instead.
`tests/ToolDefinitionTests.cs` enforces this. Never claim in a description what the code does not
do; check `SchemaReader` first.

Optional parameters are non-nullable with a sentinel default (`""` or `0`); see the remarks on
`SqlTools` for why.

## Tests

```bash
dotnet build -c Release
dotnet test --no-build -c Release
```

Integration tests need a SQL Server: `ELEKTO_MCP_SQL_CONN_TEST`, LocalDB on Windows, or a
Testcontainers container through Docker. Unit tests alone:
`dotnet test --filter "FullyQualifiedName!~SchemaReaderTests"`.

## Dependencies

Package versions are locked: `Directory.Build.props` turns on `RestorePackagesWithLockFile`, and
each project keeps its `packages.lock.json`. CI and the publish workflow restore with
`--locked-mode`, so they fail when a lock file does not match its project. After changing a
`PackageReference`, run `dotnet restore` and commit the lock files with it; never edit them by hand.

## Workflows

The package runs on developers' machines with their database credentials, so the workflows keep
third-party code away from anything that can publish:

- Actions are pinned by full commit SHA, with the release in a comment (`# v7.0.1`); never by tag.
  Dependabot (`.github/dependabot.yml`) proposes updates for actions and NuGet packages.
- Restore, build and test (NuGet packages with build targets and analyzers, the test container) run
  only in jobs with read-only permissions and no secrets. The jobs that can publish
  (`id-token: write`, which logs in to nuget.org and the MCP Registry, and `contents: write`) run
  no code from the repository or from NuGet: they work from the package the build job made, and the
  one tool they download, `mcp-publisher`, is pinned by version and SHA-256.
- Every job gets the least permissions it needs; the default for both workflows is `contents: read`.
- Secrets reach a command through `env`, never interpolated with `${{ }}` into its text.
- `.github/scripts/verify-package.sh` checks the packed `.nupkg` the same way in CI and at release.

## Releases

1. Add a `## X.Y.Z - YYYY-MM-DD` section at the top of `CHANGELOG.md`; it becomes the GitHub Release
   notes. The README keeps no release history, only a link to the changelog.
2. Set `<Version>` in `src/Elekto.Mcp.Sql.csproj`; it must equal the tag.
3. Commit as `chore(release): X.Y.Z`, push, and wait for CI on `main` to pass.
4. Push the annotated tag: `git tag -a vX.Y.Z -m "X.Y.Z" && git push origin vX.Y.Z`.

The tag runs `.github/workflows/publish.yml`: a build job tests and packs with no credentials and
hands the `.nupkg` to a publish job, which attests its build provenance and pushes it to nuget.org
through Trusted Publishing, as the nuget.org user that the variable `NUGET_USER` names. No key is
stored, so when that login fails, nothing is published. Then come the GitHub Release, with the
package attached, and the MCP Registry publication (which waits for nuget.org to serve the
package). Glama rebuilds on each GitHub Release.

The README must keep `<!-- mcp-name: io.github.elekto-com-br/elekto-mcp-sql -->`: the MCP Registry
reads it to accept the package, and CI fails without it.

nuget.org shows the README packed in the package, which the `GeneratePackageReadme` target in the
csproj writes from the repository's: it leaves out every line that carries `<!-- nuget:omit -->`
and points each relative link to the file on GitHub at the release tag. nuget.org renders images
only from the hosts it trusts, so a badge from any other host (Glama's, for one) ends its line with
that marker; `verify-package.sh` fails on an image from an untrusted host, on a relative link and
on a marker left in the packed copy. Never start a line with the marker: GitHub takes a line that
begins with an HTML comment for raw HTML, and would not render the badge on it.
