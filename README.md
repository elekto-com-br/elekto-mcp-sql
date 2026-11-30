# Elekto.Mcp.Sql

<!-- mcp-name: io.github.elekto-com-br/elekto-mcp-sql -->

[![.NET](https://img.shields.io/badge/.NET-10-512BD4)](https://dotnet.microsoft.com)
[![NuGet](https://img.shields.io/nuget/v/Elekto.Mcp.Sql.svg)](https://www.nuget.org/packages/Elekto.Mcp.Sql)
[![NuGet Downloads](https://img.shields.io/nuget/dt/Elekto.Mcp.Sql.svg)](https://www.nuget.org/packages/Elekto.Mcp.Sql)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)
[![CI](https://github.com/elekto-com-br/elekto-mcp-sql/actions/workflows/ci.yml/badge.svg)](https://github.com/elekto-com-br/elekto-mcp-sql/actions/workflows/ci.yml)
[![elekto-com-br/elekto-mcp-sql MCP server](https://glama.ai/mcp/servers/elekto-com-br/elekto-mcp-sql/badges/score.svg)](https://glama.ai/mcp/servers/elekto-com-br/elekto-mcp-sql)

Read-only MCP server for SQL Server 2017+ introspection and querying (tested on 2019 and 2022).
Exposes schema metadata, object definitions, and data queries via the MCP protocol (stdio),
allowing GitHub Copilot (and other MCP clients, like Claude, etc.) to understand your database structure
without storing credentials in the repository.

## ⚠️ Privacy and Data Security Warning

MCP servers act as a bridge between your local data and AI language models. When you use
this server with an AI assistant (such as GitHub Copilot, Claude, or others), the following
happens:

1. The AI agent calls tools on this server to read data from your SQL Server database.
2. The results — which may include table schemas, stored procedure definitions, or actual
   row data — are sent back to the AI agent and transmitted to the LLM provider's
   infrastructure for analysis.
3. **This means your data leaves your machine and is sent to a third-party service**
   (Microsoft, Anthropic, OpenAI, etc.), subject to their respective terms of service
   and privacy policies.

Before connecting this server to any database, carefully consider:

- What data could be read? Does it include PII, financial records, trade secrets,
  or other sensitive information?
- Who is the LLM provider and what are their data retention and privacy policies?
- Are you authorized to share this data with that third party under applicable laws
  and regulations?

**Recommendations:**

- Never connect to databases containing sensitive data unless you have explicitly assessed
  and accepted this risk.
- Use database accounts with the minimum required privileges (read-only, restricted to
  specific schemas where possible).
- Use `max_query_rows` to limit how much data can be returned in a single call.
- Prefer databases with anonymized or synthetic data for development and exploration.
- AI agents can be **extremely creative** in finding ways to execute a task. Altouht this server 
  is designed to be read-only and to validate all inputs, **there is always a risk of 
  unintended consequences** when exposing database access to an AI agent.

**Regardless of the precautions you take, the responsibility for any consequences arising
from the use of this tool rests entirely with you.** This software is provided *as is*
with no warranties of any kind.

## Available Tools

| Tool                       | Description                                                  |
| -------------------------- | ------------------------------------------------------------ |
| `list_databases`           | Databases registered in the configuration                    |
| `get_database_overview`    | High-level database summary (counts, size, connection metadata), and whether the login sees everything |
| `check_permissions`        | What the connected login can and cannot see, the GRANT that completes it, and whether it could write |
| `get_schema_summary`       | Aggregated metrics by schema (objects, rows, size)           |
| `list_schemas`             | Schemas in a database (excluding system schemas)             |
| `list_tables`              | User tables with schema, dates, approximate rows and estimated size; filterable by schema and name pattern |
| `list_views`               | User views, filterable by schema and name pattern            |
| `find_columns`             | Every table and view holding a column whose name matches a pattern |
| `list_procedures`          | User stored procedures (with basic complexity metrics)       |
| `list_functions`           | User-defined functions (with basic complexity metrics)       |
| `get_table_schema`         | Columns with unambiguous type declarations, all extended properties, PKs, FKs, checks, uniques and indexes with key order and declared key width |
| `get_view_definition`      | DDL definition + columns of a view, with the same column detail |
| `get_procedure_definition` | CREATE PROCEDURE text                                        |
| `get_function_definition`  | CREATE FUNCTION text                                         |
| `get_dependency_graph`     | Object dependency edges (FK + SQL dependencies)              |
| `get_table_usage`          | References to a table across FKs and SQL modules             |
| `get_data_profile`         | Column profile (null ratio, distinct count, min/max, top values) |
| `get_index_health`         | Duplicate/unused index diagnostics + missing-index suggestions + leftover hypothetical indexes |
| `get_table_statistics`     | Optimizer statistics of a table: last update, sample, modifications and distance to the automatic update; a statistic's histogram and density vector, and where a value falls in it |
| `get_optimizer_settings`   | Settings that change plans: compatibility level and cardinality estimator, statistics options, scoped configurations, Query Store state, server parallelism options and trace flags |
| `list_query_store_regressions` | Queries that got slower or heavier, vary the most or changed plan, comparing a recent window with the days before it, from the Query Store |
| `find_query_store_queries` | Query Store queries by part of their text or by the procedure, function or trigger that runs them, with their totals in a window |
| `get_query_store_history`  | One query's Query Store history: SET options, up to 20 plans with their compile times, per plan and per day, hour or interval its executions, durations, CPU, reads and DOP, and each plan's waits by category over the window |
| `get_query_plan_summary`   | A Query Store plan summarized: compiled parameter values, statistics used, warnings, missing indexes and the costliest operators as a compact tree |
| `compare_schemas`          | Compares table/column structure between two configured databases |
| `generate_dependency_dot`  | Graphviz DOT dependency graph with node metadata (`node_kind`) |
| `query_table`              | SELECT from a table or view with filtering, grouping, secure aggregates, sorting, sampling and pagination |

## Upgrading from 1.x

Version 2.0.0 changes what the tools return and how their parameters are declared. Nothing
needs reconfiguring — connection files, `.mcp.json` and the CLI arguments are unchanged —
but anything that parses the output will notice:

| Change | What to do |
| ------ | ---------- |
| `query_table` returns an object, not an array | Read the rows from `rows`; check `truncated` |
| Failures return `ok: false` content instead of raising a tool error | Test for `ok === false` before treating the payload as data |
| Column results gained `type_declaration`, `max_length_chars`, `is_persisted` and `extended_properties` | Prefer `type_declaration` over `max_length`, which is bytes |
| `description` on a column is now an alias for `extended_properties.MS_Description` | Nothing; it still works |
| Optional tool parameters are no longer nullable | Nothing over MCP. Direct C# callers pass `""` (or `0`) instead of `null` |
| New: `find_columns`; `list_tables` and `list_views` take a `name_pattern` | Nothing; both are additive |

Everything else — every other tool, every other field — is unchanged.

## What changed in 2.1.0

Nothing changes shape: arrays are still arrays and objects keep every field they had. A few
values now say "unknown" instead of passing a guess for a fact, which is worth knowing if you
parse them:

| Change | Why |
| ------ | --- |
| New: `check_permissions` | Says what the login is missing, per tool, with the GRANT that fixes it |
| `get_database_overview`, `get_table_usage`, `get_index_health` and `generate_dependency_dot` gained a `visibility` block | So a result the login could only partly see says so |
| `list_procedures` / `list_functions` rows gained `definition_visible`; `line_count` and `join_count` are `null` when it is false | A hidden definition used to read as a body of 0 lines |
| `referenced_object_count` is `null`, and `get_table_usage`'s `sql_module_usage` is `null`, when the login cannot read `sys.sql_expression_dependencies` | Both used to fail the whole call with error 229 |
| `get_index_health` returns the duplicates and `null` for the DMV sections when the login lacks the server permission | It used to fail outright, losing the part that needs no permission |
| `get_*_definition` of a name the login cannot see returns `ok: false` instead of `[]` | `[]` read the same for "does not exist" and "hidden from you" |
| SQL errors carry their number, and the hint tells permission, missing name and syntax apart | One generic hint covered all three |

## What changed in 2.2.0

No tool result changes shape. What changes is how the server starts and how it is packaged:

| Change | Why |
| ------ | --- |
| The server starts without any connection, states it in its server instructions, and every tool answers `ok: false` with the file to create, where it looked and an example | A server that exited at startup showed only as "failed", and failed in every project when registered for all of them |
| A configuration that cannot be read (invalid JSON, a `%{VARIABLE}` that is not set, a `--connections` file that is missing or empty) is reported the same way, instead of ending the process | The error now reaches whoever calls the tools |
| While nothing is loaded, every call looks for the configuration again | A connections file created after the server started is used without a restart |
| The package is listed among nuget.org's MCP servers and carries `.mcp/server.json` | So it can be found there, with a ready configuration on its **MCP Server** tab |

The process no longer exits with code 1 when the configuration is missing or unreadable. Anything
that relied on that exit code should read a tool's answer instead. The README also gained setup
instructions for [Claude Code](#claude-code-setup) and [Codex](#codex-setup).

## What changed in 2.3.0

No tool result changes shape; what changes is what the tools say about themselves, which is what an
agent chooses them by:

| Change | Why |
| ------ | --- |
| Every tool declares a title and the MCP annotations `readOnlyHint`, `idempotentHint`, `destructiveHint: false` and `openWorldHint: false` | Clients can show the tools as safe, and agents need not infer it from prose |
| Every description says what the tool does, when to use it and which tool to use instead | So an agent picks the right one of 21 tools the first time |
| The server always sends instructions on connecting, describing how the tools fit together | Previously it sent them only when no connection was configured |

## What changed in 2.3.1

Nothing changes shape. `generate_dependency_dot` now says which way its arrows point, what it returns
besides the DOT text, how to render it and when another tool fits better. The server is listed in
the MCP Registry as "Elekto MCP for SQL Server", and each release now also appears under the
repository's GitHub Releases.

## What changed in 2.3.2

Nothing changes shape. When no connection is configured, the guidance returned to the agent now
tells it to agree with the user before writing anything, and never to write a password into the
connections file or anywhere else, using `%{VARIABLE}` in its place. It also points to connections
the project may already keep where this server does not look (`spring.datasource.url` in
`application.properties` or `application.yml`, or a `sqlserver://` or `mssql://` URL in a `.env`
file), for the agent to show the user rather than for the server to parse.

## What changed in 2.3.3

Nothing changes shape. The tool shipped `System.Security.Cryptography.Pkcs` 9.0.13, which
`Microsoft.Data.SqlClient` brings in and which two .NET denial of service advisories affect:
[GHSA-846f-f764-76mx](https://github.com/advisories/GHSA-846f-f764-76mx) (CVE-2026-84008, high) and
[GHSA-2fmv-rv2c-59x7](https://github.com/advisories/GHSA-2fmv-rv2c-59x7) (CVE-2026-70162, moderate).
It now ships the fixed 10.0.13. Update the global tool with `dotnet tool update -g Elekto.Mcp.Sql`;
a `dnx` configuration that names no version picks up 2.3.3 by itself.

This is also the first release whose GitHub Release carries the package, with a build provenance
attestation; [Verifying a release](https://github.com/elekto-com-br/elekto-mcp-sql#verifying-a-release)
shows how to check it.

## What changed in 2.3.4

Nothing changes shape. The tool now runs on `Microsoft.Data.SqlClient` 7.1.1 (it was 7.0.2), whose
fixes cover connection pooling, transactions and Named Pipes, and on `Microsoft.Extensions.Hosting`
10.0.12. It still ships the fixed `System.Security.Cryptography.Pkcs` 10.0.13 from 2.3.3. The
package is now published to nuget.org only through Trusted Publishing: the release workflow no
longer uses a stored API key.

## What changed in 2.3.5

Nothing changes shape. A connection that cannot be made no longer reads as a query SQL Server
rejected. With the server out of reach, every tool answered
"SQL Server rejected the query (error 1225)" with the hint to check that the table exists, and
agents went looking for a table when the network was at fault. Now whatever fails while the
connection opens reads "Could not connect to SQL Server (error N)", and the hint says that nothing
in the call is wrong: most often the server, or a tunnel or VPN on the way to it, is down or
closed, and when the server refused the login or the database, the User ID, the password and the
Initial Catalog are the place to look. A connection lost during a query reads
"Lost the connection to SQL Server", and a query that runs past the command timeout says it timed
out and points to `default_timeout_seconds`. The server instructions no longer ask the agent to
correct a call whose hint says nothing in it is wrong.

The tool also moves to the MCP C# SDK 2.4.0 (it was 2.2.0), and to `Microsoft.Extensions.Hosting`
and `System.Security.Cryptography.Pkcs` 10.0.15. All of it stays on the .NET 10 line, so the tool
still needs only the .NET 10 runtime.

## What changed in 2.3.6

A security fix for `query_table`, which every earlier version needs
([GHSA-g9cv-w79w-2hjh](https://github.com/elekto-com-br/elekto-mcp-sql/security/advisories/GHSA-g9cv-w79w-2hjh)).
Its `where` and `order_by` went into the SELECT as written, so either could close the clause it
went into and append a statement of its own, which SQL Server ran with whatever the login was
allowed to do: on a login that can write, an agent, or a prompt injected into what it reads, could
change or delete data through a server that promises only to read. Update the global tool with
`dotnet tool update -g Elekto.Mcp.Sql`; a `dnx` configuration that names no version picks up 2.3.6
by itself. Until then, only the login keeps the server read-only, so check that `check_permissions`
reports no `write_access`.

No tool or parameter changes shape, but `query_table` now refuses some clauses it used to send.
Before anything goes to SQL Server, Microsoft's T-SQL parser
([ScriptDom](https://github.com/microsoft/SqlScriptDOM)) must read `where` as one boolean
expression and `order_by` as one ORDER BY list, and the assembled command as a single SELECT.
Functions and subqueries are still accepted. These are refused, and a call that only read could
have used some of them:

- a comment or a `;`, even at the end;
- `OPENROWSET`, `OPENDATASOURCE`, `OPENQUERY` and a name in four parts
  (`server.database.schema.object`), which reach past the connection the tool was given, to another
  server or to a file;
- `NEXT VALUE FOR`, which advances a sequence;
- the system functions that open a file or a URL at a path they are handed, such as
  `sys.dm_os_file_exists` and `sys.fn_xe_file_target_read_file` (the full list is under
  [Limits and Security](#limits-and-security)), under any spelling SQL Server reads as theirs, and
  `sys.dm_exec_describe_first_result_set`, which compiles a query text handed to it in a string. On
  a path such as `\\host\share`, SQL Server signs in to that host as its service account, and
  `sys.dm_os_file_exists` did so for a login with no server permission at all;
- a clause longer than 16,384 characters.

A call with a `where` or an `order_by` makes one more round trip, in which SQL Server is asked how
it reads the names in them. The parser ships with the tool, so the package grows from about 4.8 MB
to 7 MB. The tool also moves to `Microsoft.Data.SqlClient` 7.1.2 (it was 7.1.1).

## Reading the Results

Three things about the shape of what comes back are worth knowing before you rely on it.

### Column types are reported twice, on purpose

`sys.columns.max_length` is documented in **bytes**. A `nvarchar(250)` column therefore
reports `500`, and reading that as characters is wrong by a factor of two — silently, because
nothing downstream contradicts it. That raw value is still reported, for fidelity to the
catalog, but never on its own:

```json
{
  "column_name": "Tag1",
  "data_type": "nvarchar",
  "type_declaration": "nvarchar(250)",
  "max_length": 500,
  "max_length_chars": 250
}
```

Use `type_declaration` or `max_length_chars`. They cannot be misread.

Columns also carry `extended_properties` — every property, not only `MS_Description` —
so an application's own conventions (display formats, units, masks) are visible, and
`is_persisted` for computed columns.

### `query_table` returns an envelope, not a bare array

A bare array of two rows cannot be told apart from a table that holds two rows. The
result therefore states what it is:

```json
{
  "table": { "schema": "Feeder", "name": "GenericSecurity" },
  "row_count": 100,
  "truncated": true,
  "top_applied": 100,
  "skip": 0,
  "max_query_rows": 10000,
  "rows": [ ... ]
}
```

`truncated` is measured rather than inferred: one row past the limit is fetched and
discarded. `top_requested` appears only when `max_query_rows` overrode what was asked for.

### Failures come back as content

An exception thrown from an MCP tool does not reach the caller — the host replaces it with
a generic line. Failures are therefore returned as a normal result carrying `ok: false`:

```json
{
  "ok": false,
  "tool": "query_table",
  "error": "'columns' looks like JSON: [\"Source\", \"Name\"]",
  "hint": "'columns' is a plain comma-separated string, not a JSON array or object.",
  "example": { "columns": "Source, Name, ReferenceDate" }
}
```

The trade-off is deliberate: the host no longer marks the call as an error, but the caller
can read what went wrong and correct it. Successful results are unchanged and never carry
an `ok` field.

### What the login cannot see is left out without an error

SQL Server shows a login only the objects it holds some permission on (*metadata visibility*),
and it filters the rest out silently. A login in `db_datareader` alone sees every table but
not one procedure it cannot execute, and sees views without their text. Every catalog query
then returns a normal, well-formed, **short** answer — "this database has 6 procedures" when
it has 672.

Since the data cannot reveal that, the server checks the permissions that decide it and says
so. `get_database_overview`, the tool to call first, carries:

```json
"visibility": {
  "complete": false,
  "notes": [
    "The login lacks VIEW DEFINITION on the database. SQL Server then leaves out, without any error, every procedure, function and view the login holds no permission on, so their listings and counts may be short.",
    "756 of the 756 visible views, procedures and functions have their definition hidden from this login."
  ],
  "hint": "Call check_permissions for what this login is missing and the GRANT statements that fix it."
}
```

`check_permissions` then reports, for each group of tools, `complete`, `partial` or
`unavailable`, the permission that is missing and the GRANT that adds it, in the syntax of the
server's version. It also reports `write_access`: whether a role, a database permission or a
schema- or object-level GRANT lets the login change anything, so that an account meant to be
read-only can be checked rather than assumed.

## Installation

### As a .NET global tool (recommended)

Requires [.NET 10 Runtime](https://dotnet.microsoft.com/download/dotnet/10.0) or SDK.

```powershell
dotnet tool install -g Elekto.Mcp.Sql
```

Upgrade to a newer version:

```powershell
dotnet tool update -g Elekto.Mcp.Sql
```

After installation the `elekto-mcp-sql` command is available on PATH.
Use it directly in `.mcp.json` — no path needed:

```json
{
  "servers": {
    "sql": {
      "type": "stdio",
      "command": "elekto-mcp-sql"
    }
  }
}
```

> **Zero-config:** if your project already has a `ConnectionStrings` section in
> `appsettings.json`, `web.config` or `App.config`, the server picks it up automatically
> and no further configuration is required.

For Claude Code and Codex, see [Claude Code Setup](#claude-code-setup) and [Codex Setup](#codex-setup).

### Without installing (dnx)

The .NET 10 SDK (not the runtime alone) brings `dnx`, which downloads the package from NuGet
and runs it, with no `dotnet tool install`:

```json
{
  "servers": {
    "sql": {
      "type": "stdio",
      "command": "dnx",
      "args": ["Elekto.Mcp.Sql", "--yes"]
    }
  }
}
```

The package is listed among the [MCP servers on nuget.org](https://www.nuget.org/packages?packagetype=mcpserver),
whose **MCP Server** tab gives this configuration ready to paste into VS Code or Visual Studio.

### From a local publish (air-gapped / corporate environments)

```powershell
cd src
dotnet publish -c Release -o C:\Tools\Elekto.Mcp.Sql
```

```json
{
  "servers": {
    "sql": {
      "type": "stdio",
      "command": "dotnet",
      "args": ["C:\\Tools\\Elekto.Mcp.Sql\\Elekto.Mcp.Sql.dll"]
    }
  }
}
```

## Configuration

`--connections <path>`, when given, is used on its own and no other source is consulted.

Otherwise every source below is read and **merged**, so a database defined in one source and
a database defined in another are both available. Where the same database name appears in
more than one, the higher-priority source wins:

| Priority       | Source                                                                          |
| -------------- | ------------------------------------------------------------------------------- |
| 1 (highest)    | `.elekto.mcp.sql.local.json` in the working directory (project root)             |
| 2              | `ConnectionStrings` in `appsettings.Development.json`                            |
| 3              | `ConnectionStrings` in `appsettings.json`                                        |
| 4              | `<connectionStrings>` in `App.config` / `web.config`                             |
| 5              | `.elekto.mcp.sql.local.json` in the user's home directory (`~`)                  |
| 6 (lowest)     | `MCP_SQL_CONNECTIONS` environment variable (legacy compatibility)                |

Note that the home-directory file sits *below* the project's `appsettings.json`: it holds
your defaults, and the project it is used in overrides them.

At startup the server logs every source that contributed to stderr, making it easy to
diagnose which files are in effect.

### Zero-config for existing .NET projects

If your project already has `appsettings.json` or `web.config` with a `ConnectionStrings`
section, the server will pick them up automatically — no extra file needed.

**Be Careful**: the automatic discovery is convenient but may use a project connection too powerful for safe use with AI agents. 
If your existing connection strings have write permissions or access to sensitive data, consider using a separate connections file 
with read-only credentials and specifying it explicitly via `--connections` or by placing it in the project root.

### Connection file format

The file is a JSON object mapping logical database names to their configurations.

**Simple format** (direct connection string):

```json
{
  "MyDatabase": "Server=SQLSRV01\\INST;Database=MyDatabase;Integrated Security=SSPI"
}
```

**Full format** (with options):

```json
{
  "MyDatabase": {
    "connection_string": "Server=SQLSRV01\\INST;Database=MyDatabase;Integrated Security=SSPI",
    "max_query_rows": 5000,
    "default_timeout_seconds": 30
  }
}
```

Both formats can be mixed in the same file. See [`sample-connections.json`](sample-connections.json)
for a ready-to-use example.

The recommended location for the local file is the project root (auto-discovered) or `~`
(shared across all projects). The file can hold credentials, so add `.elekto.mcp.sql.local.json`
to your project's `.gitignore`, as this repository does.

### Options per database

| Option                    | Type    | Default  | Description                          |
| ------------------------- | ------- | -------- | ------------------------------------ |
| `connection_string`       | string  | required | SQL Server connection string         |
| `max_query_rows`          | integer | 10 000   | Maximum rows returned per query call |
| `default_timeout_seconds` | integer | 30       | SQL command timeout in seconds       |

### Environment variable expansion in connection strings

Use `%{VARIABLE_NAME}` inside connection strings to avoid storing credentials in plain text.
Variables are resolved from the process environment at server startup.

```json
{
  "CRM": {
    "connection_string": "Server=SQLSRV01;Database=CRM;User Id=%{CRM_DB_USER};Password=%{CRM_DB_PASS}",
    "max_query_rows": 2000
  }
}
```

`%{CRM_DB_USER}` and `%{CRM_DB_PASS}` are replaced by the values of the corresponding
OS environment variables. If a referenced variable does not exist, no connection is loaded
and every tool names the missing variable (see [When no connection is configured](#when-no-connection-is-configured)).

### Fallback: MCP_SQL_CONNECTIONS environment variable

If `--connections` is not supplied, the server falls back to reading the
`MCP_SQL_CONNECTIONS` environment variable, which must contain the JSON directly.
This is provided for backward compatibility; the file-based approach is recommended.

### When no connection is configured

The server starts even when it finds no connection, or when the configuration cannot be read
(invalid JSON, a `%{VARIABLE}` that is not set, a `--connections` file that does not exist).
An MCP client shows a server that exits at startup only as "failed", with the reason buried
in a log; a server that answers can say what is missing. So it:

- states the problem in its server instructions, which the client hands to the model as soon
  as it connects;
- answers every tool with `ok: false`, what is wrong, the file to create, every place it looked
  and an example of the content:

```json
{
  "ok": false,
  "tool": "list_databases",
  "error": "No database connection is configured: none of the places this server reads holds a connection string.",
  "hint": "Ask the user for a SQL Server connection string, preferably of a login that can only read, and save it in the file named in 'setup.file', with the shape shown in 'example'. ...",
  "example": {
    "MyDatabase": "Server=SQLSRV01;Database=MyDatabase;Integrated Security=True;TrustServerCertificate=True",
    "Reporting": { "connection_string": "...User Id=%{REPORTING_USER};Password=%{REPORTING_PASS}...", "max_query_rows": 5000 }
  },
  "setup": {
    "file": "C:\\Projects\\Risk\\.elekto.mcp.sql.local.json",
    "file_for_every_project": "C:\\Users\\YourName\\.elekto.mcp.sql.local.json",
    "searched": [ "C:\\Projects\\Risk\\.elekto.mcp.sql.local.json", "ConnectionStrings in C:\\Projects\\Risk\\appsettings.Development.json", "..." ],
    "notes": [ "..." ],
    "documentation": "https://github.com/elekto-com-br/elekto-mcp-sql#configuration"
  }
}
```

- looks again on every call while nothing is loaded, so a connections file created afterwards
  (by you, or by the agent once you give it a connection string) is used by the next call,
  with no restart.

Once connections are loaded they are kept until the server restarts, so a change to a file
already read needs a restart of the server (in Claude Code, `/mcp` and reconnect it; in Codex,
start Codex again).

## Claude Code Setup

Install the tool (see [Installation](#installation)) and register it with `claude mcp add`.
Everything after `--` is the command Claude Code runs:

```powershell
dotnet tool install -g Elekto.Mcp.Sql
claude mcp add sql -- elekto-mcp-sql
```

Claude Code starts the server in the project directory, so the zero-config discovery works as
it does in Visual Studio: a `.elekto.mcp.sql.local.json`, or the `ConnectionStrings` of
`appsettings.json` / `web.config`, in the project is found with no arguments.

`-s` (`--scope`) chooses where the registration is kept:

| Scope             | Command                                             | Applies to                                                   |
| ----------------- | --------------------------------------------------- | ------------------------------------------------------------ |
| `local` (default) | `claude mcp add sql -- elekto-mcp-sql`              | This project, for you only (kept in `~/.claude.json`)        |
| `user`            | `claude mcp add -s user sql -- elekto-mcp-sql`      | Every project, for you                                       |
| `project`         | `claude mcp add -s project sql -- elekto-mcp-sql`   | This project, for everyone who clones it (writes `.mcp.json`) |

Registered with `-s user`, the server also starts in projects that have no database; there the
tools say how to add a connection instead of failing (see
[When no connection is configured](#when-no-connection-is-configured)).

Other forms:

```powershell
# An explicit connections file; no other source is read
claude mcp add sql -- elekto-mcp-sql --connections C:\Users\YourName\sql-connections.json

# Without installing the tool (needs the .NET 10 SDK, which brings dnx)
claude mcp add sql -- dnx Elekto.Mcp.Sql --yes
```

On Windows the installed command is a real executable (`%USERPROFILE%\.dotnet\tools\elekto-mcp-sql.exe`),
so it needs no `cmd /c` wrapper, unlike servers started through `npx`.

**Secrets.** `claude mcp add -e NAME=value` stores the value in plain text in `~/.claude.json`,
or in `.mcp.json` with `-s project`, which is usually committed. For a password, write
`%{NAME}` in the connection string and set `NAME` as an environment variable of your user
account instead: Claude Code passes its environment on to the server.

Check the registration with `claude mcp list` (the server should show `Connected`), or with
`/mcp` inside Claude Code, which also lists the tools and reconnects the server.

A `.mcp.json` written by hand for Claude Code uses the key `mcpServers`, where Visual Studio
and VS Code use `servers`:

```json
{
  "mcpServers": {
    "sql": {
      "type": "stdio",
      "command": "elekto-mcp-sql",
      "args": []
    }
  }
}
```

## Codex Setup

[Codex](https://developers.openai.com/codex), OpenAI's coding agent (CLI, IDE extension and app),
runs local MCP servers as well. Install the tool (see [Installation](#installation)) and register
it with `codex mcp add`. Everything after `--` is the command Codex runs:

```powershell
dotnet tool install -g Elekto.Mcp.Sql
codex mcp add sql -- elekto-mcp-sql
```

This adds the server to `~/.codex/config.toml` (`%USERPROFILE%\.codex\config.toml` on Windows),
so it applies to every project:

```toml
[mcp_servers.sql]
command = "elekto-mcp-sql"
```

Codex starts the server in the project directory, so the zero-config discovery works here too. In
a project with no database the tools say how to add a connection (see
[When no connection is configured](#when-no-connection-is-configured)).

To register the server for one project only, put the same table in `.codex/config.toml` at the
project root instead. Codex reads that file only in projects marked as trusted.

`codex mcp list` and `codex mcp get sql` show the configuration. Unlike `claude mcp list`, they do
not start the server, so a mistake in the command only shows when a Codex session starts.

### Environment variables are not passed on

Unlike Claude Code, Codex starts an MCP server with a short list of environment variables of its
own (such as `HOME` and `PATH`), not with all of yours. A `%{VARIABLE}` in a connection string is
therefore not found unless the variable is listed in `env_vars`, which forwards it from your
environment:

```toml
[mcp_servers.sql]
command = "elekto-mcp-sql"
env_vars = ["CRM_DB_USER", "CRM_DB_PASS"]
```

Without it the server still starts, and every tool names the variable it could not find.

`codex mcp add --env NAME=value` sets a value directly (the `env` table), but stores it in plain
text in `config.toml`. Keep it for values that are not secret.

### Other forms

An explicit connections file, with no other source read:

```toml
[mcp_servers.sql]
command = "elekto-mcp-sql"
args = ["--connections", 'C:\Users\YourName\sql-connections.json']
```

A Windows path goes in **single** quotes, which TOML takes literally. Inside double quotes the
`\U` of `C:\Users` is read as an escape sequence and Codex refuses the whole file; with double
quotes every backslash must be doubled. `codex mcp add` writes single quotes by itself.

Without installing the tool (needs the .NET 10 SDK, which brings `dnx`):

```toml
[mcp_servers.sql]
command = "dnx"
args = ["Elekto.Mcp.Sql", "--yes"]
startup_timeout_sec = 30
```

The first start downloads the package, which can take longer than Codex waits for a server by
default; `startup_timeout_sec` gives it more time. The installed tool starts in under a second and
needs no such setting.

If Codex runs inside WSL, it starts the server inside Linux, which cannot see the tool installed
on Windows: install .NET and the tool in WSL as well. `Integrated Security` from Linux also needs
Kerberos configured; a SQL Server login, with its password in a `%{VARIABLE}` listed in
`env_vars`, is simpler there.

## Visual Studio 2026 Setup (.mcp.json)

Create or edit `.mcp.json` at the solution root (or in your user profile for global use).

### Recommended: local connections file (zero-config)

Drop a `.elekto.mcp.sql.local.json` file in the project root or in `~`; the server
finds it automatically. No arguments needed in `.mcp.json`:

```json
{
  "servers": {
    "sql": {
      "type": "stdio",
      "command": "dotnet",
      "args": ["D:\\Tools\\Elekto.Mcp.Sql\\Elekto.Mcp.Sql.dll"]
    }
  }
}
```

### Alternative: explicit path via --connections

Point the server to any file via `--connections`. Useful when the file lives outside the
project tree or when you need to switch between profiles:

```json
{
  "servers": {
    "sql": {
      "type": "stdio",
      "command": "dotnet",
      "args": [
        "D:\\Tools\\Elekto.Mcp.Sql\\Elekto.Mcp.Sql.dll",
        "--connections",
        "C:\\Users\\YourName\\sql-connections.json"
      ]
    }
  }
}
```

The connection file itself stays outside the repository, so credentials are never
committed to source control.

### Alternative: environment variable (legacy)

If you prefer not to use a file, you can still pass the JSON via an environment variable.
Note that backslashes require double escaping inside JSON-within-JSON (`\\\\`):

```json
{
  "servers": {
    "sql": {
      "type": "stdio",
      "command": "dotnet",
      "args": ["D:\\Tools\\Elekto.Mcp.Sql\\Elekto.Mcp.Sql.dll"],
      "env": {
        "MCP_SQL_CONNECTIONS": "{\"MyDb\": {\"connection_string\": \"Server=SQLSRV01\\\\INST;Database=MyDb;Integrated Security=SSPI\"}}"
      }
    }
  }
}
```

After saving `.mcp.json`, Copilot automatically restarts the server.
Tools are disabled by default: enable them in the Copilot Chat tools panel.

## Build and Publish

```powershell
cd Elekto.Mcp.Sql\src
dotnet publish -c Release -o C:\Tools\Elekto.Mcp.Sql
```

Requires .NET 10 installed on the machine. The published directory is ~7 MB (NuGet dependencies).
For internal use, this is preferred over self-contained (~81 MB).

`dotnet pack` also packs [`src/.mcp/server.json`](src/.mcp/server.json), which tells nuget.org
how to start the server. The file in the repository carries `$version$` where the version
goes, and the pack writes the version being packed in its place, so there is nothing to
update in it for a release.

Each tag also publishes the server to the [MCP Registry](https://registry.modelcontextprotocol.io)
as `io.github.elekto-com-br/elekto-mcp-sql`, once nuget.org has indexed the new version. The
registry accepts the package as ours only if its README holds the line
`mcp-name: io.github.elekto-com-br/elekto-mcp-sql`, which is why the comment at the top of this
file must stay; CI fails if the packed README loses it.

Package versions are locked in `src/packages.lock.json` and `tests/packages.lock.json`. After
changing a `PackageReference`, run `dotnet restore` and commit the lock files with it: CI and the
release restore in locked mode, and fail when a lock file does not match its project.

### Verifying a release

Releases after 2.3.2 carry the package on their [GitHub Release](https://github.com/elekto-com-br/elekto-mcp-sql/releases),
with a build provenance attestation that ties it to this repository's publish workflow and the
release tag. To check it with the [GitHub CLI](https://cli.github.com/):

```bash
gh release download vX.Y.Z --repo elekto-com-br/elekto-mcp-sql --pattern '*.nupkg'
gh attestation verify Elekto.Mcp.Sql.X.Y.Z.nupkg --repo elekto-com-br/elekto-mcp-sql
```

The copy that nuget.org serves also carries nuget.org's own repository signature, so it differs
from the attested file; `dotnet nuget verify` checks that signature.

### Running the tests

From the repository root:

```bash
dotnet test
```

The test project holds two kinds of tests:

- **Unit tests** (such as `ConnectionConfigTests`) need nothing beyond the .NET SDK.
- **Integration tests** (`SchemaReaderTests`) run against a real SQL Server. Each run creates a
  database named `ElektoMcpTest`, fills it with a small seed schema, and drops it at the end.

The integration tests look for a SQL Server in this order and use the first one found:

1. **The `ELEKTO_MCP_SQL_CONN_TEST` environment variable.** If set, it must hold a connection
   string to a server the tests may use. The database named in it, if any, is ignored. The login
   needs permission to create and drop databases. If this server cannot be reached, the tests fail
   right away instead of trying the next options, since an explicit choice that does not work is
   an error worth seeing.
2. **LocalDB**, only on Windows and only if the `(localdb)\MSSQLLocalDB` instance answers.
3. **A disposable container** started through [Testcontainers](https://dotnet.testcontainers.org/)
   from the `mcr.microsoft.com/mssql/server:2022-latest` image. This needs Docker (rootless Docker
   works too). The container is started only when an integration test needs it, and it is removed
   when the run ends. The first run also downloads the image, which takes a while.

If none of these is available, the integration tests fail with a message listing what was tried
and why each option did not work. The test output states which server was used.

Some of the integration tests run as restricted logins, to check what the tools say when SQL Server
hides objects. The fixture creates those logins (`ElektoMcpTest_*`) and drops them at the end, which
needs `ALTER ANY LOGIN` as well; a server that does not allow it reports those tests as skipped,
with the reason.

Example, pointing the tests at an existing server:

```bash
export ELEKTO_MCP_SQL_CONN_TEST="Server=localhost,1433;User Id=sa;Password=<password>;TrustServerCertificate=True"
dotnet test
```

Do not point `ELEKTO_MCP_SQL_CONN_TEST` at a server where a database called `ElektoMcpTest`
matters to anyone: the tests drop and recreate it.

To run only the unit tests, with no SQL Server at all:

```bash
dotnet test --filter "FullyQualifiedName!~SchemaReaderTests"
```

## Recommended permissions

Everything the tools read, with no permission to change anything:

```sql
USE [YourDatabase];
CREATE USER [mcp_reader] FOR LOGIN [mcp_reader];  -- if the user does not exist yet
ALTER ROLE db_datareader ADD MEMBER [mcp_reader];  -- tables and views; also covers sys.sql_expression_dependencies
GRANT VIEW DEFINITION TO [mcp_reader];             -- procedures, functions, view text, complete dependencies

USE master;
GRANT VIEW SERVER STATE TO [mcp_reader];           -- get_index_health: unused and missing indexes; the Query Store tools
```

`VIEW SERVER STATE` implies `VIEW DATABASE STATE` in every database, which is all the Query Store
tools need. To give them that without the server permission, grant it in the database instead:

```sql
USE [YourDatabase];
GRANT VIEW DATABASE STATE TO [mcp_reader];         -- the Query Store tools
```

On SQL Server 2022 and later both can be narrowed to the performance half that the tools actually
need. The server one covers `get_index_health` and the Query Store tools:

```sql
USE master;
GRANT VIEW SERVER PERFORMANCE STATE TO [mcp_reader];
```

The database one covers the Query Store tools alone:

```sql
USE [YourDatabase];
GRANT VIEW DATABASE PERFORMANCE STATE TO [mcp_reader];
```

Without `VIEW DEFINITION` the Query Store tools still work, but SQL Server hides the name of every
procedure, function and trigger the login holds no permission on, so their queries show `object` null
with their `object_id`.

| Permission | Without it |
| ---------- | ---------- |
| `db_datareader` (SELECT on the database) | Tables and views the login holds no grant on are left out; `query_table` fails on them and `get_table_statistics` cannot read their statistics. If the login is not in `db_datareader`, `sys.sql_expression_dependencies` also needs `GRANT SELECT ON sys.sql_expression_dependencies` |
| `VIEW DEFINITION` on the database | Procedures and functions are left out, view and module text is hidden, dependencies are incomplete |
| `VIEW SERVER STATE` (2022+: `VIEW SERVER PERFORMANCE STATE`) | `get_index_health` returns the duplicate indexes only |
| `VIEW DATABASE STATE` (2022+: `VIEW DATABASE PERFORMANCE STATE`), or `VIEW SERVER STATE` | The Query Store tools fail, saying which `GRANT` adds it |

`get_optimizer_settings` reads views open to every login on the versions tested. Microsoft's
documentation asks for `VIEW SERVER PERFORMANCE STATE` on `sys.configurations` from SQL Server 2022 and
for `VIEW DATABASE STATE` on the Query Store options, so a section a login cannot read comes back
`null`, and `visibility.unavailable` carries SQL Server's error.

None of these lets the login change data or schema. Run `check_permissions` against the
database to see which are missing — it prints the statements for that login and that
server version.

## Limits and Security

- Read-only: the tools only read, with SELECT on tables, views, the catalog and dynamic management
  views, plus two read-only DBCC commands: `DBCC SHOW_STATISTICS ... WITH DENSITY_VECTOR`, for the
  density vector in `get_table_statistics`, and `DBCC TRACESTATUS(-1)`, for the global trace flags in
  `get_optimizer_settings` (and in `get_table_statistics` below compatibility level 130). No tool runs
  DML or executes a procedure.
- `query_table` builds SQL internally from validated parameters. Identifiers (table, schema,
  columns) are validated against a regular expression before being composed into SQL.
- `where` and `order_by` are accepted as free text, for flexibility, but not as just any text.
  Before anything is sent, Microsoft's T-SQL parser
  ([ScriptDom](https://github.com/microsoft/SqlScriptDOM)) must read `where` as one boolean
  expression and `order_by` as one ORDER BY list, and the assembled command as a single SELECT.
  Functions and subqueries are accepted; a second statement, a `;`, a comment, `OPENROWSET`,
  `OPENDATASOURCE`, `OPENQUERY`, a name in four parts (`server.database.schema.object`, which SQL
  Server reads through a linked server, as whatever login that server maps to) and
  `NEXT VALUE FOR` are refused, and so is a clause longer than 16,384 characters. Up to 2.3.5
  neither clause was checked
  ([GHSA-g9cv-w79w-2hjh](https://github.com/elekto-com-br/elekto-mcp-sql/security/advisories/GHSA-g9cv-w79w-2hjh)):
  either could close the clause it went into and append a statement of its own, which SQL Server
  ran whenever the login was allowed to.
- The system functions that open a file or a URL at a path they are given are refused as well:
  `sys.dm_os_file_exists`, `sys.dm_os_enumerate_filesystem`, `sys.fn_xe_file_target_read_file`,
  `sys.fn_get_audit_file` and `sys.fn_get_audit_file_v2`, `sys.fn_trace_gettable`,
  `sys.fn_dump_dblog` and `sys.fn_dump_dblog_xtp`, `sys.fn_filelog`, `sys.fn_full_dblog` and
  `sys.fn_ledger_retrieve_digests_from_url`. Given a path such as `\\host\share\file`, SQL Server
  opens it on that host and signs in there as its service account, handing the host credentials
  to crack or relay. On SQL Server 2025, `sys.dm_os_file_exists` does so for a login with no server
  permission at all, and `sys.fn_xe_file_target_read_file` for one with the `VIEW SERVER STATE`
  that [Recommended permissions](#recommended-permissions) suggests. So is
  `sys.dm_exec_describe_first_result_set`, which compiles a query text handed to it in a string,
  out of the parser's reach.
- These functions are refused under any spelling SQL Server reads as theirs. SQL Server compares
  names under the database's collation, which can ignore spaces at the end of a name, invisible
  characters and emoji, and read full-width letters, and accented ones where the collation ignores
  accents, as plain letters. So, before it runs the command, `query_table` asks SQL Server, through
  `sys.all_objects`, whether it reads any name in `where` or `order_by` as one of them.
- The parser checks the shape of the command, not what the login may do: what a query can read,
  and what the functions it calls do, is still up to the login's permissions. Keep the login
  read-only; `check_permissions` reports `write_access`.
- `max_query_rows` caps the maximum number of rows returned per database (default 10,000).
  The `top` parameter in `query_table` is always clamped to this value, and the result says
  so via `top_requested` and `truncated` rather than quietly returning a short answer.
- **Even so**, avoid exposing this server in untrusted environments or with sensitive data.
  Use firewalls and access policies to restrict who can execute queries via MCP. Use
  database accounts with the minimum required privileges (read-only) for all configured
  connections.
