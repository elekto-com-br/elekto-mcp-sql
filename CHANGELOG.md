# Changelog

What changed in each version of Elekto.Mcp.Sql, the newest first. Each section is also the text of
that version's [GitHub Release](https://github.com/elekto-com-br/elekto-mcp-sql/releases).

## 2.3.6 - 2026-11-29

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
  [Limits and Security](https://github.com/elekto-com-br/elekto-mcp-sql#limits-and-security)), under any spelling SQL Server reads as theirs, and
  `sys.dm_exec_describe_first_result_set`, which compiles a query text handed to it in a string. On
  a path such as `\\host\share`, SQL Server signs in to that host as its service account, and
  `sys.dm_os_file_exists` did so for a login with no server permission at all;
- a clause longer than 16,384 characters.

A call with a `where` or an `order_by` makes one more round trip, in which SQL Server is asked how
it reads the names in them. The parser ships with the tool, so the package grows from about 4.8 MB
to 7 MB. The tool also moves to `Microsoft.Data.SqlClient` 7.1.2 (it was 7.1.1).

## 2.3.5 - 2026-11-24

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

## 2.3.4 - 2026-10-15

Nothing changes shape. The tool now runs on `Microsoft.Data.SqlClient` 7.1.1 (it was 7.0.2), whose
fixes cover connection pooling, transactions and Named Pipes, and on `Microsoft.Extensions.Hosting`
10.0.12. It still ships the fixed `System.Security.Cryptography.Pkcs` 10.0.13 from 2.3.3. The
package is now published to nuget.org only through Trusted Publishing: the release workflow no
longer uses a stored API key.

## 2.3.3 - 2026-10-15

Nothing changes shape. The tool shipped `System.Security.Cryptography.Pkcs` 9.0.13, which
`Microsoft.Data.SqlClient` brings in and which two .NET denial of service advisories affect:
[GHSA-846f-f764-76mx](https://github.com/advisories/GHSA-846f-f764-76mx) (CVE-2026-84008, high) and
[GHSA-2fmv-rv2c-59x7](https://github.com/advisories/GHSA-2fmv-rv2c-59x7) (CVE-2026-70162, moderate).
It now ships the fixed 10.0.13. Update the global tool with `dotnet tool update -g Elekto.Mcp.Sql`;
a `dnx` configuration that names no version picks up 2.3.3 by itself.

This is also the first release whose GitHub Release carries the package, with a build provenance
attestation; [Verifying a release](https://github.com/elekto-com-br/elekto-mcp-sql#verifying-a-release)
shows how to check it.

## 2.3.2 - 2026-10-04

Nothing changes shape. When no connection is configured, the guidance returned to the agent now
tells it to agree with the user before writing anything, and never to write a password into the
connections file or anywhere else, using `%{VARIABLE}` in its place. It also points to connections
the project may already keep where this server does not look (`spring.datasource.url` in
`application.properties` or `application.yml`, or a `sqlserver://` or `mssql://` URL in a `.env`
file), for the agent to show the user rather than for the server to parse.

## 2.3.1 - 2026-10-03

Nothing changes shape. `generate_dependency_dot` now says which way its arrows point, what it returns
besides the DOT text, how to render it and when another tool fits better. The server is listed in
the MCP Registry as "Elekto MCP for SQL Server", and each release now also appears under the
repository's GitHub Releases.

## 2.3.0 - 2026-10-03

No tool result changes shape; what changes is what the tools say about themselves, which is what an
agent chooses them by:

| Change | Why |
| ------ | --- |
| Every tool declares a title and the MCP annotations `readOnlyHint`, `idempotentHint`, `destructiveHint: false` and `openWorldHint: false` | Clients can show the tools as safe, and agents need not infer it from prose |
| Every description says what the tool does, when to use it and which tool to use instead | So an agent picks the right one of 21 tools the first time |
| The server always sends instructions on connecting, describing how the tools fit together | Previously it sent them only when no connection was configured |

## 2.2.0 - 2026-10-03

No tool result changes shape. What changes is how the server starts and how it is packaged:

| Change | Why |
| ------ | --- |
| The server starts without any connection, states it in its server instructions, and every tool answers `ok: false` with the file to create, where it looked and an example | A server that exited at startup showed only as "failed", and failed in every project when registered for all of them |
| A configuration that cannot be read (invalid JSON, a `%{VARIABLE}` that is not set, a `--connections` file that is missing or empty) is reported the same way, instead of ending the process | The error now reaches whoever calls the tools |
| While nothing is loaded, every call looks for the configuration again | A connections file created after the server started is used without a restart |
| The package is listed among nuget.org's MCP servers and carries `.mcp/server.json` | So it can be found there, with a ready configuration on its **MCP Server** tab |

The process no longer exits with code 1 when the configuration is missing or unreadable. Anything
that relied on that exit code should read a tool's answer instead. The README also gained setup
instructions for [Claude Code](https://github.com/elekto-com-br/elekto-mcp-sql#claude-code-setup) and [Codex](https://github.com/elekto-com-br/elekto-mcp-sql#codex-setup).

## 2.1.0 - 2026-10-01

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

## Earlier versions

Versions without an entry here (2.2.1, and those before 2.1.0) were published without notes. What
2.0.0 changed for anyone parsing the output is under [Upgrading from 1.x](https://github.com/elekto-com-br/elekto-mcp-sql#upgrading-from-1x)
in the README.
