# Changelog

What changed in each version of Elekto.Mcp.Sql, the newest first. Each section is also the text of
that version's [GitHub Release](https://github.com/elekto-com-br/elekto-mcp-sql/releases).

## 2.7.0 - 2026-12-13

The tools now pass on what the database says about its own objects: the description of a table,
view, procedure, function or schema, where it has one (the `MS_Description` extended property, which
SQL Server Management Studio shows as *Description*). Until now only the descriptions of columns came
back. No tool is added and no field is removed or renamed, but two calls that used to answer now fail;
see the second table.

| New in the answers | Where |
| ------------------ | ----- |
| `table`, with the schema, name and type of what was read, its `description`, whole, or null when there is none, and its other `extended_properties` | `get_table_schema`, before the columns |
| `description` and `extended_properties` | Each definition of `get_view_definition`, `get_procedure_definition` and `get_function_definition` |
| `description`, only when there is one, cut at 500 characters with `description_truncated` beside it | `query_table`, in `table`; each row of `list_tables`, `list_views`, `list_procedures`, `list_functions` and `list_schemas` |
| A `name_pattern` parameter, as `list_tables` has | `list_procedures` and `list_functions` |

| Change in behavior | Why |
| ------------------ | --- |
| `get_table_schema` and `get_view_definition`, called without `schema`, refuse a name that exists in more than one, and name the schemas | They merged the columns, keys, constraints and indexes of every table of that name into one that does not exist |
| `get_table_schema` refuses a table that does not exist, or that the login cannot see, saying which of the two it can be, or which other schema holds the name | It answered with empty lists, as though the table had no columns |

Extended properties are text that anyone who can alter an object may have written: an agent should
read them as documentation, not as instructions. `query_table` makes one more round trip per call, to
read the description.

## 2.6.2 - 2026-12-12

Fixes to `get_data_profile`; no other tool changes. A single column of a type SQL Server cannot
compare, such as `xml`, failed the profile of the whole table, and the minimum and maximum of every
column were found by comparing the values as text, so those of numbers and `datetime` values were
often wrong. No field is removed or renamed, but `distinct_count` and `top_values` can now be null,
and some values are written differently, as the table says.

| Change in `get_data_profile` | Why |
| ---------------------------- | --- |
| A table with an `xml`, `json`, `vector`, `text`, `ntext`, `image`, `geography` or `geometry` column is profiled. Such a column gets its row and null counts; `distinct_count`, `min_value`, `max_value` and `top_values` are null, and a new object, `unavailable`, names them and gives SQL Server's reason. So does a column under Always Encrypted with randomized encryption | Every column was counted distinct, which SQL Server refuses for these (error 8117), and the call failed for the whole table |
| A `rowversion` column, or one under Always Encrypted with deterministic encryption, gets its distinct count too, and only `min_value`, `max_value` and `top_values` are null, with the same `unavailable` | SQL Server does not convert these to the text the profile shows (error 529), and the call failed for the whole table |
| `min_value` and `max_value` follow the order of the column's type | Compared as text, 9, 10 and 100 had 10 as their minimum and 9 as their maximum, and a `datetime` was sorted by the name of its month |
| `datetime` and `smalldatetime` values come in ISO form, as `2023-12-01 10:11:12.123`, as the other date types already did | They came as `Dec  1 2023 10:11AM`, without the seconds, so two values of the same minute looked alike |
| `binary` and `varbinary` values come in hexadecimal, as `0x414243` | Their bytes were read as UTF-16 text |
| A column whose name holds a `]` is profiled | The name was not escaped, and the call failed for the whole table |

Each profiled column costs one more round trip, in which SQL Server compiles these expressions,
without running them, to say which of them it can compute.

## 2.6.1 - 2026-12-02

Packaging only: no tool changed. nuget.org renders the images of a package's README only from the
hosts it trusts, and leaves a relative link pointing nowhere, so the 2.6.0 page there showed the
Glama badge as a broken image, and its links to `sample-connections.json` and `src/.mcp/server.json`
led nowhere. The package now carries a copy of the README without that badge, with those links
pointing to the files on GitHub at the release tag; the README on GitHub keeps the badge. The README
also names SQL Server 2025 among the versions tested.

## 2.6.0 - 2026-12-02

Two new tools, 30 in all, complete the set for slow queries and changed plans that began in 2.4.0:
`find_cached_queries` reads the plan cache, the record left where the Query Store is off, as it is
by default before SQL Server 2022, and `get_active_requests` shows what runs now and who blocks it.
`get_query_plan_summary` now summarizes a plan from either source. No field is removed or renamed:
some results gain fields.

| New tool | What it answers |
| -------- | --------------- |
| `find_cached_queries` | This database's statements in the plan cache, with what their runs cost since each plan was cached: when the plan was compiled and how many times, the last run, executions, duration, CPU and reads (total, average, maximum and last), rows, DOP, memory grant and spills, the query and plan hashes, the first 300 characters of the statement, and its plan handle for `get_query_plan_summary`; by text, or by the procedure, function or trigger that runs it, with the module's own totals |
| `get_active_requests` | The requests running in the database now, each with its wait and the resource it waits on, named down to the table and index where the catalog names them; the session blocking it, open transactions, DOP, memory grant and the current statement; and each blocking chain up to its head, even an idle session holding a transaction open from another database |

The README gains a section,
[Investigating slow queries and changed plans](https://github.com/elekto-com-br/elekto-mcp-sql#investigating-slow-queries-and-changed-plans),
that says which tool answers which question, what each needs beyond reading, why we recommend
pairing this server with the [Microsoft Learn MCP Server](https://learn.microsoft.com/training/support/mcp),
and what the tools do not promise: they are offered in the hope that they are useful, and the
decisions taken from them, with their consequences, belong to whoever takes them.

These tools need permissions beyond those of a login that only reads data and definitions. Without
them a tool fails, saying which `GRANT` adds the permission or that a `DENY` refuses it, and
`check_permissions` writes the script for the login and the server version:

| Permission | Tools |
| ---------- | ----- |
| `VIEW DATABASE STATE` in the database (2022+: `VIEW DATABASE PERFORMANCE STATE`) | The Query Store tools, since 2.4.0 |
| `VIEW SERVER STATE` (2022+: `VIEW SERVER PERFORMANCE STATE`), which implies the one above | `find_cached_queries`, `get_active_requests` and `get_query_plan_summary` with a `plan_handle`, new in 2.6.0; the unused and missing indexes of `get_index_health` |
| `SHOWPLAN` in the database | `get_estimated_plan`, since 2.5.0 |

Without `VIEW SERVER STATE` SQL Server shows a login its own session alone, without an error, so
`get_active_requests` checks the permission first and fails, rather than report that nothing runs.
With it, `get_active_requests` shows the login, host name, program and SQL text of other sessions on
the server, and `find_cached_queries` the text of every statement cached for the database, whoever
ran it; query text can carry the literal values it ran with. The README's privacy warning says so.

`find_cached_queries` counts a statement under the database its batch was compiled in, so ad hoc and
prepared statements are found too. A procedure created `WITH RECOMPILE` is never cached, and the
answer says so: the Query Store is then the only record of its plans. A statement compiled at every
run (`OPTION (RECOMPILE)`) is marked, since the cache keeps its last run alone, and the variants of a
parameter sensitive statement (SQL Server 2022 and later) count under their module. The queries
these tools send are left out of what they list. Where a schema change holds a lock on the catalog,
the new tools give up on it after two seconds, leaving a name unread or saying why, instead of waiting
for the command timeout.

| Change in an existing tool | Why |
| -------------------------- | --- |
| `get_query_plan_summary` takes a `plan_handle`, with the offsets of one statement, as `find_cached_queries` and `get_active_requests` return them, as an alternative to `plan_id`, which becomes optional; a plan no longer cached, offsets that match no statement and a handle SQL Server rejects each fail saying what to do | A plan in the plan cache has no `plan_id` |
| `get_query_plan_summary` takes `statement`, the number of one statement to return alone, as `get_estimated_plan` does | A plan in the cache can hold a whole batch or procedure |
| `check_permissions` gains a `plan_cache_and_activity` area | For the two new tools and `get_query_plan_summary` with a `plan_handle` |
| `check_permissions` names a server `DENY` of `VIEW SERVER STATE`, or of `ALTER SERVER STATE`, which covers it, in its `index_usage` and `query_store` areas, and suggests no `GRANT` for them | No `GRANT` lifts a `DENY`, and a server `DENY` of `VIEW SERVER STATE` also refuses `VIEW DATABASE STATE` in every database, whatever is granted there |

## 2.5.0 - 2026-12-01

A new tool, `get_estimated_plan`, 28 in all, and a fix for 2.4.0, whose Query Store tools failed on
every call on SQL Server 2017 and 2019. No field is removed or renamed: some results gain fields.

| New tool | What it answers |
| -------- | --------------- |
| `get_estimated_plan` | The plan SQL Server would compile now for a stored procedure called with given values, or for one SELECT written with literal values, summarized the way `get_query_plan_summary` summarizes a Query Store plan: compiled parameter values, statistics used, warnings, missing indexes and the costliest operators; `statement` picks one statement of a long procedure |

`get_estimated_plan` runs nothing. It compiles under `SET SHOWPLAN_XML ON`, inside a transaction
that it rolls back, and checks that SHOWPLAN is off again before the connection goes back to the
pool, or keeps the connection out of it. A procedure's parameters take their values as an `EXEC`
would read them, and reach SQL Server as typed parameters, never written into the command. `query`
has to be one SELECT and, like `query_table`'s clauses, may not reach past the connection the tool
was given nor call the system functions that open a file or a URL. Where the database creates and
updates statistics by itself, compiling may do so, as running the query would, and the answer names
the statistics it changed. A procedure whose plan is in the cache comes back with that plan,
compiled for the values of the run that cached it, and the answer says so. A procedure that fills a
temporary table with `SELECT ... INTO` and then reads it cannot be compiled without running it, and
the answer points to `query` instead.

The tool needs `SHOWPLAN` in the database and, for a procedure, `EXECUTE` on it, which also lets the
login run that procedure outside this server, with whatever it changes;
[Recommended permissions](https://github.com/elekto-com-br/elekto-mcp-sql#recommended-permissions)
explains both.

| Change in an existing tool | Why |
| -------------------------- | --- |
| `list_query_store_regressions`, `find_query_store_queries`, `get_query_store_history` and `get_query_plan_summary` work on SQL Server 2017 and 2019, and `check_permissions` no longer reports SELECT on `sys.query_store_query_variant` as denied there | That view exists only from SQL Server 2022, and `HAS_PERMS_BY_NAME` answers 0 for a view that does not exist, as for one denied, so 2.4.0 took its absence for a DENY and refused every call |
| `check_permissions` gains an `estimated_plan` area, and its `grant_script` grants `SHOWPLAN` where it is missing; a DENY of it is named instead | `get_estimated_plan` needs it. `EXECUTE` stays out of the script: it is granted per procedure, and lets the login run it |
| `get_query_plan_summary` numbers each statement (`statement_number`) and, where they apply, names the procedure a nested statement belongs to (`called_procedure`), the temporary tables and table variables it reads (`temporary_tables`) and its share of the plan's cost (`cost_percent`); the result gains `statements_shown` | It shares its summary with `get_estimated_plan`, whose plans hold whole procedures |
| `get_query_plan_summary` leaves out of `statement_text` the `;` that ended the statement before it and the `CREATE PROCEDURE ... AS` before a module's first statement, and gives a cursor operation the cost of its plan | SQL Server keeps both around the statements of a module, and the statement of a cursor carries no cost of its own, so it had no `estimated_cost` |
| In `get_query_plan_summary`, a plan with more than 20 statements keeps the costliest 20, in the order they run, and lists them all in `statement_index` | It kept the first 20 |
| `query_table` answers a `where` or `order_by` that names a database that does not exist with SQL Server's error about the name written | The check for refused functions read that database's `sys.all_objects` first, and failed with "Invalid object name 'db.sys.all_objects'" |

## 2.4.0 - 2026-11-29

Six new tools for when a query is slow or its plan changed, 27 in all, and fixes to figures that
other tools reported wrong. No field is removed or renamed: some results gain fields, and some
values change because they were wrong.

| New tool | What it answers |
| -------- | --------------- |
| `get_table_statistics` | A table's statistics with what the optimizer was told: last update, rows sampled, modifications since, and how far each is from the automatic update; for one statistic, its histogram and density vector, and where a given value falls in it |
| `get_optimizer_settings` | What changes a plan without showing in the query: compatibility level and the cardinality estimator it implies, statistics options, database scoped configurations, the Query Store state, and the server's parallelism options and global trace flags |
| `list_query_store_regressions` | The queries that got slower or heavier, vary the most or changed plan, comparing a recent window with the days before it |
| `find_query_store_queries` | Query Store queries by part of their text, matched as written, or by the procedure, function or trigger that runs them, with their totals in a window |
| `get_query_store_history` | One query's plans and, per plan and per day, hour or interval, its executions, durations, CPU, reads and DOP, with each plan's waits and the SET options it compiled with |
| `get_query_plan_summary` | A Query Store plan reduced to what a reader acts on: compiled parameter values, statistics used, warnings, missing indexes and the costliest operators |

The Query Store tools need `VIEW DATABASE STATE` in the database (`VIEW DATABASE PERFORMANCE STATE`
from SQL Server 2022), which `VIEW SERVER STATE` implies; without it they fail and name the GRANT, and
[Recommended permissions](https://github.com/elekto-com-br/elekto-mcp-sql#recommended-permissions)
lists them all. A Query Store turned off keeps what it recorded, and the tools still read it, with a
note. `get_table_statistics` and `get_optimizer_settings` read catalog views and run two read-only
DBCC commands, `SHOW_STATISTICS ... WITH DENSITY_VECTOR` and `TRACESTATUS(-1)`.

| Change in an existing tool | Why |
| -------------------------- | --- |
| `list_tables` and `get_schema_summary` report `index_mb`, count the nonclustered indexes there instead of in `data_mb`, and count each table's rows once | `index_mb` was always 0, and rows were counted once per allocation unit (in `get_schema_summary`, once per index as well) |
| `get_index_health` calls duplicates only B-trees with the same keys in the same order and directions (or all reversed), the same included columns in any order and the same filter; each pair gains `filter_definition`, `index_a_type`, `index_b_type`, `index_a_is_unique` and `index_b_is_unique` | It paired any two indexes whose column names matched, so two with different filters or key directions, and a primary XML index with its secondary one, came out as duplicates, while two that include the same columns in another order did not |
| `get_index_health` gains `hypothetical_indexes`, and it and `get_table_schema` leave hypothetical indexes out of everything else | The Database Engine Tuning Advisor leaves these behind: they hold statistics but no data, no query uses them, and they were paired as duplicates or listed as unused |
| `get_index_health` and `get_table_schema` read an index with a long list of included columns | Its column names, joined as `sysname`, passed 4,000 characters and failed the call |
| `check_permissions` gains a `query_store` area | It says whether the Query Store tools can run, and what is missing when they cannot |
| In a database whose name contains a dot, `check_permissions` and the visibility notes no longer report a sysadmin as lacking `VIEW DEFINITION` and `SELECT` | The permission check was given the database name unquoted |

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
