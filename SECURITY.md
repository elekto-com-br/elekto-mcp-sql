# Security Policy

Elekto.Mcp.Sql promises read-only access to SQL Server. Its tools only read, with SELECT, or, in
`get_estimated_plan`, only compile, under `SET SHOWPLAN_XML ON`, a procedure or a SELECT that never
runs. `query_table` refuses a `where` or `order_by`, and `get_estimated_plan` a `query` or
`parameters`, that would add a statement of its own or reach a file, a URL or another server. A way
around that promise is a vulnerability, and we want to hear about it.

## Reporting a vulnerability

Report it privately, through either:

- [GitHub's private vulnerability reporting](https://github.com/elekto-com-br/elekto-mcp-sql/security/advisories/new);
- an email to sysad@elekto.com.br.

Please do not open a public issue or pull request for it. Say which version you ran
(`dotnet tool list -g` shows it), against which version of SQL Server, and which tool call, with
which arguments, shows the problem.

## What happens next

We confirm that the report arrived, then fix the problem and release the fix, working on it with you
if you wish. Then we publish a
[security advisory](https://github.com/elekto-com-br/elekto-mcp-sql/security/advisories), which
credits you unless you prefer otherwise. Please keep the problem private until the advisory is out.

## Supported versions

Security fixes go into a new release; earlier releases are not patched. Update the global tool with
`dotnet tool update -g Elekto.Mcp.Sql`; a `dnx` configuration that names no version picks up the
latest release by itself.

## Scope

These are vulnerabilities in this server:

- a tool call that sends SQL Server a statement other than the SELECT its tool builds, such as one
  that changes data or schema, whatever the login is allowed to do;
- a `get_estimated_plan` call that runs, rather than compiles, the procedure or the SELECT it was
  given;
- a `where`, `order_by`, `query` or `parameters` that gets something its tool refuses past its
  checks, such as `OPENROWSET`, a name in four parts, one of the functions that open a path or, in
  `parameters`, anything but a literal value;
- a result with more rows than `max_query_rows` allows;
- a password or connection string from the configuration in anything a tool returns.

These are not:

- what the login can read, and what the functions it can call do: `query_table` checks the shape
  of the command, and the login's permissions decide the rest (see
  [Recommended permissions](README.md#recommended-permissions)). That holds even when a prompt
  injected into what the agent reads leads it there;
- data sent to the model's provider, which is how an MCP server works (see the warning at the top
  of the [README](README.md));
- flaws in SQL Server, `Microsoft.Data.SqlClient`, .NET or the MCP client, unless this server is
  what makes them reachable; report those to their vendors.
