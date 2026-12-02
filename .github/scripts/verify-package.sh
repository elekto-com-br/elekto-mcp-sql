#!/usr/bin/env bash
# Checks the package that `dotnet pack` wrote to the folder given, the same way in CI and in the
# publish workflow, before anything is shipped: exactly one .nupkg, holding the tool, marked as an
# MCP server, with a .mcp/server.json that declares this package at the csproj version and a README
# that names the server, without which the MCP Registry refuses the package, and that nuget.org can
# render.
set -euo pipefail

DIST=${1:?usage: verify-package.sh <folder holding the .nupkg>}
CSPROJ=src/Elekto.Mcp.Sql.csproj

VERSION=$(sed -n 's:.*<Version>\(.*\)</Version>.*:\1:p' "$CSPROJ" | head -1)

mapfile -t PACKAGES < <(find "$DIST" -maxdepth 1 -name '*.nupkg')
if [ "${#PACKAGES[@]}" -ne 1 ]; then
  echo "::error::Expected one .nupkg in ${DIST}, found ${#PACKAGES[@]}."
  exit 1
fi
NUPKG=${PACKAGES[0]}

# Each part is extracted to a file before it is searched: grep -q on a pipe exits at the first
# match, and with pipefail the writer it leaves behind would fail the check
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

unzip -Z1 "$NUPKG" > "$WORK/files.txt"
for f in tools/net10.0/any/Elekto.Mcp.Sql.dll tools/net10.0/any/DotnetToolSettings.xml; do
  grep -qxF "$f" "$WORK/files.txt" \
    || { echo "::error::The package lacks ${f}, so it would not install as a .NET tool."; exit 1; }
done

unzip -p "$NUPKG" Elekto.Mcp.Sql.nuspec > "$WORK/package.nuspec" \
  && grep -q '<packageType name="McpServer" />' "$WORK/package.nuspec" \
  || { echo "::error::The package is not marked as an MCP server (PackageType McpServer)."; exit 1; }

unzip -p "$NUPKG" .mcp/server.json > "$WORK/server.json" \
  || { echo "::error::The package carries no .mcp/server.json."; exit 1; }

jq -e --arg v "$VERSION" \
  '.version == $v and .packages[0].version == $v and .packages[0].identifier == "Elekto.Mcp.Sql"' \
  "$WORK/server.json" > /dev/null \
  || { echo "::error::.mcp/server.json in the package does not declare Elekto.Mcp.Sql ${VERSION}."; cat "$WORK/server.json"; exit 1; }

# The MCP Registry accepts the package only if its README names the server
NAME=$(jq -r .name "$WORK/server.json")
unzip -p "$NUPKG" README.md > "$WORK/README.md" \
  && grep -qF "mcp-name: ${NAME}" "$WORK/README.md" \
  || { echo "::error::The packed README lacks 'mcp-name: ${NAME}', without which the MCP Registry refuses the package."; exit 1; }

# nuget.org renders the packed README's images only from the hosts it trusts, listed (as of
# 2026-12-02) in
# https://learn.microsoft.com/nuget/nuget-org/package-readme-on-nuget-org#allowed-domains-for-images-and-badges,
# and empties a relative link. GeneratePackageReadme, in the csproj, leaves out the lines marked
# nuget:omit and points relative targets to GitHub; this checks what it packed, outside fenced code.
TRUSTED_HOSTS=(
  api.codacy.com api.codeclimate.com api.dependabot.com api.reuse.software api.travis-ci.com
  app.codacy.com app.deepsource.com avatars.githubusercontent.com badgen.net badges.gitter.im
  camo.githubusercontent.com caniuse.bitsofco.de cdn.jsdelivr.net cdn.syncfusion.com
  ci.appveyor.com circleci.com cloudback.it codecov.io codefactor.io coveralls.io dev.azure.com
  devpod.sh flat.badgen.net gitlab.com i.imgur.com img.shields.io infragistics.com
  isitmaintained.com media.githubusercontent.com opencollective.com raw.github.com
  raw.githubusercontent.com snyk.io sonarcloud.io travis-ci.com travis-ci.org
  user-images.githubusercontent.com
)
HOSTS=$(printf '%s\n' "${TRUSTED_HOSTS[@]}" | sed 's/[.]/[.]/g' | paste -sd'|' -)
TRUSTED="^https://(${HOSTS})/|^https://github\.com/[^/]+/[^/]+/(actions/)?workflows/[^/]+/badge\.svg"

awk '/^ *(```|~~~)/ { fenced = !fenced; next } !fenced' "$WORK/README.md" > "$WORK/README.prose"

if grep -nF 'nuget:omit' "$WORK/README.prose" > "$WORK/omitted.txt"; then
  echo "::error::The packed README keeps lines marked nuget:omit, which nuget.org would show:"
  cat "$WORK/omitted.txt"; exit 1
fi

grep -oE '\]\([^)[:space:]]+' "$WORK/README.prose" | cut -c3- > "$WORK/targets.txt" || true
if grep -vE '^(https?://|mailto:|#)' "$WORK/targets.txt" > "$WORK/relative.txt"; then
  echo "::error::The packed README links paths in the repository, which nuget.org renders pointing nowhere:"
  cat "$WORK/relative.txt"; exit 1
fi

grep -oE '!\[[^]]*\]\([^)[:space:]]+' "$WORK/README.prose" | sed 's/.*](//' > "$WORK/images.txt" || true
if grep -vE "$TRUSTED" "$WORK/images.txt" > "$WORK/untrusted.txt"; then
  echo "::error::nuget.org would not show these images of the packed README, from hosts it does not trust; end their lines with <!-- nuget:omit -->:"
  cat "$WORK/untrusted.txt"; exit 1
fi

echo "Package ${VERSION} holds the tool, is an MCP server, its manifest agrees, and its README names ${NAME} and renders on nuget.org."
