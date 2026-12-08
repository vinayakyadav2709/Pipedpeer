#!/usr/bin/env bash
# Build the CCPE manuscript with Tectonic (XeTeX engine; runs BibTeX and reruns itself).
#   usage: build.sh [path/to/main.tex]      default: main.tex next to this script
# Output: <dir of main.tex>/build/<name>.pdf (git-ignored), plus the TeX and BibTeX logs.
# Exit: 0 ok; 1 compile error (errors printed); 3 PDF built but undefined
# citations/references or missing bibliography entries (listed).
# The Wiley class and its files come from template/ next to this script.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
main="${1:-$here/main.tex}"
[[ -f "$main" ]] || { echo "build.sh: no such file: $main" >&2; exit 1; }
main_dir="$(cd "$(dirname "$main")" && pwd)"
name="$(basename "$main" .tex)"
out="$main_dir/build"
tectonic="${TECTONIC:-$(command -v tectonic || echo "$HOME/.local/bin/tectonic")}"
[[ -x "$tectonic" ]] || { echo "build.sh: tectonic not found (set TECTONIC=/path/to/tectonic)" >&2; exit 1; }

mkdir -p "$out"
# The class looks for images/ relative to the working directory: link the template's.
[[ -e "$main_dir/images" ]] || ln -s "$here/template/images" "$main_dir/images"

log="$out/tectonic.log"
if ! (cd "$main_dir" && "$tectonic" -X compile --keep-logs --keep-intermediates --outdir "$out" \
        -Z search-path="$here/template" "$name.tex") >"$log" 2>&1; then
  echo "build.sh: compile failed ($log):" >&2
  grep -E '^error' "$log" | head -20 >&2
  [[ -f "$out/$name.log" ]] && grep -A4 '^!' "$out/$name.log" | head -40 >&2
  exit 1
fi

problems="$(grep -hE "(Citation|Reference) \`[^']*' (on page [0-9]+ )?undefined|There were undefined" "$out/$name.log" || true)"
missing="$(grep -hE "^Warning--I didn't find a database entry|^I couldn't open|^Repeated entry" "$out/$name.blg" 2>/dev/null || true)"
pages="$(grep -oE 'Output written on [^ ]+ \(([0-9]+) page' "$out/$name.log" | grep -oE '[0-9]+ page' || true)"
echo "build.sh: $out/$name.pdf (${pages:-? page}s)"
if [[ -n "$problems$missing" ]]; then
  printf '%s\n' "$problems" "$missing" | sed '/^$/d' | sort -u >&2
  exit 3
fi
