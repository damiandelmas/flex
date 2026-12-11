#!/usr/bin/env bash
# Download the flexSQL binaries that PINS.txt pins and verify every one against its sha256.
# Binaries are not committed; they are published as private GitHub releases on the engine repository:
#   BUNDLE         (PINS.txt "# BUNDLE=")        the SQLite shell (bin/sqlite3), eval.so, vec0.so, ai.so, fileio.so, MANIFEST.txt
#   MODEL_RELEASE  (PINS.txt "# MODEL_RELEASE=") the Nomic GGUF, its own release, named by the model's pin
# Needs: gh (authenticated: gh auth login, or GH_TOKEN with read access to the repository), sha256sum.
# Idempotent: a file that already matches its pin is left alone. Linux x86_64 only (vec0.so needs AVX2 and FMA).
#
# usage: flexsql/fetch-binaries.sh
# env:   FLEXSQL_RELEASE_REPO  OWNER/REPO holding the releases           (default damiandelmas/flex)
#        FLEXSQL_SHELL_PATH    where the pinned SQLite shell is put      (default: the absolute path in PINS.txt if its
#                              directory can be created, else <flexsql>/bin/sqlite3). When it is not the pinned
#                              path, export FLEXSQLITE_BIN=<that path> for the launcher; the script prints it.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PINS="$ROOT/PINS.txt"
REPO="${FLEXSQL_RELEASE_REPO:-damiandelmas/flex}"

[ "$(uname -s)-$(uname -m)" = "Linux-x86_64" ] || { echo "fetch-binaries: Linux x86_64 only (this host: $(uname -sm))" >&2; exit 1; }
for f in avx2 fma; do grep -qw "$f" /proc/cpuinfo || { echo "fetch-binaries: this CPU lacks $f; vec0.so would stop with an illegal instruction" >&2; exit 1; }; done
command -v gh >/dev/null || { echo "fetch-binaries: gh is required (https://cli.github.com), authenticated by gh auth login or GH_TOKEN" >&2; exit 1; }

BUNDLE="$(sed -n 's/^# BUNDLE=//p' "$PINS")"
MODEL_RELEASE="$(sed -n 's/^# MODEL_RELEASE=//p' "$PINS")"
SQLITE_VERSION="$(sed -n 's/^# SQLITE_VERSION=//p' "$PINS")"
[ -n "$BUNDLE" ] && [ -n "$MODEL_RELEASE" ] || { echo "fetch-binaries: PINS.txt has no BUNDLE or MODEL_RELEASE line" >&2; exit 1; }

have() { [ -f "$2" ] && [ "$(sha256sum "$2" | cut -d' ' -f1)" = "$1" ]; }

fetch() { # fetch <digest> <release> <asset> <dest>
  local digest="$1" release="$2" asset="$3" dest="$4" tmp
  if have "$digest" "$dest"; then echo "ok (already present)  $dest"; return 0; fi
  mkdir -p "$(dirname "$dest")"
  tmp="$(mktemp -d "$(dirname "$dest")/.fetch.XXXXXX")"
  trap 'rm -rf "$tmp"' RETURN
  gh release download "$release" --repo "$REPO" --pattern "$asset" --dir "$tmp" --clobber
  have "$digest" "$tmp/$asset" || { echo "fetch-binaries: PIN MISMATCH for $asset from $release (want $digest, got $(sha256sum "$tmp/$asset" | cut -d' ' -f1))" >&2; return 1; }
  chmod 755 "$tmp/$asset"; [ "${dest##*.}" = gguf ] && chmod 644 "$tmp/$asset"
  mv "$tmp/$asset" "$dest"
  echo "ok (downloaded)       $dest"
}

SHELL_ENV=""
while read -r digest path; do
  case "$digest" in ''|'#'*) continue;; esac
  case "$path" in
    sqlite3) ;;                                                    # the launcher is tracked in git
    bin/sqlite3)
        [ -n "$SQLITE_VERSION" ] || { echo "fetch-binaries: PINS.txt has no SQLITE_VERSION line" >&2; exit 1; }
        dest="${FLEXSQL_SHELL_PATH:-$ROOT/bin/sqlite3}"
        fetch "$digest" "$BUNDLE" "flex-sqlite3-$SQLITE_VERSION-linux-x86_64" "$dest"
        [ "$dest" = "$ROOT/bin/sqlite3" ] || SHELL_ENV="$dest";;
    /*) ver="$(printf '%s' "$path" | sed -n 's#.*/flex-sqlite-\([0-9.]*\)/sqlite3$#\1#p')"
        [ -n "$ver" ] || { echo "fetch-binaries: cannot read a SQLite version from $path" >&2; exit 1; }
        dest="${FLEXSQL_SHELL_PATH:-}"
        if [ -z "$dest" ]; then
          if mkdir -p "$(dirname "$path")" 2>/dev/null && [ -w "$(dirname "$path")" ]; then dest="$path"; else dest="$ROOT/bin/sqlite3"; fi
        fi
        fetch "$digest" "$BUNDLE" "flex-sqlite3-$ver-linux-x86_64" "$dest"
        [ "$dest" = "$path" ] || SHELL_ENV="$dest";;
    models/*) fetch "$digest" "$MODEL_RELEASE" "$(basename "$path")" "$ROOT/$path";;
    extensions/*.so) fetch "$digest" "$BUNDLE" "$(basename "$path")" "$ROOT/$path";;
    *) echo "fetch-binaries: no release asset known for pinned path $path" >&2; exit 1;;
  esac
done < "$PINS"

echo "all pinned binaries present and verified (bundle $BUNDLE, model $MODEL_RELEASE)"
[ -z "$SHELL_ENV" ] || echo "the SQLite shell is not at its pinned path; set:  export FLEXSQLITE_BIN=$SHELL_ENV"
