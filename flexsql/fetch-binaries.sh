#!/usr/bin/env bash
# Download the flexSQL binaries that PINS.txt pins and verify every one against its sha256.
# Binaries are not committed; they are published as private GitHub releases on the engine repository:
#   BUNDLE         (PINS.txt "# BUNDLE=")        the SQLite shell (bin/sqlite3), eval.so, vec0.so, ai.so, fileio.so, MANIFEST.txt
#   MODEL_URL      (PINS.txt "# MODEL_URL=")     the Nomic GGUF, from Hugging Face (Apache-2.0), checked against its pin
# Needs: sha256sum and curl (public releases) or an authenticated gh (any repository the account can read).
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
# A logged-in gh (or GH_TOKEN) downloads from any repository the account can read; without it the public
# release is downloaded with curl.
if command -v gh >/dev/null 2>&1 && gh auth status >/dev/null 2>&1; then USE_GH=1; else USE_GH=0; command -v curl >/dev/null || { echo "fetch-binaries: curl or an authenticated gh is required" >&2; exit 1; }; fi

BUNDLE="$(sed -n 's/^# BUNDLE=//p' "$PINS")"
MODEL_URL="$(sed -n 's/^# MODEL_URL=//p' "$PINS")"
SQLITE_VERSION="$(sed -n 's/^# SQLITE_VERSION=//p' "$PINS")"
[ -n "$BUNDLE" ] && [ -n "$MODEL_URL" ] || { echo "fetch-binaries: PINS.txt has no BUNDLE or MODEL_URL line" >&2; exit 1; }

have() { [ -f "$2" ] && [ "$(sha256sum "$2" | cut -d' ' -f1)" = "$1" ]; }

fetch() { # fetch <digest> <release> <asset> <dest>
  local digest="$1" release="$2" asset="$3" dest="$4" tmp
  if have "$digest" "$dest"; then echo "ok (already present)  $dest"; return 0; fi
  mkdir -p "$(dirname "$dest")"
  tmp="$(mktemp -d "$(dirname "$dest")/.fetch.XXXXXX")"
  trap 'rm -rf "$tmp"' RETURN
  if [ "$USE_GH" = 1 ]; then gh release download "$release" --repo "$REPO" --pattern "$asset" --dir "$tmp" --clobber
  else curl -fL --retry 3 --retry-delay 2 -o "$tmp/$asset" "https://github.com/$REPO/releases/download/$release/$asset"; fi
  have "$digest" "$tmp/$asset" || { echo "fetch-binaries: PIN MISMATCH for $asset from $release (want $digest, got $(sha256sum "$tmp/$asset" | cut -d' ' -f1))" >&2; return 1; }
  chmod 755 "$tmp/$asset"; [ "${dest##*.}" = gguf ] && chmod 644 "$tmp/$asset"
  mv "$tmp/$asset" "$dest"
  echo "ok (downloaded)       $dest"
}

fetch_url() { # fetch_url <digest> <url> <dest>
  local digest="$1" url="$2" dest="$3" tmp
  if have "$digest" "$dest"; then echo "ok (already present)  $dest"; return 0; fi
  mkdir -p "$(dirname "$dest")"
  tmp="$(mktemp "$(dirname "$dest")/.fetch.XXXXXX")"
  trap 'rm -f "$tmp"' RETURN
  curl -fL --retry 3 --retry-delay 2 -o "$tmp" "$url"
  have "$digest" "$tmp" || { echo "fetch-binaries: PIN MISMATCH for $url (want $digest, got $(sha256sum "$tmp" | cut -d' ' -f1))" >&2; return 1; }
  chmod 644 "$tmp"; mv "$tmp" "$dest"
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
    models/*) fetch_url "$digest" "$MODEL_URL" "$ROOT/$path";;
    extensions/*.so) fetch "$digest" "$BUNDLE" "$(basename "$path")" "$ROOT/$path";;
    *) echo "fetch-binaries: no release asset known for pinned path $path" >&2; exit 1;;
  esac
done < "$PINS"

echo "all pinned binaries present and verified (bundle $BUNDLE)"
[ -z "$SHELL_ENV" ] || echo "the SQLite shell is not at its pinned path; set:  export FLEXSQLITE_BIN=$SHELL_ENV"
