#!/usr/bin/env bash
# Cut a flexSQL binary release from the verified files on this workstation.
#   flexsql/release-binaries.sh            check and stage only; prints what would be published (default)
#   flexsql/release-binaries.sh --publish  create the private GitHub releases (the owner approves each cut)
# The bundle tag is PINS.txt "# BUNDLE=" and the model tag is "# MODEL_RELEASE="; change a pin, bump the bundle number
# in PINS.txt, commit, then cut. An existing release is never overwritten.
# env: FLEXSQL_RELEASE_REPO  OWNER/REPO (default damiandelmas/flex)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PINS="$ROOT/PINS.txt"
REPO="${FLEXSQL_RELEASE_REPO:-damiandelmas/flex}"
PUBLISH=0; [ "${1:-}" = "--publish" ] && PUBLISH=1
SQLITE_VERSION="$(sed -n 's/^# SQLITE_VERSION=//p' "$PINS")"; BUNDLE="$(sed -n 's/^# BUNDLE=//p' "$PINS")"; MODEL_RELEASE="$(sed -n 's/^# MODEL_RELEASE=//p' "$PINS")"
[ -n "$BUNDLE" ] && [ -n "$MODEL_RELEASE" ] || { echo "release-binaries: PINS.txt has no BUNDLE or MODEL_RELEASE line" >&2; exit 1; }
git -C "$ROOT" diff --quiet HEAD -- PINS.txt || { echo "release-binaries: PINS.txt has uncommitted changes; commit it first" >&2; exit 1; }
(cd "$ROOT" && sha256sum -c --quiet PINS.txt) || { echo "release-binaries: files here do not match PINS.txt" >&2; exit 1; }

STAGE="$(mktemp -d)"; trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$STAGE/bundle" "$STAGE/model"
COMMIT="$(git -C "$ROOT" rev-parse HEAD)"
{ echo "# $BUNDLE: the flexSQL binaries pinned by PINS.txt at commit $COMMIT"
  echo "# platform linux x86_64 (vec0.so needs AVX2 and FMA); the model is in release $MODEL_RELEASE"; } > "$STAGE/bundle/MANIFEST.txt"
while read -r digest path; do
  case "$digest" in ''|'#'*) continue;; esac
  case "$path" in
    sqlite3) continue;;
    bin/sqlite3) asset="flex-sqlite3-$SQLITE_VERSION-linux-x86_64"; cp "$ROOT/$path" "$STAGE/bundle/$asset";;
    /*) ver="$(printf '%s' "$path" | sed -n 's#.*/flex-sqlite-\([0-9.]*\)/sqlite3$#\1#p')"; asset="flex-sqlite3-$ver-linux-x86_64"; cp "$path" "$STAGE/bundle/$asset";;
    models/*) asset="$(basename "$path")"; ln -s "$ROOT/$path" "$STAGE/model/$asset"; echo "$digest  $asset" > "$STAGE/model/MODEL.txt"; continue;;
    extensions/*.so) asset="$(basename "$path")"; cp "$ROOT/$path" "$STAGE/bundle/$asset";;
    *) echo "release-binaries: no release asset defined for pinned path $path" >&2; exit 1;;
  esac
  echo "$digest  $asset" >> "$STAGE/bundle/MANIFEST.txt"
done < "$PINS"
(cd "$STAGE/bundle" && grep -v '^#' MANIFEST.txt | sha256sum -c --quiet) || { echo "release-binaries: staged bundle does not match its manifest" >&2; exit 1; }

echo "bundle $BUNDLE:"; ls -l "$STAGE/bundle" | tail -n +2
echo "model release $MODEL_RELEASE:"; cat "$STAGE/model/MODEL.txt"
[ "$PUBLISH" = 1 ] || { echo "(dry run; nothing published. Run with --publish to create the releases on $REPO)"; exit 0; }

if gh release view "$MODEL_RELEASE" --repo "$REPO" >/dev/null 2>&1; then echo "model release $MODEL_RELEASE exists; leaving it"
else gh release create "$MODEL_RELEASE" --repo "$REPO" --target "$(git -C "$ROOT" rev-parse --abbrev-ref HEAD)" --title "flexSQL model $MODEL_RELEASE" \
       --notes "Nomic embed text v1.5, f32 GGUF, sha256 $(cut -d' ' -f1 "$STAGE/model/MODEL.txt"). Fetched by flexsql/fetch-binaries.sh." "$STAGE/model/"*.gguf; fi
if gh release view "$BUNDLE" --repo "$REPO" >/dev/null 2>&1; then echo "release-binaries: $BUNDLE already exists; bump BUNDLE in PINS.txt for a new bundle" >&2; exit 1; fi
gh release create "$BUNDLE" --repo "$REPO" --target "$(git -C "$ROOT" rev-parse --abbrev-ref HEAD)" --title "flexSQL binaries $BUNDLE" \
  --notes "Pinned flexSQL binaries for commit $COMMIT; see MANIFEST.txt. Fetched by flexsql/fetch-binaries.sh." "$STAGE/bundle/"*
echo "published $BUNDLE and $MODEL_RELEASE on $REPO"
