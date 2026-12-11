#!/usr/bin/env bash
# Cut a flexSQL binary release from the verified files on this workstation.
#   flexsql/release-binaries.sh            check and stage only; prints what would be published (default)
#   flexsql/release-binaries.sh --publish  create the GitHub release (the owner approves each cut)
# The tag is PINS.txt "# BUNDLE="; change a pin, bump the bundle number in PINS.txt, commit, then cut. An
# existing release is never overwritten. The Nomic model is not part of it: fetch-binaries.sh downloads it
# from Hugging Face (PINS.txt "# MODEL_URL=") and checks it against its pin.
# env: FLEXSQL_RELEASE_REPO  OWNER/REPO (default damiandelmas/flex)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PINS="$ROOT/PINS.txt"
REPO="${FLEXSQL_RELEASE_REPO:-damiandelmas/flex}"
PUBLISH=0; [ "${1:-}" = "--publish" ] && PUBLISH=1
SQLITE_VERSION="$(sed -n 's/^# SQLITE_VERSION=//p' "$PINS")"; BUNDLE="$(sed -n 's/^# BUNDLE=//p' "$PINS")"
[ -n "$BUNDLE" ] || { echo "release-binaries: PINS.txt has no BUNDLE line" >&2; exit 1; }
git -C "$ROOT" diff --quiet HEAD -- PINS.txt || { echo "release-binaries: PINS.txt has uncommitted changes; commit it first" >&2; exit 1; }
(cd "$ROOT" && sha256sum -c --quiet PINS.txt) || { echo "release-binaries: files here do not match PINS.txt" >&2; exit 1; }

STAGE="$(mktemp -d)"; trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$STAGE/bundle"
COMMIT="$(git -C "$ROOT" rev-parse HEAD)"
{ echo "# $BUNDLE: the flexSQL binaries pinned by PINS.txt at commit $COMMIT"
  echo "# platform linux x86_64 (vec0.so needs AVX2 and FMA); the model is fetched from the MODEL_URL line of PINS.txt"; } > "$STAGE/bundle/MANIFEST.txt"
while read -r digest path; do
  case "$digest" in ''|'#'*) continue;; esac
  case "$path" in
    sqlite3|models/*) continue;;
    bin/sqlite3) asset="flex-sqlite3-$SQLITE_VERSION-linux-x86_64"; cp "$ROOT/$path" "$STAGE/bundle/$asset";;
    extensions/*.so) asset="$(basename "$path")"; cp "$ROOT/$path" "$STAGE/bundle/$asset";;
    *) echo "release-binaries: no release asset defined for pinned path $path" >&2; exit 1;;
  esac
  echo "$digest  $asset" >> "$STAGE/bundle/MANIFEST.txt"
done < "$PINS"
(cd "$STAGE/bundle" && grep -v '^#' MANIFEST.txt | sha256sum -c --quiet) || { echo "release-binaries: staged bundle does not match its manifest" >&2; exit 1; }

echo "bundle $BUNDLE:"; ls -l "$STAGE/bundle" | tail -n +2
[ "$PUBLISH" = 1 ] || { echo "(dry run; nothing published. Run with --publish to create the release on $REPO)"; exit 0; }

if gh release view "$BUNDLE" --repo "$REPO" >/dev/null 2>&1; then echo "release-binaries: $BUNDLE already exists; bump BUNDLE in PINS.txt for a new bundle" >&2; exit 1; fi
gh release create "$BUNDLE" --repo "$REPO" --title "flexSQL binaries $BUNDLE" \
  --notes "Pinned flexSQL binaries for commit $COMMIT; see MANIFEST.txt. Fetched by flexsql/fetch-binaries.sh." "$STAGE/bundle/"*
echo "published $BUNDLE on $REPO"
