#!/usr/bin/env bash
# Build sqlite-vec as vec0.so with its SIMD path, reproducibly.
#
#   extensions/build-vec0.sh <sqlite-vec-src-dir> <sqlite-headers-dir> <out.so> [reassociate]
#
# <sqlite-vec-src-dir>   sqlite-vec.c and sqlite-vec.h from the v0.1.9 release
#                        amalgamation (identical to the v0.1.9 tag's sqlite-vec.c)
# <sqlite-headers-dir>   sqlite3.h and sqlite3ext.h from sqlite-amalgamation-3530400
#                        (sqlite3.c SHA3-256 67f423e9…3a16, as in the 3.53.4 release log)
# reassociate            also let the compiler reorder float reductions, so the
#                        cosine loop (which has no hand-written AVX on x86) vectorizes.
#                        Narrow flags only, not -ffast-math: NaN and infinity keep
#                        their meaning.
#
# The binary uses AVX2 and FMA: every host that loads it must report both in
# /proc/cpuinfo, or it stops with an illegal instruction.
set -euo pipefail

SRC="$1"
INCLUDE="$2"
OUT="$3"
MODE="${4:-}"

FLAGS=(-O3 -mavx -mavx2 -mfma -DSQLITE_VEC_ENABLE_AVX -fPIC -shared)
if [ "$MODE" = "reassociate" ]; then
    FLAGS+=(-fassociative-math -fno-signed-zeros -fno-trapping-math)
fi

cc "${FLAGS[@]}" -I"$INCLUDE" -I"$SRC" "$SRC/sqlite-vec.c" -o "$OUT.tmp" -lm

# Count rather than grep -q: under pipefail, grep -q exiting early fails objdump.
AVX_INSTRUCTIONS=$(objdump -d "$OUT.tmp" | grep -c '%ymm' || true)
if [ "$AVX_INSTRUCTIONS" -eq 0 ]; then
    echo "build-vec0: no 256-bit AVX instructions in the result" >&2
    rm -f "$OUT.tmp"
    exit 1
fi
mv "$OUT.tmp" "$OUT"
chmod 755 "$OUT"

echo "built $OUT"
echo "  compiler: $(cc --version | head -1)"
echo "  flags:    ${FLAGS[*]}"
echo "  avx:      $AVX_INSTRUCTIONS instructions on 256-bit registers"
echo "  sha256:   $(sha256sum "$OUT" | cut -d' ' -f1)"
