#!/usr/bin/env bash
#
# fetch-curl-impersonate-deps.sh — Build the two vendored static-lib dependencies aria2's
# --with-boringssl-impersonate / --with-brotli-impersonate configure flags need: curl-impersonate's patched
# BoringSSL (what lets aria2 connect like Chrome) and brotli, for Chrome's certificate-compression extension.
# Background: Docs/SSL.md in the FXPlayer app repo.
#
# Fetches lexiforest/curl-impersonate (2026-12-01; was lwthiker's, idle since 2024) at a pinned commit, READ-ONLY,
# into a gitignored scratch dir, build/curl-impersonate-src/. The versions and SHA-256s of BoringSSL and brotli are
# read from its CMakeLists.txt, every download is checked against them, and its patches/ are applied, so this
# script has ONE pin to change. curl itself is never built: aria2 uses its own HTTP stack, and the Chrome profile is
# set up in src/LibsslTLSContext.cc and src/LibsslTLSSession.cc. A new pin does NOT change which Chrome aria2 looks
# like: that code does, and it must change together with the headers the app sends (INSTALL.fxplayer, "Keeping in
# sync with FXPlayer").
#
# BoringSSL's symbols are not renamed here (the app does rename them): aria2c links no other OpenSSL, and TDLib runs
# in a separate program (fetch-tdlib-deps.sh, which follows the same conventions as this script).
#
# Output: deps/boringssl-impersonate/{lib,include}/, deps/brotli-impersonate/{lib,include}/ — what configure.ac
# expects (and, as bare flags with no =DIR, defaults to; it wants brotli's libraries under their older
# *-static.a names). They are replaced only once everything has built. A stamp file,
# deps/boringssl-impersonate/.built-<sha>, makes a second run a no-op.
#
# Usage:
#   ./fetch-curl-impersonate-deps.sh            # build (no-op if already built at the pinned revision)
#   ./fetch-curl-impersonate-deps.sh --force    # re-fetch and rebuild even if the stamp matches
#
# Needs: git, curl, cmake (3.22+), ninja, patch, unzip, a C/C++17 compiler (Debian: git curl cmake ninja-build patch
# unzip g++). JOBS=N limits parallel compiles.
set -euo pipefail

CURL_IMPERSONATE_REPO="https://github.com/lexiforest/curl-impersonate.git"
CURL_IMPERSONATE_SHA="71b5a036cb3dfa390a6625fc74685dae226908b8"   # tag v2.4.2 (2026-12-07), same as the app

FORCE=0
for arg in "$@"; do
  case "$arg" in
    --force) FORCE=1 ;;
    *) echo "unknown arg: $arg (usage: $0 [--force])" >&2; exit 2 ;;
  esac
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK="$ROOT/build/curl-impersonate-src"          # scratch (gitignored)
OUT_BORINGSSL="$ROOT/deps/boringssl-impersonate"
OUT_BROTLI="$ROOT/deps/brotli-impersonate"
STAMP="$OUT_BORINGSSL/.built-$CURL_IMPERSONATE_SHA"
JOBS="${JOBS:-$(nproc)}"

die() { echo "error: $*" >&2; exit 1; }
need() { # need TOOL [DEBIAN_PACKAGE]
  command -v "$1" >/dev/null 2>&1 || die "'$1' not found — install it and retry (Debian: apt install ${2:-$1})."
}
need git; need curl; need cmake; need ninja ninja-build; need patch; need unzip; need sha256sum coreutils
need cc gcc; need c++ g++

if [ -f "$STAMP" ] && [ $FORCE = 0 ]; then
  echo "✓ curl-impersonate deps already built @ $CURL_IMPERSONATE_SHA (stamp: $STAMP). Use --force to rebuild."
  exit 0
fi

echo "→ fetching curl-impersonate @ $CURL_IMPERSONATE_SHA"
rm -rf "${WORK:?}"
mkdir -p "$WORK/repo"
git -C "$WORK/repo" init --quiet
git -C "$WORK/repo" remote add origin "$CURL_IMPERSONATE_REPO"
git -C "$WORK/repo" fetch --quiet --depth 1 origin "$CURL_IMPERSONATE_SHA"
git -C "$WORK/repo" checkout --quiet FETCH_HEAD

pin() { # pin VARIABLE: its value in upstream's CMakeLists.txt
  local value
  value="$(sed -n "s/^set($1 \"\([^\"]*\)\")\$/\1/p" "$WORK/repo/CMakeLists.txt" | head -1)"
  [ -n "$value" ] || die "upstream's CMakeLists.txt no longer sets $1."
  echo "${value#SHA256=}"
}
BORINGSSL_COMMIT="$(pin BORINGSSL_COMMIT)"
BROTLI_VERSION="$(pin BROTLI_VERSION)"

unpack() { # unpack NAME URL HASH_VARIABLE: download, check, unpack into $WORK/NAME and apply upstream's NAME.patch
  local name="$1" url="$2" want got archive="$WORK/$1.archive"
  want="$(pin "$3")"
  echo "→ downloading $name"
  curl -fsSL --retry 3 -o "$archive" "$url"
  got="$(sha256sum "$archive" | cut -d' ' -f1)"
  [ "$got" = "$want" ] || die "SHA-256 mismatch for $url: got $got, expected $want"
  mkdir "$WORK/$name.tmp"
  case "$url" in
    *.zip) unzip -q "$archive" -d "$WORK/$name.tmp" ;;
    *) tar xf "$archive" -C "$WORK/$name.tmp" ;;
  esac
  mv "$WORK/$name.tmp"/* "$WORK/$name"   # each archive holds one top-level directory
  rmdir "$WORK/$name.tmp"
  rm "$archive"
  ( cd "$WORK/$name" && patch -s -p1 -i "$WORK/repo/patches/$name.patch" )
}
unpack boringssl "https://github.com/google/boringssl/archive/$BORINGSSL_COMMIT.zip" BORINGSSL_URL_HASH
unpack brotli "https://github.com/google/brotli/archive/refs/tags/v$BROTLI_VERSION.tar.gz" BROTLI_URL_HASH

echo "→ building BoringSSL and brotli (static, -j$JOBS); logs in build/curl-impersonate-src/*.log"
run() { # run LOG COMMAND...: shows the log's end on failure
  local log="$WORK/$1.log"; shift
  "$@" >> "$log" 2>&1 || { tail -40 "$log" >&2; die "build failed (full log: $log)"; }
}
common=(-GNinja -DCMAKE_BUILD_TYPE=Release -DCMAKE_POSITION_INDEPENDENT_CODE=ON -DBUILD_SHARED_LIBS=OFF)
# The -Wno-* flags are upstream's: BoringSSL builds with -Werror, and some GCC versions warn about its code.
run boringssl cmake -S "$WORK/boringssl" -B "$WORK/boringssl-build" "${common[@]}" -DBUILD_TESTING=OFF \
  "-DCMAKE_C_FLAGS=-Wno-unknown-warning-option -Wno-stringop-overflow -Wno-array-bounds -Wno-macro-redefined" \
  "-DCMAKE_CXX_FLAGS=-Wno-macro-redefined"
run boringssl cmake --build "$WORK/boringssl-build" --target ssl crypto -j "$JOBS"
run brotli cmake -S "$WORK/brotli" -B "$WORK/brotli-build" "${common[@]}" \
  -DBROTLI_DISABLE_TESTS=ON -DBROTLI_BUILD_TOOLS=OFF
run brotli cmake --build "$WORK/brotli-build" --target brotlidec brotlicommon -j "$JOBS"

echo "→ installing into deps/"
STAGE="$WORK/stage"
mkdir -p "$STAGE/boringssl/lib" "$STAGE/brotli/lib" "$STAGE/brotli/include"
cp "$WORK/boringssl-build/libssl.a" "$WORK/boringssl-build/libcrypto.a" "$STAGE/boringssl/lib/"
cp -r "$WORK/boringssl/include" "$STAGE/boringssl/include"
cp "$WORK/brotli-build/libbrotlicommon.a" "$STAGE/brotli/lib/libbrotlicommon-static.a"
cp "$WORK/brotli-build/libbrotlidec.a" "$STAGE/brotli/lib/libbrotlidec-static.a"
cp -r "$WORK/brotli/c/include/brotli" "$STAGE/brotli/include/brotli"
rm -rf "${OUT_BORINGSSL:?}" "${OUT_BROTLI:?}"
mv "$STAGE/boringssl" "$OUT_BORINGSSL"
mv "$STAGE/brotli" "$OUT_BROTLI"

touch "$STAMP"
echo "✓ Built curl-impersonate deps @ $CURL_IMPERSONATE_SHA → deps/{boringssl,brotli}-impersonate/"
echo "  Next: ./configure --with-boringssl-impersonate --with-brotli-impersonate [--without-gnutls --with-tdlib ...]"
echo "  && make clean && make (make doesn't notice that these libraries changed)"
