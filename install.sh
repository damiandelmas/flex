#!/bin/sh
# Installs flex on a Mac or on Linux: gets uv, and with it puts flex in an environment of its own.
#
#   curl -fsSL https://getflex.dev/install.sh | sh
#   curl -fsSL https://getflex.dev/install.sh | sh -s -- --set-aside     an older flex is stopped and its folder renamed
#   curl -fsSL https://getflex.dev/install.sh | sh -s -- --modal         with what embedding on a Modal account needs
#   curl -fsSL https://getflex.dev/install.sh | sh -s -- --uninstall     flex is taken off; its databases stay
#
# It asks nothing and reads no session. What comes after is flex setup, which an agent goes through with the person:
# getflex.dev/setup. A flex that runs from its own code is left alone.
#
# FLEX_SITE     where the releases are              (https://getflex.dev)
# FLEX_VERSION  a version other than the newest
set -eu

main() {
    UV_VERSION=0.14.0
    SITE="${FLEX_SITE:-https://getflex.dev}"
    SET_ASIDE=0 UNINSTALL=0 EXTRA=""
    for word in "$@"; do
        case "$word" in
            --set-aside) SET_ASIDE=1 ;;
            --modal) EXTRA="[modal]" ;;
            --uninstall) UNINSTALL=1 ;;
            claude-code) ;;         # the line that flex gave until version 0.60 ended with it
            *) fail "this installer does not know $word. Without it, the line is:  curl -fsSL https://getflex.dev/install.sh | sh" ;;
        esac
    done

    case "$(uname -s)-$(uname -m)" in
        Linux-x86_64)               UV_FILE=uv-x86_64-unknown-linux-musl  UV_SHA=faea6f7a44be208b108a0356a889cad02491e558920276c8622cf8c9d2caca08 ;;
        Linux-aarch64|Linux-arm64)  UV_FILE=uv-aarch64-unknown-linux-musl UV_SHA=b2e6fd5c9810c7a510850c23d53b673c46c38cbdf88c20c20a4e2f2fcc6c699c ;;
        Darwin-arm64)               UV_FILE=uv-aarch64-apple-darwin       UV_SHA=9f29a3f22aff771cb5695eb5e3f77e359177e6d09ea0278b0aa3928ec6b63fb1 ;;
        Darwin-x86_64)              UV_FILE=uv-x86_64-apple-darwin        UV_SHA=07fdb9ee2c47f75a690aa112499a47795d16f4d4c6003e1fb039d129a7f75f45 ;;
        *) fail "flex does not run on this computer ($(uname -s) $(uname -m)). Nothing was installed." ;;
    esac
    command -v curl >/dev/null || fail "curl is needed to download flex"

    BIN="$HOME/.local/bin"
    TMP="$(mktemp -d)"
    trap 'rm -rf "$TMP"' EXIT

    # uv: the one that is here, or a pinned one.
    UV="$(command -v uv || true)"
    [ -n "$UV" ] || { [ -x "$BIN/uv" ] && UV="$BIN/uv"; } || true
    if [ -z "$UV" ]; then
        say "getting uv $UV_VERSION"
        get "https://github.com/astral-sh/uv/releases/download/$UV_VERSION/$UV_FILE.tar.gz" "$TMP/uv.tar.gz"
        check "$TMP/uv.tar.gz" "$UV_SHA"
        tar -xzf "$TMP/uv.tar.gz" -C "$TMP"
        UV="$TMP/$UV_FILE/uv" NEW_UV=1
    fi

    VERSION="${FLEX_VERSION:-}"
    [ -n "$VERSION" ] || VERSION="$(curl -fsSL --retry 3 "$SITE/releases/latest.txt" | tr -d '[:space:]')" || fail "$SITE could not be reached"
    case "$VERSION" in ''|*[!0-9A-Za-z.+-]*) fail "$SITE names no version" ;; esac
    WHEEL="getflex-$VERSION-py3-none-any.whl"
    say "getting flex $VERSION"
    get "$SITE/releases/$WHEEL" "$TMP/$WHEEL"
    get "$SITE/releases/$WHEEL.sha256" "$TMP/sha256"
    check "$TMP/$WHEEL" "$(cut -c1-64 "$TMP/sha256")"

    # What is here is looked at by the new flex, before anything of it is installed. -P: a json.py in this folder is not Python's.
    step() { "$UV" run --quiet --no-project --python 3.12 --with "$TMP/$WHEEL" python -P -m flex.setup_steps "$@"; }
    if [ "$UNINSTALL" = 1 ]; then
        DONE="$(step remove --yes)" || fail "$DONE"
        say "flex is taken off. What it held is still in ${FLEX_HOME:-$HOME/.flex}: delete that folder to be rid of it too"
        return
    fi
    SEEN="$(step look)" || fail "$SEEN"
    case "$SEEN" in
        *'"next": "stop: '*) fail "$(printf '%s' "$SEEN" | sed 's/.*"next": "stop: \([^"]*\)".*/\1/'). Nothing was installed." ;;
        *'"next": "aside"'*)
            [ "$SET_ASIDE" = 1 ] || fail "an older flex is here. Nothing was changed. This version starts fresh and leaves the older history in a folder of its own: run the installer again with --set-aside"
            say "setting the older flex aside"
            DONE="$(step aside --yes)" || fail "$DONE"
            printf '%s\n' "$DONE" ;;
    esac

    # A flex that is set up here is stopped while its program is replaced, and brought back afterwards.
    AGAIN=0
    if [ -f "${FLEX_HOME:-$HOME/.flex}/registry.db" ]; then
        AGAIN=1
        DONE="$(step pause)" || fail "$DONE"
    fi

    mkdir -p "$BIN"
    if [ "${NEW_UV:-0}" = 1 ]; then mv "$UV" "$BIN/uv"; UV="$BIN/uv"; fi
    # Another program called flex is never written over; ours is.
    FORCE=""
    if [ -f "$BIN/flex" ] && grep -q "flex.cli" "$BIN/flex" 2>/dev/null; then FORCE="--force"; fi
    # shellcheck disable=SC2086
    "$UV" tool install --quiet --python 3.12 --reinstall-package getflex $FORCE "getflex$EXTRA @ file://$TMP/$WHEEL" \
        || fail "flex could not be installed. If another program is called flex in $BIN, move it. Then run this again$([ "$AGAIN" = 0 ] || echo ': until then flex is stopped')."
    "$UV" tool update-shell --quiet >/dev/null 2>&1 || true
    # On a Mac uv writes to .zshenv, and a new Terminal window then puts Apple's folders first, where another program
    # is called flex. .zshrc is read after that.
    RC="${ZDOTDIR:-$HOME}/.zshrc" LINE='export PATH="$HOME/.local/bin:$PATH"'
    if [ "$(uname -s)" = Darwin ] && ! grep -qxF "$LINE" "$RC" 2>/dev/null; then
        printf '\n%s\n' "$LINE" >> "$RC" && say "a new Terminal window will find flex: added a line to $RC" || true
    fi

    if [ "$AGAIN" = 1 ]; then
        say "putting back the programs that flex needs, and starting it"
        DONE="$("$BIN/flex" setup fetch)" || fail "$DONE"
        DONE="$("$BIN/flex" setup resume)" || fail "$DONE"
        say "flex $VERSION is installed and running, with everything it held"
        return
    fi
    say "flex $VERSION is installed: $BIN/flex"
    say "To set it up, tell your agent:  Set up flex for me: getflex.dev/setup"
}

say() { printf '%s\n' "$*" >&2; }
fail() { say "flex: $*"; exit 1; }
get() { curl -fsSL --retry 3 --retry-delay 2 -o "$2" "$1" || fail "$1 could not be downloaded"; }
check() {
    if command -v sha256sum >/dev/null; then GOT="$(sha256sum "$1" | cut -c1-64)"; else GOT="$(shasum -a 256 "$1" | cut -c1-64)"; fi
    [ "$GOT" = "$2" ] || fail "${1##*/} is not the file that was published (sha256 $GOT). It was not used."
}

main "$@"
