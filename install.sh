#!/bin/sh
set -eu

REPO="ryan-c-official/kilo-relay-go"
BIN="kilo-relay-go"
PREFIX="${PREFIX:-/usr/local}"
ARCH="$(uname -m)"
case "$ARCH" in
  x86_64|amd64) GOARCH=amd64 ;;
  aarch64|arm64) GOARCH=arm64 ;;
  armv7*|armv6*) GOARCH=arm ;;
  *) echo "unsupported architecture: $ARCH" >&2; exit 1 ;;
esac

URL="https://github.com/${REPO}/releases/latest/download/${BIN}-linux-${GOARCH}"
TMP="$(mktemp)"
echo "downloading ${URL}"
if command -v curl >/dev/null 2>&1; then
  curl -fsSL "$URL" -o "$TMP"
else
  wget -qO "$TMP" "$URL"
fi
chmod +x "$TMP"

if [ "$(id -u)" = "0" ] && [ -w "$PREFIX/bin" ]; then
  install -m 0755 "$TMP" "$PREFIX/bin/$BIN"
  echo "installed $PREFIX/bin/$BIN"
else
  install -m 0755 "$TMP" "./$BIN"
  echo "installed ./$BIN (no root; move it to a directory on PATH)"
fi
rm -f "$TMP"

echo
echo "next:"
echo "  $BIN --config ./config.json"
