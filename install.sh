#!/usr/bin/env bash
set -euo pipefail

BIN_NAME="reverse-tunnel"
BIN_DIR="${INSTALL_DIR:-$HOME/.local/bin}"
TARGET="$BIN_DIR/$BIN_NAME"

if ! command -v go >/dev/null 2>&1; then
  echo "Error: Go is required to build $BIN_NAME." >&2
  exit 1
fi

ACTION="Installed"
if [ -e "$TARGET" ]; then
  ACTION="Updated"
fi

mkdir -p "$BIN_DIR"
go build -o "$TARGET" ./cmd/client
chmod +x "$TARGET"

echo "$ACTION: $TARGET"

case ":$PATH:" in
  *":$BIN_DIR:"*) ;;
  *)
    echo ""
    echo "Note: $BIN_DIR is not in your PATH."
    echo "Add this line to your ~/.bashrc or ~/.zshrc:"
    echo "  export PATH=\"\$PATH:$BIN_DIR\""
    ;;
esac