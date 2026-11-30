#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COPILOT_DIR="${COPILOT_HOME:-$HOME/.copilot}"

mkdir -p "$COPILOT_DIR/hooks"
cp "$SCRIPT_DIR/ring-bell.sh" "$COPILOT_DIR/hooks/ring-bell.sh"
cp "$SCRIPT_DIR/notification-hooks.json" "$COPILOT_DIR/hooks/notification-hooks.json"
chmod +x "$COPILOT_DIR/hooks/ring-bell.sh"

python3 - "$COPILOT_DIR/settings.json" <<'PY'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
data = json.loads(p.read_text()) if p.exists() else {}
data["beep"] = True
data.setdefault("effortLevel", "xhigh")
p.write_text(json.dumps(data, indent=2) + "\n")
PY

if command -v tmux >/dev/null 2>&1; then
    tmux set-option -g bell-action any 2>/dev/null || true
    tmux set-option -g visual-bell off 2>/dev/null || true
    tmux set-window-option -g monitor-bell on 2>/dev/null || true
fi

echo "Installed Copilot CLI completion bell hook into $COPILOT_DIR/hooks"
