#!/usr/bin/env bash
# Read hook JSON payload from stdin; only ring on turn completion (agentStop), never on tool calls
payload=$(cat 2>/dev/null || true)
if [[ "$payload" == *'"hookName":"permissionRequest"'* || "$payload" == *'"hookName": "permissionRequest"'* ]]; then
    exit 0
fi

rang=0

# 1. Inside tmux: write BEL directly to attached outer client TTYs (e.g., VS Code PTY)
if command -v tmux >/dev/null 2>&1; then
    while IFS= read -r ctty; do
        if [[ -n "$ctty" && -w "$ctty" ]]; then
            printf '\a' >"$ctty" 2>/dev/null && rang=1
        fi
    done < <(tmux list-clients -F '#{client_tty}' 2>/dev/null)
fi

# 2. Outside tmux: hook subprocesses have no /dev/tty, so walk ancestor PIDs for a PTY
if [[ "$rang" -eq 0 ]]; then
    pid="$$"
    for _ in 1 2 3 4 5 6; do
        [[ -r "/proc/$pid/stat" ]] || break
        ppid=$(awk '{print $4}' "/proc/$pid/stat" 2>/dev/null)
        [[ -n "$ppid" && "$ppid" -gt 1 ]] || break
        for fd in 1 2 0; do
            target=$(readlink -f "/proc/$ppid/fd/$fd" 2>/dev/null || true)
            if [[ "$target" == /dev/pts/* || "$target" == /dev/tty* ]]; then
                if [[ -w "$target" ]]; then
                    printf '\a' >"$target" 2>/dev/null && rang=1
                    break 2
                fi
            fi
        done
        pid="$ppid"
    done
fi

exit 0
