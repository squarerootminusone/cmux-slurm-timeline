#!/bin/bash
# Build the panel, start the poller under launchd (every 30 s), and show the panel in the
# right sidebar of the current cmux window. Re-run after pulling changes.
#   scripts/install.sh            install / update
#   scripts/install.sh --remove   stop the poller and delete the panel
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LABEL=com.cmux-jobs.poller
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
LOG="$HOME/Library/Logs/cmux-jobs.log"
CMUX=/Applications/cmux.app/Contents/Resources/bin/cmux
NODE="$(command -v node)"

if [[ "${1:-}" == "--remove" ]]; then
  launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
  rm -f "$PLIST" "$HOME/.config/cmux/sidebars/jobs.js"
  echo "Removed the poller and the panel. Config and state stay in ~/.config/cmux-jobs."
  exit 0
fi

[[ -n "$NODE" ]] || { echo "node not found on PATH" >&2; exit 1; }
"$NODE" -e 'const [a,b]=process.versions.node.split(".").map(Number); process.exit(a>23||(a===23&&b>=6)?0:1)' \
  || { echo "node >= 23.6 is needed (it runs the TypeScript sources directly)" >&2; exit 1; }

cd "$ROOT"
[[ -d node_modules ]] || npm install --silent
npm run --silent build
npm test --silent >/dev/null

mkdir -p "$HOME/.config/cmux-jobs" "$(dirname "$PLIST")"
[[ -f "$HOME/.config/cmux-jobs/config.json" ]] || cp "$ROOT/config.example.json" "$HOME/.config/cmux-jobs/config.json"

# One pass in the foreground first, so a broken config shows here and not only in the log.
"$NODE" "$ROOT/src/poll.ts"

# Certificates to watch: renewing one runs a pass at once, so its warning goes away.
CERTS="$("$NODE" --input-type=module -e '
  const { loadConfig, expandHome } = await import(process.argv[1]);
  for (const c of loadConfig().clusters) if (c.certFile)
    console.log(`<string>${expandHome(c.certFile).replace(/&/g, "&amp;").replace(/</g, "&lt;")}</string>`);
' "$ROOT/src/config.ts")"

cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key>
  <array><string>$NODE</string><string>$ROOT/src/poll.ts</string></array>
  <key>StartInterval</key><integer>30</integer>
  <key>WatchPaths</key><array>$CERTS</array>
  <key>ThrottleInterval</key><integer>1</integer>
  <key>RunAtLoad</key><true/>
  <key>Nice</key><integer>10</integer>
  <key>EnvironmentVariables</key>
  <dict><key>PATH</key><string>$(dirname "$NODE"):/usr/bin:/bin:/usr/sbin:/sbin</string></dict>
  <key>StandardOutPath</key><string>$LOG</string>
  <key>StandardErrorPath</key><string>$LOG</string>
</dict>
</plist>
EOF
launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$PLIST"

CMUX_QUIET=1 "$CMUX" right-sidebar set custom jobs >/dev/null && echo "Panel shown in the right sidebar." || \
  echo "Open it with: cmux right-sidebar set custom jobs"
echo "Poller running every 30 s (log: $LOG)."
