#!/bin/bash
# 9 Mountains - install the weekly KPI feed (Prospect Generator -> Microsoft Graph -> SharePoint).
# Run on the VM from the app folder:   bash ops/install_kpi_feed.sh [path/to/envfile]
# Changes NOTHING in the running app: it adds one systemd service + timer that runs
# ops/weekly_kpi_feed.py every Monday at 06:30 UK time.
# The app folder is worked out from where this script lives. The env file is the one you
# pass, otherwise /etc/9mountains/statutory-dashboard.env, otherwise /etc/9mountains/platform.env.
set -e
APP="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="$APP/venv/bin/python"
[ -x "$PY" ] || PY="$APP/venv/bin/python3"
RUNUSER="$(stat -c %U "$APP")"
if [ -n "$1" ]; then ENVFILE="$1"
elif sudo test -f /etc/9mountains/statutory-dashboard.env; then ENVFILE=/etc/9mountains/statutory-dashboard.env
else ENVFILE=/etc/9mountains/platform.env; fi
echo "   app folder: $APP   python: $PY   runs as: $RUNUSER   env file: $ENVFILE"

echo "== 1. Checks"
[ -x "$PY" ] || { echo "   no venv python found in $APP/venv"; exit 1; }
[ -f "$APP/ops/weekly_kpi_feed.py" ] || { echo "   ops/weekly_kpi_feed.py not found in $APP - git pull first"; exit 1; }
sudo test -f "$ENVFILE" || { echo "   $ENVFILE not found"; exit 1; }
for v in GRAPH_TENANT_ID GRAPH_CLIENT_ID GRAPH_CLIENT_SECRET; do
  sudo grep -q "^$v=..*" "$ENVFILE" || { echo "   $v is missing or empty in $ENVFILE - add it, then re-run"; exit 1; }
done
echo "   env file OK (GRAPH_* present)"

echo "== 2. Dry run (prints last week's rows, writes nothing)"
sudo -u "$RUNUSER" "$PY" "$APP/ops/weekly_kpi_feed.py" --env "$ENVFILE" --dry-run | head -20

echo "== 3. systemd service + timer (Mondays 06:30 UK time)"
sudo tee /etc/systemd/system/9m-kpi-feed.service >/dev/null <<UNIT
[Unit]
Description=9 Mountains weekly KPI feed (Prospect Generator -> SharePoint via Graph)
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
User=$RUNUSER
WorkingDirectory=$APP
EnvironmentFile=$ENVFILE
ExecStart=$PY $APP/ops/weekly_kpi_feed.py --env $ENVFILE
TimeoutStartSec=900
UNIT
sudo tee /etc/systemd/system/9m-kpi-feed.timer >/dev/null <<UNIT
[Unit]
Description=Write the 9 Mountains weekly KPI feed every Monday 06:30 UK time

[Timer]
OnCalendar=Mon *-*-* 06:30:00 Europe/London
Persistent=true

[Install]
WantedBy=timers.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable --now 9m-kpi-feed.timer
systemctl list-timers 9m-kpi-feed.timer --no-pager
echo
echo "Installed. To write last week now as a test:  sudo systemctl start 9m-kpi-feed.service"
echo "Check the result:                       journalctl -u 9m-kpi-feed.service -n 20 --no-pager"
