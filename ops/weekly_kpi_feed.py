#!/usr/bin/env python3
"""
9 Mountains - weekly KPI feed: Prospect Generator -> SharePoint (Microsoft Graph).

Every Monday morning this writes last week's calling figures (Mon-Sun, UK time) into the
"KPI Snapshots" list on the 9M SharePoint Pilot site. A Power Automate flow then copies each
new row into the "9M KPI charts" workbook, so the dashboard charts update automatically.

The figures come from the platform's OWN weekly report (api_report in app.py), so the
dashboard and the Prospect Generator always use identical definitions.

Security: uses an Entra app registration with the Graph application permission
Sites.Selected, granted WRITE on the 9M SharePoint Pilot site only. It can reach nothing else.

Env (in /etc/9mountains/statutory-dashboard.env, or platform.env on older servers):
  GRAPH_TENANT_ID, GRAPH_CLIENT_ID, GRAPH_CLIENT_SECRET   (the 9M app registration)
  KPI_SITE        default vantagefundraising.sharepoint.com:/sites/9MSharePointPilot
  KPI_LIST_ID     default f27070a5-14be-457e-a081-53a346e00cbf  (KPI Snapshots)
  KPI_OWNER_ID    default 18  (SharePoint user id of the snapshot owner, Judi)

Run:  venv/bin/python ops/weekly_kpi_feed.py --env /etc/9mountains/statutory-dashboard.env --dry-run
      venv/bin/python ops/weekly_kpi_feed.py --env /etc/9mountains/statutory-dashboard.env
      venv/bin/python ops/weekly_kpi_feed.py --check      (sign in + read the list only; writes nothing)
Options: --week-ending YYYY-MM-DD (a Sunday; default = most recent Sunday)
A week that is already in the list is skipped (safe to re-run). Exit code 0 = OK, 1 = error.
"""
import os, sys, json, argparse
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
import requests

UK = ZoneInfo("Europe/London")
GRAPH = "https://graph.microsoft.com/v1.0"
DEF_SITE = "vantagefundraising.sharepoint.com:/sites/9MSharePointPilot"
DEF_LIST = "f27070a5-14be-457e-a081-53a346e00cbf"
# (key in api_report JSON, Metric choice in KPI Snapshots, KPI id)
METRICS = [
    ("calls_made",              "Outbound calls",          "SM05"),
    ("actual_calls",            "Calls answered",          "SM05b"),
    ("conversations_2min",      "Conversations 2+ min",    "SM05c"),
    ("meaningful_interactions", "Meaningful interactions", "SM05d"),
    ("meetings_booked",         "Meetings booked",         "SM06"),
    ("email_followups",         "Follow-up emails",        "SM05e"),
]

def log(*a):
    print(datetime.now(UK).strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)

def load_env(path):
    try:
        f = open(path, encoding="utf-8")
    except PermissionError:
        log(f"cannot read {path} as this user - using the current environment (fine under systemd)")
        return
    with f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.replace("export ", "").strip()
            v = v.split(" #", 1)[0].strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
                v = v[1:-1]
            os.environ.setdefault(k, v)

def last_sunday(today=None):
    today = today or datetime.now(UK).date()
    return today - timedelta(days=(today.weekday() + 1) % 7)

def weekly_figures(app_module, week_end):
    """Totals and per-caller figures from the platform's own api_report()."""
    f, t = (week_end - timedelta(days=6)).isoformat(), week_end.isoformat()
    def report(caller=None):
        qs = f"/api/report?from={f}&to={t}" + (f"&caller={requests.utils.quote(caller)}" if caller else "")
        with app_module.app.test_request_context(qs):
            resp = app_module.api_report()
            resp = resp[0] if isinstance(resp, tuple) else resp
            data = resp.get_json()
        if not data or not data.get("ok"):
            raise RuntimeError(f"api_report failed for caller={caller!r}: {data}")
        return data
    total = report()
    by_caller = {c: report(c) for c in sorted(total.get("all_callers") or [])}
    return total, by_caller

def build_rows(week_end, total, by_caller, owner_id):
    we = week_end.isoformat()
    now = datetime.now(ZoneInfo("UTC")).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = []
    for key, metric, kpi in METRICS:
        split = "; ".join(f"{c} {int(d.get(key) or 0)}" for c, d in by_caller.items())
        rows.append({
            "Title": f"{we} {kpi} 9M",
            "Metric": metric,
            "Company_x0020_Scope": "9M",
            "Week_x0020_Ending": we,
            "Breakdown": "All",
            "Definition_x0020_Version": "v1",
            "Value": int(total.get(key) or 0),
            "Unknown_x0020_Count": 0,
            "As_x0020_Of": now,
            "Snapshot_x0020_OwnerLookupId": str(owner_id),
            "Entry_x0020_Type": "Original",
            "Notes": f"Prospect Generator weekly feed (api_report.{key}). KPI {kpi}. By caller: {split or 'none'}.",
        })
    return rows

class Graph:
    def __init__(self, tenant, client_id, secret):
        r = requests.post(f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token", data={
            "grant_type": "client_credentials", "client_id": client_id, "client_secret": secret,
            "scope": "https://graph.microsoft.com/.default"}, timeout=30)
        if r.status_code != 200:
            raise RuntimeError(f"token request failed: HTTP {r.status_code} {r.text[:300]}")
        self.s = requests.Session()
        self.s.headers.update({"Authorization": f"Bearer {r.json()['access_token']}",
                               "Content-Type": "application/json"})
    def get(self, url, **kw):
        r = self.s.get(GRAPH + url, timeout=30, **kw)
        if r.status_code != 200:
            raise RuntimeError(f"GET {url} failed: HTTP {r.status_code} {r.text[:300]}")
        return r.json()
    def post(self, url, body):
        r = self.s.post(GRAPH + url, data=json.dumps(body), timeout=30)
        if r.status_code not in (200, 201):
            raise RuntimeError(f"POST {url} failed: HTTP {r.status_code} {r.text[:300]}")
        return r.json()

def existing_titles(g, site_id, list_id, week_end):
    """Titles already written for this week (so a re-run never duplicates)."""
    prefix = week_end.isoformat()
    url = (f"/sites/{site_id}/lists/{list_id}/items?$expand=fields($select=Title)&$top=500"
           f"&$filter=startswith(fields/Title,'{prefix}')")
    data = g.get(url, headers={"Prefer": "HonorNonIndexedQueriesWarningMayFailRandomly"})
    return {i["fields"].get("Title") for i in data.get("value", [])}

def main():
    ap = argparse.ArgumentParser()
    default_env = next((p for p in ("/etc/9mountains/statutory-dashboard.env", "/etc/9mountains/platform.env")
                        if os.path.exists(p)), "/etc/9mountains/statutory-dashboard.env")
    ap.add_argument("--env", default=default_env)
    ap.add_argument("--app-dir", default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    ap.add_argument("--week-ending")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--check", action="store_true", help="sign in and read the KPI Snapshots list; writes nothing")
    a = ap.parse_args()
    try:
        if a.env and os.path.exists(a.env):
            load_env(a.env)
        elif a.env:
            log(f"env file {a.env} not found - using the current environment")
        if a.check:
            need = [v for v in ("GRAPH_TENANT_ID", "GRAPH_CLIENT_ID", "GRAPH_CLIENT_SECRET") if not os.environ.get(v)]
            if need:
                raise RuntimeError("missing in env file: " + ", ".join(need))
            g = Graph(os.environ["GRAPH_TENANT_ID"], os.environ["GRAPH_CLIENT_ID"], os.environ["GRAPH_CLIENT_SECRET"])
            site = g.get(f"/sites/{os.environ.get('KPI_SITE', DEF_SITE)}?$select=id,webUrl")
            lst = g.get(f"/sites/{site['id']}/lists/{os.environ.get('KPI_LIST_ID', DEF_LIST)}?$select=displayName")
            log(f"CHECK OK: signed in, can read site {site.get('webUrl')} and list '{lst.get('displayName')}'. Nothing written.")
            return 0
        week_end = date.fromisoformat(a.week_ending) if a.week_ending else last_sunday()
        if week_end.weekday() != 6:
            raise ValueError(f"--week-ending must be a Sunday, got {week_end} ({week_end:%A})")
        sys.path.insert(0, a.app_dir); os.chdir(a.app_dir)
        import app as app_module
        total, by_caller = weekly_figures(app_module, week_end)
        rows = build_rows(week_end, total, by_caller, os.environ.get("KPI_OWNER_ID", "18"))
        if a.dry_run:
            print(json.dumps(rows, indent=1)); return 0
        need = [v for v in ("GRAPH_TENANT_ID", "GRAPH_CLIENT_ID", "GRAPH_CLIENT_SECRET") if not os.environ.get(v)]
        if need:
            raise RuntimeError("missing in env file: " + ", ".join(need))
        g = Graph(os.environ["GRAPH_TENANT_ID"], os.environ["GRAPH_CLIENT_ID"], os.environ["GRAPH_CLIENT_SECRET"])
        site_id = g.get(f"/sites/{os.environ.get('KPI_SITE', DEF_SITE)}?$select=id")["id"]
        list_id = os.environ.get("KPI_LIST_ID", DEF_LIST)
        done = existing_titles(g, site_id, list_id, week_end)
        written = 0
        for row in rows:
            if row["Title"] in done:
                log(f"skip (already written): {row['Title']}"); continue
            g.post(f"/sites/{site_id}/lists/{list_id}/items", {"fields": row})
            written += 1
        log(f"week ending {week_end}: wrote {written} row(s), skipped {len(rows) - written}. "
            f"Totals: " + ", ".join(f"{r['Metric']} {r['Value']}" for r in rows))
        return 0
    except Exception as e:
        log("ERROR:", repr(e))
        return 1

if __name__ == "__main__":
    sys.exit(main())
