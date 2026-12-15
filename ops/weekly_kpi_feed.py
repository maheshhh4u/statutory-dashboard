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

Brevo (optional, added v2): when BREVO_API_KEY is set, the same run also writes the week's Brevo email figures
(KPI SM10 "Emails delivered", summed over the automations in BREVO_WORKFLOW_IDS, default 3,8,10). Opens and clicks
(SM10b / SM10c) are written only when KPI_BREVO_EXTRA=1 - set that AFTER the two Metric choices exist in the list.
A Brevo problem never stops the calling rows from being written; it is logged and the run exits with code 1.
  BREVO_API_KEY           the "9M platform - weekly KPI feed" key (read-only use; restricted to this server's IP in Brevo)
  BREVO_WORKFLOW_IDS      default 3,8,10  (Welcome flow & Trail cards / Resend through welcome flow / ... IT 4.6)
  KPI_BREVO_EXTRA         1 = also write Emails opened (SM10b) and Emails clicked (SM10c)

Run:  venv/bin/python ops/weekly_kpi_feed.py --env /etc/9mountains/statutory-dashboard.env --dry-run
      venv/bin/python ops/weekly_kpi_feed.py --env /etc/9mountains/statutory-dashboard.env
      venv/bin/python ops/weekly_kpi_feed.py --check      (sign in + read the list only; writes nothing)
Options: --week-ending YYYY-MM-DD (a Sunday; default = most recent Sunday)
         --no-brevo         skip the Brevo rows for this run
         --backfill         write the CALLING rows for every earlier completed week that has data and is not in the list
                            yet (oldest first; --max-weeks N limits it to the most recent N missing weeks; combine with
                            --dry-run to only list the weeks and their totals). Brevo rows are never back-filled.
A week that is already in the list is skipped (safe to re-run). Exit code 0 = OK, 1 = error.
"""
import os, sys, json, argparse
from datetime import datetime, date, time as dtime, timedelta, timezone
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

BREVO = "https://api.brevo.com/v3"
DEF_BREVO_WORKFLOWS = "3,8,10"
# (key in the summed Brevo email metrics, Metric choice in KPI Snapshots, KPI id, written by default?)
BREVO_METRICS = [
    ("delivered", "Emails delivered", "SM10",  True),
    ("opens",     "Emails opened",    "SM10b", False),
    ("clicks",    "Emails clicked",   "SM10c", False),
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

def uk_week_utc(week_end):
    """Monday 00:00 -> Sunday 23:59:59 UK time, as UTC timestamps for the Brevo API."""
    start = datetime.combine(week_end - timedelta(days=6), dtime(0, 0), tzinfo=UK)
    end = datetime.combine(week_end + timedelta(days=1), dtime(0, 0), tzinfo=UK) - timedelta(seconds=1)
    f = lambda d: d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return f(start), f(end)

def brevo_get(path, key, params=None):
    last = ""
    for attempt in range(3):
        r = requests.get(BREVO + path, headers={"api-key": key, "accept": "application/json"}, params=params, timeout=30)
        if r.status_code == 200:
            return r.json()
        last = f"HTTP {r.status_code} {r.text[:200]}"
        if r.status_code not in (429, 503):
            break
        import time as _t; _t.sleep(2 * (attempt + 1))
    raise RuntimeError(f"Brevo GET {path} failed: {last}")

def brevo_week(week_end, key, ids):
    """Email metrics for the UK Mon-Sun week, summed over the automations. Returns (totals, per-workflow)."""
    f, t = uk_week_utc(week_end)
    per = {}
    for wid in ids:
        d = brevo_get(f"/automation/workflows/{wid}/metrics", key, {"from_date": f, "to_date": t})
        em = (d.get("channels") or {}).get("email") or {}
        per[wid] = {"name": d.get("name", ""), **{k: int(em.get(k) or 0) for k in
                    ("delivered", "opens", "unique_opens", "clicks", "unique_clicks")}}
    totals = {k: sum(p[k] for p in per.values()) for k in ("delivered", "opens", "unique_opens", "clicks", "unique_clicks")}
    return totals, per, (f, t)

def build_brevo_rows(week_end, totals, per, span, owner_id, extra):
    we = week_end.isoformat()
    now = datetime.now(ZoneInfo("UTC")).strftime("%Y-%m-%dT%H:%M:%SZ")
    split = "; ".join(f"#{w} {p['name'] or '?'}: {p['delivered']} delivered" for w, p in per.items())
    rows = []
    for k, metric, kpi, default_on in BREVO_METRICS:
        if not default_on and not extra:
            continue
        note = (f"Brevo automations weekly feed. KPI {kpi}. UK week Mon-Sun ({span[0]} to {span[1]} UTC). "
                f"Sum of automations {', '.join('#' + str(w) for w in per)}. {split}.")
        if k == "opens":
            note += f" Unique opens {totals['unique_opens']}."
        if k == "clicks":
            note += f" Unique clicks {totals['unique_clicks']}."
        rows.append({
            "Title": f"{we} {kpi} 9M", "Metric": metric, "Company_x0020_Scope": "9M", "Week_x0020_Ending": we,
            "Breakdown": "All", "Definition_x0020_Version": "v1", "Value": int(totals.get(k) or 0),
            "Unknown_x0020_Count": 0, "As_x0020_Of": now, "Snapshot_x0020_OwnerLookupId": str(owner_id),
            "Entry_x0020_Type": "Original", "Notes": note})
    return rows

def backfill_weeks(app_module, last_end, max_weeks=None):
    """Completed UK weeks (as Sundays) from the first week with calls up to last_end, oldest first."""
    r = app_module.db_query("SELECT MIN(timestamp) FROM call_log WHERE timestamp IS NOT NULL AND timestamp<>''")
    first = str(r[0][0])[:10] if r and r[0][0] else ""
    if not first:
        return []
    d0 = date.fromisoformat(first)
    sunday = d0 + timedelta(days=(6 - d0.weekday()) % 7)      # the Sunday that ends the first week with data
    weeks = []
    while sunday <= last_end:
        weeks.append(sunday); sunday += timedelta(days=7)
    return weeks[-max_weeks:] if max_weeks else weeks

def write_rows(g, site_id, list_id, week_end, rows):
    done = existing_titles(g, site_id, list_id, week_end)
    written = 0
    for row in rows:
        if row["Title"] in done:
            log(f"skip (already written): {row['Title']}"); continue
        g.post(f"/sites/{site_id}/lists/{list_id}/items", {"fields": row})
        written += 1
    return written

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
    ap.add_argument("--check", action="store_true", help="sign in and read the KPI Snapshots list (and Brevo); writes nothing")
    ap.add_argument("--no-brevo", action="store_true")
    ap.add_argument("--backfill", action="store_true")
    ap.add_argument("--max-weeks", type=int)
    a = ap.parse_args()
    brevo_failed = False
    try:
        if a.env and os.path.exists(a.env):
            load_env(a.env)
        elif a.env:
            log(f"env file {a.env} not found - using the current environment")
        brevo_key = "" if a.no_brevo else os.environ.get("BREVO_API_KEY", "").strip()
        wf_ids = [int(x) for x in os.environ.get("BREVO_WORKFLOW_IDS", DEF_BREVO_WORKFLOWS).replace(";", ",").split(",") if x.strip()]
        extra = os.environ.get("KPI_BREVO_EXTRA", "").strip() in ("1", "true", "yes")
        owner = os.environ.get("KPI_OWNER_ID", "18")
        need_graph = [v for v in ("GRAPH_TENANT_ID", "GRAPH_CLIENT_ID", "GRAPH_CLIENT_SECRET") if not os.environ.get(v)]
        if a.check:
            if need_graph:
                raise RuntimeError("missing in env file: " + ", ".join(need_graph))
            g = Graph(os.environ["GRAPH_TENANT_ID"], os.environ["GRAPH_CLIENT_ID"], os.environ["GRAPH_CLIENT_SECRET"])
            site = g.get(f"/sites/{os.environ.get('KPI_SITE', DEF_SITE)}?$select=id,webUrl")
            lst = g.get(f"/sites/{site['id']}/lists/{os.environ.get('KPI_LIST_ID', DEF_LIST)}?$select=displayName")
            log(f"CHECK OK: signed in, can read site {site.get('webUrl')} and list '{lst.get('displayName')}'. Nothing written.")
            if brevo_key:
                for wid in wf_ids:
                    d = brevo_get(f"/automation/workflows/{wid}/metrics", brevo_key, {"date_range": "last_7_days"})
                    em = (d.get("channels") or {}).get("email") or {}
                    log(f"BREVO OK: automation #{wid} '{d.get('name')}' ({d.get('status')}): last 7 days delivered {em.get('delivered')}, "
                        f"opens {em.get('opens')}, clicks {em.get('clicks')}. Nothing written.")
            else:
                log("Brevo: BREVO_API_KEY not set - Brevo rows are skipped.")
            return 0
        last_end = last_sunday()
        sys.path.insert(0, a.app_dir); os.chdir(a.app_dir)
        import app as app_module
        if a.backfill:
            weeks = backfill_weeks(app_module, last_end, a.max_weeks)
            if not weeks:
                log("no calling data found - nothing to back-fill"); return 0
            log(f"back-fill: {len(weeks)} week(s) from week ending {weeks[0]} to {weeks[-1]}" + (" (dry run)" if a.dry_run else ""))
        else:
            week_end = date.fromisoformat(a.week_ending) if a.week_ending else last_end
            if week_end.weekday() != 6:
                raise ValueError(f"--week-ending must be a Sunday, got {week_end} ({week_end:%A})")
            weeks = [week_end]
        g = site_id = list_id = None
        if not a.dry_run:
            if need_graph:
                raise RuntimeError("missing in env file: " + ", ".join(need_graph))
            g = Graph(os.environ["GRAPH_TENANT_ID"], os.environ["GRAPH_CLIENT_ID"], os.environ["GRAPH_CLIENT_SECRET"])
            site_id = g.get(f"/sites/{os.environ.get('KPI_SITE', DEF_SITE)}?$select=id")["id"]
            list_id = os.environ.get("KPI_LIST_ID", DEF_LIST)
        earliest_written = None
        for week_end in weeks:
            total, by_caller = weekly_figures(app_module, week_end)
            rows = build_rows(week_end, total, by_caller, owner)
            brows = []
            if brevo_key and not a.backfill:
                try:
                    totals, per, span = brevo_week(week_end, brevo_key, wf_ids)
                    brows = build_brevo_rows(week_end, totals, per, span, owner, extra)
                except Exception as e:
                    brevo_failed = True
                    log("BREVO ERROR (calling rows are still written):", repr(e))
            if a.dry_run:
                if a.backfill:
                    log(f"week ending {week_end}: " + ", ".join(f"{r['Metric']} {r['Value']}" for r in rows))
                else:
                    print(json.dumps(rows + brows, indent=1))
                continue
            written = write_rows(g, site_id, list_id, week_end, rows)
            if written and earliest_written is None:
                earliest_written = week_end
            bwritten = write_rows(g, site_id, list_id, week_end, brows) if brows else 0
            log(f"week ending {week_end}: wrote {written} calling row(s), {bwritten} Brevo row(s). Totals: "
                + ", ".join(f"{r['Metric']} {r['Value']}" for r in rows + brows))
        if a.backfill and not a.dry_run:
            log(f"back-fill finished. Earliest week written in this run: {earliest_written or 'none (all weeks were already there)'}")
        return 1 if brevo_failed else 0
    except Exception as e:
        log("ERROR:", repr(e))
        return 1

if __name__ == "__main__":
    sys.exit(main())
