import os, io, csv, zipfile, requests, threading, json, re, tempfile, hashlib, time
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.utils import formataddr
from datetime import datetime, timedelta
try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None  # extremely old Python fallback — display_timezone conversion becomes a no-op
from flask import Flask, render_template, jsonify, request, Response, stream_with_context, session, redirect, url_for, make_response
from werkzeug.security import generate_password_hash, check_password_hash
import hmac as _hmac, base64 as _b64, struct as _struct, secrets as _secrets

app = Flask(__name__)
# Sessions are signed with this key. It MUST be set as an environment variable
# on Render: if it isn't, a random one is generated per process, which logs
# everyone out on every deploy and breaks sign-in entirely once there is more
# than one worker. It is never hardcoded — a key in the repo would let anyone
# who can read the code forge a session cookie for any user.
app.secret_key = os.environ.get("SECRET_KEY") or _secrets.token_hex(32)
if not os.environ.get("SECRET_KEY"):
    print("[auth] WARNING: SECRET_KEY is not set — sessions will be lost on every restart. "
          "Set it in Render > Environment.")
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,     # not readable from JavaScript
    SESSION_COOKIE_SAMESITE="Lax",    # not sent on cross-site POSTs
    SESSION_COOKIE_SECURE=bool(os.environ.get("RENDER")),  # HTTPS-only in production
)

API_KEY  = os.environ.get("CC_API_KEY", "80c5abfc86864f8d9330288c3521bb78")
BULK_BASE= "https://ccewuksprdoneregsadata1.blob.core.windows.net/data/txt"
PARTA_URL  = f"{BULK_BASE}/publicextract.charity_annual_return_parta.zip"
CHARITY_URL= f"{BULK_BASE}/publicextract.charity.zip"
CLASSIF_URL= f"{BULK_BASE}/publicextract.charity_classification.zip"
CC_API_BASE = "https://api.charitycommission.gov.uk/register/api"
AREA_URL   = f"{BULK_BASE}/publicextract.charity_area_of_operation.zip"
POLICY_URL = f"{BULK_BASE}/publicextract.charity_policy.zip"

# ─── Turso DB ─────────────────────────────────────────────────────────────────
TURSO_URL   = os.environ.get("TURSO_DATABASE_URL", "")
TURSO_TOKEN = os.environ.get("TURSO_AUTH_TOKEN", "")
# Second database: the Sales Generator / intelligence layer. Kept separate on
# purpose. It grows per analysis run (6,600 feature values from 12 charities
# alone), the brief treats it as a distinct layer to be called rather than
# embedded, and mixing it into the CRM database would weld the two together
# just as the architecture asks for them to stay separable.
INTEL_URL   = os.environ.get("INTEL_DATABASE_URL", "")
INTEL_TOKEN = os.environ.get("INTEL_AUTH_TOKEN", "")
# Live Sales Generator service (Nick's FastAPI app, run as its own deployment).
# Kept as an HTTP call rather than merged code: it's a different framework
# (FastAPI/ASGI vs this app's Flask/WSGI) with its own database and its own
# auth, and the brief already specifies this exact shape — a service to call,
# not code to absorb.
SALES_GEN_URL      = os.environ.get("SALES_GENERATOR_URL", "").rstrip("/")
SALES_GEN_TOKEN    = os.environ.get("SALES_GENERATOR_TOKEN", "")
SALES_GEN_USERNAME = os.environ.get("SALES_GENERATOR_USERNAME", "9m")
# Control Panel: Nick's own FastAPI app, with its own complete browser UI.
# Embedded via iframe rather than rebuilt — it already has a working Command
# Centre, Marketing Hub and more; re-implementing that natively would mean
# redoing someone else's finished work for no real gain.
CONTROL_PANEL_URL = os.environ.get("CONTROL_PANEL_URL", "").rstrip("/")
# Server-side only — never sent to the browser. The platform, not Control
# Panel's own login, decides who may use its admin actions; this is what
# lets the platform make that one authenticated call on an admin's behalf.
CONTROL_PANEL_ADMIN_CODE = os.environ.get("CONTROL_PANEL_ADMIN_CODE", "")

# ─── OpenAI (AI pre-call insights) ────────────────────────────────────────────
OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY", "")
OPENAI_MODEL   = os.environ.get("OPENAI_MODEL", "gpt-4o-mini")
# What 9 Mountains offers — editable here or overridden via the NINEM_PITCH env var.
NINEM_PITCH = os.environ.get("NINEM_PITCH",
    "9 Mountains helps UK charities strengthen and diversify their income — "
    "particularly around statutory and government funding, grants, and financial "
    "sustainability. The caller is reaching out to start a conversation about how "
    "9 Mountains could support this charity's funding and growth.")
_db_lock = threading.Lock()
_db = None

def _new_conn():
    """Create a fresh Turso client per call — pure HTTP, no Rust runtime."""
    if not TURSO_URL or not TURSO_TOKEN: return None
    try:
        import libsql_client
        # Force HTTPS - libsql-client otherwise tries wss:// which Turso rejects with 505
        url = TURSO_URL.replace("libsql://", "https://", 1)
        return libsql_client.create_client_sync(url=url, auth_token=TURSO_TOKEN)
    except Exception as e:
        print(f"[Turso] connect failed: {e}")
        return None

def _new_intel_conn():
    """Client for the intelligence database. Returns None when it isn't
    configured, so every caller degrades to 'no intelligence available'
    rather than failing."""
    if not INTEL_URL or not INTEL_TOKEN:
        return None
    try:
        import libsql_client
        url = INTEL_URL.replace("libsql://", "https://", 1)
        return libsql_client.create_client_sync(url=url, auth_token=INTEL_TOKEN)
    except Exception as e:
        print(f"[intel] connect failed: {e}")
        return None

def intel_query(sql, params=()):
    """Read from the intelligence database. Deliberately read-only from this
    application: the Sales Generator owns those tables and writes to them.
    Two systems writing the same rows is how data quietly diverges."""
    client = _new_intel_conn()
    if not client:
        return []
    try:
        rs = client.execute(sql, list(params) if params else [])
        return [tuple(r) for r in rs.rows]
    except Exception as e:
        print(f"[intel] query error on '{sql[:60]}': {e}")
        return []
    finally:
        try: client.close()
        except Exception: pass

def intel_exec(sql, params=()):
    """Writes, used ONLY by the one-off import. Normal application code should
    never call this."""
    client = _new_intel_conn()
    if not client:
        return False
    try:
        client.execute(sql, list(params) if params else [])
        return True
    except Exception as e:
        print(f"[intel] exec error on '{sql[:60]}': {e}")
        return False
    finally:
        try: client.close()
        except Exception: pass

def intel_available():
    return bool(INTEL_URL and INTEL_TOKEN)

def db_init():
    """Create tables if they don't exist."""
    client = _new_conn()
    if not client: return
    try:
        client.execute("""CREATE TABLE IF NOT EXISTS users (
            name TEXT PRIMARY KEY,
            added_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
        client.execute("""CREATE TABLE IF NOT EXISTS called_log (
            key TEXT PRIMARY KEY,
            reg_number TEXT, page TEXT, name TEXT,
            called_by TEXT, timestamp TEXT, data TEXT
        )""")
        client.execute("""CREATE TABLE IF NOT EXISTS comments (
            key TEXT PRIMARY KEY, text TEXT,
            updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
        # Comment history — every comment ever added (for viewing past notes)
        client.execute("""CREATE TABLE IF NOT EXISTS comment_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            reg_number TEXT, page TEXT, text TEXT,
            caller TEXT, timestamp TEXT,
            synced_to_maximizer INTEGER DEFAULT 0
        )""")
        client.execute("CREATE INDEX IF NOT EXISTS idx_ch_reg ON comment_history(reg_number)")
        client.execute("""CREATE TABLE IF NOT EXISTS statuses (
            key TEXT PRIMARY KEY, status TEXT,
            updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
        client.execute("""CREATE TABLE IF NOT EXISTS saved_searches (
            name TEXT PRIMARY KEY, criteria TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
        # Manage Saved Searches: who/when, hide-from-Daily-Calling, pin, notes, soft delete
        for _col, _ddl in (("updated_at","TEXT"),("created_by","TEXT"),("updated_by","TEXT"),
                           ("hidden","INTEGER DEFAULT 0"),("pinned","INTEGER DEFAULT 0"),
                           ("notes","TEXT"),("deleted_at","TEXT")):
            try: client.execute(f"ALTER TABLE saved_searches ADD COLUMN {_col} {_ddl}")
            except Exception: pass
        # Every saved version of a saved search, so any earlier version can be restored
        client.execute("""CREATE TABLE IF NOT EXISTS saved_search_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT, criteria TEXT, saved_at TEXT, saved_by TEXT, action TEXT
        )""")
        client.execute("CREATE INDEX IF NOT EXISTS idx_ssh_name ON saved_search_history(name)")
        # Custom Report tiles — user-built pivot/chart configurations, saved by name
        client.execute("""CREATE TABLE IF NOT EXISTS custom_report_tiles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT UNIQUE, config TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
        # Phone overrides — user-edited phone numbers per charity
        # (Table also holds email + website overrides — kept this name for migration compat)
        client.execute("""CREATE TABLE IF NOT EXISTS phone_overrides (
            reg_number TEXT PRIMARY KEY,
            phone TEXT,
            updated_by TEXT,
            updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
        # Idempotent column adds for email + website + contact person (no-op if already present)
        for _col in ("email","website","contact_name","contact_role","contact_phone","contact_email"):
            try: client.execute(f"ALTER TABLE phone_overrides ADD COLUMN {_col} TEXT")
            except Exception: pass
        try: client.execute("ALTER TABLE phone_overrides ADD COLUMN contacts_json TEXT")
        except Exception: pass
        # Call log — every call made through dashboard
        client.execute("""CREATE TABLE IF NOT EXISTS call_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            reg_number TEXT, page TEXT,
            phone_used TEXT, outcome TEXT, notes TEXT,
            duration_sec INTEGER DEFAULT 0,
            caller TEXT, timestamp TEXT,
            synced_to_maximizer INTEGER DEFAULT 0
        )""")
        client.execute("CREATE INDEX IF NOT EXISTS idx_call_reg ON call_log(reg_number)")
        # Retry cooldown: when a call outcome is one that means "didn't get through"
        # (No Answer / Voicemail / Busy / Line Dropped), retry_at holds when this
        # charity becomes eligible to be called again.
        try: client.execute("ALTER TABLE call_log ADD COLUMN retry_at TEXT")
        except Exception: pass
        # Follow-up calls scheduled during a call
        client.execute("""CREATE TABLE IF NOT EXISTS follow_ups (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            reg_number TEXT, name TEXT, page TEXT,
            follow_up_at TEXT,
            caller TEXT, notes TEXT,
            created_at TEXT,
            done INTEGER DEFAULT 0,
            completed_at TEXT
        )""")
        try: client.execute("ALTER TABLE follow_ups ADD COLUMN completed_at TEXT")
        except Exception: pass
        try: client.execute("ALTER TABLE follow_ups ADD COLUMN days_late INTEGER")
        except Exception: pass
        client.execute("CREATE INDEX IF NOT EXISTS idx_fu_at ON follow_ups(follow_up_at)")
        # Persisted Daily Calling batch (a fixed set of 100, stable until regenerated)
        client.execute("""CREATE TABLE IF NOT EXISTS calling_batch (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_no INTEGER,
            reg_number TEXT,
            position INTEGER,
            completed INTEGER DEFAULT 0,
            created_at TEXT,
            category TEXT,
            active INTEGER DEFAULT 1,
            data TEXT
        )""")
        client.execute("CREATE INDEX IF NOT EXISTS idx_cb_active ON calling_batch(active)")
        client.execute("""CREATE TABLE IF NOT EXISTS newsletter_flags (
            reg_number TEXT PRIMARY KEY,
            flag INTEGER DEFAULT 0,
            updated_by TEXT,
            updated_at TEXT
        )""")
        client.execute("""CREATE TABLE IF NOT EXISTS calling_exclusions (
            reg_number TEXT PRIMARY KEY,
            excluded_by TEXT,
            excluded_at TEXT
        )""")
        # Saved, shareable column layout presets (Daily Calling / Call History)
        client.execute("""CREATE TABLE IF NOT EXISTS column_presets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT,
            config_json TEXT,
            created_by TEXT,
            created_at TEXT,
            visibility TEXT DEFAULT 'private',
            allowed_users_json TEXT
        )""")
        # Data model metadata (Data menu > Browse tables). Column types are
        # stored separately from the data because every column in this database
        # was created as TEXT — including timestamps — so a usable type has to
        # be recorded alongside rather than read from the schema.
        client.execute("""CREATE TABLE IF NOT EXISTS model_columns (
            table_name TEXT,
            column_name TEXT,
            data_type TEXT,
            PRIMARY KEY (table_name, column_name)
        )""")
        # User-defined calculated columns, evaluated when a table is read.
        client.execute("""CREATE TABLE IF NOT EXISTS model_calc_columns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            table_name TEXT,
            name TEXT,
            expression TEXT,
            data_type TEXT,
            created_at TEXT
        )""")
        # Relationships between tables (Data menu > Relationships).
        client.execute("""CREATE TABLE IF NOT EXISTS model_relationships (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            from_table TEXT, from_column TEXT,
            to_table TEXT, to_column TEXT,
            created_at TEXT
        )""")
        # Login accounts. Kept separate from the existing `users` table, which
        # holds caller names for attribution rather than credentials — merging
        # the two would tie "who made this call" to "who can sign in", and
        # those genuinely are different lists.
        client.execute("""CREATE TABLE IF NOT EXISTS app_users (
            username TEXT PRIMARY KEY,
            display_name TEXT,
            password_hash TEXT,
            is_admin INTEGER DEFAULT 0,
            totp_secret TEXT,
            totp_enabled INTEGER DEFAULT 0,
            disabled INTEGER DEFAULT 0,
            must_change INTEGER DEFAULT 0,
            created_at TEXT,
            last_login TEXT,
            landing_module TEXT,
            avatar TEXT
        )""")
        try:
            client.execute("ALTER TABLE app_users ADD COLUMN landing_module TEXT")
        except Exception:
            pass   # already present on an existing database
        try:
            client.execute("ALTER TABLE app_users ADD COLUMN avatar TEXT")
        except Exception:
            pass   # already present on an existing database
        # "Remember me" tokens. Stored hashed, exactly like passwords: the raw
        # token is a credential, so a leaked database shouldn't hand out live
        # logins. Each row is one device, so a single lost laptop can be
        # revoked without signing everyone else out.
        client.execute("""CREATE TABLE IF NOT EXISTS auth_tokens (
            token_hash TEXT PRIMARY KEY,
            username TEXT,
            created_at TEXT,
            last_used TEXT,
            user_agent TEXT
        )""")
        # Failed sign-in attempts, for lockout. In the database rather than in
        # memory so a restart can't be used to wipe the count and keep guessing.
        client.execute("""CREATE TABLE IF NOT EXISTS login_attempts (
            username TEXT PRIMARY KEY,
            fails INTEGER DEFAULT 0,
            locked_until TEXT
        )""")
        # Finance briefing: invoices raised against clients. Kept deliberately
        # simple — this is a briefing tool, not an accounts package.
        client.execute("""CREATE TABLE IF NOT EXISTS finance_invoices (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            client_name TEXT,
            reference TEXT,
            amount REAL,
            issued_date TEXT,
            due_date TEXT,
            paid_date TEXT,
            status TEXT,
            notes TEXT,
            created_at TEXT
        )""")
        # Targets a briefing is measured against (revenue, meetings, calls).
        client.execute("""CREATE TABLE IF NOT EXISTS finance_targets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            period TEXT,
            metric TEXT,
            target_value REAL,
            created_at TEXT
        )""")
        # Reference documents the AI coach draws on (the 9 Mountains brochures).
        # The extracted text is cached in the database rather than re-fetched
        # per question: fetching nine PDFs on every AI call would be slow, and
        # would break entirely if the website were briefly unreachable.
        client.execute("""CREATE TABLE IF NOT EXISTS ai_documents (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            label TEXT,
            url TEXT UNIQUE,
            enabled INTEGER DEFAULT 1,
            content TEXT,
            chars INTEGER DEFAULT 0,
            status TEXT,
            fetched_at TEXT,
            created_at TEXT
        )""")
        # Per-user mail settings. Deliberately one row per user and never
        # shared: a mailbox password is personal, and one person should not be
        # able to send as another. The password is stored encrypted, not in
        # readable form, and is never sent back to the browser.
        client.execute("""CREATE TABLE IF NOT EXISTS user_email_settings (
            username TEXT PRIMARY KEY,
            email_address TEXT,
            display_from TEXT,
            smtp_host TEXT, smtp_port INTEGER, smtp_security TEXT,
            imap_host TEXT, imap_port INTEGER, imap_security TEXT,
            secret_enc TEXT,
            updated_at TEXT
        )""")
        # ── CRM ────────────────────────────────────────────────────────────
        # "owner" separates Vantage Fundraising records from 9 Mountains ones.
        # Both organisations use the same address book today, and much of the
        # existing Maximizer data is VF trust-fundraising work — separating it
        # from the first row is far cheaper than untangling it later.
        #
        # reg_number links an organisation to a Charity Commission record where
        # one exists, so prospecting data and CRM data describe the same body
        # rather than drifting into two versions of the truth.
        client.execute("""CREATE TABLE IF NOT EXISTS crm_orgs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT,
            owner TEXT DEFAULT '9M',
            reg_number TEXT,
            suffix TEXT,
            org_type TEXT,
            phone TEXT, phone2 TEXT, phone3 TEXT,
            email TEXT, email2 TEXT, email3 TEXT,
            website TEXT,
            main_contact TEXT,
            address TEXT, address2 TEXT,
            city TEXT, county TEXT, postcode TEXT, country TEXT,
            is_charity INTEGER DEFAULT 0,
            source TEXT,
            cc_what TEXT, cc_who TEXT, cc_how TEXT, cc_policies TEXT,
            notes TEXT,
            created_by TEXT, created_at TEXT, updated_at TEXT
        )""")
        # Existing installs predate the wider field set, so add the new columns
        # rather than requiring the table to be rebuilt.
        # Sales processes: a named pipeline with its own stages and a
        # probability per stage, so forecasting reflects how that kind of deal
        # actually progresses rather than one fixed set of stages.
        client.execute("""CREATE TABLE IF NOT EXISTS crm_processes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT,
            owner TEXT DEFAULT '9M',
            is_default INTEGER DEFAULT 0,
            created_by TEXT, created_at TEXT
        )""")
        client.execute("""CREATE TABLE IF NOT EXISTS crm_process_stages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            process_id INTEGER,
            name TEXT,
            probability INTEGER DEFAULT 0,
            position INTEGER DEFAULT 0
        )""")
        try: client.execute("CREATE INDEX IF NOT EXISTS ix_crm_pstages ON crm_process_stages(process_id, position)")
        except Exception: pass
        # Documents attached to a record. Two kinds deliberately:
        #   link  — a URL (SharePoint, Drive). No storage cost, and it matches
        #           how documents are handled today.
        #   file  — a small file held in the database as base64. Render's disk
        #           is wiped on every deploy, so a file written to disk would
        #           silently vanish; the database survives. Size-capped for the
        #           same reason a CRM shouldn't become a file server.
        client.execute("""CREATE TABLE IF NOT EXISTS crm_documents (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_type TEXT,          -- org | opportunity
            entity_id INTEGER,
            kind TEXT,                 -- link | file
            title TEXT,
            url TEXT,
            filename TEXT,
            mime TEXT,
            size_bytes INTEGER DEFAULT 0,
            content_b64 TEXT,
            uploaded_by TEXT,
            created_at TEXT
        )""")
        try: client.execute("CREATE INDEX IF NOT EXISTS ix_crm_docs ON crm_documents(entity_type, entity_id)")
        except Exception: pass
        # Status history. A record of when an opportunity moved between states,
        # which the single "status changed at" date can't answer — a deal that
        # went In progress > Suspended > In progress > Won has a story worth
        # keeping.
        client.execute("""CREATE TABLE IF NOT EXISTS crm_status_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            opportunity_id INTEGER,
            from_status TEXT,
            to_status TEXT,
            changed_by TEXT,
            changed_at TEXT
        )""")
        try: client.execute("CREATE INDEX IF NOT EXISTS ix_crm_status_hist ON crm_status_history(opportunity_id, id)")
        except Exception: pass
        for _col in ("status_changed_at TEXT",):
            try: client.execute(f"ALTER TABLE crm_opportunities ADD COLUMN {_col}")
            except Exception: pass
        # Reference IDs, Maximizer-style: a 12-character alphanumeric key shown
        # to users and safe to quote in an email or on the phone.
        for _col in ("ref_id TEXT",):
            try: client.execute(f"ALTER TABLE crm_orgs ADD COLUMN {_col}")
            except Exception: pass
            try: client.execute(f"ALTER TABLE crm_opportunities ADD COLUMN {_col}")
            except Exception: pass
        for _ix in ("CREATE UNIQUE INDEX IF NOT EXISTS ix_crm_orgs_ref ON crm_orgs(ref_id)",
                    "CREATE UNIQUE INDEX IF NOT EXISTS ix_crm_opps_ref ON crm_opportunities(ref_id)"):
            try: client.execute(_ix)
            except Exception: pass
        # Opportunities gain a process, so different kinds of deal can follow
        # different stage sets.
        for _col in ("process_id INTEGER",):
            try: client.execute(f"ALTER TABLE crm_opportunities ADD COLUMN {_col}")
            except Exception: pass
        for _col in ("suffix TEXT", "phone2 TEXT", "phone3 TEXT", "email2 TEXT", "email3 TEXT",
                     "main_contact TEXT", "address2 TEXT", "county TEXT", "country TEXT",
                     "is_charity INTEGER DEFAULT 0", "source TEXT",
                     "cc_what TEXT", "cc_who TEXT", "cc_how TEXT", "cc_policies TEXT"):
            try: client.execute(f"ALTER TABLE crm_orgs ADD COLUMN {_col}")
            except Exception: pass   # already present
        client.execute("""CREATE TABLE IF NOT EXISTS crm_contacts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            org_id INTEGER,
            first_name TEXT, last_name TEXT,
            job_title TEXT,
            email TEXT, phone TEXT, mobile TEXT,
            is_primary INTEGER DEFAULT 0,
            notes TEXT,
            created_by TEXT, created_at TEXT, updated_at TEXT
        )""")
        # The wider contact field set. Added by migration rather than in the
        # CREATE above so existing installs pick them up too.
        for _col in ("title TEXT", "salutation TEXT", "middle_name TEXT", "department TEXT",
                     "division TEXT", "phone_main TEXT", "phone_fax TEXT", "phone_ext TEXT",
                     "email2 TEXT", "email3 TEXT", "website TEXT",
                     "address TEXT", "address2 TEXT", "city TEXT", "county TEXT",
                     "postcode TEXT", "country TEXT", "ref_id TEXT"):
            try: client.execute(f"ALTER TABLE crm_contacts ADD COLUMN {_col}")
            except Exception: pass
        client.execute("""CREATE TABLE IF NOT EXISTS crm_opportunities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            org_id INTEGER,
            contact_id INTEGER,
            title TEXT,
            owner TEXT DEFAULT '9M',
            stage TEXT,
            value REAL DEFAULT 0,
            probability INTEGER DEFAULT 0,
            expected_close TEXT,
            status TEXT DEFAULT 'open',
            source TEXT,
            notes TEXT,
            created_by TEXT, created_at TEXT, updated_at TEXT
        )""")
        # Notes against any record type. One table rather than three keeps the
        # history view simple and means a new record type doesn't need its own
        # notes table.
        client.execute("""CREATE TABLE IF NOT EXISTS crm_notes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_type TEXT,      -- org | contact | opportunity
            entity_id INTEGER,
            body TEXT,
            author TEXT,
            created_at TEXT
        )""")
        for _ix in ("CREATE INDEX IF NOT EXISTS ix_crm_contacts_org ON crm_contacts(org_id)",
                    "CREATE INDEX IF NOT EXISTS ix_crm_opps_org ON crm_opportunities(org_id)",
                    "CREATE INDEX IF NOT EXISTS ix_crm_notes_entity ON crm_notes(entity_type, entity_id)",
                    "CREATE INDEX IF NOT EXISTS ix_crm_orgs_reg ON crm_orgs(reg_number)"):
            try: client.execute(_ix)
            except Exception: pass
        # User-defined fields. Defined once per entity type, then a value per
        # record — the same shape Maximizer uses, and it means adding a field
        # doesn't require a schema change.
        client.execute("""CREATE TABLE IF NOT EXISTS crm_udf_defs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_type TEXT,          -- org | opportunity
            key TEXT,
            label TEXT,
            field_type TEXT,           -- text | number | date | yesno | list
            options_json TEXT,         -- choices, when field_type = list
            position INTEGER DEFAULT 0,
            created_by TEXT, created_at TEXT
        )""")
        client.execute("""CREATE TABLE IF NOT EXISTS crm_udf_values (
            entity_type TEXT,
            entity_id INTEGER,
            udf_key TEXT,
            value TEXT,
            PRIMARY KEY (entity_type, entity_id, udf_key)
        )""")
        try: client.execute("CREATE UNIQUE INDEX IF NOT EXISTS ix_crm_udf_key ON crm_udf_defs(entity_type, key)")
        except Exception: pass
        # Saved column layouts per user and list, so each person can shape the
        # grid to how they work without affecting anyone else.
        client.execute("""CREATE TABLE IF NOT EXISTS crm_column_setup (
            username TEXT,
            list_kind TEXT,
            columns_json TEXT,
            updated_at TEXT,
            PRIMARY KEY (username, list_kind)
        )""")
        # Simple key-value store for app-wide settings (e.g. display timezone)
        client.execute("""CREATE TABLE IF NOT EXISTS app_settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )""")
        # Seed default user if empty
        try:
            rs = client.execute("SELECT COUNT(*) FROM users")
            if rs.rows and rs.rows[0][0] == 0:
                client.execute("INSERT INTO users(name) VALUES(?)", ["Muhanna"])
        except: pass
        print("[Turso] Tables initialized")
    except Exception as e:
        print(f"[Turso] db_init error: {e}")
    finally:
        try: client.close()
        except: pass

def db_exec(sql, params=()):
    """Execute write with a fresh short-lived client."""
    client = _new_conn()
    if not client: return None
    try:
        client.execute(sql, list(params) if params else [])
        return True
    except Exception as e:
        print(f"[Turso] db_exec error on '{sql[:50]}': {e}")
        return None
    finally:
        try: client.close()
        except: pass

def db_query(sql, params=()):
    """Read query with a fresh short-lived client. Returns list of tuples."""
    client = _new_conn()
    if not client: return []
    try:
        rs = client.execute(sql, list(params) if params else [])
        return [tuple(r) for r in rs.rows]
    except Exception as e:
        print(f"[Turso] db_query error on '{sql[:50]}': {e}")
        return []
    finally:
        try: client.close()
        except: pass

# ─── Cache and load in-memory state from Turso ────────────────────────────────
_cache={}; _called_log={}; _comments={}; _statuses={}; _saved_searches={}
_contact_overrides={}   # {reg_number: {phone,email,website}} user-edited contact details
_newsletter={}          # {reg_number: 1} newsletter opt-in flags
_calling_excl=set()     # reg_numbers permanently excluded from calling lists
_bg_status={}; _bg_lock=threading.Lock()
_users=["Muhanna"]  # admin-managed caller list
_app_settings={"display_timezone": "Europe/London"}  # admin-managed app-wide settings
# Persistent cache of {reg: {website,phone,email}} built up from CC bulk-file scans.
# Populated incrementally: every scan caches ALL rows it passes over (not just the
# ones being looked up right now), so later lookups for different regs are often
# already warm. Cleared only on process restart — website/phone/email on the
# Charity Commission register change rarely enough that this is safe.
_cc_basic_fields_cache={}

def db_load_state():
    """Load all DB state into in-memory dicts. Clears existing state first."""
    global _users, _called_log, _comments, _statuses, _saved_searches, _contact_overrides, _newsletter, _calling_excl, _app_settings
    if not TURSO_URL or not TURSO_TOKEN: return

    try:
        rows = db_query("SELECT key, value FROM app_settings")
        if rows:
            for k, v in rows:
                if v: _app_settings[k] = v
        print(f"[Turso] Loaded app settings: {_app_settings}")

        users = db_query("SELECT name FROM users ORDER BY added_at")
        if users:
            _users = [r[0] for r in users]
        print(f"[Turso] Loaded {len(_users)} users")

        # Clear existing state so removed rows are also removed from memory
        _called_log.clear()
        _comments.clear()
        _statuses.clear()
        _saved_searches.clear()

        rows = db_query("SELECT key, reg_number, page, name, called_by, timestamp, data FROM called_log")
        for r in rows:
            extra = json.loads(r[6]) if r[6] else {}
            _called_log[r[0]] = {"reg_number": r[1], "page": r[2], "name": r[3],
                                  "called_by": r[4], "timestamp": r[5], **extra}
        print(f"[Turso] Loaded {len(_called_log)} called_log entries")

        rows = db_query("SELECT key, text FROM comments")
        for r in rows: _comments[r[0]] = r[1]
        print(f"[Turso] Loaded {len(_comments)} comments")

        rows = db_query("SELECT key, status FROM statuses")
        for r in rows: _statuses[r[0]] = r[1]
        print(f"[Turso] Loaded {len(_statuses)} statuses")

        rows = db_query("SELECT name, criteria FROM saved_searches")
        for r in rows:
            try: _saved_searches[r[0]] = json.loads(r[1])
            except: _saved_searches[r[0]] = {}
        print(f"[Turso] Loaded {len(_saved_searches)} saved searches")

        _newsletter.clear()
        try:
            rows = db_query("SELECT reg_number, flag FROM newsletter_flags WHERE flag=1")
            for r in rows: _newsletter[r[0]] = 1
            print(f"[Turso] Loaded {len(_newsletter)} newsletter flags")
        except Exception as e:
            print(f"[Turso] newsletter load skipped: {e}")

        _calling_excl.clear()
        try:
            rows = db_query("SELECT reg_number FROM calling_exclusions")
            for r in rows: _calling_excl.add(r[0])
            print(f"[Turso] Loaded {len(_calling_excl)} calling exclusions")
        except Exception as e:
            print(f"[Turso] calling_excl load skipped: {e}")

        _contact_overrides.clear()
        try:
            rows = db_query("SELECT reg_number, phone, email, website, contact_name, contact_role, contact_phone, contact_email, contacts_json FROM phone_overrides")
            for r in rows:
                d = {}
                if r[1]: d["phone"]   = r[1]
                if r[2]: d["email"]   = r[2]
                if r[3]: d["website"] = r[3]
                if len(r) > 4 and r[4]: d["name"]   = r[4]
                if len(r) > 5 and r[5]: d["role"]   = r[5]
                if len(r) > 6 and r[6]: d["cphone"] = r[6]
                if len(r) > 7 and r[7]: d["cemail"] = r[7]
                if len(r) > 8 and r[8]:
                    try: d["contacts"] = json.loads(r[8])
                    except Exception: pass
                if d: _contact_overrides[r[0]] = d
            print(f"[Turso] Loaded {len(_contact_overrides)} contact overrides")
        except Exception as e:
            # Fallback if newer columns aren't there yet (very first deploy)
            try:
                rows = db_query("SELECT reg_number, phone, email, website FROM phone_overrides")
                for r in rows:
                    d = {}
                    if r[1]: d["phone"]=r[1]
                    if r[2]: d["email"]=r[2]
                    if r[3]: d["website"]=r[3]
                    if d: _contact_overrides[r[0]] = d
            except Exception:
                rows = db_query("SELECT reg_number, phone FROM phone_overrides")
                for r in rows:
                    if r[1]: _contact_overrides[r[0]] = {"phone": r[1]}
            print(f"[Turso] Loaded {len(_contact_overrides)} contact overrides (legacy schema)")
    except Exception as e:
        print(f"[Turso] db_load_state error: {e}")

# ── Display timezone conversion ──────────────────────────────────────────────
# Everything is STORED in UTC (datetime.utcnow()) — this only affects how
# timestamps are DISPLAYED/exported, controlled by the admin-configurable
# "display_timezone" setting (an IANA zone name, e.g. "Europe/London", which
# automatically handles BST/GMT and any other DST transitions correctly).
def get_display_tz_name():
    return _app_settings.get("display_timezone", "Europe/London") or "Europe/London"

def get_display_tz():
    name = get_display_tz_name()
    if ZoneInfo is None:
        return None
    try:
        return ZoneInfo(name)
    except Exception:
        return ZoneInfo("UTC")

def utc_to_display_str(utc_str, fmt="%Y-%m-%d %H:%M"):
    """Convert a stored UTC 'YYYY-MM-DD HH:MM:SS'-ish string to the configured
    display timezone, formatted per `fmt`. Safe no-op on bad/empty input."""
    if not utc_str: return ""
    tz = get_display_tz()
    if tz is None: return str(utc_str)
    s = str(utc_str).strip()
    dt = None
    for slice_len, parse_fmt in ((19, "%Y-%m-%d %H:%M:%S"), (16, "%Y-%m-%d %H:%M"), (10, "%Y-%m-%d")):
        try:
            dt = datetime.strptime(s[:slice_len], parse_fmt)
            break
        except Exception:
            continue
    if dt is None:
        return s  # not a recognisable timestamp — return unchanged
    try:
        dt = dt.replace(tzinfo=ZoneInfo("UTC")).astimezone(tz)
        return dt.strftime(fmt)
    except Exception:
        return s

def display_to_utc_str(local_str, fmt="%Y-%m-%d %H:%M:%S"):
    """Inverse of utc_to_display_str: given a 'YYYY-MM-DD HH:MM'-ish string that
    the caller typed/picked (meaning it in the currently-configured display
    timezone, e.g. a follow-up call-back time), convert it to UTC for storage.
    Safe no-op (returns input unchanged) on bad/empty input."""
    if not local_str: return ""
    tz = get_display_tz()
    if tz is None: return str(local_str)
    s = str(local_str).strip()
    dt = None
    for slice_len, parse_fmt in ((19, "%Y-%m-%d %H:%M:%S"), (16, "%Y-%m-%d %H:%M"), (10, "%Y-%m-%d")):
        try:
            dt = datetime.strptime(s[:slice_len], parse_fmt)
            break
        except Exception:
            continue
    if dt is None:
        return s
    try:
        dt = dt.replace(tzinfo=tz).astimezone(ZoneInfo("UTC"))
        return dt.strftime(fmt)
    except Exception:
        return s

def display_date_range_to_utc(date_from, date_to):
    """Given a 'YYYY-MM-DD' to 'YYYY-MM-DD' range as the caller sees it on
    screen (i.e. calendar days in the configured display timezone — the same
    days shown in every date picker in the app), return the UTC timestamp
    range that actually covers those days. This matters because a plain UTC
    00:00:00-23:59:59 range for the same calendar date would silently miss
    (or wrongly include) calls made near midnight in the display timezone —
    e.g. a call at 00:15 BST is 23:15 UTC the PREVIOUS day, so a naive UTC-day
    filter for "today" would drop it even though it's clearly "today" on the
    caller's own clock. Returns ('YYYY-MM-DD HH:MM:SS', 'YYYY-MM-DD HH:MM:SS')."""
    ts_from = display_to_utc_str(f"{date_from} 00:00:00")
    ts_to   = display_to_utc_str(f"{date_to} 23:59:59")
    return ts_from, ts_to

# ══ Modules ════════════════════════════════════════════════════════════════
# Three views over the SAME Turso database rather than three applications.
# Prospects is the existing dashboard; Admin and Finance are new briefings
# built from the same call/charity data plus a little finance-specific data.
#
# Access control is checked in one place (_module_allowed) and currently lets
# everyone through, as asked. Restricting later means changing that function
# and storing per-user permissions — not rewriting the modules. Building the
# check now is the whole point: retrofitting one is what gets expensive.
# Every application in the suite. "status" drives how the launcher presents
# each one: live apps open, planned ones are shown greyed out with what they'll
# do. Listing what's coming is deliberate — it makes the shape of the platform
# visible to the team and in a client demo, without pretending it's finished.
CR_MODULES = [
    {"id": "prospects", "label": "Prospect Generator", "icon": "\U0001F50D", "status": "live",
     "description": "Finds leads from live Charity Commission data and feeds the calling pipeline",
     "detail": "Daily Calling \u00b7 Prospect Lists \u00b7 Charity Search \u00b7 Newly Registered \u00b7 Late Accounts"},
    {"id": "crm", "label": "CRM", "icon": "\U0001F4C7", "status": "live",
     "description": "Address book, opportunities and notes",
     "detail": "Organisations & contacts \u00b7 Opportunities pipeline \u00b7 Notes & history"},
    {"id": "admin", "label": "Admin Briefing", "icon": "\U0001F4CB", "status": "live",
     "description": "Team activity, coverage and data health",
     "detail": "Calls per caller \u00b7 Conversion \u00b7 Daily volume \u00b7 Data quality checks"},
    {"id": "finance", "label": "Finance Briefing", "icon": "\U0001F4B7", "status": "live",
     "description": "Pipeline value, invoices and targets",
     "detail": "Meetings secured \u00b7 Billed / paid / outstanding \u00b7 Targets"},
    {"id": "sales", "label": "Sales Generator", "icon": "\U0001F4C8", "status": "live",
     "description": "Charity diagnostics, Mountain scores and call briefs",
     "detail": "Sales briefs \u00b7 Nine Mountain scores \u00b7 Diagnostics \u00b7 Problem matches \u00b7 Service recommendations"},
    {"id": "controlpanel", "label": "Control Panel", "icon": "\U0001F9ED", "status": "live",
     "description": "Nick's Command Centre \u2014 pipeline, marketing hub, team capability and weekly AI review",
     "detail": "Command Centre \u00b7 Marketing Hub \u00b7 Team Capability \u00b7 Weekly AI Review \u00b7 Commercial Goals"},
    {"id": "marketing", "label": "Marketing Generator", "icon": "\U0001F4E3", "status": "planned",
     "description": "Campaign and content support for 9M and clients",
     "detail": "Email campaigns \u00b7 Content planning \u00b7 Social scheduling"},
    {"id": "health", "label": "Charity Health Check", "icon": "\U0001FA7A", "status": "planned",
     "description": "Scored view of a charity's financial and governance position",
     "detail": "Income & expenditure trends \u00b7 Reserves \u00b7 Filing history \u00b7 Risk flags"},
]
_MODULE_IDS = {m["id"] for m in CR_MODULES}

_LIVE_MODULE_IDS = {m["id"] for m in CR_MODULES if m.get("status") == "live"}

def _module_allowed(username, module_id):
    """Currently everyone may open every LIVE module. The hook exists so access
    can be restricted per account later without touching the modules
    themselves. Planned modules are listed in the launcher but can't be opened,
    since there's nothing behind them yet."""
    return module_id in _LIVE_MODULE_IDS

# ══ AI reference documents (9 Mountains brochures) ═════════════════════════
# The coach answers about 9 Mountains' own services, so it needs the
# brochures. Their text is fetched once and cached in the database; the
# relevant parts are then injected into the AI prompt. Only the passages that
# match the question are sent, not all nine documents — a full set would be
# tens of thousands of tokens on every call, which is slow and expensive.
AI_DOC_DEFAULTS = [
    ("Welcome",            "https://9mountains.co.uk/_resources/default/9-Mountains-Welcome-Brochure.pdf"),
    ("Service Delivery",   "https://9mountains.co.uk/_resources/default/9-Mountains-Service-Delivery-Brochure.pdf"),
    ("Finance",            "https://9mountains.co.uk/_resources/default/9-Mountains-Finance-Brochure.pdf"),
    ("Fundraising",        "https://9mountains.co.uk/_resources/default/9-Mountains-Fundraising-Brochure.pdf"),
    ("IT",                 "https://9mountains.co.uk/_resources/default/9-Mountains-IT-Brochure.pdf"),
    ("Marketing",          "https://9mountains.co.uk/_resources/default/9-Mountains-Marketing-Brochure.pdf"),
    ("Legal",              "https://9mountains.co.uk/_resources/default/9-Mountains-Legal-Brochure.pdf"),
    ("Human Resources",    "https://9mountains.co.uk/_resources/default/9-Mountains-HR-brochure.pdf"),
    ("Strategic Planning", "https://9mountains.co.uk/_resources/default/9-Mountains-Strategic-Planning-Brochure.pdf"),
]
AI_DOC_MAX_CHARS = 60000      # per document, to bound memory on a 512MB instance
AI_DOC_CONTEXT_CHARS = 9000   # total injected into any one prompt

def _ai_docs_seed():
    """Adds the standard brochures the first time, without disturbing any the
    user has since added or removed."""
    have = {r[0] for r in (db_query("SELECT url FROM ai_documents") or [])}
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    for label, url in AI_DOC_DEFAULTS:
        if url not in have:
            db_exec("INSERT OR IGNORE INTO ai_documents(label, url, enabled, status, created_at) "
                    "VALUES(?,?,?,?,?)", (label, url, 1, "not fetched", now))

def _ai_doc_extract(url):
    """Downloads a PDF (or HTML page) and returns its plain text.
    Returns (text, status). Never raises — a document that can't be read is
    reported rather than breaking the coach."""
    try:
        r = requests.get(url, timeout=45, headers={
            "User-Agent": "Mozilla/5.0 (compatible; 9M-Dashboard/1.0)"})
        if r.status_code != 200:
            return "", f"HTTP {r.status_code}"
        raw = r.content
        if raw[:4] == b"%PDF" or url.lower().endswith(".pdf"):
            try:
                from pypdf import PdfReader
            except Exception:
                try:
                    from PyPDF2 import PdfReader   # older name, in case pypdf isn't present
                except Exception:
                    return "", "PDF library not installed (add 'pypdf' to requirements.txt)"
            try:
                reader = PdfReader(io.BytesIO(raw))
                parts = []
                for page in reader.pages:
                    try: parts.append(page.extract_text() or "")
                    except Exception: continue
                text = "\n".join(parts)
            except Exception as e:
                return "", f"Could not read PDF: {str(e)[:80]}"
        else:
            text = re.sub(r"<script.*?</script>|<style.*?</style>", " ", r.text, flags=re.S | re.I)
            text = re.sub(r"<[^>]+>", " ", text)
        text = re.sub(r"[ \t]+", " ", text)
        text = re.sub(r"\n{3,}", "\n\n", text).strip()
        if not text:
            return "", "No text found (the PDF may be scanned images rather than text)"
        return text[:AI_DOC_MAX_CHARS], "ok"
    except Exception as e:
        return "", f"Fetch failed: {str(e)[:100]}"

def _ai_docs_refresh(only_missing=False):
    _ai_docs_seed()
    rows = db_query("SELECT id, label, url, content FROM ai_documents WHERE enabled=1") or []
    done = []
    for did, label, url, content in rows:
        if only_missing and content:
            continue
        text, status = _ai_doc_extract(url)
        db_exec("UPDATE ai_documents SET content=?, chars=?, status=?, fetched_at=? WHERE id=?",
                (text, len(text), status, datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"), did))
        done.append({"label": label, "status": status, "chars": len(text)})
    return done

def _ai_doc_context(question, max_chars=AI_DOC_CONTEXT_CHARS):
    """Selects the passages most relevant to the question. Simple keyword
    scoring over paragraphs — deliberately not embeddings, which would mean
    another dependency and another API call per question for a set of
    documents this small."""
    rows = db_query("SELECT label, content FROM ai_documents WHERE enabled=1 AND content IS NOT NULL "
                    "AND TRIM(content) <> ''") or []
    if not rows:
        return ""
    words = [w for w in re.findall(r"[a-zA-Z]{4,}", (question or "").lower())
             if w not in ("what","when","which","that","this","with","from","have","they","been","about","would","could","should","there","their","your","ours")]
    scored = []
    for label, content in rows:
        for para in re.split(r"\n\s*\n", content or ""):
            p = para.strip()
            if len(p) < 60:
                continue
            low = p.lower()
            lab = (label or "").lower()
            # Count DISTINCT matching words rather than total occurrences: raw
            # counts favour whichever paragraph is longest, which made a
            # fundraising question match the finance brochure simply because
            # that paragraph repeated common words more often.
            hits = sum(1 for w in words if w in low)
            # A brochure whose own title matches the question is very likely
            # the right one — "fundraising support" should reach the
            # Fundraising brochure ahead of a passing mention elsewhere.
            label_hits = sum(1 for w in words if w in lab)
            score = hits + (3 * label_hits)
            scored.append((score, label, p))
    if not scored:
        return ""
    scored.sort(key=lambda x: -x[0])
    # If nothing matched, fall back to the opening of each brochure so the AI
    # still knows what 9 Mountains does rather than answering from thin air.
    if scored[0][0] == 0:
        out, used = [], 0
        for label, content in rows:
            snippet = (content or "")[:1200].strip()
            if snippet:
                out.append(f"[{label} brochure]\n{snippet}")
                used += len(snippet)
            if used >= max_chars: break
        return "\n\n".join(out)
    out, used = [], 0
    for score, label, para in scored:
        if score <= 0 or used + len(para) > max_chars:
            continue
        out.append(f"[{label} brochure]\n{para}")
        used += len(para)
        if used >= max_chars:
            break
    return "\n\n".join(out)

def _ai_doc_prompt_block(question):
    ctx = _ai_doc_context(question)
    if not ctx:
        return ""
    return ("\n\n=== 9 MOUNTAINS REFERENCE MATERIAL (from the official brochures) ===\n"
            "Use this as the authoritative description of what 9 Mountains offers. When a question "
            "concerns 9 Mountains' own services, pricing, approach or specialisms, answer from this "
            "material and say which brochure it came from. If the material does not cover the "
            "question, say so plainly rather than inventing an answer.\n\n"
            + ctx + "\n=== END REFERENCE MATERIAL ===\n")

@app.route("/api/ai/documents", methods=["GET"])
def api_ai_documents():
    _ai_docs_seed()
    rows = db_query("SELECT id, label, url, enabled, chars, status, fetched_at FROM ai_documents ORDER BY id") or []
    return jsonify({"ok": True, "documents": [
        {"id": r[0], "label": r[1], "url": r[2], "enabled": bool(r[3]),
         "chars": r[4] or 0, "status": r[5] or "", "fetched_at": r[6] or ""} for r in rows]})

@app.route("/api/ai/documents", methods=["POST"])
def api_ai_documents_manage():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    action = str(d.get("action", "")).strip()

    if action == "refresh":
        results = _ai_docs_refresh()
        okc = sum(1 for r in results if r["status"] == "ok")
        return jsonify({"ok": True, "results": results,
                        "message": f"{okc} of {len(results)} document(s) read successfully."})
    if action == "add":
        url = str(d.get("url", "")).strip()
        label = str(d.get("label", "")).strip()[:60] or url.split("/")[-1][:60]
        if not url.lower().startswith(("http://", "https://")):
            return jsonify({"ok": False, "error": "Enter a full URL starting with http:// or https://"}), 400
        db_exec("INSERT OR IGNORE INTO ai_documents(label, url, enabled, status, created_at) VALUES(?,?,?,?,?)",
                (label, url, 1, "not fetched", datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")))
        text, status = _ai_doc_extract(url)
        db_exec("UPDATE ai_documents SET content=?, chars=?, status=?, fetched_at=? WHERE url=?",
                (text, len(text), status, datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"), url))
        return jsonify({"ok": True, "status": status, "chars": len(text)})
    if action == "toggle":
        db_exec("UPDATE ai_documents SET enabled = CASE enabled WHEN 1 THEN 0 ELSE 1 END WHERE id=?",
                (int(d.get("id") or 0),))
        return jsonify({"ok": True})
    if action == "delete":
        db_exec("DELETE FROM ai_documents WHERE id=?", (int(d.get("id") or 0),))
        return jsonify({"ok": True})
    return jsonify({"ok": False, "error": "Unknown action"}), 400

# ══ CRM ════════════════════════════════════════════════════════════════════
# Reference IDs. 12 characters, Maximizer-style. Deliberately excludes the
# characters that get misread when someone reads an ID down the phone or copies
# it from a printed page: 0/O, 1/I/L, 5/S, 8/B. Uppercase only, for the same
# reason.
_REF_ALPHABET = "ACDEFGHJKMNPQRTUVWXY234679"   # no 0/O, 1/I/L, 5/S, 8/B

def _crm_new_ref(table):
    """A unique 12-character reference. Checked against the table rather than
    assumed unique — a collision is unlikely but silently reusing an ID would
    be much worse than looping once more."""
    for _ in range(12):
        ref = "".join(_secrets.choice(_REF_ALPHABET) for _ in range(12))
        hit = db_query(f"SELECT 1 FROM {table} WHERE ref_id=? LIMIT 1", (ref,))
        if not hit:
            return ref
    # Falls back to a timestamp-based value, which cannot collide in practice.
    return ("T" + datetime.utcnow().strftime("%y%m%d%H%M%S"))[:12]

def _crm_backfill_refs():
    """Gives a reference to anything created before references existed, so no
    record is left without one."""
    for table in ("crm_orgs", "crm_opportunities", "crm_contacts"):
        rows = db_query(f"SELECT id FROM {table} WHERE ref_id IS NULL OR TRIM(ref_id)='' LIMIT 500") or []
        for (rid,) in rows:
            db_exec(f"UPDATE {table} SET ref_id=? WHERE id=?", (_crm_new_ref(table), rid))
        if rows:
            print(f"[crm] assigned reference IDs to {len(rows)} {table} record(s)")

def _crm_like(term):
    """Turns a user's search term into a SQL LIKE pattern.

    '*' is the wildcard people expect from Maximizer, so it maps to SQL's '%'.
    Any % or _ they type is escaped first, otherwise those would act as
    wildcards by accident. With no '*' anywhere the term is treated as
    "contains", which is what someone typing a partial name expects.
    """
    t = (term or "").strip()
    if not t:
        return "%"
    t = t.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    if "*" in t:
        return t.replace("*", "%")
    return f"%{t}%"

CRM_STAGES = ["Lead", "Qualified", "Proposal", "Negotiation", "Won", "Lost"]
CRM_OWNERS = ["9M", "VF", "Both"]

def _crm_now():
    return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

def _crm_note_count(entity_type, entity_id):
    r = db_query("SELECT COUNT(*) FROM crm_notes WHERE entity_type=? AND entity_id=?",
                 (entity_type, entity_id))
    return r[0][0] if r else 0

# The Charity Commission stores names in capitals, which reads as shouting in a
# CRM. Title-casing alone would mangle the parts that genuinely are capitals
# (UK, CIO, NHS) and lower-case the small words that shouldn't lead a name, so
# both are handled explicitly.
_NAME_ALL_CAPS = {
    "UK", "GB", "USA", "EU", "CIO", "CIC", "LLP", "PLC", "NHS", "BBC", "RAF", "YMCA", "YWCA",
    "RSPCA", "RNLI", "NSPCC", "PTA", "PTFA", "CE", "COFE", "RC", "SEN", "SEND", "LGBT", "LGBTQ",
    "AFC", "FC", "RFC", "CC", "AC", "TA", "VC", "MS", "MND", "HIV", "AIDS", "ADHD", "ASD",
    "II", "III", "IV", "VI", "VII", "VIII", "IX", "XI", "XII", "AONB", "CVS", "PCC", "WI",
}
_NAME_LOWER = {"and", "of", "the", "for", "in", "on", "at", "to", "a", "an", "or",
               "de", "van", "von", "upon", "under", "cum", "le", "la"}

def _crm_proper_name(raw):
    """Turns 'THE ROYAL SOCIETY FOR THE PROTECTION OF BIRDS (UK) CIO' into
    'The Royal Society for the Protection of Birds (UK) CIO'."""
    txt = (raw or "").strip()
    if not txt:
        return ""
    # A name already in mixed case was presumably entered deliberately.
    if txt != txt.upper():
        return txt
    words = re.split(r"(\s+)", txt.lower())
    out, first_word = [], True
    for w in words:
        if not w.strip():
            out.append(w); continue
        # Split off surrounding punctuation so "(uk)" and "u.k.," still match.
        m = re.match(r"^([^\w]*)(.*?)([^\w]*)$", w, re.S)
        pre, core, post = m.group(1), m.group(2), m.group(3)
        if not core:
            out.append(w); first_word = False; continue
        up = core.upper()
        if up in _NAME_ALL_CAPS or up.replace(".", "") in _NAME_ALL_CAPS:
            new = up
        elif core in _NAME_LOWER and not first_word:
            new = core
        elif "'" in core:
            # O'brien -> O'Brien, but a possessive stays lower: mary's -> Mary's,
            # not Mary'S. A single trailing letter after the apostrophe is a
            # possessive or contraction, never the start of a name.
            parts = core.split("'")
            new = parts[0].capitalize()
            for pt in parts[1:]:
                new += "'" + (pt if len(pt) <= 1 else pt.capitalize())
        elif "-" in core:
            # Hyphenated place names keep their small joining words lower:
            # Stoke-on-Trent, not Stoke-On-Trent.
            bits = core.split("-")
            new = "-".join(b if (i and b in _NAME_LOWER) else b.capitalize()
                           for i, b in enumerate(bits))
        else:
            new = core.capitalize()
        out.append(pre + new + post)
        first_word = False
    return "".join(out)

def _crm_charity_extras(reg):
    """What / who / how and policies for one charity.

    Previously this called _get_called_classification_map() first and then
    _scan_classification_for() when that missed — and it always missed for a
    charity nobody had called yet, so the classification file (1.7 million
    rows) was downloaded and scanned TWICE per lookup. Now it scans once.

    The result is cached per charity, because these files are large and a
    caller will often re-open the same record: the first lookup pays the cost,
    later ones are instant."""
    cache_key = f"crm_extras_{reg}"
    cached = cache_get(cache_key, max_age=1440)   # a day; CC data changes monthly
    if cached is not None:
        return cached.get("what", ""), cached.get("who", ""), cached.get("how", ""), cached.get("policies", "")

    what = who = how = policies = ""
    try:
        # One scan. The called-charities map is for charities already in the
        # call log, which by definition this one usually isn't.
        c = (_scan_classification_for({reg}) or {}).get(reg, {})
        what, who, how = c.get("what", ""), c.get("who", ""), c.get("how", "")
    except Exception as e:
        print(f"[crm] classification lookup failed for {reg}: {e}")
    try:
        pol = _scan_policy_for({reg}) or {}
        p = pol.get(reg)
        policies = ", ".join(sorted(p)) if isinstance(p, (set, list)) else (p or "")
    except Exception as e:
        print(f"[crm] policy lookup failed for {reg}: {e}")
    cache_set(cache_key, {"what": what, "who": who, "how": how, "policies": policies})
    return what, who, how, policies

# ── Bulk import ────────────────────────────────────────────────────────────
# Two steps on purpose: upload and preview first, then commit. Import is the
# one operation that writes a lot of data at once, and an unwanted import is
# tedious to unpick — so nothing is written until the mapping has been seen
# and confirmed.
CRM_IMPORT_FIELDS = {
    "orgs": [
        ("name", "Company name", True), ("owner", "Owner (9M/VF/Both)", False),
        ("ref_id", "Reference ID (CRM)", False),
        ("reg_number", "Charity number", False), ("suffix", "Charity suffix", False),
        ("org_type", "Type", False), ("main_contact", "Main contact", False),
        ("phone", "Phone 1", False), ("phone2", "Phone 2", False), ("phone3", "Phone 3", False),
        ("email", "Email 1", False), ("email2", "Email 2", False), ("email3", "Email 3", False),
        ("website", "Website", False), ("address", "Address 1", False), ("address2", "Address 2", False),
        ("city", "City / Town", False), ("county", "County / State", False),
        ("postcode", "Postcode / Zip", False), ("country", "Country", False),
        ("source", "Source", False), ("notes", "Notes", False),
    ],
    "opps": [
        ("title", "Opportunity title", True), ("org_name", "Company name (to match)", False),
        ("ref_id", "Reference ID (CRM)", False),
        ("org_ref_id", "Company reference ID", False), ("org_reg_number", "Company charity number", False),
        ("owner", "Owner (9M/VF/Both)", False), ("stage", "Stage", False),
        ("value", "Value", False), ("probability", "Probability %", False),
        ("expected_close", "Expected close (YYYY-MM-DD)", False),
        ("source", "Source", False), ("notes", "Notes", False),
    ],
}
_import_cache = {}       # token -> parsed rows, held only until committed

def _import_parse(raw_bytes, filename):
    """Reads CSV or Excel into (headers, rows). Excel needs openpyxl; if that
    isn't installed the message says so rather than failing obscurely."""
    name = (filename or "").lower()
    if name.endswith((".xlsx", ".xlsm")):
        try:
            from openpyxl import load_workbook
        except Exception:
            raise ValueError("Excel files need the 'openpyxl' package on the server. "
                             "Add openpyxl to requirements.txt, or save the file as CSV.")
        wb = load_workbook(io.BytesIO(raw_bytes), read_only=True, data_only=True)
        ws = wb.active
        rows = []
        for r in ws.iter_rows(values_only=True):
            rows.append(["" if v is None else str(v).strip() for v in r])
            if len(rows) > 5001:
                break
        wb.close()
    else:
        text = raw_bytes.decode("utf-8-sig", errors="replace")
        rows = [r for r in csv.reader(io.StringIO(text))]
    rows = [r for r in rows if any(str(c).strip() for c in r)]
    if not rows:
        raise ValueError("That file has no rows in it.")
    headers = [str(h).strip() for h in rows[0]]
    return headers, rows[1:5001]        # capped, to protect the single worker

def _import_guess(headers, kind):
    """Pre-matches spreadsheet columns to CRM fields by name, so most of the
    mapping is already done when the screen opens."""
    out = {}
    fields = CRM_IMPORT_FIELDS[kind]
    norm = lambda t: re.sub(r"[^a-z0-9]", "", str(t).lower())
    aliases = {
        "name": ["companyname", "company", "organisation", "organization", "charityname", "account"],
        "reg_number": ["charityno", "charitynumber", "regno", "registeredcharitynumber", "regnumber"],
        "ref_id": ["refid", "reference", "referenceid", "uniqueid", "recordid", "keyfield", "id"],
        "org_ref_id": ["companyrefid", "companyreference", "accountid", "companyid"],
        "org_reg_number": ["companycharityno", "charityno", "charitynumber"],
        "phone": ["phone", "phone1", "telephone", "tel", "mainphone"],
        "email": ["email", "email1", "emailaddress"],
        "address": ["address", "address1", "addressline1", "street"],
        "address2": ["address2", "addressline2"],
        "city": ["city", "town", "citytown"],
        "county": ["county", "state", "province", "stateprovince", "stcounty"],
        "postcode": ["postcode", "zip", "zipcode", "postalcode", "zippostal", "zippostalcode", "postcodezip"],
        "main_contact": ["maincontact", "contact", "contactname"],
        "org_name": ["companyname", "company", "organisation", "account"],
        "title": ["opportunity", "opportunityname", "title", "subject"],
        "value": ["value", "amount", "revenue", "forecastrevenue"],
        "probability": ["probability", "prob", "percent", "confidence"],
        "expected_close": ["expectedclose", "closedate", "closingdate", "expectedclosedate"],
    }
    for idx, h in enumerate(headers):
        hn = norm(h)
        for key, label, _req in fields:
            if hn == norm(key) or hn == norm(label) or hn in [norm(a) for a in aliases.get(key, [])]:
                if key not in out:
                    out[key] = idx
                break
    return out

@app.route("/api/crm/import/upload", methods=["POST"])
def api_crm_import_upload():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    kind = (request.form.get("kind") or "orgs").strip()
    if kind not in CRM_IMPORT_FIELDS:
        return jsonify({"ok": False, "error": "Unknown import type"}), 400
    f = request.files.get("file")
    if not f:
        return jsonify({"ok": False, "error": "No file was uploaded"}), 400
    raw = f.read()
    if len(raw) > 8 * 1024 * 1024:
        return jsonify({"ok": False, "error": "That file is over 8MB. Split it, or save as CSV."}), 400
    try:
        headers, rows = _import_parse(raw, f.filename)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:200]}), 400

    token = _secrets.token_urlsafe(12)
    _import_cache[token] = {"kind": kind, "headers": headers, "rows": rows,
                            "user": current_user(), "at": time.time()}
    # Only a few imports are ever in flight; drop anything older than an hour
    # so the parsed rows don't sit in memory indefinitely.
    for k in [k for k, v in _import_cache.items() if time.time() - v["at"] > 3600]:
        _import_cache.pop(k, None)

    match_fields = {"orgs": [("ref_id", "Reference ID"), ("reg_number", "Charity number"),
                             ("name", "Company name"), ("email", "Email 1"), ("postcode", "Postcode")],
                    "opps": [("ref_id", "Reference ID")]}[kind]
    return jsonify({"ok": True, "token": token, "headers": headers,
                    "total_rows": len(rows), "sample": rows[:5],
                    "fields": [{"key": k, "label": l, "required": rq} for k, l, rq in CRM_IMPORT_FIELDS[kind]],
                    "match_fields": [{"key": k, "label": l} for k, l in match_fields],
                    "mapping": _import_guess(headers, kind)})

@app.route("/api/crm/import/commit", methods=["POST"])
def api_crm_import_commit():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    token = str(d.get("token", ""))
    job = _import_cache.get(token)
    if not job:
        return jsonify({"ok": False, "error": "That upload has expired — please upload the file again."}), 400
    if job["user"] != current_user():
        return jsonify({"ok": False, "error": "That upload belongs to another user"}), 403

    mapping = d.get("mapping") or {}
    kind = job["kind"]
    dedupe = bool(d.get("dedupe", True))
    # Only columns that are actually mapped can be matched on, and only fields
    # that uniquely identify a record are offered.
    _allowed_match = {"orgs": ["ref_id", "reg_number", "name", "email", "postcode"],
                      "opps": ["ref_id"]}[kind]
    match_on = [k for k in (d.get("match_on") or []) if k in _allowed_match and mapping.get(k) not in (None, "", -1)]
    if dedupe and not match_on:
        # Sensible default in the order most likely to be reliable.
        match_on = [k for k in ("ref_id", "reg_number", "name") if mapping.get(k) not in (None, "", -1)]
    dry_run = bool(d.get("dry_run"))
    fields = CRM_IMPORT_FIELDS[kind]
    required = [k for k, _l, rq in fields if rq]
    for rq in required:
        if mapping.get(rq) in (None, "", -1):
            label = next(l for k, l, _ in fields if k == rq)
            return jsonify({"ok": False, "error": f"“{label}” must be mapped to a column"}), 400
    if kind == "opps":
        # Without one of these, no row could ever find its organisation — worth
        # saying so before running rather than reporting every row as failed.
        if all(mapping.get(k) in (None, "", -1) for k in ("org_ref_id", "org_reg_number", "org_name")):
            return jsonify({"ok": False, "error":
                            "Map at least one column that identifies the company: "
                            "Company reference ID, Company charity number, or Company name."}), 400

    def cell(row, key):
        idx = mapping.get(key)
        if idx in (None, "", -1): return ""
        try: return str(row[int(idx)]).strip()
        except Exception: return ""

    created = updated = skipped = 0
    errors = []
    for n, row in enumerate(job["rows"], start=2):     # row 1 is the header
        try:
            if kind == "orgs":
                name = cell(row, "name")
                if not name:
                    skipped += 1; continue
                reg = re.sub(r"[^0-9]", "", cell(row, "reg_number"))
                # Which column identifies an existing record is the importer's
                # choice, not a fixed rule: a Maximizer export is keyed on its
                # own ID, a Charity Commission list on the charity number, and
                # a hand-built spreadsheet may only have names. Guessing wrong
                # either creates duplicates or overwrites the wrong record.
                existing = None
                if dedupe:
                    for key in match_on:
                        val = cell(row, key)
                        if key == "reg_number":
                            val = re.sub(r"[^0-9]", "", val)
                        if not val:
                            continue
                        if key == "name":
                            r = db_query("SELECT id FROM crm_orgs WHERE LOWER(TRIM(name))=?", (val.strip().lower(),))
                        else:
                            r = db_query(f"SELECT id FROM crm_orgs WHERE {key}=?", (val,))
                        if r:
                            existing = r[0][0]
                            break
                owner = cell(row, "owner") or "9M"
                if owner not in CRM_OWNERS: owner = "9M"
                vals = {k: cell(row, k) for k, _l, _r in fields}
                vals["name"] = _crm_proper_name(name) if name.isupper() else name
                vals["owner"] = owner
                vals["reg_number"] = reg
                if dry_run:
                    updated += 1 if existing else 0
                    created += 0 if existing else 1
                    continue
                if existing:
                    # Only fill blanks on an existing record — an import should
                    # never quietly overwrite something already checked by hand.
                    sets, params = [], []
                    for k, _l, _r in fields:
                        if k in ("name", "owner") or not vals.get(k): continue
                        sets.append(f"{k}=COALESCE(NULLIF({k},''), ?)")
                        params.append(vals[k])
                    if sets:
                        db_exec(f"UPDATE crm_orgs SET {', '.join(sets)}, updated_at=? WHERE id=?",
                                tuple(params) + (_crm_now(), existing))
                    updated += 1
                else:
                    cols = [k for k, _l, _r in fields]
                    marks = ",".join("?" * (len(cols) + 4))
                    db_exec(f"INSERT INTO crm_orgs({','.join(cols)}, ref_id, is_charity, created_by, created_at) "
                            f"VALUES({marks})",
                            tuple(vals[k] for k in cols) + (_crm_new_ref("crm_orgs"), 1 if reg else 0,
                                                            current_user(), _crm_now()))
                    created += 1
            else:
                title = cell(row, "title")
                if not title:
                    skipped += 1; continue
                # The parent organisation can be identified by reference ID,
                # charity number or name — whichever the spreadsheet actually
                # carries. Reference and charity number are tried first because
                # they're unambiguous; names are not.
                org_ref = cell(row, "org_ref_id")
                org_reg = re.sub(r"[^0-9]", "", cell(row, "org_reg_number"))
                org_name = cell(row, "org_name")
                r = None
                if org_ref:
                    r = db_query("SELECT id FROM crm_orgs WHERE ref_id=?", (org_ref,))
                if not r and org_reg:
                    r = db_query("SELECT id FROM crm_orgs WHERE reg_number=?", (org_reg,))
                if not r and org_name:
                    r = db_query("SELECT id FROM crm_orgs WHERE LOWER(TRIM(name))=?", (org_name.strip().lower(),))
                if not r:
                    ident = org_ref or org_reg or org_name or "(no identifier given)"
                    errors.append(f"Row {n}: no matching organisation for “{ident}”")
                    skipped += 1; continue
                if dry_run:
                    created += 1; continue
                try: value = float(re.sub(r"[^0-9.\-]", "", cell(row, "value")) or 0)
                except Exception: value = 0.0
                try: prob = max(0, min(100, int(float(re.sub(r"[^0-9.\-]", "", cell(row, "probability")) or 0))))
                except Exception: prob = 0
                owner = cell(row, "owner") or "9M"
                if owner not in CRM_OWNERS: owner = "9M"
                db_exec("INSERT INTO crm_opportunities(org_id, title, owner, stage, value, probability, "
                        "expected_close, source, notes, status, ref_id, created_by, created_at, updated_at) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (r[0][0], title, owner, cell(row, "stage") or "Lead", value, prob,
                         cell(row, "expected_close")[:10], cell(row, "source"), cell(row, "notes"),
                         "Created", _crm_new_ref("crm_opportunities"), current_user(), _crm_now(), _crm_now()))
                created += 1
        except Exception as e:
            errors.append(f"Row {n}: {str(e)[:110]}")
            skipped += 1
        if len(errors) > 40:
            errors.append("… further errors not listed")
            break

    if not dry_run:
        _import_cache.pop(token, None)
    return jsonify({"ok": True, "created": created, "updated": updated, "skipped": skipped,
                    "errors": errors, "dry_run": dry_run})

@app.route("/api/crm/processes", methods=["GET"])
def api_crm_processes():
    """Sales processes with their stages. Seeds a default on first use so
    opportunities always have a pipeline to sit in."""
    if not db_query("SELECT 1 FROM crm_processes LIMIT 1"):
        db_exec("INSERT INTO crm_processes(name, owner, is_default, created_by, created_at) "
                "VALUES(?,?,?,?,?)", ("Standard Sales Process", "9M", 1, current_user() or "", _crm_now()))
        r = db_query("SELECT id FROM crm_processes ORDER BY id DESC LIMIT 1")
        if r:
            pid = r[0][0]
            for i, (nm, prob) in enumerate([("Lead", 10), ("Qualified", 25), ("Proposal", 50),
                                            ("Negotiation", 75), ("Won", 100), ("Lost", 0)]):
                db_exec("INSERT INTO crm_process_stages(process_id, name, probability, position) "
                        "VALUES(?,?,?,?)", (pid, nm, prob, i))
    procs = []
    for r in (db_query("SELECT id, name, owner, is_default FROM crm_processes ORDER BY id") or []):
        stages = [{"id": st[0], "name": st[1], "probability": st[2] or 0, "position": st[3] or 0}
                  for st in (db_query("SELECT id, name, probability, position FROM crm_process_stages "
                                      "WHERE process_id=? ORDER BY position", (r[0],)) or [])]
        procs.append({"id": r[0], "name": r[1], "owner": r[2] or "9M",
                      "is_default": bool(r[3]), "stages": stages})
    return jsonify({"ok": True, "processes": procs, "owners": CRM_OWNERS})

@app.route("/api/crm/process", methods=["POST"])
def api_crm_process_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    act = str(d.get("action", "")).strip()
    pid = d.get("id")

    if act == "delete":
        used = db_query("SELECT COUNT(*) FROM crm_opportunities WHERE process_id=?", (int(pid or 0),))
        if used and used[0][0]:
            return jsonify({"ok": False, "error":
                            f"{used[0][0]} opportunity(ies) still use this process. Move them first."}), 400
        db_exec("DELETE FROM crm_process_stages WHERE process_id=?", (int(pid or 0),))
        db_exec("DELETE FROM crm_processes WHERE id=?", (int(pid or 0),))
        return jsonify({"ok": True})

    if act == "set_default":
        db_exec("UPDATE crm_processes SET is_default=0")
        db_exec("UPDATE crm_processes SET is_default=1 WHERE id=?", (int(pid or 0),))
        return jsonify({"ok": True})

    name = str(d.get("name", "")).strip()[:80]
    if not name:
        return jsonify({"ok": False, "error": "Give the process a name"}), 400
    owner = str(d.get("owner", "9M")).strip()
    if owner not in CRM_OWNERS: owner = "9M"
    stages = d.get("stages") or []
    if not stages:
        return jsonify({"ok": False, "error": "A process needs at least one stage"}), 400
    clean = []
    for i, st in enumerate(stages):
        nm = str((st or {}).get("name", "")).strip()[:60]
        if not nm: continue
        try: prob = max(0, min(100, int((st or {}).get("probability") or 0)))
        except Exception: prob = 0
        clean.append((nm, prob, i))
    if not clean:
        return jsonify({"ok": False, "error": "Every stage needs a name"}), 400

    if pid:
        db_exec("UPDATE crm_processes SET name=?, owner=? WHERE id=?", (name, owner, int(pid)))
        db_exec("DELETE FROM crm_process_stages WHERE process_id=?", (int(pid),))
        target = int(pid)
    else:
        db_exec("INSERT INTO crm_processes(name, owner, is_default, created_by, created_at) "
                "VALUES(?,?,?,?,?)", (name, owner, 0, current_user(), _crm_now()))
        r = db_query("SELECT id FROM crm_processes ORDER BY id DESC LIMIT 1")
        target = r[0][0] if r else 0
    for nm, prob, pos in clean:
        db_exec("INSERT INTO crm_process_stages(process_id, name, probability, position) VALUES(?,?,?,?)",
                (target, nm, prob, pos))
    return jsonify({"ok": True, "id": target})

@app.route("/api/crm/forecast", methods=["GET"])
def api_crm_forecast():
    """Revenue forecast by process and stage. The weighted figure uses the
    stage's probability from its process, which is the point of defining
    processes at all."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    owner = (request.args.get("owner") or "").strip()
    sql = ("SELECT o.id, o.title, o.stage, o.value, o.probability, o.expected_close, o.process_id, "
           "g.name FROM crm_opportunities o LEFT JOIN crm_orgs g ON g.id=o.org_id "
           "WHERE o." + CRM_OPEN_STATUS_SQL)
    params = []
    if owner in CRM_OWNERS:
        sql += " AND (o.owner=? OR o.owner='Both')"
        params.append(owner)
    rows = db_query(sql, tuple(params)) or []
    stage_prob = {}
    for r in (db_query("SELECT process_id, name, probability FROM crm_process_stages") or []):
        stage_prob[(r[0], r[1])] = r[2] or 0
    out, total, weighted = [], 0.0, 0.0
    by_stage = {}
    for r in rows:
        val = r[3] or 0
        # The stage's own probability wins when the opportunity belongs to a
        # process; the per-opportunity figure is the fallback.
        prob = stage_prob.get((r[6], r[2]))
        if prob is None: prob = r[4] or 0
        total += val
        weighted += val * (prob / 100.0)
        d = by_stage.setdefault(r[2] or "(no stage)", {"count": 0, "value": 0.0, "weighted": 0.0, "probability": prob})
        d["count"] += 1; d["value"] += val; d["weighted"] += val * (prob / 100.0)
        out.append({"id": r[0], "title": r[1], "stage": r[2], "value": val,
                    "probability": prob, "expected_close": r[5] or "", "org_name": r[7] or ""})
    return jsonify({"ok": True, "total_value": round(total, 2), "weighted_value": round(weighted, 2),
                    "by_stage": [{"stage": k, **{kk: (round(vv, 2) if isinstance(vv, float) else vv)
                                                 for kk, vv in v.items()}} for k, v in by_stage.items()],
                    "opportunities": out})

@app.route("/api/crm/bulk", methods=["POST"])
def api_crm_bulk():
    """Bulk actions from the Edit menu on ticked rows."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    action = str(d.get("action", "")).strip()
    try:
        ids = [int(i) for i in (d.get("ids") or [])]
    except Exception:
        return jsonify({"ok": False, "error": "Bad selection"}), 400
    if not ids:
        return jsonify({"ok": False, "error": "Nothing selected"}), 400
    # Bounded so a runaway selection can't lock the single worker.
    ids = ids[:500]
    marks = ",".join("?" * len(ids))

    if action == "delete":
        db_exec(f"DELETE FROM crm_contacts WHERE org_id IN ({marks})", tuple(ids))
        db_exec(f"DELETE FROM crm_opportunities WHERE org_id IN ({marks})", tuple(ids))
        db_exec(f"DELETE FROM crm_notes WHERE entity_type='org' AND entity_id IN ({marks})", tuple(ids))
        db_exec(f"DELETE FROM crm_orgs WHERE id IN ({marks})", tuple(ids))
        return jsonify({"ok": True, "deleted": len(ids)})

    if action == "set_owner":
        owner = str(d.get("owner", "")).strip()
        if owner not in CRM_OWNERS:
            return jsonify({"ok": False, "error": f"Owner must be one of: {', '.join(CRM_OWNERS)}"}), 400
        db_exec(f"UPDATE crm_orgs SET owner=?, updated_at=? WHERE id IN ({marks})",
                (owner, _crm_now()) + tuple(ids))
        return jsonify({"ok": True, "updated": len(ids)})

    if action == "combine":
        if len(ids) < 2:
            return jsonify({"ok": False, "error": "Select at least two records to combine"}), 400
        rows = db_query(f"SELECT id FROM crm_orgs WHERE id IN ({marks}) ORDER BY id", tuple(ids))
        if not rows or len(rows) < 2:
            return jsonify({"ok": False, "error": "Could not find those records"}), 400
        keep = rows[0][0]                       # oldest id = the original
        losers = [r[0] for r in rows[1:]]
        lmarks = ",".join("?" * len(losers))

        # Fill blanks on the kept record from the others, so merging adds
        # information rather than discarding it. Existing values always win.
        fields = ["reg_number", "suffix", "org_type", "phone", "phone2", "phone3", "email", "email2",
                  "email3", "website", "main_contact", "address", "address2", "city", "county",
                  "postcode", "country", "cc_what", "cc_who", "cc_how", "cc_policies", "source"]
        cur = db_query(f"SELECT {','.join(fields)} FROM crm_orgs WHERE id=?", (keep,))
        others = db_query(f"SELECT {','.join(fields)} FROM crm_orgs WHERE id IN ({lmarks})", tuple(losers)) or []
        if cur:
            merged = list(cur[0])
            for row in others:
                for i, v in enumerate(row):
                    if (merged[i] is None or str(merged[i]).strip() == "") and v not in (None, ""):
                        merged[i] = v
            setc = ", ".join(f"{f}=?" for f in fields)
            db_exec(f"UPDATE crm_orgs SET {setc}, updated_at=? WHERE id=?",
                    tuple(merged) + (_crm_now(), keep))

        # Move children across, then append a note recording what happened —
        # a silent merge is impossible to audit afterwards.
        names = [r[0] for r in (db_query(f"SELECT name FROM crm_orgs WHERE id IN ({lmarks})", tuple(losers)) or [])]
        db_exec(f"UPDATE crm_contacts SET org_id=? WHERE org_id IN ({lmarks})", (keep,) + tuple(losers))
        db_exec(f"UPDATE crm_opportunities SET org_id=? WHERE org_id IN ({lmarks})", (keep,) + tuple(losers))
        db_exec(f"UPDATE crm_notes SET entity_id=? WHERE entity_type='org' AND entity_id IN ({lmarks})",
                (keep,) + tuple(losers))
        db_exec(f"DELETE FROM crm_orgs WHERE id IN ({lmarks})", tuple(losers))
        u = _auth_get_user(current_user())
        db_exec("INSERT INTO crm_notes(entity_type, entity_id, body, author, created_at) VALUES(?,?,?,?,?)",
                ("org", keep, "Combined " + str(len(losers)) + " record(s) into this one: " +
                 ", ".join(n for n in names if n), _auth_caller_name(u) or current_user(), _crm_now()))
        return jsonify({"ok": True, "kept_id": keep, "merged": len(losers)})

    return jsonify({"ok": False, "error": "Unknown action"}), 400

@app.route("/api/crm/search_notes", methods=["GET"])
def api_crm_search_notes():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    q = (request.args.get("q") or "").strip().lower()
    if not q:
        return jsonify({"ok": True, "results": []})
    rows = db_query("SELECT n.id, n.body, n.author, n.created_at, n.entity_id, g.name "
                    "FROM crm_notes n LEFT JOIN crm_orgs g ON g.id = n.entity_id "
                    "WHERE n.entity_type='org' AND LOWER(n.body) LIKE ? ESCAPE '\\' "
                    "ORDER BY n.id DESC LIMIT 100", (_crm_like(q),)) or []
    return jsonify({"ok": True, "results": [
        {"id": r[0], "body": r[1] or "", "author": r[2] or "", "created_at": r[3] or "",
         "org_id": r[4], "org_name": r[5] or ""} for r in rows]})

@app.route("/api/crm/duplicates", methods=["GET"])
def api_crm_duplicates():
    """Likely duplicates, by charity number or by identical name. Both are
    strong signals; fuzzy name matching would throw up too many false
    positives to be useful without a review step."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    groups = []
    for reason, sql in (
        ("the same charity number",
         "SELECT reg_number FROM crm_orgs WHERE reg_number IS NOT NULL AND TRIM(reg_number) <> '' "
         "GROUP BY reg_number HAVING COUNT(*) > 1"),
        ("the same name",
         "SELECT LOWER(TRIM(name)) FROM crm_orgs GROUP BY LOWER(TRIM(name)) HAVING COUNT(*) > 1"),
    ):
        for row in (db_query(sql) or []):
            key = row[0]
            if reason.endswith("number"):
                orgs = db_query("SELECT id, name, reg_number FROM crm_orgs WHERE reg_number=?", (key,))
            else:
                orgs = db_query("SELECT id, name, reg_number FROM crm_orgs WHERE LOWER(TRIM(name))=?", (key,))
            groups.append({"reason": reason,
                           "orgs": [{"id": o[0], "name": o[1], "reg_number": o[2] or ""} for o in (orgs or [])]})
    return jsonify({"ok": True, "groups": groups})

@app.route("/api/crm/export", methods=["GET"])
def api_crm_export():
    """CSV export of a CRM table. Streams rather than building the whole file
    in memory, and caps rows, so a large address book can't repeat the
    out-of-memory problems seen earlier."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    kind = (request.args.get("kind") or "orgs").strip()
    specs = {
        "orgs": ("crm_orgs",
                 "id,name,owner,reg_number,suffix,org_type,main_contact,phone,phone2,phone3,"
                 "email,email2,email3,website,address,address2,city,county,postcode,country,"
                 "cc_what,cc_who,cc_how,cc_policies,source,notes,created_at"),
        "contacts": ("crm_contacts",
                     "id,org_id,first_name,last_name,job_title,email,phone,mobile,is_primary,notes,created_at"),
        "opps": ("crm_opportunities",
                 "id,org_id,title,owner,stage,value,probability,expected_close,status,source,notes,created_at"),
        "notes": ("crm_notes", "id,entity_type,entity_id,body,author,created_at"),
    }
    if kind not in specs:
        return jsonify({"ok": False, "error": "Unknown export"}), 400
    table, cols = specs[kind]
    ids_param = (request.args.get("ids") or "").strip()
    if ids_param:
        try:
            sel = [int(x) for x in ids_param.split(",") if x.strip()][:500]
        except Exception:
            sel = []
        if sel:
            marks = ",".join("?" * len(sel))
            rows = db_query(f"SELECT {cols} FROM {table} WHERE id IN ({marks}) ORDER BY id", tuple(sel)) or []
        else:
            rows = []
    else:
        rows = db_query(f"SELECT {cols} FROM {table} ORDER BY id LIMIT 20000") or []

    def _gen():
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(cols.split(","))
        yield buf.getvalue(); buf.seek(0); buf.truncate(0)
        for r in rows:
            w.writerow(["" if v is None else v for v in r])
            yield buf.getvalue(); buf.seek(0); buf.truncate(0)

    stamp = datetime.utcnow().strftime("%Y%m%d")
    return Response(stream_with_context(_gen()), mimetype="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="crm_{kind}_{stamp}.csv"'})

@app.route("/api/crm/lookup_charity", methods=["POST"])
def api_crm_lookup_charity():
    """Fetches an organisation's details from the Charity Commission extract by
    registered number (plus optional suffix for a linked charity).

    Scans the bulk file for ONE charity and stops as soon as it's found —
    deliberately not the whole-file load that caused the memory problems
    earlier. The extract is the same source the rest of the app already uses,
    so a CRM record and a prospecting record describe the same organisation."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    reg = re.sub(r"[^0-9]", "", str(d.get("reg_number", "")))
    suffix = re.sub(r"[^0-9]", "", str(d.get("suffix", "")) or "0")
    if not reg:
        return jsonify({"ok": False, "error": "Enter a registered charity number"}), 400

    # Cached per charity: the extract is ~43MB, so re-opening the same record
    # shouldn't pay that cost again.
    _hit = cache_get(f"crm_lookup_{reg}_{suffix}", max_age=1440)
    if _hit is not None:
        existing = db_query("SELECT id FROM crm_orgs WHERE reg_number=? AND COALESCE(suffix,'')=?",
                            (reg, _hit.get("suffix", "")))
        return jsonify({"ok": True, "org": _hit, "cached": True,
                        "existing_id": (existing[0][0] if existing else None)})

    COLS = {"registered_charity_number", "linked_charity_number", "charity_name",
            "charity_contact_web", "charity_contact_phone", "charity_contact_email",
            "charity_contact_address1", "charity_contact_address2", "charity_contact_address3",
            "charity_contact_address4", "charity_contact_address5", "charity_contact_postcode",
            "charity_type", "charity_registration_status"}
    found = None
    try:
        for row in stream_zip_csv(CHARITY_URL, COLS):
            if row.get("registered_charity_number", "").strip() != reg:
                continue
            link = (row.get("linked_charity_number", "") or "0").strip() or "0"
            if link != suffix:
                continue
            found = row
            break        # stop reading as soon as we have it
    except Exception as e:
        return jsonify({"ok": False, "error": f"Could not read the Charity Commission data: {str(e)[:120]}"}), 502

    if not found:
        return jsonify({"ok": False,
                        "error": f"No charity found with number {reg}" +
                                 (f" and suffix {suffix}" if suffix != "0" else "") +
                                 ". Check the number, or enter the details manually."}), 404

    # Address lines 1-3 are the street address; 4 and 5 are town and county in
    # this extract, which is why they map across rather than concatenating.
    a1 = found.get("charity_contact_address1", "").strip()
    a2 = found.get("charity_contact_address2", "").strip()
    a3 = found.get("charity_contact_address3", "").strip()
    town = found.get("charity_contact_address4", "").strip()
    county = found.get("charity_contact_address5", "").strip()
    what, who, how, policies = _crm_charity_extras(reg)
    org = {
        # Stored in proper case rather than the Commission's capitals, which
        # read as shouting once they're in an address book.
        "name": _crm_proper_name(found.get("charity_name", "")),
        "reg_number": reg, "suffix": suffix if suffix != "0" else "",
        "org_type": found.get("charity_type", "").strip(),
        "website": found.get("charity_contact_web", "").strip(),
        "phone": found.get("charity_contact_phone", "").strip(),
        "email": found.get("charity_contact_email", "").strip(),
        "address": a1,
        "address2": ", ".join(x for x in (a2, a3) if x),
        "city": town, "county": county,
        "postcode": found.get("charity_contact_postcode", "").strip(),
        "country": "United Kingdom",
        "is_charity": 1, "source": "Charity Commission",
        "cc_what": what, "cc_who": who, "cc_how": how, "cc_policies": policies,
        "status": found.get("charity_registration_status", "").strip(),
    }
    cache_set(f"crm_lookup_{reg}_{suffix}", org)
    existing = db_query("SELECT id FROM crm_orgs WHERE reg_number=? AND COALESCE(suffix,'')=?",
                        (reg, org["suffix"]))
    return jsonify({"ok": True, "org": org,
                    "existing_id": (existing[0][0] if existing else None)})

# Columns available in each list. Kept server-side so the label, the field it
# reads and its default width live in one place rather than being duplicated
# between the grid, the column picker and the export.
CRM_COLUMNS = {
    # Widths trimmed: the earlier defaults were generous enough that only a few
    # columns fitted on screen, which defeats the point of a dense grid. These
    # fit typical content and can still be dragged wider where needed.
    "orgs": [
        ("name", "Company", 190), ("ref_id", "Reference ID", 105),
        ("owner", "Owner", 62), ("reg_number", "Charity no.", 88),
        ("org_type", "Type", 90), ("main_contact", "Main contact", 115),
        ("phone", "Phone 1", 105), ("phone2", "Phone 2", 105),
        ("email", "Email 1", 150), ("email2", "Email 2", 150),
        ("website", "Website", 130), ("address", "Address 1", 145),
        ("address2", "Address 2", 120), ("city", "City / Town", 100),
        ("county", "County", 95), ("postcode", "Postcode", 80),
        ("country", "Country", 90), ("cc_what", "What it does", 150),
        ("cc_who", "Who it helps", 150), ("cc_how", "How it helps", 150),
        ("source", "Source", 95), ("contacts", "Contacts", 68),
        ("open_opps", "Open opps", 76), ("created_at", "Created", 105),
        ("updated_at", "Modified", 105),
    ],
    "opps": [
        ("title", "Opportunity", 180), ("ref_id", "Reference ID", 105),
        ("org_name", "Company", 160), ("stage", "Stage", 95),
        ("value", "Value", 85), ("probability", "Prob.", 58),
        ("weighted", "Weighted", 85), ("expected_close", "Expected close", 105),
        ("owner", "Owner", 62), ("status", "Status", 88),
        ("source", "Source", 95), ("created_at", "Created", 105),
        ("updated_at", "Modified", 105), ("status_changed_at", "Status changed", 110),
    ],
}
CRM_DEFAULT_COLUMNS = {
    "orgs": ["name", "owner", "reg_number", "main_contact", "phone", "city", "contacts", "open_opps"],
    "opps": ["title", "org_name", "stage", "value", "probability", "weighted", "expected_close", "owner"],
}

# Opportunity statuses. "open" is kept as an alias for In progress so records
# created before this list existed still read correctly rather than showing a
# status that isn't in the list.
CRM_OPP_STATUSES = ["Created", "In progress", "Won", "Lost", "Abandoned", "Suspended"]
# A deal still in play: everything except the three states that end it.
CRM_OPEN_STATUS_SQL = "status NOT IN ('Won','Lost','Abandoned')"
CRM_STATUS_ALIASES = {"open": "In progress", "won": "Won", "lost": "Lost"}

def _crm_norm_status(v):
    t = str(v or "").strip()
    if t in CRM_OPP_STATUSES:
        return t
    return CRM_STATUS_ALIASES.get(t.lower(), "In progress")

def _crm_record_status(opp_id, from_status, to_status):
    """Logs a status move. Only called when the value actually changes, so the
    history stays a list of real transitions rather than every save."""
    if _crm_norm_status(from_status) == _crm_norm_status(to_status):
        return
    now = _crm_now()
    db_exec("INSERT INTO crm_status_history(opportunity_id, from_status, to_status, changed_by, changed_at) "
            "VALUES(?,?,?,?,?)",
            (int(opp_id), _crm_norm_status(from_status) if from_status else "",
             _crm_norm_status(to_status), current_user() or "", now))
    db_exec("UPDATE crm_opportunities SET status_changed_at=? WHERE id=?", (now, int(opp_id)))

CRM_UDF_TYPES = ["text", "number", "date", "yesno", "list"]

def _crm_udf_defs(entity_type):
    rows = db_query("SELECT id, key, label, field_type, options_json, position FROM crm_udf_defs "
                    "WHERE entity_type=? ORDER BY position, id", (entity_type,)) or []
    out = []
    for r in rows:
        try: opts = json.loads(r[4] or "[]")
        except Exception: opts = []
        out.append({"id": r[0], "key": r[1], "label": r[2], "field_type": r[3] or "text",
                    "options": opts, "position": r[5] or 0})
    return out

def _crm_udf_values(entity_type, entity_id):
    rows = db_query("SELECT udf_key, value FROM crm_udf_values WHERE entity_type=? AND entity_id=?",
                    (entity_type, int(entity_id))) or []
    return {r[0]: (r[1] or "") for r in rows}

def _crm_udf_save(entity_type, entity_id, values):
    """Values arrive keyed by UDF key. Unknown keys are ignored rather than
    stored, so a stale form can't write fields that no longer exist."""
    known = {d["key"] for d in _crm_udf_defs(entity_type)}
    for k, v in (values or {}).items():
        if k not in known:
            continue
        db_exec("DELETE FROM crm_udf_values WHERE entity_type=? AND entity_id=? AND udf_key=?",
                (entity_type, int(entity_id), k))
        if str(v).strip() != "":
            db_exec("INSERT INTO crm_udf_values(entity_type, entity_id, udf_key, value) VALUES(?,?,?,?)",
                    (entity_type, int(entity_id), k, str(v)[:500]))

# Files are held in the database, so the cap matters: Turso's free tier is 5GB
# and every read pulls the whole file over the network. Links have no such
# limit and are the better answer for anything substantial.
CRM_DOC_MAX_BYTES = 2 * 1024 * 1024

def _crm_docs(entity_type, entity_id):
    rows = db_query("SELECT id, kind, title, url, filename, mime, size_bytes, uploaded_by, created_at "
                    "FROM crm_documents WHERE entity_type=? AND entity_id=? ORDER BY id DESC",
                    (entity_type, int(entity_id))) or []
    return [{"id": r[0], "kind": r[1], "title": r[2] or "", "url": r[3] or "",
             "filename": r[4] or "", "mime": r[5] or "", "size_bytes": r[6] or 0,
             "uploaded_by": r[7] or "", "created_at": r[8] or ""} for r in rows]

# ══ Intelligence database import ═══════════════════════════════════════════
# One-off: loads the Sales Generator SQLite file Nick supplied into the second
# Turso database. Run once from Settings, then the file can be removed from the
# repository. Written as an endpoint rather than a script so it runs on the
# server with the credentials already configured, and so it can be re-run if an
# updated file arrives.
INTEL_IMPORT_ORDER = [
    "charities", "feature_definitions", "diagnostic_definitions",
    "problem_library_items", "analysis_runs", "feature_values",
    "diagnostic_results", "score_results", "problem_match_results",
    "service_recommendation_results", "sales_brief_results",
]
INTEL_SOURCE_FILE = "nine_mountains_sales_generator.db"

# Human labels for the score components. The nine Mountains are what Nick's
# brief calls the diagnostic dimensions; the first three are overall measures.
INTEL_COMPONENTS = {
    "operational_health": "Operational health", "sales_opportunity": "Sales opportunity",
    "scan_confidence": "Scan confidence",
    "mountain_service_delivery": "Service Delivery", "mountain_finance": "Finance",
    "mountain_fundraising": "Fundraising", "mountain_it": "IT",
    "mountain_marketing": "Marketing", "mountain_legal": "Legal",
    "mountain_hr": "HR", "mountain_strategic_planning": "Strategic Planning",
    "mountain_ninth": "Ninth Mountain",
}

@app.route("/api/intel/charities", methods=["GET"])
def api_intel_charities():
    """Charities with a completed analysis, most recent first. Matched to the
    CRM by charity number so a scan and an address-book record describe the
    same organisation."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not intel_available():
        return jsonify({"ok": True, "charities": [], "configured": False})
    q = (request.args.get("q") or "").strip().lower()
    rows = intel_query(
        "SELECT ch.id, ch.charity_number, ch.charity_name, ch.website_url, "
        "MAX(a.id), MAX(a.completed_at), COUNT(a.id) "
        "FROM charities ch LEFT JOIN analysis_runs a ON a.charity_id = ch.id "
        "GROUP BY ch.id ORDER BY MAX(a.completed_at) DESC") or []
    out = []
    for r in rows:
        if q and q not in str(r[2] or "").lower() and q not in str(r[1] or ""):
            continue
        out.append({"id": r[0], "charity_number": r[1] or "", "charity_name": r[2] or "",
                    "website": r[3] or "", "latest_run_id": r[4], "last_run": r[5] or "",
                    "run_count": r[6] or 0})
    # Which of these already exist in the CRM — the join that makes the two
    # halves of the platform one system rather than two.
    regs = [c["charity_number"] for c in out if c["charity_number"]]
    known = {}
    if regs:
        marks = ",".join("?" * len(regs))
        for r in (db_query(f"SELECT reg_number, id, name FROM crm_orgs WHERE reg_number IN ({marks})",
                           tuple(regs)) or []):
            known[str(r[0])] = {"id": r[1], "name": r[2]}
    for c in out:
        c["crm"] = known.get(c["charity_number"])
    return jsonify({"ok": True, "charities": out, "configured": True})

def sales_gen_available():
    return bool(SALES_GEN_URL and SALES_GEN_TOKEN)

def _sg_call(method, path, json_body=None, timeout=75):
    """Calls Nick's Sales Generator service. A generous timeout is deliberate:
    creating an analysis run is synchronous on that end — it fetches the
    charity's website, calls the Charity Commission API and reads the accounts
    PDF before it responds — so a short timeout would abort a request that was
    genuinely still working, not stuck."""
    if not sales_gen_available():
        return False, "The Sales Generator service isn't configured (SALES_GENERATOR_URL / SALES_GENERATOR_TOKEN)."
    url = f"{SALES_GEN_URL}{path}"
    try:
        r = requests.request(method, url, json=json_body, timeout=timeout,
                             auth=(SALES_GEN_USERNAME, SALES_GEN_TOKEN))
        ctype = r.headers.get("content-type", "")
        # Full detail goes to THIS server's own log — 200 characters shown in
        # the browser is rarely enough to actually diagnose a problem, and
        # printing here costs nothing.
        print(f"[sales-gen] {method} {path} -> {r.status_code} ({ctype}) "
              f"len={len(r.content)}\n{r.text[:1500]}")
        if r.status_code >= 400:
            body_lower = r.text[:2000].lower()
            # This exact failure has recurred verbatim, always because
            # SALES_GENERATOR_URL pointed at the GitHub repo instead of the
            # deployed Render service. Named explicitly rather than left as a
            # generic "non-JSON" message, since that's the one fact that
            # settles it without digging through Render's tabs.
            if "github" in body_lower and "json" not in ctype:
                return False, (f"SALES_GENERATOR_URL is set to {SALES_GEN_URL} — that's a GitHub address, "
                               f"not the deployed Sales Generator service. Render's service URL looks like "
                               f"https://nine-mountains-sales-generator.onrender.com (check the exact one on "
                               f"that service's own page) and needs to replace this value, followed by a "
                               f"redeploy of the MAIN platform (not the Sales Generator).")
            if "json" in ctype:
                try: detail = r.json().get("detail", r.text[:300])
                except Exception: detail = r.text[:300]
            else:
                detail = (f"non-JSON response (content-type: {ctype or 'none'}) — "
                          f"this usually means the request didn't reach the Sales Generator "
                          f"application itself. First 300 characters: {r.text[:300]}")
            return False, f"Sales Generator returned {r.status_code} calling {url} — {detail}"
        return True, r.json()
    except requests.exceptions.Timeout:
        return False, f"The Sales Generator didn't respond in time calling {url}. It may still be working — try again shortly."
    except requests.exceptions.ConnectionError as e:
        return False, f"Could not reach the Sales Generator service at {url}. Check the URL is correct and the service is running. ({str(e)[:150]})"
    except Exception as e:
        return False, f"Sales Generator call failed ({url}): {str(e)[:150]}"

def _sg_conf_label(c):
    """Confidence arrives as a float (0-1) from the intelligence database but
    as a text band ('High'/'Moderate'/'Low') from the live service — the two
    endpoints genuinely return different shapes for the same idea. Normalised
    here so the frontend can format one thing consistently rather than needing
    to know which source it came from."""
    if c is None:
        return None
    if isinstance(c, str):
        return c
    try:
        n = float(c)
        return "High" if n >= 0.8 else "Moderate" if n >= 0.55 else "Low"
    except Exception:
        return str(c)

def _sg_normalize_live_result(run_id, results, diagnostics, matches):
    """Reshapes the live service's response into exactly the JSON shape
    /api/intel/run/<id> already returns, so the existing, already-tested
    mountain-card rendering can display a live analysis without any new
    frontend code for the common path."""
    charity = results.get("charity") or {}
    overall = results.get("overall") or {}
    brief = results.get("sales_brief") or {}
    run = {
        "id": run_id, "charity_id": None, "status": "complete",
        "outcome": overall.get("run_outcome_status") or "complete",
        "priority": overall.get("priority_recommendation") or "",
        "started_at": "", "completed_at": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        "charity_name": charity.get("name") or "", "charity_number": charity.get("charity_number") or "",
        "website": charity.get("website_url") or "",
        "brief": {
            "headline": brief.get("headline_summary") or "",
            # The live endpoint doesn't return a separate "likely issues"
            # paragraph the way the imported database does — top_issues is the
            # closest equivalent, so it's joined into the same field.
            "issues": "\n".join(results.get("top_issues") or []),
            "opener": brief.get("recommended_opener") or "",
            "cautions": brief.get("cautions") or "",
            "confidence": _sg_conf_label(overall.get("scan_confidence")),
        },
    }
    scores = [{"code": s.get("component_code"), "label": INTEL_COMPONENTS.get(s.get("component_code"), s.get("component_code")),
              "value": s.get("score"), "rag": s.get("rag") or "",
              "confidence": _sg_conf_label(s.get("confidence")), "confidence_is_band": True,
              "summary": s.get("summary") or "",
              "is_mountain": str(s.get("component_code") or "").startswith("mountain_")}
             for s in results.get("score_components") or []]
    diags = [{"code": d.get("diagnostic_code") or "", "name": d.get("name") or "",
             "category": d.get("category") or "", "severity": d.get("severity"),
             "confidence": _sg_conf_label(d.get("confidence")), "confidence_is_band": True,
             "summary": d.get("summary") or "", "headline": False}
            for d in (diagnostics.get("diagnostics") or []) if d.get("triggered")]
    problems = [{"code": m.get("problem_code") or "", "title": m.get("problem_title") or "",
                "area": m.get("service_area") or "", "score": m.get("match_score"),
                "confidence": _sg_conf_label(m.get("confidence")), "confidence_is_band": True,
                "explanation": m.get("match_explanation") or ""}
               for m in (matches.get("problem_matches") or [])]
    services = [{"area": s, "score": None, "rationale": "", "confidence": None}
                for s in (results.get("top_services") or [])]
    return {"ok": True, "run": run, "scores": scores, "diagnostics": diags,
            "problems": problems, "services": services, "history": [], "live": True}

@app.route("/api/control_panel/status", methods=["GET"])
def api_control_panel_status():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    return jsonify({"ok": True, "configured": bool(CONTROL_PANEL_URL), "url": CONTROL_PANEL_URL or None,
                    "is_admin": current_user_is_admin()})

@app.route("/api/control_panel/set_quarterly_target", methods=["POST"])
def api_control_panel_set_quarterly_target():
    """Broker for Control Panel's admin-only quarterly-target write. Control
    Panel never sees CONTROL_PANEL_ADMIN_CODE — this checks the platform's
    own session-based admin status and, only if that's genuinely true, makes
    the authenticated call to Control Panel itself using a secret this
    endpoint alone holds. The result is that "admin in the platform" is what
    actually grants the ability to change this, not a code typed into
    Control Panel's own, now-bypassed login."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only."}), 403
    if not CONTROL_PANEL_URL or not CONTROL_PANEL_ADMIN_CODE:
        return jsonify({"ok": False, "error":
                        "CONTROL_PANEL_ADMIN_CODE isn't set on this platform's Render service."}), 400
    try:
        value = float((request.json or {}).get("value"))
    except Exception:
        return jsonify({"ok": False, "error": "Enter a number."}), 400
    try:
        r = requests.post(f"{CONTROL_PANEL_URL}/admin/set_quarterly_target",
                          json={"value": value, "admin_code": CONTROL_PANEL_ADMIN_CODE}, timeout=20)
        if r.status_code != 200:
            try: detail = r.json().get("detail", r.text[:200])
            except Exception: detail = r.text[:200]
            return jsonify({"ok": False, "error": f"Control Panel returned {r.status_code}: {detail}"}), 502
        return jsonify(r.json())
    except Exception as e:
        return jsonify({"ok": False, "error": f"Could not reach Control Panel: {str(e)[:150]}"}), 502

@app.route("/api/intel/live_status", methods=["GET"])
def api_sg_live_status():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    # The configured URL is shown outright (never the token) so a mistake like
    # a GitHub link sitting in SALES_GENERATOR_URL is visible at a glance,
    # rather than needing a failed scan and a log dive to notice.
    return jsonify({"ok": True, "configured": sales_gen_available(),
                    "configured_url": SALES_GEN_URL or None})

@app.route("/api/intel/save_live_run", methods=["POST"])
def api_sg_save_live_run():
    """Persists a live analysis into the intelligence database, so it survives
    past the browser tab that ran it.

    Worth being explicit about what this is and isn't: it archives a result
    the Sales Generator already computed and returned — the same write an
    import would make, just for one run instead of a whole file — rather than
    computing anything itself. There is exactly one source of truth for a
    score (the Sales Generator); this only decides how long a copy of its
    output is kept.

    Necessary because the Sales Generator's own database is a local file on
    Render, wiped on every redeploy of that service. Without this, a fresh
    analysis exists only until the browser tab closes."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not intel_available():
        return jsonify({"ok": False, "error": "The intelligence database isn't configured, so there's nowhere to save this to."}), 400
    d = request.json or {}
    run = d.get("run") or {}
    reg = re.sub(r"[^0-9]", "", str(run.get("charity_number", "")))
    name = str(run.get("charity_name", "")).strip()
    if not reg or not name:
        return jsonify({"ok": False, "error": "Missing charity details — nothing to save."}), 400

    # Reuse the charity row if one already exists (matched by number, the same
    # key used everywhere else this project joins the two sides together),
    # rather than creating a duplicate on a second analysis of the same charity.
    existing = intel_query("SELECT id FROM charities WHERE charity_number=?", (reg,))
    if existing:
        cid = existing[0][0]
    else:
        intel_exec("INSERT INTO charities(charity_number, charity_name, website_url) VALUES(?,?,?)",
                   (reg, name, str(run.get("website", ""))[:300]))
        r2 = intel_query("SELECT id FROM charities WHERE charity_number=?", (reg,))
        if not r2:
            return jsonify({"ok": False, "error": "Could not create a charity record to save against."}), 502
        cid = r2[0][0]

    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    u = _auth_get_user(current_user())
    intel_exec("INSERT INTO analysis_runs(charity_id, requested_by, run_status, run_outcome_status, "
              "priority_recommendation, started_at, completed_at) VALUES(?,?,?,?,?,?,?)",
              (cid, _auth_caller_name(u) or current_user(), "complete",
               str(run.get("outcome", "")), str(run.get("priority", "")),
               str(run.get("completed_at") or now), str(run.get("completed_at") or now)))
    r3 = intel_query("SELECT id FROM analysis_runs WHERE charity_id=? ORDER BY id DESC LIMIT 1", (cid,))
    if not r3:
        return jsonify({"ok": False, "error": "The analysis record could not be created."}), 502
    run_id = r3[0][0]

    for s in (d.get("scores") or []):
        intel_exec("INSERT INTO score_results(analysis_run_id, component_code, score_value, rag, confidence, summary) "
                  "VALUES(?,?,?,?,?,?)",
                  (run_id, s.get("code"), s.get("value"), s.get("rag"), s.get("confidence"), s.get("summary")))

    for diag in (d.get("diagnostics") or []):
        code = str(diag.get("code") or "")
        drow = intel_query("SELECT id FROM diagnostic_definitions WHERE diagnostic_code=?", (code,)) if code else None
        if drow:
            did = drow[0][0]
        else:
            intel_exec("INSERT INTO diagnostic_definitions(diagnostic_code, diagnostic_name, category, headline_flag) "
                      "VALUES(?,?,?,?)",
                      (code, diag.get("name", ""), diag.get("category", ""), 1 if diag.get("headline") else 0))
            d2 = intel_query("SELECT id FROM diagnostic_definitions WHERE diagnostic_code=?", (code,))
            did = d2[0][0] if d2 else None
        if did:
            intel_exec("INSERT INTO diagnostic_results(analysis_run_id, diagnostic_definition_id, triggered, "
                      "severity, confidence, result_summary) VALUES(?,?,?,?,?,?)",
                      (run_id, did, 1, diag.get("severity"), diag.get("confidence"), diag.get("summary")))

    for m in (d.get("problems") or []):
        # A saved problem match without a code (older payload shape) falls
        # back to matching on its title, so it still de-duplicates sensibly.
        code = str(m.get("code") or "") or ("TITLE:" + str(m.get("title", "")))
        prow = intel_query("SELECT id FROM problem_library_items WHERE problem_code=?", (code,))
        if prow:
            pid = prow[0][0]
        else:
            intel_exec("INSERT INTO problem_library_items(problem_code, title, area) VALUES(?,?,?)",
                      (code, m.get("title", ""), m.get("area", "")))
            p2 = intel_query("SELECT id FROM problem_library_items WHERE problem_code=?", (code,))
            pid = p2[0][0] if p2 else None
        if pid:
            intel_exec("INSERT INTO problem_match_results(analysis_run_id, problem_library_item_id, match_score, "
                      "confidence, match_explanation) VALUES(?,?,?,?,?)",
                      (run_id, pid, m.get("score"), m.get("confidence"), m.get("explanation")))

    for sv in (d.get("services") or []):
        intel_exec("INSERT INTO service_recommendation_results(analysis_run_id, service_area, recommendation_score, "
                  "rationale, confidence) VALUES(?,?,?,?,?)",
                  (run_id, sv.get("area"), sv.get("score"), sv.get("rationale"), sv.get("confidence")))

    b = run.get("brief") or {}
    intel_exec("INSERT INTO sales_brief_results(analysis_run_id, headline_summary, likely_issues_summary, "
              "recommended_opener, cautions, confidence) VALUES(?,?,?,?,?,?)",
              (run_id, b.get("headline", ""), b.get("issues", ""), b.get("opener", ""),
               b.get("cautions", ""), b.get("confidence")))

    return jsonify({"ok": True, "run_id": run_id, "charity_id": cid})

@app.route("/api/intel/run_live", methods=["POST"])
def api_sg_run_live():
    """Starts a genuinely new analysis via the live Sales Generator service."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not sales_gen_available():
        return jsonify({"ok": False, "error":
                        "The Sales Generator service isn't configured. Set SALES_GENERATOR_URL and "
                        "SALES_GENERATOR_TOKEN in Render, then redeploy."}), 400
    d = request.json or {}
    number = re.sub(r"[^0-9]", "", str(d.get("charity_number", "")))
    name = str(d.get("charity_name", "")).strip()
    website = str(d.get("website", "")).strip() or None
    if not number or not name:
        return jsonify({"ok": False, "error": "A charity number and name are both needed to start an analysis."}), 400

    u = _auth_get_user(current_user())
    ok, created = _sg_call("POST", "/api/analysis-runs", {
        "charity_number": number, "charity_name": name,
        "website_override": website, "requested_by": _auth_caller_name(u) or current_user(),
    })
    if not ok:
        return jsonify({"ok": False, "error": created}), 502
    run_id = created.get("analysis_run_id")
    if not run_id:
        return jsonify({"ok": False, "error": "The Sales Generator didn't return a run id."}), 502

    ok, results = _sg_call("GET", f"/api/analysis-runs/{run_id}/results")
    if not ok:
        return jsonify({"ok": False, "error": f"Analysis completed but results couldn't be read: {results}"}), 502
    ok2, diagnostics = _sg_call("GET", f"/api/analysis-runs/{run_id}/diagnostics")
    ok3, matches = _sg_call("GET", f"/api/analysis-runs/{run_id}/problem-matches")
    payload = _sg_normalize_live_result(run_id, results,
                                        diagnostics if ok2 else {}, matches if ok3 else {})
    return jsonify(payload)

@app.route("/api/intel/lookup", methods=["POST"])
def api_intel_lookup():
    """Finds an existing analysis by charity number or name.

    The Run analysis button can't start a NEW scan \u2014 that needs the Sales
    Generator service itself. What it can do is find the scan already held for
    that charity, which is what someone typing a number usually wants. When
    there's nothing, the response says so plainly rather than failing."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not intel_available():
        return jsonify({"ok": False, "error": "The intelligence database isn't configured."}), 400
    d = request.json or {}
    number = re.sub(r"[^0-9]", "", str(d.get("charity_number", "")))
    name = str(d.get("charity_name", "")).strip()

    row = None
    if number:
        row = intel_query("SELECT id, charity_name, charity_number FROM charities WHERE charity_number=?",
                          (number,))
    if not row and name:
        row = intel_query("SELECT id, charity_name, charity_number FROM charities "
                          "WHERE LOWER(charity_name)=?", (name.lower(),))
        if not row:
            row = intel_query("SELECT id, charity_name, charity_number FROM charities "
                              "WHERE LOWER(charity_name) LIKE ? LIMIT 1", (f"%{name.lower()}%",))
    if not row:
        return jsonify({"ok": True, "found": False,
                        "message": "No analysis has been run for that charity yet. Starting a new scan "
                                   "needs the Sales Generator service, which isn't connected to this "
                                   "platform yet."})
    cid, cname, cnum = row[0][0], row[0][1], row[0][2]
    runs = intel_query("SELECT id, completed_at, run_status FROM analysis_runs "
                       "WHERE charity_id=? ORDER BY id DESC LIMIT 1", (cid,))
    if not runs:
        return jsonify({"ok": True, "found": False,
                        "message": f"\u201c{cname}\u201d is in the intelligence database but has no completed analysis."})
    return jsonify({"ok": True, "found": True, "run_id": runs[0][0],
                    "charity_name": cname, "charity_number": cnum,
                    "completed_at": runs[0][1] or "", "status": runs[0][2] or ""})

@app.route("/api/intel/run/<int:run_id>", methods=["GET"])
def api_intel_run(run_id):
    """Everything from one analysis run: the sales brief, the Mountain scores,
    what the diagnostics flagged, matched problems and recommended services."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    r = intel_query("SELECT a.id, a.charity_id, a.run_status, a.run_outcome_status, "
                    "a.priority_recommendation, a.started_at, a.completed_at, "
                    "ch.charity_name, ch.charity_number, ch.website_url "
                    "FROM analysis_runs a JOIN charities ch ON ch.id=a.charity_id WHERE a.id=?",
                    (run_id,))
    if not r:
        return jsonify({"ok": False, "error": "That analysis run wasn't found"}), 404
    v = r[0]
    run = {"id": v[0], "charity_id": v[1], "status": v[2] or "", "outcome": v[3] or "",
           "priority": v[4] or "", "started_at": v[5] or "", "completed_at": v[6] or "",
           "charity_name": v[7] or "", "charity_number": v[8] or "", "website": v[9] or ""}

    brief = intel_query("SELECT headline_summary, likely_issues_summary, recommended_opener, "
                        "cautions, confidence FROM sales_brief_results WHERE analysis_run_id=? "
                        "ORDER BY id DESC LIMIT 1", (run_id,))
    run["brief"] = ({"headline": brief[0][0] or "", "issues": brief[0][1] or "",
                     "opener": brief[0][2] or "", "cautions": brief[0][3] or "",
                     "confidence": brief[0][4]} if brief else None)

    scores = [{"code": s[0], "label": INTEL_COMPONENTS.get(s[0], s[0]),
               "value": s[1], "rag": s[2] or "", "confidence": s[3], "summary": s[4] or "",
               "is_mountain": str(s[0]).startswith("mountain_")}
              for s in (intel_query("SELECT component_code, score_value, rag, confidence, summary "
                                    "FROM score_results WHERE analysis_run_id=?", (run_id,)) or [])]

    diags = [{"code": d[0] or "", "name": d[1] or "", "category": d[2] or "",
              "severity": d[3], "confidence": d[4], "summary": d[5] or "",
              "headline": bool(d[6])}
             for d in (intel_query(
                 "SELECT df.diagnostic_code, df.diagnostic_name, df.category, dr.severity, "
                 "dr.confidence, dr.result_summary, df.headline_flag "
                 "FROM diagnostic_results dr JOIN diagnostic_definitions df "
                 "ON df.id = dr.diagnostic_definition_id "
                 "WHERE dr.analysis_run_id=? AND dr.triggered=1 ORDER BY dr.severity DESC",
                 (run_id,)) or [])]

    problems = [{"title": p[0] or "", "area": p[1] or "", "score": p[2],
                 "confidence": p[3], "explanation": p[4] or ""}
                for p in (intel_query(
                    "SELECT pl.title, pl.area, pm.match_score, pm.confidence, pm.match_explanation "
                    "FROM problem_match_results pm JOIN problem_library_items pl "
                    "ON pl.id = pm.problem_library_item_id WHERE pm.analysis_run_id=? "
                    "ORDER BY pm.match_score DESC LIMIT 12", (run_id,)) or [])]

    services = [{"area": s[0] or "", "score": s[1], "rationale": s[2] or "", "confidence": s[3]}
                for s in (intel_query("SELECT service_area, recommendation_score, rationale, confidence "
                                      "FROM service_recommendation_results WHERE analysis_run_id=? "
                                      "ORDER BY recommendation_score DESC", (run_id,)) or [])]

    history = [{"id": h[0], "completed_at": h[1] or "", "status": h[2] or ""}
               for h in (intel_query("SELECT id, completed_at, run_status FROM analysis_runs "
                                     "WHERE charity_id=? ORDER BY id DESC LIMIT 12",
                                     (run["charity_id"],)) or [])]

    # The signal register: every collected feature with its value, grouped by
    # category. This is the evidence behind the scores — without it a score is
    # an assertion, and a caller can't defend it on the phone.
    signals = []
    for f in (intel_query(
            "SELECT fd.feature_key, fd.feature_name, fd.category, fd.value_type, "
            "fv.value_number, fv.value_text, fv.value_bool, fv.confidence "
            "FROM feature_values fv JOIN feature_definitions fd "
            "ON fd.id = fv.feature_definition_id WHERE fv.analysis_run_id=? "
            "ORDER BY fd.category, fd.feature_name", (run_id,)) or []):
        vtype = f[3] or "text"
        if vtype == "boolean":
            val = "" if f[6] is None else ("Yes" if f[6] else "No")
        elif vtype == "number":
            val = "" if f[4] is None else str(f[4])
        else:
            val = f[5] or ""
        signals.append({"key": f[0], "name": f[1] or f[0], "category": f[2] or "other",
                        "type": vtype, "value": val, "confidence": f[7],
                        "present": bool(str(val).strip())})

    crm = db_query("SELECT id, name FROM crm_orgs WHERE reg_number=?", (run["charity_number"],))
    run["crm"] = ({"id": crm[0][0], "name": crm[0][1]} if crm else None)
    # Coverage tells you how much of the picture was actually collected, which
    # is the honest caveat on any of the scores below.
    covered = sum(1 for x in signals if x["present"])
    run["coverage"] = {"collected": covered, "total": len(signals),
                       "percent": round(100.0 * covered / len(signals)) if signals else 0}
    return jsonify({"ok": True, "run": run, "scores": scores, "diagnostics": diags,
                    "problems": problems, "services": services, "history": history,
                    "signals": signals})

@app.route("/api/intel/status", methods=["GET"])
def api_intel_status():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not intel_available():
        return jsonify({"ok": True, "configured": False,
                        "message": "INTEL_DATABASE_URL and INTEL_AUTH_TOKEN aren't set on the server."})
    counts, total = {}, 0
    for t in INTEL_IMPORT_ORDER:
        r = intel_query(f"SELECT COUNT(*) FROM {t}")
        n = (r[0][0] if r else 0)
        counts[t] = n
        total += n
    return jsonify({"ok": True, "configured": True, "counts": counts, "total": total,
                    "source_present": os.path.exists(INTEL_SOURCE_FILE)})

@app.route("/api/intel/import", methods=["POST"])
def api_intel_import():
    """Copies the supplied SQLite file into the intelligence database.

    Rows are inserted in batches and in dependency order (definitions before
    the results that reference them). Existing tables are cleared first, so
    re-running produces the same result rather than doubling the data."""
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only"}), 403
    if not intel_available():
        return jsonify({"ok": False, "error":
                        "The intelligence database isn't configured. Set INTEL_DATABASE_URL and "
                        "INTEL_AUTH_TOKEN in Render, then redeploy."}), 400
    path = (request.json or {}).get("path") or INTEL_SOURCE_FILE
    if not os.path.exists(path):
        return jsonify({"ok": False, "error":
                        f"Can't find {path} in the application folder. Commit the .db file to the "
                        f"repository root and redeploy, then run this again."}), 400

    import sqlite3
    src = sqlite3.connect(path)
    src.row_factory = sqlite3.Row
    client = _new_intel_conn()
    if not client:
        return jsonify({"ok": False, "error": "Could not connect to the intelligence database"}), 502

    report, errors = {}, []
    try:
        for table in INTEL_IMPORT_ORDER:
            try:
                cols = [r[1] for r in src.execute(f"PRAGMA table_info({table})")]
                if not cols:
                    report[table] = "not in source file"
                    continue
                ddl = src.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
                                  (table,)).fetchone()
                if ddl and ddl[0]:
                    try: client.execute(ddl[0])
                    except Exception: pass          # already exists
                try: client.execute(f"DELETE FROM {table}")
                except Exception: pass
                rows = src.execute(f"SELECT {','.join(cols)} FROM {table}").fetchall()
                marks = ",".join("?" * len(cols))
                stmt = f"INSERT INTO {table}({','.join(cols)}) VALUES({marks})"
                # Batched: one statement per row over the network would take
                # minutes for 6,600 feature values and risk a timeout.
                batch, done = [], 0
                for r in rows:
                    batch.append(tuple(r))
                    if len(batch) >= 200:
                        client.batch([(stmt, list(v)) for v in batch]); done += len(batch); batch = []
                if batch:
                    client.batch([(stmt, list(v)) for v in batch]); done += len(batch)
                report[table] = done
            except Exception as e:
                errors.append(f"{table}: {str(e)[:140]}")
                report[table] = "failed"
    finally:
        try: src.close()
        except Exception: pass
        try: client.close()
        except Exception: pass

    return jsonify({"ok": not errors, "imported": report, "errors": errors,
                    "message": ("Import complete." if not errors
                                else "Import finished with problems — see the details.")})

@app.route("/api/crm/documents", methods=["GET"])
def api_crm_documents():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    et = (request.args.get("entity_type") or "org").strip()
    if et not in ("org", "opportunity"):
        return jsonify({"ok": False, "error": "Unknown record type"}), 400
    try: eid = int(request.args.get("entity_id") or 0)
    except Exception: eid = 0
    return jsonify({"ok": True, "documents": _crm_docs(et, eid),
                    "max_bytes": CRM_DOC_MAX_BYTES})

@app.route("/api/crm/document", methods=["POST"])
def api_crm_document_save():
    """Adds a link, or uploads a small file. Multipart when a file is present,
    JSON for a link."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    f = request.files.get("file")
    if f:
        et = (request.form.get("entity_type") or "").strip()
        try: eid = int(request.form.get("entity_id") or 0)
        except Exception: eid = 0
        title = (request.form.get("title") or f.filename or "Document")[:120]
        raw = f.read()
        if len(raw) > CRM_DOC_MAX_BYTES:
            return jsonify({"ok": False, "error":
                            f"That file is {len(raw)//1024}KB. The limit for stored files is "
                            f"{CRM_DOC_MAX_BYTES//1024}KB — for anything larger, put it in SharePoint "
                            f"and add a link instead."}), 400
        if et not in ("org", "opportunity") or not eid:
            return jsonify({"ok": False, "error": "Unknown record"}), 400
        db_exec("INSERT INTO crm_documents(entity_type, entity_id, kind, title, filename, mime, "
                "size_bytes, content_b64, uploaded_by, created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (et, eid, "file", title, f.filename[:160], (f.mimetype or "")[:80], len(raw),
                 _b64.b64encode(raw).decode(), current_user(), _crm_now()))
        return jsonify({"ok": True})

    d = request.json or {}
    if str(d.get("action", "")) == "delete":
        db_exec("DELETE FROM crm_documents WHERE id=?", (int(d.get("id") or 0),))
        return jsonify({"ok": True})
    et = str(d.get("entity_type", "")).strip()
    try: eid = int(d.get("entity_id") or 0)
    except Exception: eid = 0
    if et not in ("org", "opportunity") or not eid:
        return jsonify({"ok": False, "error": "Unknown record"}), 400
    url = str(d.get("url", "")).strip()[:600]
    if not url.lower().startswith(("http://", "https://")):
        return jsonify({"ok": False, "error": "Enter a full link starting with http:// or https://"}), 400
    title = str(d.get("title", "")).strip()[:120] or url.split("/")[-1][:120] or "Document"
    db_exec("INSERT INTO crm_documents(entity_type, entity_id, kind, title, url, uploaded_by, created_at) "
            "VALUES(?,?,?,?,?,?,?)", (et, eid, "link", title, url, current_user(), _crm_now()))
    return jsonify({"ok": True})

@app.route("/api/crm/document/<int:did>/download")
def api_crm_document_download(did):
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    r = db_query("SELECT filename, mime, content_b64 FROM crm_documents WHERE id=? AND kind='file'", (did,))
    if not r:
        return jsonify({"ok": False, "error": "Not found"}), 404
    fn, mime, b64 = r[0]
    try:
        data = _b64.b64decode(b64 or "")
    except Exception:
        return jsonify({"ok": False, "error": "That file could not be read"}), 500
    return Response(data, mimetype=(mime or "application/octet-stream"),
                    headers={"Content-Disposition": f'attachment; filename="{(fn or "document")}"'})

# ── Timeline and audit ─────────────────────────────────────────────────────
@app.route("/api/crm/timeline", methods=["GET"])
def api_crm_timeline():
    """One chronology per record, pulled from the places things actually
    happen — notes, calls, status moves and document additions — rather than a
    separate activity log that would need maintaining in parallel."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    et = (request.args.get("entity_type") or "org").strip()
    try: eid = int(request.args.get("entity_id") or 0)
    except Exception: eid = 0
    items = []
    for n in (db_query("SELECT body, author, created_at FROM crm_notes "
                       "WHERE entity_type=? AND entity_id=? ORDER BY id DESC LIMIT 50", (et, eid)) or []):
        items.append({"type": "Note", "text": (n[0] or "")[:400], "who": n[1] or "", "at": n[2] or ""})
    for dcm in _crm_docs(et, eid):
        items.append({"type": "Document", "text": dcm["title"], "who": dcm["uploaded_by"], "at": dcm["created_at"]})
    if et == "org":
        reg = db_query("SELECT reg_number FROM crm_orgs WHERE id=?", (eid,))
        regno = reg[0][0] if reg and reg[0][0] else ""
        if regno:
            for c in (db_query("SELECT outcome, caller, timestamp, duration_sec FROM call_log "
                               "WHERE reg_number=? ORDER BY id DESC LIMIT 40", (regno,)) or []):
                mins = round((c[3] or 0) / 60.0, 1)
                items.append({"type": "Call", "text": f"{c[0] or 'Call'} ({mins} min)",
                              "who": c[1] or "", "at": utc_to_display_str(c[2], "%Y-%m-%d %H:%M") or ""})
        for o in (db_query("SELECT id, title FROM crm_opportunities WHERE org_id=?", (eid,)) or []):
            for h in (db_query("SELECT from_status, to_status, changed_by, changed_at "
                               "FROM crm_status_history WHERE opportunity_id=? ORDER BY id DESC LIMIT 10",
                               (o[0],)) or []):
                items.append({"type": "Status", "text": f"{o[1]}: {h[0] or 'new'} \u2192 {h[1]}",
                              "who": h[2] or "", "at": h[3] or ""})
    else:
        for h in (db_query("SELECT from_status, to_status, changed_by, changed_at "
                           "FROM crm_status_history WHERE opportunity_id=? ORDER BY id DESC LIMIT 30",
                           (eid,)) or []):
            items.append({"type": "Status", "text": f"{h[0] or 'new'} \u2192 {h[1]}",
                          "who": h[2] or "", "at": h[3] or ""})
    items.sort(key=lambda x: x["at"] or "", reverse=True)
    return jsonify({"ok": True, "items": items[:120]})

@app.route("/api/crm/udfs", methods=["GET"])
def api_crm_udfs():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    et = (request.args.get("entity_type") or "org").strip()
    if et not in ("org", "opportunity", "contact"):
        return jsonify({"ok": False, "error": "Unknown record type"}), 400
    return jsonify({"ok": True, "udfs": _crm_udf_defs(et), "types": CRM_UDF_TYPES})

@app.route("/api/crm/udf", methods=["POST"])
def api_crm_udf_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    et = str(d.get("entity_type", "")).strip()
    if et not in ("org", "opportunity", "contact"):
        return jsonify({"ok": False, "error": "Unknown record type"}), 400
    act = str(d.get("action", "")).strip()

    if act == "delete":
        key = str(d.get("key", "")).strip()
        # The stored values go too — leaving them would mean a field re-created
        # under the same name silently inherited old data.
        db_exec("DELETE FROM crm_udf_values WHERE entity_type=? AND udf_key=?", (et, key))
        db_exec("DELETE FROM crm_udf_defs WHERE entity_type=? AND key=?", (et, key))
        return jsonify({"ok": True})

    label = str(d.get("label", "")).strip()[:60]
    if not label:
        return jsonify({"ok": False, "error": "Give the field a name"}), 400
    ftype = str(d.get("field_type", "text")).strip().lower()
    if ftype not in CRM_UDF_TYPES:
        ftype = "text"
    opts = [str(o).strip()[:60] for o in (d.get("options") or []) if str(o).strip()]
    if ftype == "list" and not opts:
        return jsonify({"ok": False, "error": "A list field needs at least one choice"}), 400

    key = str(d.get("key", "")).strip()
    if not key:
        # Derived from the label so the stored key is readable in an export,
        # with a numeric suffix if that name is taken.
        base = re.sub(r"[^a-z0-9]+", "_", label.lower()).strip("_")[:40] or "field"
        key = base
        n = 2
        while db_query("SELECT 1 FROM crm_udf_defs WHERE entity_type=? AND key=?", (et, key)):
            key = f"{base}_{n}"; n += 1
        pos = db_query("SELECT COALESCE(MAX(position),0)+1 FROM crm_udf_defs WHERE entity_type=?", (et,))
        db_exec("INSERT INTO crm_udf_defs(entity_type, key, label, field_type, options_json, position, "
                "created_by, created_at) VALUES(?,?,?,?,?,?,?,?)",
                (et, key, label, ftype, json.dumps(opts), (pos[0][0] if pos else 0),
                 current_user(), _crm_now()))
    else:
        db_exec("UPDATE crm_udf_defs SET label=?, field_type=?, options_json=? WHERE entity_type=? AND key=?",
                (label, ftype, json.dumps(opts), et, key))
    return jsonify({"ok": True, "key": key})

@app.route("/api/crm/columns", methods=["GET"])
def api_crm_columns():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    kind = (request.args.get("kind") or "orgs").strip()
    if kind not in CRM_COLUMNS:
        return jsonify({"ok": False, "error": "Unknown list"}), 400
    r = db_query("SELECT columns_json FROM crm_column_setup WHERE username=? AND list_kind=?",
                 (current_user(), kind))
    chosen = None
    if r:
        try:
            chosen = json.loads(r[0][0] or "[]")
        except Exception:
            chosen = None
    valid = {k for k, _l, _w in CRM_COLUMNS[kind]}
    # Drop anything no longer offered, so an old saved layout can't leave a
    # column that doesn't exist.
    if chosen:
        chosen = [c for c in chosen if c in valid]
    return jsonify({"ok": True, "kind": kind,
                    "available": [{"key": k, "label": l, "width": w} for k, l, w in CRM_COLUMNS[kind]],
                    "chosen": chosen or CRM_DEFAULT_COLUMNS[kind],
                    "defaults": CRM_DEFAULT_COLUMNS[kind]})

@app.route("/api/crm/columns", methods=["POST"])
def api_crm_columns_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    kind = str(d.get("kind", "orgs")).strip()
    if kind not in CRM_COLUMNS:
        return jsonify({"ok": False, "error": "Unknown list"}), 400
    valid = {k for k, _l, _w in CRM_COLUMNS[kind]}
    cols = [c for c in (d.get("columns") or []) if c in valid]
    if not cols:
        return jsonify({"ok": False, "error": "Choose at least one column"}), 400
    db_exec("DELETE FROM crm_column_setup WHERE username=? AND list_kind=?", (current_user(), kind))
    db_exec("INSERT INTO crm_column_setup(username, list_kind, columns_json, updated_at) VALUES(?,?,?,?)",
            (current_user(), kind, json.dumps(cols), _crm_now()))
    return jsonify({"ok": True})

@app.route("/api/crm/orgs", methods=["GET"])
def api_crm_orgs():
    """Address book list. Search matches name, postcode or charity number so a
    caller can find a record however they happen to remember it."""
    q = (request.args.get("q") or "").strip().lower()
    owner = (request.args.get("owner") or "").strip()
    # Counts come back with the row via sub-selects rather than a query per
    # organisation. Every db_query opens a fresh HTTPS connection to Turso, so
    # the old "one query, then two more per row" pattern meant 1+2N network
    # round trips — slow even for a handful of records, and worse with every
    # row added. This is one round trip regardless of how many rows there are.
    # Every displayable field comes back, since which columns are shown is the
    # user's choice and the grid must be able to render any of them.
    _cols = ["id", "name", "owner", "reg_number", "org_type", "main_contact", "phone", "phone2",
             "email", "email2", "website", "address", "address2", "city", "county", "postcode",
             "country", "cc_what", "cc_who", "cc_how", "source", "created_at", "updated_at", "ref_id"]
    sql = ("SELECT " + ", ".join("o." + c for c in _cols) + ", "
           "(SELECT COUNT(*) FROM crm_contacts c WHERE c.org_id=o.id) AS contact_count, "
           "(SELECT COUNT(*) FROM crm_opportunities p WHERE p.org_id=o.id AND p."
           + CRM_OPEN_STATUS_SQL + ") AS open_opps "
           "FROM crm_orgs o WHERE 1=1")
    params = []
    if owner in CRM_OWNERS:
        # "Both" records belong to each organisation, so they show under either.
        sql += " AND (o.owner=? OR o.owner='Both')"
        params.append(owner)
    field = (request.args.get("field") or "").strip()
    # A named field narrows the search to that column (the Search menu); with
    # no field it stays a general search across the usual identifiers.
    _searchable = {"name": "LOWER(o.name)", "email": "LOWER(o.email)", "phone": "o.phone",
                   "address": "LOWER(o.address)", "city": "LOWER(o.city)",
                   "county": "LOWER(o.county)", "postcode": "LOWER(o.postcode)",
                   "reg_number": "o.reg_number"}
    # ESCAPE '\\' is required for the escaping in _crm_like to be honoured.
    pat = _crm_like(q)
    if q and field in _searchable:
        col = _searchable[field]
        if field == "email":
            sql += (" AND (LOWER(o.email) LIKE ? ESCAPE '\\' OR LOWER(o.email2) LIKE ? ESCAPE '\\' "
                    "OR LOWER(o.email3) LIKE ? ESCAPE '\\')")
            params += [pat] * 3
        elif field == "phone":
            sql += (" AND (o.phone LIKE ? ESCAPE '\\' OR o.phone2 LIKE ? ESCAPE '\\' "
                    "OR o.phone3 LIKE ? ESCAPE '\\')")
            params += [pat] * 3
        else:
            sql += f" AND {col} LIKE ? ESCAPE '\\'"
            params.append(pat)
    elif q:
        sql += (" AND (LOWER(o.name) LIKE ? ESCAPE '\\' OR LOWER(o.postcode) LIKE ? ESCAPE '\\' "
                "OR o.reg_number LIKE ? ESCAPE '\\')")
        params += [pat, pat, pat]
    sql += " ORDER BY o.name LIMIT 300"
    rows = db_query(sql, tuple(params)) or []
    out = []
    for r in rows:
        rec = {c: (r[i] if r[i] is not None else ("" if c != "id" else r[i])) for i, c in enumerate(_cols)}
        rec["contacts"] = r[len(_cols)] or 0
        rec["open_opps"] = r[len(_cols) + 1] or 0
        out.append(rec)
    return jsonify({"ok": True, "orgs": out, "owners": CRM_OWNERS, "stages": CRM_STAGES})

@app.route("/api/crm/org/<int:oid>", methods=["GET"])
def api_crm_org_detail(oid):
    r = db_query("SELECT id, name, owner, reg_number, suffix, org_type, phone, phone2, phone3, "
                 "email, email2, email3, website, main_contact, address, address2, city, county, "
                 "postcode, country, is_charity, source, cc_what, cc_who, cc_how, cc_policies, "
                 "notes, ref_id, created_by, created_at, updated_at FROM crm_orgs WHERE id=?", (oid,))
    if not r:
        return jsonify({"ok": False, "error": "Not found"}), 404
    v = r[0]
    keys = ["id", "name", "owner", "reg_number", "suffix", "org_type", "phone", "phone2", "phone3",
            "email", "email2", "email3", "website", "main_contact", "address", "address2", "city",
            "county", "postcode", "country", "is_charity", "source", "cc_what", "cc_who",
            "cc_how", "cc_policies", "notes", "ref_id", "created_by", "created_at", "updated_at"]
    org = {k: (v[i] if v[i] is not None else ("" if k != "id" else v[i])) for i, k in enumerate(keys)}
    org["is_charity"] = bool(org["is_charity"])
    contacts = [{"id": c[0], "first_name": c[1] or "", "last_name": c[2] or "", "job_title": c[3] or "",
                 "email": c[4] or "", "phone": c[5] or "", "mobile": c[6] or "", "is_primary": bool(c[7]),
                 "department": c[8] or "", "ref_id": c[9] or ""}
                for c in (db_query("SELECT id, first_name, last_name, job_title, email, phone, mobile, "
                                   "is_primary, department, ref_id FROM crm_contacts WHERE org_id=? "
                                   "ORDER BY is_primary DESC, last_name", (oid,)) or [])]
    opps = [{"id": o[0], "title": o[1] or "", "stage": o[2] or "", "value": o[3] or 0,
             "probability": o[4] or 0, "expected_close": o[5] or "", "status": o[6] or "open",
             "owner": o[7] or "", "ref_id": o[8] or "", "contact_id": o[9], "process_id": o[10]}
            for o in (db_query("SELECT id, title, stage, value, probability, expected_close, status, owner, "
                               "ref_id, contact_id, process_id "
                               "FROM crm_opportunities WHERE org_id=? ORDER BY id DESC", (oid,)) or [])]
    notes = [{"id": n[0], "body": n[1] or "", "author": n[2] or "", "created_at": n[3] or ""}
             for n in (db_query("SELECT id, body, author, created_at FROM crm_notes "
                                "WHERE entity_type='org' AND entity_id=? ORDER BY id DESC LIMIT 50", (oid,)) or [])]
    # Any calls already logged against the same charity — the point of keeping
    # reg_number on both sides is that CRM and prospecting show one history.
    calls = []
    if org["reg_number"]:
        calls = [{"outcome": c[0] or "", "caller": c[1] or "",
                  "date": utc_to_display_str(c[2], "%Y-%m-%d %H:%M") or "", "duration_sec": c[3] or 0}
                 for c in (db_query("SELECT outcome, caller, timestamp, duration_sec FROM call_log "
                                    "WHERE reg_number=? ORDER BY id DESC LIMIT 20",
                                    (org["reg_number"],)) or [])]
    return jsonify({"ok": True, "org": org, "contacts": contacts, "opportunities": opps,
                    "notes": notes, "calls": calls, "stages": CRM_STAGES, "owners": CRM_OWNERS,
                    "udfs": _crm_udf_defs("org"), "udf_values": _crm_udf_values("org", oid)})

@app.route("/api/crm/org", methods=["POST"])
def api_crm_org_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    oid = d.get("id")
    if str(d.get("action", "")) == "delete":
        if not oid: return jsonify({"ok": False, "error": "No record"}), 400
        # Children go too, otherwise contacts and opportunities are orphaned
        # and would show nowhere while still occupying the database.
        db_exec("DELETE FROM crm_contacts WHERE org_id=?", (int(oid),))
        db_exec("DELETE FROM crm_opportunities WHERE org_id=?", (int(oid),))
        db_exec("DELETE FROM crm_notes WHERE entity_type='org' AND entity_id=?", (int(oid),))
        db_exec("DELETE FROM crm_orgs WHERE id=?", (int(oid),))
        return jsonify({"ok": True})
    name = str(d.get("name", "")).strip()[:160]
    if not name:
        return jsonify({"ok": False, "error": "Organisation name is required"}), 400
    owner = str(d.get("owner", "9M")).strip()
    if owner not in CRM_OWNERS: owner = "9M"
    g = lambda k, n: str(d.get(k, "") or "").strip()[:n]
    vals = (name, owner, g("reg_number", 20), g("suffix", 10), g("org_type", 60),
            g("phone", 40), g("phone2", 40), g("phone3", 40),
            g("email", 120), g("email2", 120), g("email3", 120),
            g("website", 200), g("main_contact", 120),
            g("address", 250), g("address2", 250),
            g("city", 80), g("county", 80), g("postcode", 12), g("country", 60),
            1 if d.get("is_charity") else 0, g("source", 60),
            g("cc_what", 400), g("cc_who", 400), g("cc_how", 400), g("cc_policies", 600),
            g("notes", 2000), _crm_now())
    cols = ("name, owner, reg_number, suffix, org_type, phone, phone2, phone3, email, email2, email3, "
            "website, main_contact, address, address2, city, county, postcode, country, is_charity, "
            "source, cc_what, cc_who, cc_how, cc_policies, notes, updated_at")
    if oid:
        setclause = ", ".join(f"{c.strip()}=?" for c in cols.split(","))
        db_exec(f"UPDATE crm_orgs SET {setclause} WHERE id=?", vals + (int(oid),))
        _crm_udf_save("org", int(oid), d.get("udfs"))
        return jsonify({"ok": True, "id": int(oid)})
    placeholders = ",".join("?" * (len(cols.split(",")) + 3))
    db_exec(f"INSERT INTO crm_orgs({cols}, ref_id, created_by, created_at) VALUES({placeholders})",
            vals + (_crm_new_ref("crm_orgs"), current_user(), _crm_now()))
    r = db_query("SELECT id FROM crm_orgs WHERE name=? ORDER BY id DESC LIMIT 1", (name,))
    new_id = r[0][0] if r else None
    if new_id:
        _crm_udf_save("org", new_id, d.get("udfs"))
    return jsonify({"ok": True, "id": new_id})

CRM_CONTACT_FIELDS = ["title", "salutation", "first_name", "middle_name", "last_name",
                      "job_title", "department", "division",
                      "phone_main", "phone", "phone_fax", "mobile", "phone_ext",
                      "email", "email2", "email3", "website",
                      "address", "address2", "city", "county", "postcode", "country", "notes"]

@app.route("/api/crm/contact/<int:cid>", methods=["GET"])
def api_crm_contact_get(cid):
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    cols = ["id", "org_id", "is_primary", "ref_id", "created_at", "updated_at", "created_by"] + CRM_CONTACT_FIELDS
    r = db_query(f"SELECT {','.join(cols)} FROM crm_contacts WHERE id=?", (cid,))
    if not r:
        return jsonify({"ok": False, "error": "Not found"}), 404
    rec = {c: (r[0][i] if r[0][i] is not None else "") for i, c in enumerate(cols)}
    rec["is_primary"] = bool(rec["is_primary"])
    return jsonify({"ok": True, "contact": rec, "udfs": _crm_udf_defs("contact"),
                    "udf_values": _crm_udf_values("contact", cid)})

@app.route("/api/crm/contact/new", methods=["GET"])
def api_crm_contact_new():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    try: org_id = int(request.args.get("org_id") or 0)
    except Exception: org_id = 0
    org = db_query("SELECT name FROM crm_orgs WHERE id=?", (org_id,)) if org_id else None
    return jsonify({"ok": True, "contact": {"org_id": org_id}, "org_name": (org[0][0] if org else ""),
                    "udfs": _crm_udf_defs("contact"), "udf_values": {}})

@app.route("/api/crm/contact", methods=["POST"])
def api_crm_contact_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    cid = d.get("id")
    if str(d.get("action", "")) == "delete":
        db_exec("DELETE FROM crm_notes WHERE entity_type='contact' AND entity_id=?", (int(cid or 0),))
        db_exec("DELETE FROM crm_udf_values WHERE entity_type='contact' AND entity_id=?", (int(cid or 0),))
        db_exec("DELETE FROM crm_contacts WHERE id=?", (int(cid or 0),))
        return jsonify({"ok": True})
    org_id = int(d.get("org_id") or 0)
    if not org_id:
        return jsonify({"ok": False, "error": "A contact must belong to an organisation"}), 400
    first = str(d.get("first_name", "")).strip()[:80]
    last = str(d.get("last_name", "")).strip()[:80]
    if not (first or last):
        return jsonify({"ok": False, "error": "Enter at least a first or last name"}), 400
    is_primary = 1 if d.get("is_primary") else 0
    if is_primary:
        # Only one primary per organisation, or "who do we call" has no single
        # answer.
        db_exec("UPDATE crm_contacts SET is_primary=0 WHERE org_id=?", (org_id,))
    g = lambda k: str(d.get(k, "") or "").strip()[:200]
    vals = tuple(g(k) for k in CRM_CONTACT_FIELDS)
    setclause = ", ".join(f"{k}=?" for k in CRM_CONTACT_FIELDS)
    if cid:
        db_exec(f"UPDATE crm_contacts SET {setclause}, org_id=?, is_primary=?, updated_at=? WHERE id=?",
                vals + (org_id, is_primary, _crm_now(), int(cid)))
        _crm_udf_save("contact", int(cid), d.get("udfs"))
        return jsonify({"ok": True, "id": int(cid)})
    marks = ",".join("?" * (len(CRM_CONTACT_FIELDS) + 6))
    db_exec(f"INSERT INTO crm_contacts({','.join(CRM_CONTACT_FIELDS)}, org_id, is_primary, ref_id, "
            f"created_by, created_at, updated_at) VALUES({marks})",
            vals + (org_id, is_primary, _crm_new_ref("crm_contacts"), current_user(),
                    _crm_now(), _crm_now()))
    r = db_query("SELECT id FROM crm_contacts ORDER BY id DESC LIMIT 1")
    new_id = r[0][0] if r else None
    if new_id:
        _crm_udf_save("contact", new_id, d.get("udfs"))
    return jsonify({"ok": True, "id": new_id})

@app.route("/api/crm/opportunities", methods=["GET"])
def api_crm_opportunities():
    """Pipeline view, grouped by stage — the shape a sales conversation
    actually takes."""
    owner = (request.args.get("owner") or "").strip()
    sql = ("SELECT o.id, o.title, o.stage, o.value, o.probability, o.expected_close, o.status, "
           "o.owner, o.org_id, g.name, o.ref_id, o.source, o.created_at, o.updated_at, "
           "o.status_changed_at FROM crm_opportunities o "
           "LEFT JOIN crm_orgs g ON g.id = o.org_id WHERE o." + CRM_OPEN_STATUS_SQL)
    params = []
    if owner in CRM_OWNERS:
        sql += " AND (o.owner=? OR o.owner='Both')"
        params.append(owner)
    sql += " ORDER BY o.expected_close"
    rows = db_query(sql, tuple(params)) or []
    opps = []
    for r in rows:
        val = r[3] or 0
        prob = r[4] or 0
        opps.append({"id": r[0], "title": r[1] or "", "stage": r[2] or "Lead", "value": val,
                     "probability": prob, "weighted": round(val * (prob / 100.0), 2),
                     "expected_close": r[5] or "", "status": _crm_norm_status(r[6]),
                     "owner": r[7] or "", "org_id": r[8], "org_name": r[9] or "",
                     "ref_id": r[10] or "", "source": r[11] or "",
                     "created_at": r[12] or "", "updated_at": r[13] or "",
                     "status_changed_at": r[14] or ""})
    by_stage = {st: [o for o in opps if o["stage"] == st] for st in CRM_STAGES}
    total = sum(o["value"] for o in opps)
    # Weighted value is the honest number for a forecast: a £10k deal at 20%
    # is not £10k of expected income.
    weighted = sum(o["value"] * (o["probability"] / 100.0) for o in opps)
    return jsonify({"ok": True, "opportunities": opps, "stages": CRM_STAGES,
                    "by_stage": {k: len(v) for k, v in by_stage.items()},
                    "stage_value": {k: round(sum(o["value"] for o in v), 2) for k, v in by_stage.items()},
                    "total_value": round(total, 2), "weighted_value": round(weighted, 2),
                    "owners": CRM_OWNERS})

@app.route("/api/crm/opportunity/<int:pid>", methods=["GET"])
def api_crm_opportunity_get(pid):
    """One opportunity with everything the form needs — including closed ones,
    which the pipeline list doesn't return."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    r = db_query("SELECT id, org_id, contact_id, title, owner, stage, value, probability, "
                 "expected_close, status, source, notes, process_id, ref_id, "
                 "created_at, updated_at, status_changed_at, created_by "
                 "FROM crm_opportunities WHERE id=?", (pid,))
    if not r:
        return jsonify({"ok": False, "error": "Not found"}), 404
    v = r[0]
    keys = ["id", "org_id", "contact_id", "title", "owner", "stage", "value", "probability",
            "expected_close", "status", "source", "notes", "process_id", "ref_id",
            "created_at", "updated_at", "status_changed_at", "created_by"]
    opp = {k: (v[i] if v[i] is not None else "") for i, k in enumerate(keys)}
    org = db_query("SELECT name FROM crm_orgs WHERE id=?", (opp["org_id"],))
    opp["org_name"] = org[0][0] if org else ""
    contacts = [{"id": c[0], "name": ((c[1] or "") + " " + (c[2] or "")).strip() or "(no name)"}
                for c in (db_query("SELECT id, first_name, last_name FROM crm_contacts WHERE org_id=? "
                                   "ORDER BY is_primary DESC, last_name", (opp["org_id"],)) or [])]
    opp["status"] = _crm_norm_status(opp.get("status"))
    history = [{"from": h[0] or "", "to": h[1] or "", "by": h[2] or "", "at": h[3] or ""}
               for h in (db_query("SELECT from_status, to_status, changed_by, changed_at "
                                  "FROM crm_status_history WHERE opportunity_id=? ORDER BY id DESC LIMIT 30",
                                  (pid,)) or [])]
    return jsonify({"ok": True, "opportunity": opp, "contacts": contacts,
                    "udfs": _crm_udf_defs("opportunity"),
                    "udf_values": _crm_udf_values("opportunity", pid),
                    "statuses": CRM_OPP_STATUSES, "status_history": history,
                    "owners": CRM_OWNERS})

@app.route("/api/crm/opportunity/new", methods=["GET"])
def api_crm_opportunity_new():
    """Everything the wizard needs to open a blank form for an organisation."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    try: org_id = int(request.args.get("org_id") or 0)
    except Exception: org_id = 0
    org = db_query("SELECT name FROM crm_orgs WHERE id=?", (org_id,)) if org_id else None
    contacts = [{"id": c[0], "name": ((c[1] or "") + " " + (c[2] or "")).strip() or "(no name)"}
                for c in (db_query("SELECT id, first_name, last_name FROM crm_contacts WHERE org_id=? "
                                   "ORDER BY is_primary DESC, last_name", (org_id,)) or [])] if org_id else []
    return jsonify({"ok": True, "org_id": org_id, "org_name": (org[0][0] if org else ""),
                    "contacts": contacts, "udfs": _crm_udf_defs("opportunity"),
                    "udf_values": {}, "statuses": CRM_OPP_STATUSES, "status_history": [],
                    "owners": CRM_OWNERS})

@app.route("/api/crm/opportunity", methods=["POST"])
def api_crm_opportunity_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    pid = d.get("id")
    act = str(d.get("action", ""))
    if act == "delete":
        db_exec("DELETE FROM crm_notes WHERE entity_type='opportunity' AND entity_id=?", (int(pid or 0),))
        db_exec("DELETE FROM crm_opportunities WHERE id=?", (int(pid or 0),))
        return jsonify({"ok": True})
    if act == "set_status":
        new_status = _crm_norm_status(d.get("status"))
        cur = db_query("SELECT status FROM crm_opportunities WHERE id=?", (int(pid or 0),))
        old_status = cur[0][0] if cur else ""
        # Probability follows a terminal status, since a won deal is certain
        # and a lost one is not going to happen.
        extra = ""
        params = [new_status, _crm_now()]
        if new_status == "Won":
            extra = ", probability=100"
        elif new_status in ("Lost", "Abandoned"):
            extra = ", probability=0"
        db_exec(f"UPDATE crm_opportunities SET status=?{extra}, updated_at=? WHERE id=?",
                tuple(params) + (int(pid or 0),))
        _crm_record_status(int(pid or 0), old_status, new_status)
        return jsonify({"ok": True, "status": new_status})

    if act in ("won", "lost"):
        new_status = "Won" if act == "won" else "Lost"
        cur = db_query("SELECT status FROM crm_opportunities WHERE id=?", (int(pid or 0),))
        old_status = cur[0][0] if cur else ""
        db_exec("UPDATE crm_opportunities SET status=?, stage=?, probability=?, updated_at=? WHERE id=?",
                (new_status, new_status, 100 if act == "won" else 0, _crm_now(), int(pid or 0)))
        _crm_record_status(int(pid or 0), old_status, new_status)
        return jsonify({"ok": True})
    if act == "stage":
        st = str(d.get("stage", "")).strip()
        if st not in CRM_STAGES:
            return jsonify({"ok": False, "error": "Unknown stage"}), 400
        db_exec("UPDATE crm_opportunities SET stage=?, updated_at=? WHERE id=?", (st, _crm_now(), int(pid or 0)))
        return jsonify({"ok": True})
    title = str(d.get("title", "")).strip()[:160]
    org_id = int(d.get("org_id") or 0)
    if not title or not org_id:
        return jsonify({"ok": False, "error": "An opportunity needs a title and an organisation"}), 400
    stage = str(d.get("stage", "Lead")).strip()
    if stage not in CRM_STAGES: stage = "Lead"
    owner = str(d.get("owner", "9M")).strip()
    if owner not in CRM_OWNERS: owner = "9M"
    try: value = float(d.get("value") or 0)
    except Exception: value = 0.0
    try: prob = max(0, min(100, int(d.get("probability") or 0)))
    except Exception: prob = 0
    proc_id = int(d.get("process_id")) if d.get("process_id") else None
    # When the opportunity belongs to a process, the stage's own probability is
    # authoritative — that's the whole point of defining one.
    if proc_id and stage:
        sp = db_query("SELECT probability FROM crm_process_stages WHERE process_id=? AND name=?",
                      (proc_id, stage))
        if sp: prob = sp[0][0] or 0
    vals = (org_id, (int(d.get("contact_id")) if d.get("contact_id") else None), title, owner, stage,
            value, prob, str(d.get("expected_close", ""))[:10], str(d.get("source", ""))[:60],
            str(d.get("notes", ""))[:2000], proc_id, _crm_now())
    if pid:
        db_exec("UPDATE crm_opportunities SET org_id=?, contact_id=?, title=?, owner=?, stage=?, value=?, "
                "probability=?, expected_close=?, source=?, notes=?, process_id=?, updated_at=? WHERE id=?",
                vals + (int(pid),))
        _crm_udf_save("opportunity", int(pid), d.get("udfs"))
        if d.get("status"):
            cur = db_query("SELECT status FROM crm_opportunities WHERE id=?", (int(pid),))
            old_status = cur[0][0] if cur else ""
            new_status = _crm_norm_status(d.get("status"))
            if _crm_norm_status(old_status) != new_status:
                db_exec("UPDATE crm_opportunities SET status=? WHERE id=?", (new_status, int(pid)))
                _crm_record_status(int(pid), old_status, new_status)
        return jsonify({"ok": True, "id": int(pid)})
    db_exec("INSERT INTO crm_opportunities(org_id, contact_id, title, owner, stage, value, probability, "
            "expected_close, source, notes, process_id, updated_at, ref_id, created_by, created_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            vals + (_crm_new_ref("crm_opportunities"), current_user(), _crm_now()))
    r = db_query("SELECT id FROM crm_opportunities ORDER BY id DESC LIMIT 1")
    new_id = r[0][0] if r else None
    if new_id:
        _crm_udf_save("opportunity", new_id, d.get("udfs"))
        _crm_record_status(new_id, "", "Created")
    return jsonify({"ok": True, "id": new_id})

@app.route("/api/crm/note", methods=["POST"])
def api_crm_note_add():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    if str(d.get("action", "")) == "delete":
        db_exec("DELETE FROM crm_notes WHERE id=?", (int(d.get("id") or 0),))
        return jsonify({"ok": True})
    et = str(d.get("entity_type", "")).strip()
    if et not in ("org", "contact", "opportunity"):
        return jsonify({"ok": False, "error": "Unknown record type"}), 400
    body = str(d.get("body", "")).strip()[:4000]
    if not body:
        return jsonify({"ok": False, "error": "The note is empty"}), 400
    u = _auth_get_user(current_user())
    db_exec("INSERT INTO crm_notes(entity_type, entity_id, body, author, created_at) VALUES(?,?,?,?,?)",
            (et, int(d.get("entity_id") or 0), body, _auth_caller_name(u) or current_user(), _crm_now()))
    return jsonify({"ok": True})

@app.route("/api/crm/import_charity", methods=["POST"])
def api_crm_import_charity():
    """Creates an address-book record from a charity already in the
    prospecting data, so a promising call becomes a CRM record without
    retyping anything."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    reg = str((request.json or {}).get("reg_number", "")).strip()
    if not reg:
        return jsonify({"ok": False, "error": "No charity number given"}), 400
    existing = db_query("SELECT id FROM crm_orgs WHERE reg_number=?", (reg,))
    if existing:
        return jsonify({"ok": True, "id": existing[0][0], "existing": True})
    ov = _contact_overrides.get(reg) or {}
    nm = ""
    for v in _called_log.values():
        if str(v.get("reg_number")) == reg and v.get("name"):
            nm = v["name"]; break
    db_exec("INSERT INTO crm_orgs(name, owner, reg_number, phone, email, website, created_by, "
            "created_at, updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (nm or f"Charity {reg}", "9M", reg, ov.get("phone", ""), ov.get("email", ""),
             ov.get("website", ""), current_user(), _crm_now(), _crm_now()))
    r = db_query("SELECT id FROM crm_orgs WHERE reg_number=?", (reg,))
    return jsonify({"ok": True, "id": (r[0][0] if r else None), "existing": False})

@app.route("/api/modules", methods=["GET"])
def api_modules():
    u = _auth_get_user(current_user()) if current_user() else None
    landing = ""
    if u:
        r = db_query("SELECT landing_module FROM app_users WHERE username=?", (u["username"],))
        landing = (r[0][0] if r and r[0][0] else "") or ""
    # "modules" is what the in-app switcher offers (live and permitted only).
    # "all_modules" is everything, for the launcher, which shows what's coming
    # as well as what's ready.
    return jsonify({"ok": True,
                    "modules": [m for m in CR_MODULES if _module_allowed(current_user(), m["id"])],
                    "all_modules": CR_MODULES,
                    "landing": landing if landing in (_LIVE_MODULE_IDS | {"launcher"}) else "prospects",
                    "display_name": (u["display_name"] if u else "") or ""})

@app.route("/api/modules/landing", methods=["POST"])
def api_set_landing_module():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    m = str((request.json or {}).get("module", "")).strip()
    if m not in _MODULE_IDS:
        return jsonify({"ok": False, "error": "Unknown module"}), 400
    db_exec("UPDATE app_users SET landing_module=? WHERE username=?", (m, current_user()))
    return jsonify({"ok": True})

# ── Admin briefing ─────────────────────────────────────────────────────────
@app.route("/api/launcher/summary", methods=["GET"])
def api_launcher_summary():
    """Data for the home page launcher cards, shaped for small charts rather
    than a single restated number — a trend, a breakdown, or a progress
    figure, whichever suits what each module actually holds. Deliberately
    cheap, short-window queries for a glance, not the fuller historical
    windows the dedicated briefings compute. Every module degrades
    independently: one query failing (or Control Panel being unreachable)
    shows that one card as unavailable rather than breaking the whole
    dashboard."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    now = datetime.utcnow()
    today = now.strftime("%Y-%m-%d")
    out = {"ok": True}

    # Prospect Generator: calls per day, last 7 days — a trend, since "is
    # calling activity picking up or dropping" is the thing worth seeing at
    # a glance, more than any single day's count on its own.
    try:
        since = (now - timedelta(days=6)).strftime("%Y-%m-%d 00:00:00")
        rows = db_query("SELECT substr(timestamp,1,10), COUNT(*) FROM call_log "
                        "WHERE timestamp >= ? GROUP BY 1", (since,)) or []
        by_day = {r[0]: r[1] for r in rows}
        days = [(now - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(6, -1, -1)]
        # Weekday abbreviation, not a bare day-of-month digit — "17" on its
        # own tells you nothing about what's being counted or when.
        day_label = lambda d: datetime.strptime(d, "%Y-%m-%d").strftime("%a")
        out["prospecting"] = {"series": [{"label": day_label(d), "value": by_day.get(d, 0)} for d in days]}
    except Exception:
        out["prospecting"] = None

    # CRM: open opportunities by stage — a breakdown, since "where does the
    # pipeline actually sit" is more useful at a glance than a bare count.
    try:
        r1 = db_query("SELECT COUNT(*) FROM crm_orgs")
        rows = db_query(f"SELECT COALESCE(NULLIF(stage,''),'Unspecified'), COUNT(*), COALESCE(SUM(value),0) "
                        f"FROM crm_opportunities WHERE {CRM_OPEN_STATUS_SQL} GROUP BY 1 ORDER BY 3 DESC LIMIT 5") or []
        out["crm"] = {"organisations": (r1[0][0] if r1 else 0),
                      "series": [{"label": r[0], "value": r[2], "count": r[1]} for r in rows]}
    except Exception:
        out["crm"] = None

    # Admin Briefing: today's calls by caller — a breakdown of who's active
    # right now, distinct from Prospect Generator's day-over-day trend above.
    try:
        rows = db_query("SELECT COALESCE(NULLIF(caller,''),'Unassigned'), COUNT(*) FROM call_log "
                        "WHERE timestamp >= ? GROUP BY 1 ORDER BY 2 DESC LIMIT 5",
                        (today + " 00:00:00",)) or []
        out["admin"] = {"series": [{"label": r[0], "value": r[1]} for r in rows]}
    except Exception:
        out["admin"] = None

    # Finance Briefing: paid vs outstanding. "Outstanding" is billed minus
    # paid, not a stored status value — status only ever holds "paid" or
    # not — so this has to be computed the same way the full Finance
    # Briefing does, not read back as if it were a status to filter on.
    try:
        rows = db_query("SELECT amount, status FROM finance_invoices") or []
        billed = sum((r[0] or 0) for r in rows)
        paid = sum((r[0] or 0) for r in rows if r[1] == "paid")
        outstanding = round(billed - paid, 2)
        out["finance"] = {"series": [{"label": "Paid", "value": round(paid, 2)},
                                     {"label": "Outstanding", "value": outstanding}]}
    except Exception:
        out["finance"] = None

    # Sales Generator: analyses completed per week, last 6 weeks — a trend
    # of activity rather than a single ever-growing total.
    try:
        if intel_available():
            since = (now - timedelta(weeks=6)).strftime("%Y-%m-%d")
            rows = intel_query("SELECT completed_at FROM analysis_runs WHERE completed_at >= ?", (since,)) or []
            week_start = lambda dt: (dt - timedelta(days=dt.weekday())).strftime("%Y-%m-%d")
            counts = {}
            for (ts,) in rows:
                try:
                    dt = datetime.strptime(str(ts)[:10], "%Y-%m-%d")
                    wk = week_start(dt)
                    counts[wk] = counts.get(wk, 0) + 1
                except Exception:
                    continue
            weeks = [week_start(now - timedelta(weeks=i)) for i in range(5, -1, -1)]
            # The date each week starts, not a bare day-of-month digit.
            week_label = lambda w: datetime.strptime(w, "%Y-%m-%d").strftime("%-d %b") if os.name != "nt" else datetime.strptime(w, "%Y-%m-%d").strftime("%d %b").lstrip("0")
            out["sales_generator"] = {"series": [{"label": week_label(w), "value": counts.get(w, 0)} for w in weeks]}
        else:
            out["sales_generator"] = None
    except Exception:
        out["sales_generator"] = None

    # Control Panel: secured vs target is already the right shape for a
    # progress figure — no breakdown needed, just the number and the goal.
    # One fetch of Control Panel's dashboard serves both this small launcher-
    # card figure AND the larger home-page boxes below, rather than calling
    # out to that service twice for the same data.
    out["control_panel"] = None
    out["home_boxes"] = None
    if CONTROL_PANEL_URL:
        try:
            r = requests.get(f"{CONTROL_PANEL_URL}/api/dashboard", timeout=8)
            if r.status_code == 200:
                d = r.json()
                target = (d.get("target") or {})
                qt = target.get("quarterly")
                gap = target.get("gap")
                if qt:
                    secured = qt - gap if gap is not None else None
                    out["control_panel"] = {"quarterly_target": qt, "secured": secured,
                                            "pct": round(max(0, min(100, (secured / qt) * 100)), 1) if secured is not None and qt else None}
                # The three boxes Judi asked for on the home page — Target,
                # Sales Engine, Marketing Engine — using exactly the numbers
                # Control Panel's own Overview page already computes and
                # shows for those same three things, not a separate,
                # possibly-diverging calculation built fresh here.
                out["home_boxes"] = {
                    "target": {"won": (d.get("won") or {}).get("value"), "quarterly": qt, "gap": gap},
                    "sales": {"weighted": (d.get("proposal") or {}).get("weighted"),
                             "live_out": (d.get("proposal") or {}).get("live_out"),
                             "stage_breakdown": d.get("sales_stage_breakdown") or []},
                    "marketing": {"missing": (d.get("marketing") or {}).get("total_missing_stock"),
                                 "target_stock": (d.get("marketing") or {}).get("total_target_stock"),
                                 "active_commissions": (d.get("marketing") or {}).get("active_commissions")},
                }
        except Exception:
            pass

    return jsonify(out)

@app.route("/api/brief/admin", methods=["GET"])
def api_brief_admin():
    """Operational picture: who called, how much, what came of it, and whether
    the underlying data is healthy. Built entirely from data already held."""
    try:
        days = max(1, min(365, int(request.args.get("days", 30))))
    except Exception:
        days = 30
    cutoff = (datetime.utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")

    rows = db_query("SELECT caller, outcome, stage, duration_sec, timestamp FROM call_log "
                    "WHERE timestamp >= ?", (cutoff,)) or []
    by_caller = {}
    outcomes, per_day = {}, {}
    meetings = meaningful = 0
    total_secs = 0
    for caller, outcome, stage, dur, ts in rows:
        c = (caller or "(unattributed)").strip() or "(unattributed)"
        d = by_caller.setdefault(c, {"calls": 0, "minutes": 0.0, "meetings": 0, "meaningful": 0})
        d["calls"] += 1
        secs = dur or 0
        total_secs += secs
        d["minutes"] += secs / 60.0
        if outcome == "Meeting secured" or stage == "Meeting secured":
            d["meetings"] += 1; meetings += 1
        if secs >= 120 and (outcome in _CR_MEANINGFUL_OUTCOMES or stage in _CR_MEANINGFUL_STAGES):
            d["meaningful"] += 1; meaningful += 1
        outcomes[outcome or "(none)"] = outcomes.get(outcome or "(none)", 0) + 1
        day = utc_to_display_str(ts, "%Y-%m-%d")
        if day: per_day[day] = per_day.get(day, 0) + 1

    callers = [{"caller": k, "calls": v["calls"], "minutes": round(v["minutes"], 1),
                "meetings": v["meetings"], "meaningful": v["meaningful"],
                "conversion": round(100.0 * v["meetings"] / v["calls"], 1) if v["calls"] else 0}
               for k, v in by_caller.items()]
    callers.sort(key=lambda x: -x["calls"])

    # Data health — the things that quietly degrade a calling operation.
    total_calls = db_query("SELECT COUNT(*) FROM call_log")
    total_calls = total_calls[0][0] if total_calls else 0
    no_outcome = db_query("SELECT COUNT(*) FROM call_log WHERE outcome IS NULL OR TRIM(outcome) = ''")
    no_caller = db_query("SELECT COUNT(*) FROM call_log WHERE called_by IS NULL OR TRIM(called_by) = ''")
    overdue = db_query("SELECT COUNT(*) FROM follow_ups WHERE completed=0 AND follow_up_at < ?",
                       (datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),))
    accounts = db_query("SELECT COUNT(*) FROM app_users WHERE disabled=0")

    return jsonify({"ok": True, "days": days,
                    "totals": {"calls": len(rows), "minutes": round(total_secs / 60.0, 1),
                               "meetings": meetings, "meaningful": meaningful,
                               "active_callers": len(by_caller)},
                    "callers": callers,
                    "outcomes": sorted([{"outcome": k, "count": v} for k, v in outcomes.items()],
                                       key=lambda x: -x["count"])[:12],
                    "per_day": [{"day": k, "calls": per_day[k]} for k in sorted(per_day)],
                    "health": {
                        "total_calls": total_calls,
                        "calls_without_outcome": (no_outcome[0][0] if no_outcome else 0),
                        "calls_without_caller": (no_caller[0][0] if no_caller else 0),
                        "overdue_followups": (overdue[0][0] if overdue else 0),
                        "active_accounts": (accounts[0][0] if accounts else 0),
                    }})

# ── Finance briefing ───────────────────────────────────────────────────────
@app.route("/api/brief/finance", methods=["GET"])
def api_brief_finance():
    """Pipeline from the calling data, plus invoices and targets entered here.
    The pipeline half needs no new data — meetings secured ARE the pipeline."""
    try:
        days = max(1, min(365, int(request.args.get("days", 90))))
    except Exception:
        days = 90
    cutoff = (datetime.utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")

    rows = db_query("SELECT reg_number, outcome, stage, timestamp, caller FROM call_log "
                    "WHERE timestamp >= ?", (cutoff,)) or []
    meetings, interested = [], 0
    for reg, outcome, stage, ts, caller in rows:
        if outcome == "Meeting secured" or stage == "Meeting secured":
            meetings.append({"reg_number": reg, "caller": caller or "",
                             "date": utc_to_display_str(ts, "%Y-%m-%d") or ""})
        elif outcome == "Interested" or stage == "Interested":
            interested += 1

    inv = db_query("SELECT id, client_name, reference, amount, issued_date, due_date, "
                   "paid_date, status, notes FROM finance_invoices ORDER BY issued_date DESC") or []
    invoices = [{"id": r[0], "client_name": r[1], "reference": r[2], "amount": r[3] or 0,
                 "issued_date": r[4], "due_date": r[5], "paid_date": r[6],
                 "status": r[7] or "unpaid", "notes": r[8]} for r in inv]
    today = datetime.utcnow().strftime("%Y-%m-%d")
    billed = sum(i["amount"] for i in invoices)
    paid = sum(i["amount"] for i in invoices if i["status"] == "paid")
    outstanding = billed - paid
    overdue_amt = sum(i["amount"] for i in invoices
                      if i["status"] != "paid" and (i["due_date"] or "9999") < today)

    tg = db_query("SELECT id, period, metric, target_value FROM finance_targets ORDER BY period DESC") or []
    targets = [{"id": r[0], "period": r[1], "metric": r[2], "target_value": r[3] or 0} for r in tg]

    return jsonify({"ok": True, "days": days,
                    "pipeline": {"meetings_secured": len(meetings),
                                 "interested": interested,
                                 "recent_meetings": meetings[:20]},
                    "invoices": invoices,
                    "invoice_totals": {"billed": round(billed, 2), "paid": round(paid, 2),
                                       "outstanding": round(outstanding, 2),
                                       "overdue": round(overdue_amt, 2)},
                    "targets": targets})

@app.route("/api/finance/invoice", methods=["POST"])
def api_finance_invoice():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    if str(d.get("action", "")) == "delete":
        db_exec("DELETE FROM finance_invoices WHERE id=?", (int(d.get("id") or 0),))
        return jsonify({"ok": True})
    if str(d.get("action", "")) == "mark_paid":
        db_exec("UPDATE finance_invoices SET status='paid', paid_date=? WHERE id=?",
                (datetime.utcnow().strftime("%Y-%m-%d"), int(d.get("id") or 0)))
        return jsonify({"ok": True})
    client_name = str(d.get("client_name", "")).strip()[:80]
    if not client_name:
        return jsonify({"ok": False, "error": "Client name is required"}), 400
    try:
        amount = float(d.get("amount") or 0)
    except Exception:
        return jsonify({"ok": False, "error": "Amount must be a number"}), 400
    db_exec("INSERT INTO finance_invoices(client_name, reference, amount, issued_date, due_date, "
            "status, notes, created_at) VALUES(?,?,?,?,?,?,?,?)",
            (client_name, str(d.get("reference", ""))[:40], amount,
             str(d.get("issued_date", ""))[:10], str(d.get("due_date", ""))[:10],
             "unpaid", str(d.get("notes", ""))[:200],
             datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")))
    return jsonify({"ok": True})

@app.route("/api/finance/target", methods=["POST"])
def api_finance_target():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    if str(d.get("action", "")) == "delete":
        db_exec("DELETE FROM finance_targets WHERE id=?", (int(d.get("id") or 0),))
        return jsonify({"ok": True})
    period = str(d.get("period", "")).strip()[:20]
    metric = str(d.get("metric", "")).strip()[:40]
    if not period or not metric:
        return jsonify({"ok": False, "error": "Period and metric are required"}), 400
    try:
        val = float(d.get("target_value") or 0)
    except Exception:
        return jsonify({"ok": False, "error": "Target must be a number"}), 400
    db_exec("INSERT INTO finance_targets(period, metric, target_value, created_at) VALUES(?,?,?,?)",
            (period, metric, val, datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")))
    return jsonify({"ok": True})

# ══ Per-user email settings ════════════════════════════════════════════════
# Only the fields that are actually needed are stored. POP is deliberately not
# offered: it downloads and removes mail from the server, which would interfere
# with Outlook, whereas IMAP reads it in place. Anything the app needs to do
# with incoming mail is a read.
#
# The password is encrypted at rest using SECRET_KEY, and is never returned to
# the browser — the UI is only ever told whether one is set.
EMAIL_DEFAULTS = {
    "smtp_host": "smtp-mail.outlook.com", "smtp_port": 587, "smtp_security": "starttls",
    "imap_host": "outlook.office365.com", "imap_port": 993, "imap_security": "ssl",
}

def _email_crypto_status():
    """Which of the two prerequisites is missing, so the message can name the
    actual problem instead of listing both and leaving you to work it out."""
    try:
        from cryptography.fernet import Fernet   # noqa: F401
        have_lib = True
    except Exception as e:
        return {"ok": False, "reason": "library",
                "detail": f"The 'cryptography' package isn't installed on the server ({str(e)[:80]}). "
                          "Add a line reading 'cryptography' to requirements.txt, then redeploy."}
    if not (os.environ.get("SECRET_KEY") or "").strip():
        return {"ok": False, "reason": "secret_key",
                "detail": "SECRET_KEY isn't set on the server. In Render, open the service, go to "
                          "Environment, add SECRET_KEY with any long random value, and redeploy. "
                          "(It's also what keeps everyone signed in across deploys.)"}
    return {"ok": True, "reason": "", "detail": ""}

def _email_fernet():
    """Key derived from SECRET_KEY so there's nothing extra to configure.
    If SECRET_KEY isn't set the stored secret becomes unreadable after a
    restart, which is one more reason it must be set in Render."""
    if not _email_crypto_status()["ok"]:
        return None
    from cryptography.fernet import Fernet
    key = (os.environ.get("SECRET_KEY") or "").encode()
    return Fernet(_b64.urlsafe_b64encode(hashlib.sha256(key).digest()))

def _email_encrypt(plain):
    f = _email_fernet()
    if not f or not plain:
        return ""
    try:
        return f.encrypt(plain.encode()).decode()
    except Exception:
        return ""

def _email_decrypt(token):
    f = _email_fernet()
    if not f or not token:
        return ""
    try:
        return f.decrypt(token.encode()).decode()
    except Exception:
        return ""

def _email_settings_for(username):
    r = db_query("SELECT email_address, display_from, smtp_host, smtp_port, smtp_security, "
                 "imap_host, imap_port, imap_security, secret_enc, updated_at "
                 "FROM user_email_settings WHERE username=?", (username,))
    if not r:
        return dict(EMAIL_DEFAULTS, email_address="", display_from="", secret_enc="", updated_at="")
    v = r[0]
    return {"email_address": v[0] or "", "display_from": v[1] or "",
            "smtp_host": v[2] or EMAIL_DEFAULTS["smtp_host"], "smtp_port": v[3] or 587,
            "smtp_security": v[4] or "starttls",
            "imap_host": v[5] or EMAIL_DEFAULTS["imap_host"], "imap_port": v[6] or 993,
            "imap_security": v[7] or "ssl",
            "secret_enc": v[8] or "", "updated_at": v[9] or ""}

@app.route("/api/email/settings", methods=["GET"])
def api_email_settings_get():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    cfg = _email_settings_for(current_user())
    cfg.pop("secret_enc", None)          # never leaves the server
    cfg["has_password"] = bool(_email_settings_for(current_user())["secret_enc"])
    _st = _email_crypto_status()
    cfg["encryption_available"] = _st["ok"]
    cfg["encryption_detail"] = _st["detail"]
    return jsonify({"ok": True, "settings": cfg})

@app.route("/api/email/settings", methods=["POST"])
def api_email_settings_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    me = current_user()
    existing = _email_settings_for(me)
    email_address = str(d.get("email_address", "")).strip()[:120]
    if email_address and "@" not in email_address:
        return jsonify({"ok": False, "error": "That doesn't look like an email address"}), 400
    pw = str(d.get("password", ""))
    if pw:
        st = _email_crypto_status()
        if not st["ok"]:
            return jsonify({"ok": False,
                            "error": "Can't store the password securely yet.",
                            "detail": st["detail"], "reason": st["reason"]}), 400
    # An empty password field means "leave it as it was", not "clear it" —
    # otherwise simply saving a port change would wipe the stored password.
    secret_enc = _email_encrypt(pw) if pw else existing["secret_enc"]
    if str(d.get("clear_password", "")) == "1":
        secret_enc = ""

    def _port(v, fallback):
        try: return max(1, min(65535, int(v)))
        except Exception: return fallback

    db_exec("DELETE FROM user_email_settings WHERE username=?", (me,))
    db_exec("INSERT INTO user_email_settings(username, email_address, display_from, smtp_host, "
            "smtp_port, smtp_security, imap_host, imap_port, imap_security, secret_enc, updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (me, email_address, str(d.get("display_from", ""))[:80],
             str(d.get("smtp_host", "")).strip()[:120] or EMAIL_DEFAULTS["smtp_host"],
             _port(d.get("smtp_port"), 587),
             str(d.get("smtp_security", "starttls")).lower()[:10],
             str(d.get("imap_host", "")).strip()[:120] or EMAIL_DEFAULTS["imap_host"],
             _port(d.get("imap_port"), 993),
             str(d.get("imap_security", "ssl")).lower()[:10],
             secret_enc, datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")))
    return jsonify({"ok": True})

_SMTP_BLOCKED_PORTS = {25, 465, 587}

def _email_connection_hint(err_text, port, which):
    """A connection that times out on an SMTP port is almost always Render's
    outbound block, not a mistyped setting. Render blocks ports 25, 465 and
    587 on free web services (since 26 Sept 2025), so the connection simply
    never answers. Saying so directly saves hours of checking credentials that
    were fine all along."""
    t = (err_text or "").lower()
    timed_out = any(k in t for k in ("timed out", "timeout", "connection refused",
                                     "network is unreachable", "errno 110", "errno 111"))
    if timed_out and which == "smtp" and int(port or 0) in _SMTP_BLOCKED_PORTS:
        return ("This is Render's outbound block, not your settings \u2014 ports 25, 465 and 587 are blocked "
                "for free web services. Port 2525 is NOT blocked, so the workaround is to send through a "
                "relay on 2525: pick one from the Quick setup list above (Brevo, SendGrid, Mailgun or "
                "Mailjet all offer it free), verify your own address with them as a sender, and use the "
                "SMTP key they give you instead of your mailbox password. Mail still arrives from your "
                "own address, and it's still ordinary SMTP.")
    if timed_out:
        return ("The server didn't answer. Check the host and port, and whether outbound access to that "
                "port is allowed from Render.")
    return ""

def _email_basic_auth_hint(err_text):
    """Microsoft turned off username-and-password sign-in for IMAP/POP, and
    SMTP AUTH is off by default per mailbox. That produces a confusing
    authentication error, so name the actual cause rather than leaving someone
    to assume they typed the password wrong."""
    t = (err_text or "").lower()
    if any(k in t for k in ("authenticationfailed", "basic authentication", "5.7.139",
                            "5.7.57", "login failed", "authenticate", "auth")):
        return ("Microsoft has switched off username-and-password sign-in for Outlook mail. "
                "Ask IT to enable SMTP AUTH for this mailbox, or use the Graph API app "
                "registration instead — that's the supported route.")
    return ""

@app.route("/api/email/test", methods=["POST"])
def api_email_test():
    """Tests outgoing (SMTP) or incoming (IMAP) with the saved settings."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    which = str((request.json or {}).get("which", "smtp")).lower()
    cfg = _email_settings_for(current_user())
    pw = _email_decrypt(cfg["secret_enc"])
    if not cfg["email_address"] or not pw:
        return jsonify({"ok": False, "error": "Enter your email address and password, then Save, before testing."}), 400

    if which == "imap":
        import imaplib
        try:
            if cfg["imap_security"] == "ssl":
                M = imaplib.IMAP4_SSL(cfg["imap_host"], cfg["imap_port"], timeout=12)
            else:
                M = imaplib.IMAP4(cfg["imap_host"], cfg["imap_port"], timeout=12)
                M.starttls()
            try:
                M.login(cfg["email_address"], pw)
                M.select("INBOX")
                typ, data = M.search(None, "ALL")
                count = len(data[0].split()) if data and data[0] else 0
                M.logout()
                return jsonify({"ok": True, "message": f"Connected to {cfg['imap_host']} and opened the inbox ({count} messages)."})
            finally:
                try: M.shutdown()
                except Exception: pass
        except Exception as e:
            msg = str(e)[:300]
            return jsonify({"ok": False, "error": f"IMAP failed: {msg}",
                            "hint": _email_connection_hint(msg, cfg["imap_port"], "imap")
                                    or _email_basic_auth_hint(msg)}), 400

    import smtplib
    from email.mime.text import MIMEText
    to_addr = str((request.json or {}).get("to") or cfg["email_address"]).strip()
    try:
        if cfg["smtp_security"] == "ssl":
            S = smtplib.SMTP_SSL(cfg["smtp_host"], cfg["smtp_port"], timeout=12)
        else:
            S = smtplib.SMTP(cfg["smtp_host"], cfg["smtp_port"], timeout=12)
            S.ehlo()
            if cfg["smtp_security"] == "starttls":
                S.starttls(); S.ehlo()
        try:
            S.login(cfg["email_address"], pw)
            msg = MIMEText("This is a test message from the 9 Mountains dashboard. "
                           "If you received it, outgoing email is working.")
            msg["Subject"] = "9 Mountains dashboard — test email"
            msg["From"] = cfg["display_from"] or cfg["email_address"]
            msg["To"] = to_addr
            S.sendmail(cfg["email_address"], [to_addr], msg.as_string())
            return jsonify({"ok": True, "message": f"Test email sent to {to_addr}."})
        finally:
            try: S.quit()
            except Exception: pass
    except Exception as e:
        msg = str(e)[:300]
        return jsonify({"ok": False, "error": f"SMTP failed: {msg}",
                        "hint": _email_connection_hint(msg, cfg["smtp_port"], "smtp")
                                or _email_basic_auth_hint(msg)}), 400

@app.route("/api/settings/theme", methods=["GET"])
def get_theme_setting():
    """Light, dark, or auto (follow the device). Stored app-wide in the same
    key-value settings table as the timezone."""
    return jsonify({"theme": _app_settings.get("theme", "light")})

@app.route("/api/settings/theme", methods=["POST"])
def set_theme_setting():
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only"}), 403
    theme = str((request.json or {}).get("theme", "")).strip().lower()
    if theme not in ("light", "dark", "auto"):
        return jsonify({"ok": False, "error": "Theme must be light, dark or auto"}), 400
    _app_settings["theme"] = theme
    db_exec("INSERT OR REPLACE INTO app_settings(key,value) VALUES(?,?)", ("theme", theme))
    return jsonify({"ok": True, "theme": theme})

@app.route("/api/settings/timezone", methods=["GET"])
def get_timezone_setting():
    return jsonify({"timezone": get_display_tz_name()})

@app.route("/api/settings/timezone", methods=["POST"])
def set_timezone_setting():
    data = request.json or {}
    tz = str(data.get("timezone","")).strip()
    if not tz:
        return jsonify({"ok": False, "error": "No timezone provided"}), 400
    if ZoneInfo is not None:
        try:
            ZoneInfo(tz)  # validates it's a real IANA zone name
        except Exception:
            return jsonify({"ok": False, "error": f"Unknown timezone: {tz}"}), 400
    _app_settings["display_timezone"] = tz
    db_exec("INSERT OR REPLACE INTO app_settings(key,value) VALUES(?,?)", ("display_timezone", tz))
    return jsonify({"ok": True, "timezone": tz})

def _validate_readonly_sql(sql):
    """Returns (ok, error_message). Only a single, standalone SELECT statement
    is allowed here — this is a read-only diagnostic tool for Admin, not a
    general SQL console. Any change (UPDATE/DELETE/INSERT/DROP/etc.) must go
    through the Turso dashboard directly, deliberately, outside this app.
    Enforced here on the server — never trust a client-side-only check for
    something this consequential."""
    s = (sql or "").strip()
    if not s:
        return False, "Query is empty."
    # Allow (and strip) a single trailing semicolon before checking for
    # additional statements stacked after it.
    s_check = s[:-1].strip() if s.endswith(";") else s
    if ";" in s_check:
        return False, "Only a single SELECT statement is allowed \u2014 remove anything after the ';'."
    # Strip leading SQL comments so a non-SELECT statement can't hide behind one.
    stripped = s_check
    while True:
        t = stripped.lstrip()
        if t.startswith("--"):
            nl = t.find("\n")
            stripped = t[nl+1:] if nl >= 0 else ""
        elif t.startswith("/*"):
            end = t.find("*/")
            stripped = t[end+2:] if end >= 0 else ""
        else:
            stripped = t
            break
    if not stripped.upper().startswith("SELECT"):
        return False, "Only SELECT queries are allowed here. For any changes, please use the Turso dashboard directly."
    return True, ""

ADMIN_SQL_DEFAULT_LIMIT = 500

@app.route("/api/admin/sql_query", methods=["POST"])
def admin_sql_query():
    """Read-only SQL query tool for Admin \u2014 SELECT statements only,
    validated server-side. Applies a default row cap if the query doesn't
    specify its own LIMIT, so a broad query can't return an unbounded result."""
    data = request.json or {}
    sql = str(data.get("sql", ""))
    ok, err = _validate_readonly_sql(sql)
    if not ok:
        return jsonify({"ok": False, "error": err}), 400

    s = sql.strip().rstrip(";").rstrip()
    has_limit = re.search(r"\bLIMIT\s+\d+\s*$", s, re.IGNORECASE) is not None
    exec_sql = s if has_limit else f"{s} LIMIT {ADMIN_SQL_DEFAULT_LIMIT + 1}"

    client = _new_conn()
    if not client:
        return jsonify({"ok": False, "error": "Could not connect to the database."}), 500
    try:
        rs = client.execute(exec_sql)
        cols = list(rs.columns) if hasattr(rs, "columns") else []
        rows = [list(tuple(r)) for r in rs.rows]
        truncated = (not has_limit) and len(rows) > ADMIN_SQL_DEFAULT_LIMIT
        if truncated:
            rows = rows[:ADMIN_SQL_DEFAULT_LIMIT]
        return jsonify({"ok": True, "columns": cols, "rows": rows,
                        "row_count": len(rows), "truncated": truncated})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:500]}), 400
    finally:
        try: client.close()
        except: pass

# ── Admin-editable Call Outcome / Stage dropdown options ─────────────────────
# These seed exactly the options that were previously hardcoded, so existing
# behaviour/data is unaffected until someone actually edits them in Admin.
# Stored as JSON in app_settings so they persist and apply to everyone.
DEFAULT_OUTCOME_OPTIONS = [
    {"value":"Connected","label":"Connected","icon":"✓"},
    {"value":"Engaged","label":"Engaged","icon":"💬"},
    {"value":"Voicemail","label":"Voicemail","icon":"📧"},
    {"value":"No Answer","label":"No Answer","icon":"📵"},
    {"value":"Wrong Number","label":"Wrong Number","icon":"⚠"},
    {"value":"Busy","label":"Busy","icon":"⏱"},
    {"value":"Line Dropped","label":"Line Dropped","icon":"📴"},
    {"value":"Email Sent Follow Up","label":"Email Sent Follow Up","icon":"✉"},
    {"value":"SLT Unavailable - Send Email","label":"SLT Unavailable - Send Email","icon":"📩"},
    {"value":"No Budget","label":"No Budget","icon":"💷"},
    {"value":"Info Requested - Will Reach Out","label":"Info Requested – Will Reach Out","icon":"📨"},
    {"value":"Not Interested","label":"Not Interested","icon":"✗"},
    {"value":"Interested","label":"Interested — Follow Up","icon":"★"},
    {"value":"Meeting secured","label":"Meeting Secured","icon":"🤝"},
]
DEFAULT_STAGE_OPTIONS = [
    {"value":"Contacted","label":"Contacted"},
    {"value":"Call back","label":"Call back"},
    {"value":"Interested","label":"Interested"},
    {"value":"Meeting secured","label":"Meeting secured"},
    {"value":"Not interested","label":"Not interested"},
    {"value":"Client","label":"Client"},
]

def get_dropdown_options(kind):
    key = f"dropdown_options_{kind}"
    raw = _app_settings.get(key)
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list) and parsed:
                return parsed
        except Exception:
            pass
    return DEFAULT_OUTCOME_OPTIONS if kind == "outcome" else DEFAULT_STAGE_OPTIONS

@app.route("/api/admin/dropdown_options", methods=["GET"])
def get_dropdown_options_api():
    kind = str(request.args.get("type","")).strip()
    if kind not in ("outcome","stage"):
        return jsonify({"ok": False, "error": "type must be 'outcome' or 'stage'"}), 400
    return jsonify({"ok": True, "options": get_dropdown_options(kind)})

@app.route("/api/admin/dropdown_options", methods=["POST"])
def save_dropdown_options_api():
    """Admin editing the Call Outcome / Stage option lists. Note: this only
    changes what's SELECTABLE going forward and what's stored for new
    entries — it deliberately does NOT change which specific outcomes count
    toward existing report metrics (Meaningful Interactions, A-Grade Calls,
    etc.), since that's a business-logic decision that shouldn't silently
    change just because a new option was added to a dropdown."""
    data = request.json or {}
    kind = str(data.get("type","")).strip()
    options = data.get("options")
    if kind not in ("outcome","stage"):
        return jsonify({"ok": False, "error": "type must be 'outcome' or 'stage'"}), 400
    if not isinstance(options, list) or not options:
        return jsonify({"ok": False, "error": "Provide a non-empty list of options"}), 400
    clean = []
    seen = set()
    for opt in options:
        if not isinstance(opt, dict): continue
        val = str(opt.get("value","")).strip()
        if not val or val in seen: continue
        seen.add(val)
        label = str(opt.get("label","")).strip() or val
        entry = {"value": val, "label": label}
        if kind == "outcome":
            entry["icon"] = str(opt.get("icon","")).strip()
        clean.append(entry)
    if not clean:
        return jsonify({"ok": False, "error": "No valid options after validation"}), 400
    key = f"dropdown_options_{kind}"
    val_json = json.dumps(clean)
    _app_settings[key] = val_json
    db_exec("INSERT OR REPLACE INTO app_settings(key,value) VALUES(?,?)", (key, val_json))
    return jsonify({"ok": True, "options": clean})

@app.route("/api/admin/suggest_icon", methods=["POST"])
def admin_suggest_icon():
    """Suggest a single, appropriate emoji icon for a new Call Outcome label,
    using OpenAI — the fixed picker only covers a modest set of common icons,
    so this gives a broader, better-tailored option for anything unusual."""
    if not OPENAI_API_KEY:
        return jsonify({"ok": False,
            "error": "AI is not configured. Add the OPENAI_API_KEY environment variable in Render."}), 400
    data = request.json or {}
    label = str(data.get("label","")).strip()[:100]
    if not label:
        return jsonify({"ok": False, "error": "Type a label first, then ask for a suggestion."}), 400
    try:
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
            json={"model": OPENAI_MODEL, "messages": [
                {"role": "system", "content": "You suggest a single emoji to represent a phone-call outcome "
                 "label in a CRM dropdown (e.g. 'Voicemail' -> a phone/message-style emoji, 'Meeting Secured' "
                 "-> a handshake-style emoji). Reply with ONLY the emoji character itself, nothing else — no "
                 "words, no explanation, no quotes, no punctuation."},
                {"role": "user", "content": f"Call outcome: {label}"},
            ], "temperature": 0.3, "max_tokens": 10},
            timeout=20)
        if resp.status_code != 200:
            return jsonify({"ok": False, "error": f"OpenAI error {resp.status_code}: {resp.text[:200]}"}), 502
        out = resp.json()
        icon = (out.get("choices") or [{}])[0].get("message", {}).get("content", "").strip()
        icon = icon.strip("\"' \n\t")
        if not icon:
            return jsonify({"ok": False, "error": "Empty response from OpenAI"}), 502
        # Defensive cap — most emoji are 1-2 codepoints, some (flags, family
        # groups, skin-tone modifiers) run longer; this comfortably covers
        # those without letting a runaway text response through.
        return jsonify({"ok": True, "icon": icon[:8]})
    except Exception as e:
        return jsonify({"ok": False, "error": f"AI request failed: {str(e)[:200]}"}), 500

# Initialize on import - never let DB issues crash the app
try:
    db_init()
    db_load_state()
except Exception as _e:
    print(f"[Turso] FATAL during init (continuing without DB): {_e}")
    import traceback; traceback.print_exc()

def cache_get(key,max_age=180):
    if key in _cache:
        ts,val=_cache[key]
        if (datetime.utcnow()-ts).total_seconds()<max_age*60: return val
    return None

# The prospects/new/late/old/milestones sources are each built from large CC
# bulk-file scans (the annual-returns file alone has 600,000+ rows) and can
# add up to several hundred MB combined once a few different ones have been
# computed over the course of a day. On a memory-capped instance (e.g.
# Render's free 512MB tier), letting them all accumulate in _cache forever —
# which is what happens by default, since nothing ever evicts old entries —
# risks an out-of-memory crash exactly like the one that just happened.
# Cap how many of these large sources can be held at once; anything older
# gets dropped and will simply be recomputed on next access, same as if it
# had expired normally.
#
# NOTE: this limit was briefly bumped to 3 to make room for a Custom Report
# cache that turned out to store the ENTIRE national charity classification/
# area datasets (269,000+ charities) — that immediately caused a real
# out-of-memory crash (see Render logs, 2026-07-28). It's back to 2. The
# replacement caches (classif_called_map/area_called_map — see
# _get_called_classification_map) are scoped to only the charities that have
# actually been called, not the whole country, so they're small enough not
# to need this eviction pool at all.
# Dropped from 2 to 1 after repeated out-of-memory restarts on Render: each of
# these datasets is large, and holding two at once was enough to tip a 512MB
# instance over when a bulk scan was also running. One is recomputed on demand
# if it's been evicted, which is slower but survives.
_LARGE_SOURCE_CACHE_LIMIT = 1
def _is_large_source_key(k):
    return (k=="prospects" or k=="late" or k=="old_charities" or k.startswith("new_")
            or k.startswith("milestones_") or k.startswith("area_regs_") or k.startswith("classif_regs_"))
def _evict_stale_large_sources():
    large_keys=[k for k in _cache if _is_large_source_key(k)]
    if len(large_keys) <= _LARGE_SOURCE_CACHE_LIMIT: return
    large_keys.sort(key=lambda k: _cache[k][0])  # oldest first
    evicted=large_keys[:-_LARGE_SOURCE_CACHE_LIMIT]
    for k in evicted:
        del _cache[k]
    print(f"  [cache] evicted stale large sources to free memory: {evicted}")
    import gc; gc.collect()

def cache_set(key,val):
    _cache[key]=(datetime.utcnow(),val)
    if _is_large_source_key(key):
        _evict_stale_large_sources()

def flt(v):
    try: return float(v) if v else 0.0
    except: return 0.0

def stream_zip_csv(url, needed_cols=None):
    # Spooled to a temp FILE rather than a BytesIO. The main charity extract is
    # ~43MB compressed, so buffering it in memory cost that much RAM for the
    # whole scan, on top of the decompressed rows being parsed — a large part
    # of why this instance kept hitting Render's 512MB ceiling. Reading the zip
    # from disk keeps only the current row in memory. The temp file is removed
    # in the finally below even if the caller abandons the generator early.
    tmp = tempfile.NamedTemporaryFile(prefix="ccbulk_", suffix=".zip", delete=False)
    tmp_path = tmp.name
    try:
        r=requests.get(url,timeout=180,stream=True)
        r.raise_for_status()
        size=0
        for chunk in r.iter_content(chunk_size=1024*1024):
            if chunk:
                tmp.write(chunk); size+=len(chunk)
        tmp.flush(); tmp.close()
        print(f"  Downloaded {size//1024}KB from {url.split('/')[-1]} (spooled to disk)")
        with zipfile.ZipFile(tmp_path) as z:
            inner=z.namelist()[0]
            with z.open(inner) as f:
                header=f.readline().decode('utf-8',errors='replace').rstrip('\r\n')
                all_cols=[c.strip().lower() for c in header.split('\t')]
                print(f"  [stream_zip_csv] {url.split('/')[-1]} actual columns: {all_cols}")
                keep={i:c for i,c in enumerate(all_cols) if not needed_cols or c in needed_cols}
                if needed_cols and not keep:
                    print(f"  [stream_zip_csv] WARNING: none of {sorted(needed_cols)} matched the actual columns above")
                count=0
                for raw in f:
                    try:
                        fields=raw.decode('utf-8',errors='replace').rstrip('\r\n').split('\t')
                        row={c:(fields[i].strip() if i<len(fields) else '') for i,c in keep.items()}
                        row={k:('' if v.lower() in ('nan','none') else v) for k,v in row.items()}
                        yield row; count+=1
                    except GeneratorExit:
                        # The caller stopped early (a `break`). This MUST be
                        # allowed to propagate: a bare `except` swallows it,
                        # the loop carries on, and Python then raises
                        # "generator ignored GeneratorExit" — which is exactly
                        # what happened, and meant an early break never
                        # actually stopped the scan.
                        raise
                    except Exception:
                        continue
        print(f"  Streamed {count} rows")
    finally:
        try:
            if not tmp.closed: tmp.close()
        except Exception: pass
        try: os.unlink(tmp_path)
        except Exception: pass
        import gc; gc.collect()

def classify(ti,stat,pct,cont):
    l=[]
    if 250_000<=ti<=3_000_000 and 50_000<=stat<=300_000 and 10<=pct<=40: l.append("Best Immediate")
    if 150_000<=ti<=1_500_000 and 10_000<=stat<=100_000: l.append("Readiness Package")
    if 500_000<=ti<=5_000_000 and 100_000<=cont<=500_000 and (cont/ti*100<35 if ti>0 else False): l.append("Contract Growth")
    if 500_000<=ti<=5_000_000 and stat>=200_000 and 40<=pct<=70: l.append("Retention/Replacement")
    return l

def build_flags(ti,te,stat,pstat,pgc,cont):
    f=[]
    if ti>0 and te>=ti*0.95: f.append({"label":"Spend≥Income","cls":"red"})
    if pstat>0 and stat<pstat*0.9: f.append({"label":"Stat↓10%+","cls":"orange"})
    if pgc>0 and cont==0: f.append({"label":"Lost contracts","cls":"red"})
    return f

def bg_run(key,fn):
    with _bg_lock:
        if _bg_status.get(key)=="loading": return
        _bg_status[key]="loading"
    def _w():
        try:
            result=fn(); cache_set(key,result); print(f"BG {key}: done")
        except Exception as e:
            import traceback; print(f"BG {key} ERROR: {traceback.format_exc()}")
        finally:
            with _bg_lock: _bg_status[key]="idle"
            # These builds create and discard very large intermediate
            # structures. Without an explicit collection the freed memory can
            # sit unreclaimed until the next allocation pressure — which on a
            # 512MB instance is often the restart itself.
            import gc; gc.collect()
    threading.Thread(target=_w,daemon=True).start()

def bg_check(key,empty):
    cached=cache_get(key,max_age=60)
    if cached: return jsonify(cached)
    with _bg_lock: s=_bg_status.get(key,"idle")
    if s=="loading": return jsonify({"status":"loading","message":"Loading…",**empty}),202
    return None

def compute_prospects():
    PC={"registered_charity_number","income_from_government_grants",
        "income_from_government_contracts","total_gross_income",
        "total_gross_expenditure","fin_period_end_date"}
    CC={"registered_charity_number","charity_name","charity_contact_web",
        "charity_registration_status","charity_contact_phone","charity_contact_email",
        "charity_contact_address3","charity_contact_address4",
        "charity_activities","charity_type"}
    latest={}; prev={}
    for row in stream_zip_csv(PARTA_URL,PC):
        reg=row.get("registered_charity_number","").strip()
        if not reg: continue
        yr=row.get("fin_period_end_date","")[:10]
        if reg not in latest or yr>latest[reg].get("fin_period_end_date",""):
            if reg in latest: prev[reg]=latest[reg]
            latest[reg]=row
        elif reg not in prev or yr>prev[reg].get("fin_period_end_date",""):
            prev[reg]=row

    # PRE-FILTER: figure out which charities pass financial criteria BEFORE loading contacts
    # This saves ~200MB by only storing contact info for ~5K prospects, not all 200K charities
    prospect_regs = set()
    for reg, row in latest.items():
        ti=flt(row.get("total_gross_income"))
        if ti<150_000 or ti>5_000_000: continue
        gg=flt(row.get("income_from_government_grants"))
        gc=flt(row.get("income_from_government_contracts"))
        stat=gg+gc; pct=round(stat/ti*100,1) if ti>0 else 0.0
        if classify(ti,stat,pct,gc):
            prospect_regs.add(reg)
            prospect_regs.add(reg.lstrip("0"))

    # The financial rows for every charity in the country have now served their
    # purpose — only prospects survive the classify() check in the loop below,
    # so dropping the rest here is behaviour-neutral and frees the bulk of what
    # this function holds (roughly 200,000 rows down to a few thousand) BEFORE
    # the next bulk scan starts. Peak memory is what matters on a 512MB
    # instance, and the peak was these two dicts overlapping the charity scan.
    latest={r:v for r,v in latest.items() if r in prospect_regs}
    prev={r:v for r,v in prev.items() if r in prospect_regs}
    import gc; gc.collect()

    # Only load contact info for prospects (much smaller memory footprint)
    contacts={}
    for row in stream_zip_csv(CHARITY_URL,CC):
        reg=row.get("registered_charity_number","").strip()
        if reg in prospect_regs and row.get("charity_name",""):
            contacts[reg]={"name":row.get("charity_name",""),
                           "website":row.get("charity_contact_web",""),
                           "phone":row.get("charity_contact_phone",""),
                           "email":row.get("charity_contact_email",""),
                           "town":row.get("charity_contact_address3",""),
                           "county":row.get("charity_contact_address4",""),
                           "status":row.get("charity_registration_status",""),
                           "activities":row.get("charity_activities",""),
                           "charity_type":row.get("charity_type","")}

    results={"best":[],"readiness":[],"contract":[],"retention":[]}
    for reg,row in latest.items():
        ti=flt(row.get("total_gross_income"))
        if ti<150_000 or ti>5_000_000: continue
        te=flt(row.get("total_gross_expenditure"))
        gg=flt(row.get("income_from_government_grants"))
        gc=flt(row.get("income_from_government_contracts"))
        stat=gg+gc; pct=round(stat/ti*100,1) if ti>0 else 0.0
        yr=row.get("fin_period_end_date","")[:4]
        pr=prev.get(reg,{}); pgg=flt(pr.get("income_from_government_grants")); pgc=flt(pr.get("income_from_government_contracts")); pstat=pgg+pgc
        lists=classify(ti,stat,pct,gc)
        if not lists: continue
        ct=contacts.get(reg,{}) or contacts.get(reg.lstrip("0"),{}) or {}
        fin={"total_income":ti,"total_expenditure":te,"gov_grants":gg,"gov_contracts":gc,
             "statutory":stat,"stat_pct":pct,"prev_grants":pgg,"prev_contracts":pgc,
             "prev_statutory":pstat,"fin_year":yr,"flags":build_flags(ti,te,stat,pstat,pgc,gc)}
        obj={"reg_number":reg,"name":ct.get("name",""),"website":ct.get("website",""),
             "phone":ct.get("phone",""),"email":ct.get("email",""),
             "town":ct.get("town",""),"county":ct.get("county",""),
             "removed":str(ct.get("status","")).upper().strip() in ("REMOVED","D"),
             "financials":fin,"lists":lists}
        if "Best Immediate" in lists: results["best"].append(obj)
        if "Readiness Package" in lists: results["readiness"].append(obj)
        if "Contract Growth" in lists: results["contract"].append(obj)
        if "Retention/Replacement" in lists: results["retention"].append(obj)
    return {"lists":results,"counts":{k:len(v) for k,v in results.items()},
            "total":sum(len(v) for v in results.values()),
            "generated":datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")}

def compute_new(days):
    cutoff=(datetime.utcnow()-timedelta(days=int(days))).strftime("%Y-%m-%d")
    COLS={"registered_charity_number","charity_name","date_of_registration",
          "charity_registration_status","charity_contact_web",
          "charity_contact_phone","charity_contact_email",
          "charity_contact_address3","charity_contact_address4",
          "charity_activities","charity_type"}
    results=[]
    for row in stream_zip_csv(CHARITY_URL,COLS):
        if row.get("charity_registration_status","").upper().strip() not in ("REGISTERED","R"): continue
        dt=row.get("date_of_registration","")[:10]
        if dt>=cutoff:
            results.append({"reg_number":row.get("registered_charity_number",""),
                            "name":row.get("charity_name",""),"date_registered":dt,
                            "website":row.get("charity_contact_web",""),
                            "phone":row.get("charity_contact_phone",""),
                            "email":row.get("charity_contact_email",""),
                            "town":row.get("charity_contact_address3",""),
                            "county":row.get("charity_contact_address4",""),
                            "activities":row.get("charity_activities",""),
                            "charity_type":row.get("charity_type",""),
                            "status":"Active"})
    results.sort(key=lambda x:x.get("date_registered",""),reverse=True)
    return {"charities":results,"count":len(results),"days":days,"cutoff":cutoff}

def compute_late():
    today=datetime.utcnow().date()
    PC={"registered_charity_number","ar_due_date","latest_fin_period_submitted_ind",
        "total_gross_income","fin_period_end_date"}
    NC={"registered_charity_number","charity_name","charity_contact_phone",
        "charity_contact_email","charity_contact_address3","charity_contact_address4",
        "charity_contact_web","charity_registration_status",
        "charity_activities","charity_type"}
    latest={}
    for row in stream_zip_csv(PARTA_URL,PC):
        reg=row.get("registered_charity_number","").strip()
        if not reg: continue
        yr=row.get("fin_period_end_date","")[:10]
        if reg not in latest or yr>latest[reg].get("fin_period_end_date",""):
            # Drop the reg number from the stored value — it's redundant with
            # the dict key, and this dict can hold 150-200k+ entries, so
            # trimming even one small field per entry adds up.
            latest[reg]={k:v for k,v in row.items() if k!="registered_charity_number"}

    # PRE-FILTER: determine which charities are late, then only load contacts for those
    late_regs = set()
    late_data = {}
    for reg,row in latest.items():
        if row.get("latest_fin_period_submitted_ind","").upper().strip() not in ("FALSE","0","NO","N"): continue
        due_str=row.get("ar_due_date","")[:10]
        if not due_str: continue
        try: due_d=datetime.strptime(due_str,"%Y-%m-%d").date()
        except: continue
        if due_d>=today: continue
        ml=round((today-due_d).days/30.4,1)
        late_regs.add(reg)
        late_data[reg]={"due_date":str(due_d),"months_late":ml,
                        "latest_income":flt(row.get("total_gross_income",""))}

    # Only load contact info for late charities (much smaller dict)
    contacts={}
    for row in stream_zip_csv(CHARITY_URL,NC):
        reg=row.get("registered_charity_number","").strip()
        if reg in late_regs:
            contacts[reg]={"name":row.get("charity_name",""),
                           "phone":row.get("charity_contact_phone",""),
                           "email":row.get("charity_contact_email",""),
                           "town":row.get("charity_contact_address3",""),
                           "county":row.get("charity_contact_address4",""),
                           "website":row.get("charity_contact_web",""),
                           "status":row.get("charity_registration_status",""),
                           "activities":row.get("charity_activities",""),
                           "charity_type":row.get("charity_type","")}

    results=[]
    for reg, d in late_data.items():
        ct=contacts.get(reg,{})
        results.append({"reg_number":reg,"name":ct.get("name",reg) or reg,
                        "due_date":d["due_date"],"months_late":d["months_late"],
                        "latest_income":d["latest_income"],
                        "phone":ct.get("phone",""),"email":ct.get("email",""),
                        "town":ct.get("town",""),"county":ct.get("county",""),
                        "website":ct.get("website",""),
                        "activities":ct.get("activities",""),
                        "charity_type":ct.get("charity_type",""),
                        "removed":str(ct.get("status","")).upper().strip() in ("REMOVED","D")})
    results.sort(key=lambda x:x.get("months_late",0),reverse=True)
    o12=len([r for r in results if r["months_late"]>12])
    b612=len([r for r in results if 6<=r["months_late"]<=12])
    u6=len([r for r in results if r["months_late"]<6])
    return {"charities":results,"count":len(results),"over_12":o12,"bet_6_12":b612,"under_6":u6}

def compute_old():
    today=datetime.utcnow().date(); cutoff_yr=today.year-40
    PC={"registered_charity_number","income_from_government_grants",
        "income_from_government_contracts","total_gross_income","fin_period_end_date"}
    CC={"registered_charity_number","charity_name","date_of_registration",
        "charity_registration_status","charity_contact_web",
        "charity_contact_phone","charity_contact_email",
        "charity_contact_address3","charity_contact_address4",
        "charity_activities","charity_type"}
    pl={}
    for row in stream_zip_csv(PARTA_URL,PC):
        reg=row.get("registered_charity_number","").strip()
        if not reg: continue
        yr=row.get("fin_period_end_date","")[:10]
        if reg not in pl or yr>pl[reg].get("fin_period_end_date",""): pl[reg]=row
    results=[]
    for row in stream_zip_csv(CHARITY_URL,CC):
        if row.get("charity_registration_status","").upper().strip() not in ("REGISTERED","R"): continue
        dt=row.get("date_of_registration","")[:10]
        if not dt or len(dt)<4: continue
        try: ry=int(dt[:4])
        except: continue
        if ry>cutoff_yr: continue
        reg=row.get("registered_charity_number","").strip()
        if not reg: continue
        fin=pl.get(reg,{})
        if flt(fin.get("income_from_government_grants"))+flt(fin.get("income_from_government_contracts"))>0: continue
        web=row.get("charity_contact_web","")
        results.append({"reg_number":reg,"name":row.get("charity_name","") or reg,
                        "website":web if web not in ("nan","None") else "",
                        "phone":row.get("charity_contact_phone",""),
                        "email":row.get("charity_contact_email",""),
                        "town":row.get("charity_contact_address3",""),
                        "county":row.get("charity_contact_address4",""),
                        "date_registered":dt,"age_years":today.year-ry,
                        "total_income":flt(fin.get("total_gross_income","")),
                        "activities":row.get("charity_activities",""),
                        "charity_type":row.get("charity_type",""),
                        "fin_year":fin.get("fin_period_end_date","")[:4]})
    results.sort(key=lambda x:x.get("date_registered",""))
    return {"charities":results,"count":len(results)}

@app.route("/")
def index(): return render_template("index.html")

@app.route("/api/rc/config")
def rc_config():
    """Expose non-secret RC config to the frontend for the Embeddable widget."""
    return jsonify({
        "client_id":  RC_EMBEDDABLE_CLIENT_ID,
        "server_url": RC_SERVER_URL,
        "configured": bool(RC_EMBEDDABLE_CLIENT_ID)
    })

@app.route("/healthz")
def healthz():
    """Lightweight keep-alive endpoint for an external uptime pinger (no heavy work)."""
    return "ok", 200

@app.route("/api/prospects")
def api_prospects():
    r=bg_check("prospects",{"lists":{"best":[],"readiness":[],"contract":[],"retention":[]},"counts":{},"total":0})
    if r: return r
    bg_run("prospects",compute_prospects)
    return jsonify({"status":"loading","message":"Loading charity data from Charity Commission…",
                    "lists":{"best":[],"readiness":[],"contract":[],"retention":[]},"counts":{},"total":0}),202

@app.route("/api/new_charities")
def api_new_charities():
    days=request.args.get("days","30"); key=f"new_{days}"
    r=bg_check(key,{"charities":[],"count":0,"days":days,"cutoff":""})
    if r: return r
    bg_run(key,lambda:compute_new(days))
    return jsonify({"status":"loading","message":"Loading newly registered charities…",
                    "charities":[],"count":0,"days":days,"cutoff":""}),202

@app.route("/api/late_accounts")
def api_late_accounts():
    r=bg_check("late",{"charities":[],"count":0,"over_12":0,"bet_6_12":0,"under_6":0})
    if r: return r
    bg_run("late",compute_late)
    return jsonify({"status":"loading","message":"Loading late accounts…",
                    "charities":[],"count":0,"over_12":0,"bet_6_12":0,"under_6":0}),202

@app.route("/api/old_charities")
def api_old_charities():
    r=bg_check("old_charities",{"charities":[],"count":0})
    if r: return r
    bg_run("old_charities",compute_old)
    return jsonify({"status":"loading","message":"Loading established charities…",
                    "charities":[],"count":0}),202

@app.route("/api/search")
def api_search():
    term=request.args.get("q","").strip()
    if not term: return jsonify([])
    COLS={"registered_charity_number","charity_name","charity_registration_status",
          "charity_contact_web","charity_contact_phone","charity_contact_email",
          "charity_contact_address3","charity_contact_address4","date_of_removal",
          "charity_activities","organisation_number","charity_company_registration_number",
          "linked_charity_number","date_of_registration","charity_type",
          "latest_acc_fin_period_start_date","latest_acc_fin_period_end_date",
          "latest_expenditure","charity_gift_aid","charity_has_land"}
    results=[]; is_num=term.isdigit()
    for row in stream_zip_csv(CHARITY_URL,COLS):
        reg=row.get("registered_charity_number","").strip()
        name=row.get("charity_name","")
        if is_num:
            if reg!=term: continue
        else:
            if term.upper() not in name.upper(): continue
        rem=row.get("date_of_removal","")
        results.append({"reg_number":reg,"name":name,"status":"Removed" if rem else "Active",
                        "phone":row.get("charity_contact_phone",""),"email":row.get("charity_contact_email",""),
                        "town":row.get("charity_contact_address3",""),"county":row.get("charity_contact_address4",""),
                        "website":row.get("charity_contact_web",""),"financials":{},"lists":[],
                        "activities":row.get("charity_activities",""),
                        "organisation_number":row.get("organisation_number",""),
                        "company_number":row.get("charity_company_registration_number",""),
                        "charity_suffix":row.get("linked_charity_number","") or "0",
                        "date_registered":row.get("date_of_registration","")[:10],
                        "charity_type":row.get("charity_type",""),
                        "fin_year_start":row.get("latest_acc_fin_period_start_date","")[:10],
                        "fin_year_end":row.get("latest_acc_fin_period_end_date","")[:10],
                        "latest_expenditure":row.get("latest_expenditure",""),
                        "gift_aid":row.get("charity_gift_aid",""),
                        "has_land":row.get("charity_has_land","")})
        if len(results)>=25: break
    return jsonify(results)

def _split_regs(s):
    """Registration numbers typed or pasted any way: commas, spaces, semicolons, | or new lines."""
    return {t for t in re.split(r"[\s,;|]+", str(s or "")) if t}

def _run_advanced_search(criteria, limit=50000):
    """Core advanced-search logic, usable both by the /api/advanced_search endpoint
    and by anything that needs to run a SAVED search live (e.g. the Daily Calling
    'Charity Search (saved)' source), since saved searches only store the filter
    criteria, not stale results."""
    nq=str(criteria.get("name","")).upper().strip()
    rq_set=_split_regs(criteria.get("reg_number",""))
    pq=str(criteria.get("postcode","")).upper().strip()
    cq=str(criteria.get("county","")).upper().strip()
    areas=criteria.get("area_of_operation") or []
    if isinstance(areas, str): areas=[a.strip() for a in areas.split(",") if a.strip()]
    area_regs = _get_regs_for_areas(areas) if areas else None
    what_names=criteria.get("what_class") or []
    if isinstance(what_names, str): what_names=[a.strip() for a in what_names.split(",") if a.strip()]
    what_class_regs = _get_regs_for_classification("what", what_names) if what_names else None
    who_names=criteria.get("who_class") or []
    if isinstance(who_names, str): who_names=[a.strip() for a in who_names.split(",") if a.strip()]
    who_class_regs = _get_regs_for_classification("who", who_names) if who_names else None
    how_names=criteria.get("how_class") or []
    if isinstance(how_names, str): how_names=[a.strip() for a in how_names.split(",") if a.strip()]
    how_class_regs = _get_regs_for_classification("how", how_names) if how_names else None
    # A single term ("cancer") stays exactly as before. Several terms
    # separated by "|" (as the AI-assisted search sends, e.g.
    # "cancer|oncology|tumour|chemotherapy") match on ANY of them — built for
    # the AI term-expansion feature, but usable directly too.
    wq_terms=[t.strip() for t in str(criteria.get("what","")).upper().split("|") if t.strip()]
    # Terms must START at a word boundary — "SPORT" matches "sports"/"sporting" but not
    # "transport" — while still matching inside the word, so a stem such as "AUTIS"
    # finds autism, autistic and autistic-spectrum. Done with plain str.find (C speed)
    # rather than a big regex alternation, which was ~10x slower over 200k charities.
    # A term that merely extends a shorter term ("SPORTS CLUB" vs "SPORTS") can never
    # match anything extra, so it is dropped up front.
    _kept = []
    for _t in sorted(set(wq_terms), key=len):
        if not any(_t.startswith(k) for k in _kept): _kept.append(_t)
    wq_terms = _kept
    def _what_hit(text, _terms=wq_terms):
        for t in _terms:
            i = text.find(t)
            while i != -1:
                if i == 0 or not text[i-1].isalnum(): return True
                i = text.find(t, i+1)
        return False
    lq_terms=[t.strip() for t in str(criteria.get("location","")).upper().split("|") if t.strip()]
    lq=lq_terms[0] if len(lq_terms)==1 else ""
    sq=str(criteria.get("reg_status","registered")).strip()
    imin=flt(criteria.get("inc_min","")); imax=flt(criteria.get("inc_max","")) or float("inf")
    emin=flt(criteria.get("exp_min","")); emax=flt(criteria.get("exp_max","")) or float("inf")
    df=str(criteria.get("reg_date_from","")).strip(); dt=str(criteria.get("reg_date_to","")).strip()
    tq=str(criteria.get("charity_type","")).upper().strip()
    # "filed" = the register shows a latest accounts period (the charity has filed accounts);
    # "not_filed" = it has never filed any. Blank = don't filter.
    accq=str(criteria.get("accounts","")).strip().lower()
    if accq not in ("filed","not_filed"): accq=""
    limit = max(1, min(int(limit or 50000), 200000))
    COLS={"registered_charity_number","charity_name","charity_registration_status",
          "date_of_registration","date_of_removal","charity_contact_web",
          "charity_contact_phone","charity_contact_email",
          "charity_contact_address1","charity_contact_address2",
          "charity_contact_address3","charity_contact_address4","charity_contact_address5",
          "charity_contact_postcode","charity_activities","charity_type","latest_income",
          "organisation_number","charity_company_registration_number","linked_charity_number",
          "latest_acc_fin_period_start_date","latest_acc_fin_period_end_date",
          "latest_expenditure","charity_gift_aid","charity_has_land"}
    rq_norm = {t.lstrip("0") for t in rq_set if t.lstrip("0")}
    reg_claimed = set()          # numbers that ARE some charity's registration number
    results=[]
    truncated=False
    for row in stream_zip_csv(CHARITY_URL,COLS):
        if rq_set:
            _r0 = row.get("registered_charity_number","").strip()
            if _r0 in rq_set: reg_claimed.add(_r0)
        st=row.get("charity_registration_status","").upper().strip()
        if sq=="registered" and st not in ("REGISTERED","R"): continue
        if sq=="removed" and st not in ("REMOVED","D"): continue
        name=row.get("charity_name","")
        if nq and nq not in name.upper(): continue
        reg=row.get("registered_charity_number","").strip()
        _via_other = ""
        if rq_set and reg not in rq_set:
            _org = str(row.get("organisation_number","")).strip().lstrip("0")
            _co = str(row.get("charity_company_registration_number","")).strip().lstrip("0")
            if _co and _co in rq_norm: _via_other = "company:" + _co
            elif _org and _org in rq_norm: _via_other = "org:" + _org
            else: continue
        if area_regs is not None and reg not in area_regs: continue
        if what_class_regs is not None and reg not in what_class_regs: continue
        if who_class_regs is not None and reg not in who_class_regs: continue
        if how_class_regs is not None and reg not in how_class_regs: continue
        pc=row.get("charity_contact_postcode","").upper()
        if pq and not pc.startswith(pq): continue
        county=row.get("charity_contact_address4","").upper()
        if cq and cq not in county: continue
        what=row.get("charity_activities","").upper()
        if wq_terms and not _what_hit(what): continue
        if lq_terms:
            addr_blob = " ".join([row.get("charity_contact_address1",""), row.get("charity_contact_address2",""),
                                   row.get("charity_contact_address3",""), row.get("charity_contact_address4",""),
                                   row.get("charity_contact_address5",""), row.get("charity_contact_postcode","")]).upper()
            if not any(t in addr_blob for t in lq_terms): continue
        ctype=row.get("charity_type","").upper()
        if tq and tq not in ctype: continue
        if accq:
            _has_acc = bool((row.get("latest_acc_fin_period_end_date","") or "").strip())
            if (accq=="filed") != _has_acc: continue
        inc=flt(row.get("latest_income",""))
        if imin and inc<imin: continue
        if imax<float("inf") and inc>imax: continue
        exp=flt(row.get("latest_expenditure",""))
        if emin and exp<emin: continue
        if emax<float("inf") and exp>emax: continue
        dtreg=row.get("date_of_registration","")[:10]
        if df and dtreg<df: continue
        if dt and dtreg>dt: continue
        results.append({"reg_number":reg,"name":name,"status":st,"latest_income":inc,
                        "date_registered":dtreg,"website":row.get("charity_contact_web",""),
                        "phone":row.get("charity_contact_phone",""),"email":row.get("charity_contact_email",""),
                        "town":row.get("charity_contact_address3",""),"county":row.get("charity_contact_address4",""),
                        "postcode":pc,"activities":row.get("charity_activities",""),
                        "charity_type":row.get("charity_type",""),"financials":{},"lists":[],
                        "organisation_number":row.get("organisation_number",""),
                        "company_number":row.get("charity_company_registration_number",""),
                        "charity_suffix":row.get("linked_charity_number","") or "0",
                        "fin_year_start":row.get("latest_acc_fin_period_start_date","")[:10],
                        "fin_year_end":row.get("latest_acc_fin_period_end_date","")[:10],
                        "latest_expenditure":row.get("latest_expenditure",""),
                        "gift_aid":row.get("charity_gift_aid",""),
                        "has_land":row.get("charity_has_land",""),
                        "_via_other":_via_other})
        if len(results)>=limit:
            truncated=True
            break
    if rq_set:
        # A number that is a real registration number never also counts as someone's company number.
        results = [r for r in results if not r.get("_via_other") or r["_via_other"].split(":",1)[1] not in reg_claimed]
        for r in results:
            _v = r.pop("_via_other", "")
            if _v: r["matched_by"] = "Company no." if _v.startswith("company") else "Organisation no."
    else:
        for r in results: r.pop("_via_other", None)
    return results, truncated

@app.route("/api/ai/expand_search_terms", methods=["POST"])
def api_ai_expand_search_terms():
    """Turns a plain-language brief (one line, or several pasted groups such as
    "Sports and grassroots organisations - ...; Community organisations - ...")
    into (a) a broad list of terms likely to appear in a charity's own activities
    description and (b) any other Advanced Search filters the brief states —
    location(s), income range, expenditure range, charity type.

    Still ONE OpenAI call, not one per charity: the fast, memory-bounded search
    does the actual filtering. The AI's only job is to expand the brief so that
    nothing is missed, then the user reviews the result before it is applied."""
    if not OPENAI_API_KEY:
        return jsonify({"ok": False,
            "error": "AI is not configured. Add the OPENAI_API_KEY environment variable."}), 400
    data = request.json or {}
    need = str(data.get("need", "")).strip()[:3000]
    if not need:
        return jsonify({"ok": False, "error": "Describe what you're looking for first."}), 400
    _today = datetime.utcnow().date()
    system = (
        f"Today's date is {_today.isoformat()}. "
        "You help a UK charity-sector sales team search the Charity Commission register. Each charity has a "
        "short plain-text description of its activities, written by the charity. A search matches if ANY of "
        "your terms appears in that description, with each term matched from the START of a word onward "
        "(so the stem 'autis' matches autism, autistic and autistic-spectrum, but 'sport' will not match "
        "'transport').\n\n"
        "The user's brief may contain several groups or bullet points. Cover EVERY group — never drop one.\n\n"
        "Goal: HIGH RECALL. Return 30-60 terms in total, mixing:\n"
        "- the obvious wording from the brief, in each way a charity might phrase it (e.g. 'autism', 'autistic', "
        "'autistic spectrum', 'asd');\n"
        "- close synonyms, related activities, typical beneficiaries and typical charity types (e.g. 'sports club', "
        "'football', 'cricket', 'rugby', 'swimming', 'youth sport', 'physical activity', 'grassroots');\n"
        "- abbreviations and acronyms people really use (ADHD, ASD, SEN, SEND), and UK/US spelling and "
        "hyphen/space variants (e.g. 'neurodiversity' and 'neuro-diversity', 'neurodivergent');\n"
        "- short word STEMS that safely catch several forms ('autis', 'neurodiver', 'dyslex', 'learning disab').\n"
        "Each term is 1-4 words, lower case, under 40 characters. Avoid single generic words that would match "
        "unrelated charities (e.g. 'community', 'support', 'local', 'group', 'service', 'people') unless combined "
        "into a specific phrase such as 'community centre' or 'community development'.\n\n"
        "ALSO extract any other filters the brief explicitly states; leave them empty/null when not stated — "
        "never guess:\n"
        "- locations: UK towns, cities, counties, regions or postcode areas (e.g. ['London','Manchester','SW1']);\n"
        "- inc_min / inc_max: annual income range in GBP as whole numbers ('over £1m' -> inc_min 1000000; "
        "'between 100k and 5m' -> 100000 and 5000000);\n"
        "- exp_min / exp_max: annual expenditure range in GBP, same rules;\n"
        "- charity_type: one of 'CIO', 'Charitable Company', 'Trust' only if stated.\n"
        "- reg_date_from / reg_date_to: registration date range as YYYY-MM-DD. 'registered in the last N years' -> from = today minus N years, to = today. "
        "'running for N years', 'N years old' or 'about N years' -> a window of six months either side: from = today minus (N+0.5) years, to = today minus (N-0.5) years. "
        "'registered in 2023' -> 2023-01-01 to 2023-12-31. 'newly registered' on its own (no number) -> the last 2 years.\n"
        "- accounts: 'filed' if the brief says the charity has filed / submitted its accounts or annual return; 'not_filed' if it says they have NOT filed / "
        "have never filed accounts; otherwise empty string.\n"
        "If the brief states no cause area or topic (it only describes dates, size, place or accounts), return an EMPTY terms list.\n\n"
        "Reply with ONLY a JSON object, no markdown, in exactly this shape: "
        '{"terms":["..."],"locations":[],"inc_min":null,"inc_max":null,"exp_min":null,"exp_max":null,"charity_type":"",'
        '"reg_date_from":"","reg_date_to":"","accounts":""}')
    try:
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
            json={"model": OPENAI_MODEL, "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": need},
            ], "temperature": 0.3, "max_tokens": 1500},
            timeout=45)
        if resp.status_code != 200:
            return jsonify({"ok": False, "error": f"OpenAI error {resp.status_code}: {resp.text[:200]}"}), 502
        out = resp.json()
        content = (out.get("choices") or [{}])[0].get("message", {}).get("content", "").strip()
        content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content.strip())
        parsed = None
        try:
            parsed = json.loads(content)
        except Exception:
            m = re.search(r"\{.*\}", content, re.S) or re.search(r"\[.*\]", content, re.S)
            if m:
                try: parsed = json.loads(m.group(0))
                except Exception: parsed = None
        if parsed is None:
            return jsonify({"ok": False, "error": "AI returned something that wasn't clean JSON — try rephrasing."}), 502
        if isinstance(parsed, list):        # tolerate the old array-only shape
            parsed = {"terms": parsed}
        if not isinstance(parsed, dict):
            return jsonify({"ok": False, "error": "Unexpected response shape from AI."}), 502
        # Cleaned defensively — this text ends up in a URL query string next.
        seen, terms = set(), []
        for t in (parsed.get("terms") or []):
            t = re.sub(r"[|]", " ", str(t)).strip()
            if t and len(t) <= 60 and t.lower() not in seen:
                seen.add(t.lower()); terms.append(t)
        terms = terms[:80]
        def _money(x):
            try:
                v = int(float(str(x).replace(",", "").replace("£", "")))
                return v if v > 0 else None
            except Exception:
                return None
        locs = []
        for l in (parsed.get("locations") or (parsed.get("location") if isinstance(parsed.get("location"), list) else [parsed.get("location")] if parsed.get("location") else [])):
            l = re.sub(r"[|]", " ", str(l or "")).strip()
            if l and len(l) <= 40 and l not in locs: locs.append(l)
        ctype = str(parsed.get("charity_type") or "").strip()
        if ctype not in ("CIO", "Charitable Company", "Trust"): ctype = ""
        filters = {"locations": locs[:10],
                   "inc_min": _money(parsed.get("inc_min")), "inc_max": _money(parsed.get("inc_max")),
                   "exp_min": _money(parsed.get("exp_min")), "exp_max": _money(parsed.get("exp_max")),
                   "charity_type": ctype}
        def _iso(x):
            x = str(x or "").strip()[:10]
            return x if re.match(r"^\d{4}-\d{2}-\d{2}$", x) else ""
        filters["reg_date_from"] = _iso(parsed.get("reg_date_from"))
        filters["reg_date_to"] = _iso(parsed.get("reg_date_to"))
        _acc = str(parsed.get("accounts") or "").strip().lower()
        filters["accounts"] = _acc if _acc in ("filed", "not_filed") else ""
        _has_filter = bool(locs or filters["inc_min"] or filters["inc_max"] or filters["exp_min"] or filters["exp_max"]
                           or ctype or filters["reg_date_from"] or filters["reg_date_to"] or filters["accounts"])
        if not terms and not _has_filter:
            return jsonify({"ok": False, "error": "AI didn't return any usable terms or filters — try rephrasing."}), 502
        return jsonify({"ok": True, "terms": terms, "filters": filters})
    except requests.exceptions.Timeout:
        return jsonify({"ok": False, "error": "AI took too long to respond. Try again."}), 504
    except Exception as e:
        return jsonify({"ok": False, "error": f"AI request failed: {str(e)[:200]}"}), 500

@app.route("/api/advanced_search", methods=["GET", "POST"])
def advanced_search():
    criteria = {
        "name": request.args.get("name",""), "reg_number": request.args.get("reg_number",""),
        "postcode": request.args.get("postcode",""), "county": request.args.get("county",""),
        "area_of_operation": request.args.get("area_of_operation",""),
        "what_class": request.args.get("what_class",""), "who_class": request.args.get("who_class",""),
        "how_class": request.args.get("how_class",""),
        "what": request.args.get("what",""), "reg_status": request.args.get("reg_status","registered"),
        "location": request.args.get("location",""),
        "inc_min": request.args.get("inc_min",""), "inc_max": request.args.get("inc_max",""),
        "exp_min": request.args.get("exp_min",""), "exp_max": request.args.get("exp_max",""),
        "reg_date_from": request.args.get("reg_date_from",""), "reg_date_to": request.args.get("reg_date_to",""),
        "charity_type": request.args.get("charity_type",""),
        "accounts": request.args.get("accounts",""),
    }
    if request.method == "POST":
        # Filters come in the request body (a long list of registration numbers does not fit in a web address).
        _b = request.get_json(silent=True) or {}
        for _k in list(criteria.keys()):
            if _k in _b and _b[_k] is not None: criteria[_k] = _b[_k]
        try: limit = max(1, min(int(_b.get("limit", 50000)), 200000))
        except: limit = 50000
        results, truncated = _run_advanced_search(criteria, limit)
        return jsonify({"charities":results,"count":len(results),"truncated":truncated,"limit":limit})
    try: limit = max(1, min(int(request.args.get("limit","50000")), 200000))
    except: limit = 50000
    results, truncated = _run_advanced_search(criteria, limit)
    return jsonify({"charities":results,"count":len(results),"truncated":truncated,"limit":limit})

@app.route("/api/search/enrich_export", methods=["POST"])
def api_search_enrich_export():
    """Look up What/Who/How, Region/Local Authority/Country, and Policy for a
    bounded set of charities, for the Charity Search CSV export ONLY. This is
    deliberately separate from the live search endpoints — it only runs when the
    user clicks Download CSV, and only for the specific charities being exported,
    capped at EXPORT_ENRICH_MAX to keep memory and response time bounded."""
    data = request.get_json(force=True) or {}
    regs = [str(r).strip() for r in (data.get("regs") or []) if str(r).strip()]
    capped = len(regs) > EXPORT_ENRICH_MAX
    regs = regs[:EXPORT_ENRICH_MAX]
    if not regs:
        return jsonify({"enriched": {}, "capped": False, "count": 0})
    enriched = enrich_regs_for_export(regs)
    return jsonify({"enriched": enriched, "capped": capped, "count": len(regs),
                    "max": EXPORT_ENRICH_MAX})

@app.route("/api/mark_called",methods=["POST"])
def mark_called():
    data=request.json or {}; reg=str(data.get("reg_number","")).strip(); page=str(data.get("page","")).strip()
    name=str(data.get("name","")).strip()
    caller=str(data.get("caller","")).strip() or "Unknown"
    if not reg or not page: return jsonify({"ok":False}),400
    key=f"{page}|{reg}"
    if key in _called_log:
        del _called_log[key]
        _called_log_changed()
        db_exec("DELETE FROM called_log WHERE key=?", (key,))
        return jsonify({"ok":True,"marked":False})
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    _called_log[key]={"reg_number":reg,"name":name,"page":page,"called_by":caller,"timestamp":ts}
    _called_log_changed()
    db_exec("INSERT OR REPLACE INTO called_log(key,reg_number,page,name,called_by,timestamp,data) VALUES(?,?,?,?,?,?,?)",
            (key, reg, page, name, caller, ts, "{}"))
    return jsonify({"ok":True,"marked":True})

@app.route("/api/comment",methods=["POST"])
def save_comment():
    data = request.json or {}
    reg  = str(data.get("reg_number","")).strip()
    page = str(data.get("page","")).strip()
    text = str(data.get("comment","")).strip()[:400]
    caller = str(data.get("caller","")).strip() or "Unknown"
    if not reg or not page: return jsonify({"ok":False}),400
    key = f"{page}|{reg}"

    # Save latest in comments (for dashboard display)
    _comments[key] = text
    db_exec("INSERT OR REPLACE INTO comments(key,text) VALUES(?,?)", (key, text))

    # Also save to history if non-empty
    synced = 0
    if text:
        ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        # Push to Maximizer Note if entry exists
        try:
            found = mx_find_by_org_number(reg)
            if found and found.get("key"):
                resp = mx_create_note(found["key"], text, caller)
                if resp and resp.get("Code") == 0:
                    synced = 1
        except Exception as e:
            print(f"  Note sync error: {e}")
        db_exec("INSERT INTO comment_history(reg_number,page,text,caller,timestamp,synced_to_maximizer) VALUES(?,?,?,?,?,?)",
                (reg, page, text, caller, ts, synced))
    return jsonify({"ok":True, "synced_to_maximizer": synced})

# ── Phone overrides ───────────────────────────────────────────────────────────
@app.route("/api/phone", methods=["GET","POST"])
def phone_override():
    """GET ?reg=X → returns override; POST → saves override. Preserves email/website."""
    if request.method == "GET":
        reg = str(request.args.get("reg","")).strip()
        if not reg: return jsonify({"phone": ""})
        rows = db_query("SELECT phone FROM phone_overrides WHERE reg_number=?", (reg,))
        return jsonify({"reg_number": reg, "phone": rows[0][0] if rows else ""})
    # POST → route through the unified contact endpoint logic
    data = request.json or {}
    return contact_override.__wrapped__() if False else _save_contact(
        reg=str(data.get("reg_number","")).strip(),
        field="phone",
        val=str(data.get("phone","")).strip(),
        caller=str(data.get("caller","")).strip() or "Unknown",
    )

def _save_contact(reg, field, val, caller):
    """Internal helper used by /api/phone and /api/contact.
    Handles phone/email/website (Maximizer field updates) and name/role
    (contact person — stored locally + pushed to Maximizer as a Note)."""
    if not reg:
        return jsonify({"ok":False, "error":"Missing reg_number"}), 400
    if field not in CONTACT_LIMITS:
        return jsonify({"ok":False, "error":"Bad field"}), 400
    val = (val or "")[:CONTACT_LIMITS[field]]
    existing = db_query("SELECT phone,email,website,contact_name,contact_role,contact_phone,contact_email FROM phone_overrides WHERE reg_number=?", (reg,))
    e0 = existing[0] if existing else ("","","","","","","")
    def _g(i): return (e0[i] if len(e0)>i else "") or ""
    cur = {"phone":_g(0),"email":_g(1),"website":_g(2),"name":_g(3),"role":_g(4),"cphone":_g(5),"cemail":_g(6)}
    cur[field] = val
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    if not any(cur.values()):
        db_exec("DELETE FROM phone_overrides WHERE reg_number=?", (reg,))
        _contact_overrides.pop(reg, None)
    else:
        db_exec("""INSERT OR REPLACE INTO phone_overrides
                   (reg_number,phone,email,website,contact_name,contact_role,contact_phone,contact_email,updated_by,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (reg, cur["phone"], cur["email"], cur["website"], cur["name"], cur["role"], cur["cphone"], cur["cemail"], caller, ts))
        _contact_overrides[reg] = {k:v for k,v in cur.items() if v}
    synced = False
    try:
        found = mx_find_by_org_number(reg)
        if found and found.get("key"):
            if field in MX_CONTACT_FIELD:
                payload = {"Key": found["key"], MX_CONTACT_FIELD[field]: val}
                r = mx_write_update(payload)
                if r and r.get("Code") == 0: synced = True
            elif field in ("name", "role", "cphone", "cemail"):
                # No safe contact-person fields on a Company entry — record as a Note
                nm = cur["name"]; rl = cur["role"]; cp = cur["cphone"]; ce = cur["cemail"]
                parts = ["👤 Contact: " + (nm or "(name not set)") + (f" — {rl}" if rl else "")]
                if cp: parts.append("☎ " + cp)
                if ce: parts.append("✉ " + ce)
                note = "  |  ".join(parts)
                resp = mx_create_note(found["key"], note, caller, timestamp=ts)
                if resp and resp.get("Code") == 0: synced = True
    except Exception as e:
        print(f"  contact→mx update error: {e}")
    return jsonify({"ok": True, "phone": val if field=="phone" else None,
                    "field": field, "value": val, "synced_to_maximizer": synced})

@app.route("/api/phones/bulk")
def phones_bulk():
    """Return all phone overrides as a {reg_number: phone} dict for frontend caching."""
    rows = db_query("SELECT reg_number, phone FROM phone_overrides")
    return jsonify({r[0]: r[1] for r in rows if r[1]})

# ── Contact overrides (phone / email / website) — manual edits per charity ────
MX_CONTACT_FIELD = {"phone": "Phone1", "email": "Email1", "website": "WebSite"}
CONTACT_LIMITS   = {"phone": 30, "email": 100, "website": 200, "name": 80, "role": 80, "cphone": 40, "cemail": 120}

@app.route("/api/contacts/bulk")
def contacts_bulk():
    """All contact overrides as {reg: {phone,email,website}} for frontend bootstrap."""
    return jsonify(_contact_overrides)

@app.route("/api/contacts/save", methods=["POST"])
def contacts_save():
    """Save up to 3 manually-entered contacts for a charity."""
    data = request.json or {}
    reg = str(data.get("reg_number","")).strip()
    caller = str(data.get("caller","")).strip() or "Manual"
    raw = data.get("contacts") or []
    if not reg:
        return jsonify({"ok": False, "error": "Missing reg_number"}), 400
    contacts = []
    for c in raw[:3]:
        cc = {"name":  str(c.get("name") or "").strip()[:CONTACT_LIMITS["name"]],
              "role":  str(c.get("role") or "").strip()[:CONTACT_LIMITS["role"]],
              "phone": str(c.get("phone") or "").strip()[:CONTACT_LIMITS["cphone"]],
              "email": str(c.get("email") or "").strip()[:CONTACT_LIMITS["cemail"]]}
        if any(cc.values()): contacts.append(cc)
    top = contacts[0] if contacts else {"name":"","role":"","phone":"","email":""}
    existing = db_query("SELECT phone,email,website FROM phone_overrides WHERE reg_number=?", (reg,))
    e0 = existing[0] if existing else ("","","")
    def _g(i): return (e0[i] if len(e0)>i else "") or ""
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    db_exec("""INSERT OR REPLACE INTO phone_overrides
               (reg_number,phone,email,website,contact_name,contact_role,contact_phone,contact_email,contacts_json,updated_by,updated_at)
               VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
            (reg, _g(0), _g(1), _g(2), top["name"], top["role"], top["phone"], top["email"],
             json.dumps(contacts), caller, ts))
    ov = _contact_overrides.get(reg, {}) or {}
    if top["name"]:  ov["name"]   = top["name"]
    if top["role"]:  ov["role"]   = top["role"]
    if top["phone"]: ov["cphone"] = top["phone"]
    if top["email"]: ov["cemail"] = top["email"]
    ov["contacts"] = contacts
    _contact_overrides[reg] = ov
    # Sync a note to Maximizer listing all contacts
    try:
        found = mx_find_by_org_number(reg)
        if found and found.get("key") and contacts:
            lines = ["👥 Contacts (manual entry):"]
            for i,c in enumerate(contacts,1):
                seg = f"{i}. {c['name'] or '(no name)'}" + (f" — {c['role']}" if c['role'] else "")
                if c["phone"]: seg += f"  ☎ {c['phone']}"
                if c["email"]: seg += f"  ✉ {c['email']}"
                lines.append(seg)
            mx_create_note(found["key"], "  |  ".join(lines), caller, timestamp=ts)
    except Exception as e:
        print(f"  contacts_save→mx note error: {e}")
    return jsonify({"ok": True, "contacts": contacts})

@app.route("/api/state/bulk")
def state_bulk():
    """Saved statuses + called state for frontend bootstrap (persist across reloads)."""
    called_out = {}
    for k, log in _called_log.items():
        called_out[k] = {"caller": (log.get("called_by") or ""),
                         "ts": log.get("timestamp", "")}
    return jsonify({"statuses": _statuses, "called": called_out})

def _fmt_money(v):
    try:
        n = float(str(v).replace(",", "").replace("£", "").strip())
        if n >= 1_000_000: return f"£{n/1_000_000:.1f}m"
        if n >= 1_000:     return f"£{n/1_000:.0f}k"
        return f"£{n:.0f}"
    except: return str(v or "")

def _build_charity_profile_text(c, comments, calls, transcripts=None):
    """Assemble everything we know about a charity into a readable profile for the AI."""
    L = []
    L.append(f"Name: {c.get('name','')}")
    L.append(f"Charity Commission reg number: {c.get('reg_number','')}")
    if c.get("what"):  L.append(f"What they do (purposes): {c.get('what')}")
    if c.get("who"):   L.append(f"Who they help: {c.get('who')}")
    if c.get("how"):   L.append(f"How they work: {c.get('how')}")
    if c.get("region"): L.append(f"Region: {c.get('region')}")
    if c.get("local_authority"): L.append(f"Local authority: {c.get('local_authority')}")
    city = c.get("city") or c.get("county") or ""
    if city: L.append(f"Location: {city} {c.get('postcode','')}".strip())
    # Financials
    fin = []
    if c.get("latest_income"):      fin.append(f"total income {_fmt_money(c.get('latest_income'))}")
    elif c.get("income"):           fin.append(f"total income {_fmt_money(c.get('income'))}")
    if c.get("latest_expenditure"): fin.append(f"expenditure {_fmt_money(c.get('latest_expenditure'))}")
    if c.get("statutory_income") or c.get("statutory"):
        fin.append(f"statutory income {_fmt_money(c.get('statutory_income') or c.get('statutory'))}")
    if c.get("govt_grants") or c.get("government_grants"):
        fin.append(f"government grants {_fmt_money(c.get('govt_grants') or c.get('government_grants'))}")
    if c.get("govt_contracts") or c.get("government_contracts"):
        fin.append(f"government contracts {_fmt_money(c.get('govt_contracts') or c.get('government_contracts'))}")
    if c.get("statutory_pct") or c.get("stat_pct"):
        fin.append(f"statutory income is {c.get('statutory_pct') or c.get('stat_pct')}% of total")
    if fin: L.append("Financials: " + ", ".join(fin))
    if c.get("fin_year_end") or c.get("fin_year"):
        L.append(f"Latest financial year: {c.get('fin_year_end') or c.get('fin_year')}")
    if c.get("income_trend") or c.get("trend"):
        L.append(f"Income trend vs prior year: {c.get('income_trend') or c.get('trend')}")
    if c.get("website"): L.append(f"Website: {c.get('website')}")
    if c.get("email"):   L.append(f"Email on file: {c.get('email')}")
    if c.get("phone"):   L.append(f"Phone on file: {c.get('phone')}")
    if comments:
        L.append("\nPrevious dashboard notes/comments:")
        for cm in comments[-8:]: L.append(f"  - {cm}")
    if calls:
        L.append("\nPrevious call history:")
        for cl in calls[-8:]: L.append(f"  - {cl}")
    if transcripts:
        L.append("\nPREVIOUS CALL TRANSCRIPTS (use these for continuity — pick up where the last conversation left off):")
        for ts, cname, body in transcripts:
            L.append(f"\n--- Call on {ts} (caller: {cname}) ---")
            L.append(body)
    return "\n".join(L)

def _trim_transcript(text, limit=2200):
    """Trim a long transcript while keeping the opening context and the close
    (where outcomes / next steps usually are)."""
    body = str(text).replace("📝 Call transcript:", "").strip()
    if len(body) <= limit:
        return body
    head = body[:800].rsplit(" ", 1)[0]
    tail = body[-1200:].split(" ", 1)[-1]
    return head + " …[middle of call omitted]… " + tail

def _build_coach_stats(callers, date_from, date_to):
    """Gather aggregate call-performance stats for one or more callers over a date
    range, returning (stats_block_text, who, stats_summary_dict, type_ranked, error).
    Shared by the coaching report AND the follow-up chat, so both are always
    grounded in the exact same numbers."""
    ts_from, ts_to = display_date_range_to_utc(date_from, date_to)
    if len(callers)==1:
        cf = "AND caller=?"; cp = (callers[0],)
    elif len(callers)>1:
        ph=','.join(['?']*len(callers)); cf=f"AND caller IN ({ph})"; cp=tuple(callers)
    else:
        cf=""; cp=()
    who = ", ".join(callers) if callers else "the team"

    # Gather aggregate stats
    base = f"FROM call_log WHERE timestamp>=? AND timestamp<=? {cf}"
    bp = (ts_from, ts_to) + cp
    def one(sql, p=bp):
        r = db_query(sql, p); return (r or [[0]])[0][0]
    total       = one(f"SELECT COUNT(*) {base}")
    if not total:
        return None, who, None, None, "No calls found for this caller and date range."
    total_dur   = one(f"SELECT COALESCE(SUM(duration_sec),0) {base}")
    conv2       = one(f"SELECT COUNT(*) {base} AND duration_sec>=120")
    connected   = one(f"SELECT COUNT(*) {base} AND outcome IN ('Connected','Engaged','Interested','Meeting secured','Not interested')")
    meetings    = one(f"""SELECT COUNT(*) FROM call_log
        LEFT JOIN statuses st ON st.key = call_log.page || '|' || call_log.reg_number
        WHERE timestamp>=? AND timestamp<=? {cf}
        AND (outcome='Meeting secured' OR st.status='Meeting secured')""")
    interested  = one(f"SELECT COUNT(*) {base} AND outcome='Interested'")
    notint      = one(f"SELECT COUNT(*) {base} AND outcome='Not interested'")
    voicemail   = one(f"SELECT COUNT(*) {base} AND outcome='Voicemail'")
    noans       = one(f"SELECT COUNT(*) {base} AND outcome='No Answer'")
    # Outcome breakdown
    outcome_rows = db_query(f"SELECT outcome, COUNT(*), COALESCE(AVG(duration_sec),0) {base} AND outcome!='' GROUP BY outcome", bp) or []
    outcome_lines = [f"  {r[0]}: {r[1]} calls, avg {int(r[2]//60)}m{int(r[2]%60)}s" for r in outcome_rows]
    # Duration distribution
    very_short = one(f"SELECT COUNT(*) {base} AND duration_sec>0 AND duration_sec<30")
    avg_dur = round(total_dur/total) if total else 0
    connect_rate = round(connected/total*100) if total else 0
    conv_rate = round(conv2/total*100) if total else 0
    meeting_rate = round(meetings/total*100) if total else 0

    # Sample recent call notes (for qualitative insight, trimmed)
    note_rows = db_query(f"SELECT outcome, duration_sec, notes {base} AND notes!='' ORDER BY id DESC LIMIT 12", bp) or []
    note_lines = []
    for r in note_rows:
        dur = f"{int((r[1] or 0)//60)}m{int((r[1] or 0)%60)}s"
        note_lines.append(f"  [{r[0]}, {dur}] {str(r[2])[:160]}")

    # ── Charity-TYPE success analysis (what/who/how → outcome) ─────────────────
    # For every call, look up the charity's classification, then tally positive outcomes
    # by charity "what" category to see which types convert best.
    POSITIVE = ('Connected','Engaged','Interested','Meeting secured')
    type_stats = {}  # what-category → {calls, positive, meetings}
    try:
        call_regs = db_query(f"SELECT reg_number, outcome {base}", bp) or []
        for reg, oc in call_regs:
            cls = get_charity_classification(str(reg))
            whats = [w.strip() for w in (cls.get("what","") or "").split(",") if w.strip()]
            if not whats: whats = ["(unclassified)"]
            for w in whats:
                if w not in type_stats: type_stats[w] = {"calls":0,"positive":0,"meetings":0}
                type_stats[w]["calls"] += 1
                if oc in POSITIVE: type_stats[w]["positive"] += 1
                if oc == "Meeting secured": type_stats[w]["meetings"] += 1
    except Exception as e:
        print(f"  charity-type analysis error: {e}")
    # Build a ranked summary (only types with >=2 calls, sorted by positive rate)
    type_ranked = []
    for w, s in type_stats.items():
        if s["calls"] >= 2:
            rate = round(s["positive"]/s["calls"]*100)
            type_ranked.append({"type":w, "calls":s["calls"], "positive":s["positive"],
                                "meetings":s["meetings"], "rate":rate})
    type_ranked.sort(key=lambda x: (-x["rate"], -x["calls"]))
    type_lines = [f"  {t['type']}: {t['calls']} calls, {t['rate']}% positive, {t['meetings']} meetings"
                  for t in type_ranked[:12]]

    stats_block = (
        f"CALLER(S): {who}\n"
        f"PERIOD: {date_from} to {date_to}\n\n"
        f"VOLUME & EFFICIENCY:\n"
        f"  Total calls: {total}\n"
        f"  Total talk time: {int(total_dur//3600)}h {int((total_dur%3600)//60)}m\n"
        f"  Average call length: {avg_dur//60}m {avg_dur%60}s\n"
        f"  Connect rate (someone answered): {connect_rate}% ({connected}/{total})\n"
        f"  Conversations >2min: {conv_rate}% ({conv2}/{total})\n"
        f"  Very short calls (<30s): {very_short}\n\n"
        f"OUTCOMES:\n"
        f"  Meetings secured: {meetings} ({meeting_rate}% of all calls)\n"
        f"  Interested: {interested}\n"
        f"  Not interested: {notint}\n"
        f"  Voicemail: {voicemail}\n"
        f"  No answer: {noans}\n"
        + "\n".join(outcome_lines) + "\n\n"
        + ("CHARITY-TYPE SUCCESS (which charity categories respond best — ranked by positive rate):\n"
           + "\n".join(type_lines) + "\n\n" if type_lines else "")
        + ("RECENT CALL NOTES (sample):\n" + "\n".join(note_lines) if note_lines else "")
    )
    stats_summary = {"total": total, "connect_rate": connect_rate,
                     "conv_rate": conv_rate, "meetings": meetings, "avg_dur": avg_dur}
    return stats_block, who, stats_summary, type_ranked[:8], None

COACH_SYSTEM_PROMPT = (
    "You are an experienced, warm sales coach for charity-sector outbound prospecting. " + NINEM_PITCH + " "
    "You are reviewing a caller's performance to help them improve, in a supportive, two-way conversation — "
    "not issuing a verdict. Acknowledge effort and context before pointing out gaps. When a number looks "
    "low, offer it as an observation worth exploring together rather than a definitive judgement — there "
    "may be reasons (charity mix, time of day, list quality, a run of hard prospects) the raw numbers alone "
    "don't show. Avoid blunt, one-line prescriptions like 'refine your pitch' — instead invite reflection, "
    "e.g. phrase it as 'Only 1 meeting this period — worth talking through whether that's about approach, "
    "the charities called, or something else going on.' "
    "Base every observation on the actual numbers provided; do not invent data. "
    "Be CONCISE — short punchy sentences, no padding. Use UK English."
)

def _coach_docs_safe(question):
    """Brochure context, but never fatal. A failure here should cost the coach
    its reference material, not the whole answer."""
    try:
        return _ai_doc_prompt_block(question)
    except Exception:
        import traceback; print(f"[coach] brochure context failed (continuing without it): {traceback.format_exc()}")
        return ""

@app.errorhandler(Exception)
def _json_unhandled(e):
    """API routes must fail as JSON, and the reason must reach the logs.

    Previously an unhandled exception produced Flask's HTML error page (hence
    "Unexpected token '<'" in the browser) with nothing useful printed, so
    there was no way to tell what had actually gone wrong. This logs the full
    traceback to Render and returns the exception type and message to the
    caller — enough to diagnose without a second round trip."""
    from werkzeug.exceptions import HTTPException
    if isinstance(e, HTTPException):
        return e            # 404s, 401s etc. keep their normal behaviour
    import traceback
    tb = traceback.format_exc()
    print(f"[error] {request.method} {request.path}\n{tb}")
    if (request.path or "").startswith("/api/"):
        return jsonify({"ok": False,
                        "error": f"{type(e).__name__}: {str(e)[:300]}",
                        "hint": "The full trace is in the Render logs."}), 500
    return "Internal server error", 500

@app.errorhandler(504)
def _json_504(e):
    if (request.path or "").startswith("/api/"):
        return jsonify({"ok": False, "error": "That took too long and timed out. "
                                              "Try a shorter date range."}), 504
    return e

@app.route("/api/ai/coach", methods=["POST"])
def ai_coach():
    """Generate AI performance coaching for a caller based on their call history in a date range."""
    if not OPENAI_API_KEY:
        return jsonify({"ok": False,
            "error": "AI is not configured. Add the OPENAI_API_KEY environment variable in Render."}), 400
    data = request.json or {}
    callers = [c.strip() for c in (data.get("callers") or []) if c.strip()]
    date_from = str(data.get("from","")).strip()
    date_to   = str(data.get("to","")).strip()
    if not date_from or not date_to:
        return jsonify({"ok": False, "error": "Missing date range"}), 400

    stats_block, who, stats_summary, type_ranked, err = _build_coach_stats(callers, date_from, date_to)
    if err:
        return jsonify({"ok": False, "error": err}), 400

    # The coach advises on selling 9 Mountains' services, so the brochures are
    # part of its brief. Keyed on the caller's best-performing charity types so
    # the passages selected are the ones relevant to what they actually call.
    try:
        _docs = _ai_doc_prompt_block(
            (stats_summary or "") + " " + " ".join(str(t) for t in (type_ranked or [])[:5]))
    except Exception as _e:
        import traceback; print(f"[coach] brochure context failed (continuing without it): {traceback.format_exc()}")
        _docs = ""
    system_prompt = COACH_SYSTEM_PROMPT + _docs
    user_prompt = (
        "Review this performance data and write a SHORT, scannable coaching report — "
        "written as the opening of a two-way conversation, not a final verdict. "
        "Keep the whole thing tight — aim for brevity over completeness.\n\n"
        f"{stats_block}\n\n"
        "Use these exact headings, each with 1-3 short bullet points (not paragraphs):\n"
        "**Summary** — 1-2 sentences: an honest but warm overall read + the biggest opportunity.\n"
        "**Strengths** — up to 3 bullets, grounded in numbers.\n"
        "**Worth exploring together** — up to 3 bullets: observations (not verdicts) about areas "
        "that look lower than they could be. Acknowledge more than one thing could explain a number "
        "before suggesting a next step, and phrase each as an invitation to discuss rather than a "
        "command (avoid phrasing like 'aim to increase by...' — prefer 'worth talking through whether...').\n"
        "**Best charity types** — 1-2 bullets: which charity categories convert best for this caller (from the charity-type data) and what to call more of.\n"
        "**Do next week** — up to 3 concrete, supportive suggestions (not orders).\n"
        "End with one short, genuine line inviting the caller to ask questions or push back on any of "
        "this below — they know their calls better than the numbers do.\n"
        "Keep each bullet under 22 words.\n"
    )

    try:
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
            json={"model": OPENAI_MODEL,
                  "messages": [{"role": "system", "content": system_prompt},
                               {"role": "user", "content": user_prompt}],
                  "temperature": 0.6, "max_tokens": 650},
            timeout=60)
        if resp.status_code != 200:
            return jsonify({"ok": False, "error": f"OpenAI error {resp.status_code}: {resp.text[:200]}"}), 502
        out = resp.json()
        coaching = (out.get("choices") or [{}])[0].get("message", {}).get("content", "").strip()
        if not coaching:
            return jsonify({"ok": False, "error": "Empty response from OpenAI"}), 502
        return jsonify({"ok": True, "coaching": coaching, "who": who,
                        "charity_types": type_ranked,
                        "stats": stats_summary})
    except Exception as e:
        return jsonify({"ok": False, "error": f"AI request failed: {str(e)[:200]}"}), 500

# ── Live tips: rule-based "in-between" nudges + a once-a-day tip ────────────
TIP_MILESTONES = {10, 25, 50, 75, 100, 150, 200}

@app.route("/api/tips/check", methods=["GET"])
def tips_check():
    """Cheap, instant, rule-based tip based on the caller's call pattern TODAY —
    checked after each call is saved. Returns null if nothing noteworthy right
    now (most of the time). No AI call — this needs to be fast and free."""
    caller = str(request.args.get("caller","")).strip()
    if not caller:
        return jsonify({"tip": None})
    tz = get_display_tz()
    now_utc = datetime.utcnow().replace(tzinfo=ZoneInfo("UTC")) if tz else datetime.utcnow()
    today = (now_utc.astimezone(tz) if tz else now_utc).strftime("%Y-%m-%d")
    today_start_utc, _ = display_date_range_to_utc(today, today)
    rows = db_query(
        "SELECT timestamp, outcome FROM call_log WHERE caller=? AND timestamp>=? ORDER BY timestamp DESC",
        (caller, today_start_utc)) or []
    if not rows:
        return jsonify({"tip": None})

    total_today = len(rows)
    outcomes_desc = [r[1] for r in rows]  # most recent first

    # 1) Milestone — exact round numbers only, so it fires once, not every call after
    if total_today in TIP_MILESTONES:
        return jsonify({"tip": {"kind": "milestone", "icon": "🎉",
            "text": f"{total_today} calls today — nice work, keep the momentum going!"}})

    # 2) Streak of consecutive "didn't get through" outcomes — exact streak lengths only
    streak_soft = 0
    for oc in outcomes_desc:
        if oc in RETRY_OUTCOMES: streak_soft += 1
        else: break
    if streak_soft in (3, 6, 9):
        return jsonify({"tip": {"kind": "soft_streak", "icon": "💡",
            "text": f"{streak_soft} no-answers/voicemails in a row — worth trying a different time of day, or a quick stretch before the next one."}})

    # 3) Hot streak of real conversations — exact streak lengths only
    streak_hot = 0
    for oc in outcomes_desc:
        if oc and oc not in RETRY_OUTCOMES: streak_hot += 1
        else: break
    if streak_hot in (2, 4):
        return jsonify({"tip": {"kind": "hot_streak", "icon": "🔥",
            "text": f"{streak_hot} real conversations in a row — whatever you're doing right now is working."}})

    # 4) Long gap since the last call (only if she's been active today at all)
    try:
        last_ts = datetime.strptime(rows[0][0][:19], "%Y-%m-%d %H:%M:%S")
        gap_min = (datetime.utcnow() - last_ts).total_seconds() / 60
        if 44 <= gap_min <= 46:  # narrow window so it fires once, not continuously
            return jsonify({"tip": {"kind": "gap", "icon": "⏱️",
                "text": "It's been a while since your last call — whenever you're ready for the next one."}})
    except Exception:
        pass

    return jsonify({"tip": None})

_daily_tip_cache = {}  # {date_str: {caller: tip_dict}}

@app.route("/api/tips/daily", methods=["GET"])
def tips_daily():
    """One tip per caller per day, cached — a short, encouraging note grounded in
    yesterday's actual numbers where possible (AI-generated, cheap since it's
    once a day), falling back to a rotating generic tip if AI isn't configured
    or there's no data yet."""
    caller = str(request.args.get("caller","")).strip()
    _tz = get_display_tz()
    _now_utc = datetime.utcnow().replace(tzinfo=ZoneInfo("UTC")) if _tz else datetime.utcnow()
    today = (_now_utc.astimezone(_tz) if _tz else _now_utc).strftime("%Y-%m-%d")
    if today not in _daily_tip_cache:
        _daily_tip_cache.clear()  # drop any stale previous-day entries
        _daily_tip_cache[today] = {}
    cached = _daily_tip_cache[today].get(caller)
    if cached:
        return jsonify({"tip": cached})

    generic_tips = [
        "Charities that answered before often respond well to a follow-up around the same time of day.",
        "A quick smile before dialling genuinely comes through in your voice.",
        "If a call goes to voicemail, a short, warm message can prompt a callback.",
        "Reviewing yesterday's notes for a few minutes can make today's calls sharper.",
        "Short breaks between calls tend to help focus more than pushing straight through.",
    ]
    tip_text = None
    if caller and OPENAI_API_KEY:
        yesterday = (datetime.strptime(today, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
        stats_block, who, stats_summary, type_ranked, err = _build_coach_stats([caller], yesterday, yesterday)
        if not err and stats_summary:
            try:
                resp = requests.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
                    json={"model": OPENAI_MODEL, "messages": [
                        {"role": "system", "content": COACH_SYSTEM_PROMPT + " Write exactly ONE short, warm, "
                         "encouraging sentence (under 25 words) to start the caller's day, grounded in yesterday's "
                         "numbers if they're notable, otherwise just a general encouraging note. No greeting, "
                         "no sign-off, just the one sentence."},
                        {"role": "user", "content": stats_block},
                    ], "temperature": 0.7, "max_tokens": 80},
                    timeout=20)
                if resp.status_code == 200:
                    out = resp.json()
                    tip_text = (out.get("choices") or [{}])[0].get("message", {}).get("content", "").strip().strip('"')
            except Exception as e:
                print(f"  [daily tip] AI error: {e}")
    if not tip_text:
        import random
        tip_text = random.choice(generic_tips)

    tip = {"icon": "☀️", "text": tip_text}
    _daily_tip_cache[today][caller] = tip
    return jsonify({"tip": tip})

# ── Custom Report (v1) ────────────────────────────────────────────────────────
# A separate, fully user-configurable report — deliberately kept apart from the
# existing "Calling Report" so nothing there can be disturbed. Runs entirely
# against the app's own call_log/statuses/calling_batch data (fast, already
# indexed), NOT the live Charity Commission files — pivoting across those
# would reintroduce the exact memory risk that caused the earlier OOM crash.
#
# Grouping and aggregation happen in Python rather than SQL GROUP BY, mainly
# because date/hour breakdowns must respect the configurable display timezone
# (the same lesson learned from the follow-up-time bug earlier this session) —
# SQLite's date functions can't do IANA-timezone-aware, DST-correct conversion,
# but the app's existing utc_to_display_str() can. Data volume here (one
# team's calls in a date range) is small enough that this is still fast.
REPORT_DIMENSIONS = {
    "caller":      {"label": "Caller"},
    "outcome":     {"label": "Outcome"},
    "stage":       {"label": "Stage"},
    "source_list": {"label": "Source List"},
    "date_day":    {"label": "Day"},
    "date_week":   {"label": "Week"},
    "date_month":  {"label": "Month"},
    "hour":        {"label": "Hour of Day"},
    # Charity-level classification (not call-level) — pulled from the same
    # Charity Commission data already used by Search's Who/What/How/Area
    # pickers, looked up per charity for whichever reg_numbers actually
    # appear in the matching calls (see _cr_attach_charity_classification).
    # A charity is commonly tagged with SEVERAL Who/What/How values and can
    # operate in several areas at once — grouping by one of these counts a
    # call once per category/area the charity belongs to, the same way the
    # Charity Commission's own published statistics work, so totals across
    # groups can add up to more than the overall total. That's expected,
    # not a bug — a call to a charity serving both "Children/young people"
    # and "Elderly/old people" genuinely belongs in both groups.
    "charity_who":  {"label": "Who (Charity)"},
    "charity_what": {"label": "What (Charity)"},
    "charity_how":  {"label": "How (Charity)"},
    "charity_area": {"label": "Area of Operation (Charity)"},
}
_CR_CHARITY_DIMS = {"charity_who", "charity_what", "charity_how", "charity_area"}
REPORT_MEASURES = {
    "calls_made":              {"label": "Calls Made"},
    "unique_charities":        {"label": "Unique Charities Called"},
    "total_duration_min":      {"label": "Total Call Duration (min)"},
    "avg_duration_sec":        {"label": "Average Call Duration (sec)"},
    "meaningful_interactions": {"label": "Meaningful Interactions"},
    "meetings_secured":        {"label": "Meetings Secured"},
    "last_dialed_date":        {"label": "Last Dialed Date"},
}
# Raw, per-row numeric fields a Custom Measure can aggregate (Sum/Average/
# Count/Min/Max), Power BI-measure-builder style, rather than being limited
# to the fixed REPORT_MEASURES list above. CR_FIELDS are per-call (from the
# same call_log rows already fetched); CR_FOLLOWUP_FIELDS come from the
# separate follow_ups table instead (a follow-up isn't a call — it's a
# scheduled action created FROM a call, stored with its own timestamp/caller,
# not a 1:1 join to a specific call_log row) — see _cr_measure_uses_followups
# and the follow-up query path in custom_report_run for how the two are kept
# correct without a fragile row-level join between the two tables.
CR_FIELDS = {
    "duration_sec": {"label": "Call Duration (sec)"},
    "duration_min": {"label": "Call Duration (min)"},
}
CR_FOLLOWUP_FIELDS = {
    "fu_days_late":  {"label": "Follow-Up: Days Late"},
    "fu_completed":  {"label": "Follow-Up: Completed (1/0)"},
}
_CR_AGGS = {"sum": "Sum", "avg": "Average", "count": "Count", "min": "Min", "max": "Max"}
_CR_OPS  = {"add": "+", "subtract": "\u2212", "multiply": "\u00d7", "divide": "\u00f7"}
# Same rules as the main Calling Report, for consistency (see report_export/api_report).
_CR_MEANINGFUL_OUTCOMES = {'Connected','Engaged','Interested','Meeting secured'}
_CR_MEANINGFUL_STAGES   = {'Contacted','Call back','Interested','Meeting secured','Client'}

def _cr_dim_key(dim, row):
    """row is a dict with reg_number/page/outcome/duration_sec/caller/timestamp/
    stage/source_list already resolved. Returns the group-by key (a string) for
    the given dimension, or None if not applicable to this row."""
    if dim == "caller": return row["caller"] or "(no caller)"
    if dim == "outcome": return row["outcome"] or "(no outcome)"
    if dim == "stage": return row["stage"] or "(no stage)"
    if dim == "source_list": return row["source_list"]
    if dim in _CR_CHARITY_DIMS: return row.get(dim) or "(unclassified)"
    if dim in ("date_day","date_week","date_month","hour"):
        local = utc_to_display_str(row["timestamp"], "%Y-%m-%d %H:%M")
        if not local: return None
        try:
            dt = datetime.strptime(local, "%Y-%m-%d %H:%M")
        except Exception:
            return None
        if dim == "date_day": return dt.strftime("%Y-%m-%d")
        if dim == "date_week": return dt.strftime("%G-W%V")
        if dim == "date_month": return dt.strftime("%Y-%m")
        if dim == "hour": return dt.strftime("%H:00")
    return None

def _cr_dim_keys(dim, row):
    """Like _cr_dim_key, but returns a LIST of keys — most dimensions have
    exactly one, but the charity-classification dims are multi-label (a
    charity is commonly tagged with several Who/What/How values, or
    operates in several areas), stored as a comma-joined string, and a
    matching call belongs in every one of those groups, not just one
    combined-string bucket."""
    if dim in _CR_CHARITY_DIMS:
        raw = row.get(dim) or ""
        parts = [p.strip() for p in raw.split(",") if p.strip()]
        return parts if parts else ["(unclassified)"]
    k = _cr_dim_key(dim, row)
    return [k] if k is not None else []

def _cr_all_called_reg_numbers():
    """Every distinct reg_number that has ever appeared in call_log — small
    and bounded by actual calling activity (typically a few hundred
    charities for this app), never the whole country."""
    rows = db_query("SELECT DISTINCT reg_number FROM call_log WHERE reg_number IS NOT NULL AND reg_number<>''") or []
    return {str(r[0]).strip() for r in rows if str(r[0]).strip()}

def _get_called_classification_map():
    """Who/What/How for every charity that has ever been called, cached.
    THIS REPLACED A VERSION THAT CACHED THE ENTIRE NATIONAL DATASET
    (269,000+ charities) AND CRASHED THE APP WITH AN OUT-OF-MEMORY ERROR —
    see Render logs from 2026-07-28. That version was solving a real
    problem (Custom Report re-downloading and re-scanning the whole
    classification bulk file on every single render) but the fix was wrong:
    caching the ENTIRE country when a report only ever needs the charities
    that have actually been called is enormously wasteful. This scans the
    same bulk file the same way, but filters and caches only the charities
    call_log actually references — the file-download cost is paid once
    either way, but the CACHED RESULT is now bounded by calling activity
    (hundreds of entries) rather than national scale (hundreds of
    thousands), which is the number that actually matters for memory on a
    512MB instance. Deliberately NOT registered as a "large source" (see
    _is_large_source_key) — it's small enough now not to need that."""
    cached = cache_get("classif_called_map", max_age=1440)  # 1 day — CC bulk data doesn't change intraday
    if cached is not None:
        return cached
    reg_set = _cr_all_called_reg_numbers()
    out = _scan_classification_for(reg_set) if reg_set else {}
    cache_set("classif_called_map", out)
    return out

def _get_called_area_map():
    """Region/Local Authority/Country for every charity that has ever been
    called — same reasoning and caching as _get_called_classification_map."""
    cached = cache_get("area_called_map", max_age=1440)
    if cached is not None:
        return cached
    reg_set = _cr_all_called_reg_numbers()
    out = _scan_area_for(reg_set) if reg_set else {}
    cache_set("area_called_map", out)
    return out

def _cr_attach_charity_classification(rows_all):
    """Looks up Who/What/How/Area of Operation for every distinct charity in
    rows_all and attaches them onto each row dict, from the cached called-
    charities-only maps above (a lookup, not a fresh scan). Only called when
    a report actually groups or filters by one of these fields, so a normal
    report pays nothing extra."""
    classif = _get_called_classification_map()
    areas = _get_called_area_map()
    for r in rows_all:
        reg = str(r["reg_number"]).strip()
        c = classif.get(reg, {})
        a = areas.get(reg, {})
        r["charity_who"] = c.get("who") or ""
        r["charity_what"] = c.get("what") or ""
        r["charity_how"] = c.get("how") or ""
        area_parts = [a.get("region",""), a.get("local_authority",""), a.get("country","")]
        r["charity_area"] = ", ".join(dict.fromkeys(p for p in area_parts if p))

def _cr_compute_measure(measure, rows):
    if measure == "calls_made":
        return len(rows)
    if measure == "unique_charities":
        return len({r["reg_number"] for r in rows if r["reg_number"]})
    if measure == "total_duration_min":
        return round(sum(r["duration_sec"] or 0 for r in rows) / 60, 1)
    if measure == "avg_duration_sec":
        return round(sum(r["duration_sec"] or 0 for r in rows) / len(rows)) if rows else 0
    if measure == "meaningful_interactions":
        return sum(1 for r in rows if (r["duration_sec"] or 0) >= 120
                   and (r["outcome"] in _CR_MEANINGFUL_OUTCOMES or r["stage"] in _CR_MEANINGFUL_STAGES))
    if measure == "meetings_secured":
        return sum(1 for r in rows if r["outcome"] == "Meeting secured" or r["stage"] == "Meeting secured")
    if measure == "last_dialed_date":
        # A date, not a number — makes sense as a Card or Table value; a
        # chart type expecting a numeric axis (bar/line/etc.) won't render
        # it meaningfully, same as any other text-valued measure wouldn't.
        timestamps = [r["timestamp"] for r in rows if r.get("timestamp")]
        if not timestamps: return ""
        return utc_to_display_str(max(timestamps), "%Y-%m-%d") or ""
    return 0

def _cr_field_value(field, row):
    if field == "duration_sec": return row.get("duration_sec") or 0
    if field == "duration_min": return (row.get("duration_sec") or 0) / 60.0
    if field == "fu_days_late": return row.get("days_late") or 0
    if field == "fu_completed": return row.get("completed") or 0
    return 0

def _cr_compute_simple(agg, field, rows):
    if agg == "count":
        return len(rows)
    vals = [_cr_field_value(field, r) for r in rows]
    if agg == "sum": return round(sum(vals), 2)
    if agg == "avg": return round(sum(vals) / len(vals), 2) if vals else 0
    if agg == "min": return round(min(vals), 2) if vals else 0
    if agg == "max": return round(max(vals), 2) if vals else 0
    return 0

def _cr_measure_uses_followups(mdef):
    """Walks a (possibly composite/nested) measure definition and returns
    True if any leaf references a follow-up field — used to decide whether
    the extra follow_ups query is needed at all, and to restrict grouping to
    dimensions that make sense for both tables (see custom_report_run)."""
    if isinstance(mdef, str):
        return False
    if not isinstance(mdef, dict):
        return False
    if mdef.get("type") == "simple":
        return mdef.get("field") in CR_FOLLOWUP_FIELDS
    if mdef.get("type") == "composite":
        return _cr_measure_uses_followups(mdef.get("a")) or _cr_measure_uses_followups(mdef.get("b"))
    return False

def _cr_resolve_measure(mdef, call_rows, followup_rows):
    """Computes a measure's value for one group of rows. mdef is either a
    built-in REPORT_MEASURES key (string) or a Custom Measure definition:
    {"type":"simple","agg":...,"field":...} or
    {"type":"composite","op":...,"a":<mdef>,"b":<mdef>} — composites can
    nest arbitrarily (a's or b's own value can itself be a composite),
    though the builder UI currently only exposes one level of nesting."""
    if isinstance(mdef, str):
        return _cr_compute_measure(mdef, call_rows)
    if not isinstance(mdef, dict):
        return 0
    t = mdef.get("type")
    if t == "simple":
        field = mdef.get("field")
        rows = followup_rows if field in CR_FOLLOWUP_FIELDS else call_rows
        return _cr_compute_simple(mdef.get("agg"), field, rows)
    if t == "composite":
        a = _cr_resolve_measure(mdef.get("a"), call_rows, followup_rows)
        b = _cr_resolve_measure(mdef.get("b"), call_rows, followup_rows)
        op = mdef.get("op")
        if op == "add": return round(a + b, 4)
        if op == "subtract": return round(a - b, 4)
        if op == "multiply": return round(a * b, 4)
        if op == "divide": return round(a / b, 4) if b else 0
    return 0

def _cr_validate_measure_def(mdef, depth=0):
    """Returns an error string, or None if valid. No eval() anywhere — every
    field/aggregation/operator is checked against an explicit allow-list."""
    if depth > 6:
        return "Measure is nested too deeply"
    if isinstance(mdef, str):
        return None if mdef in REPORT_MEASURES else f"Unknown measure '{mdef}'"
    if not isinstance(mdef, dict):
        return "Invalid measure"
    t = mdef.get("type")
    if t == "simple":
        if mdef.get("agg") not in _CR_AGGS:
            return f"Unknown aggregation '{mdef.get('agg')}'"
        if mdef.get("field") not in CR_FIELDS and mdef.get("field") not in CR_FOLLOWUP_FIELDS:
            return f"Unknown field '{mdef.get('field')}'"
        return None
    if t == "composite":
        if mdef.get("op") not in _CR_OPS:
            return f"Unknown operator '{mdef.get('op')}'"
        err = _cr_validate_measure_def(mdef.get("a"), depth + 1)
        if err: return err
        return _cr_validate_measure_def(mdef.get("b"), depth + 1)
    return "Invalid measure type"

def _cr_measure_label(mdef):
    if isinstance(mdef, str):
        return REPORT_MEASURES.get(mdef, {}).get("label", mdef)
    if not isinstance(mdef, dict):
        return "Measure"
    if mdef.get("type") == "simple":
        agg_label = _CR_AGGS.get(mdef.get("agg"), mdef.get("agg"))
        field = mdef.get("field")
        field_label = CR_FIELDS.get(field, CR_FOLLOWUP_FIELDS.get(field, {})).get("label", field)
        return f"{agg_label} of {field_label}"
    if mdef.get("type") == "composite":
        return f"({_cr_measure_label(mdef.get('a'))} {_CR_OPS.get(mdef.get('op'), '?')} {_cr_measure_label(mdef.get('b'))})"
    return "Custom Measure"

def _cr_sort_keys(dim, keys):
    if dim in ("date_day","date_week","date_month","hour"):
        return sorted(keys)
    return keys  # caller sorts these by value after aggregation instead

# Per-visual (and now report-level) filter conditions. AND across filter
# entries, OR within one entry's selected values (i.e. each entry is "field
# IN (values)"). One special entry type, "date_range", carries from/to dates
# instead of a values set — added because the report-level date range at the
# top of the builder is a single range shared by the whole report, and a
# person may want one particular visual (or the whole report on top of that)
# narrowed to a different, tighter window without touching the report-wide
# range everything else depends on. This predicate is meant to be reused by
# slicer tiles later, per the plan noted in the v1.82 handoff.
_CR_FILTERABLE_DIMS = {"caller", "outcome", "stage", "source_list"} | _CR_CHARITY_DIMS
# Only Caller (and Date Range, handled separately below) apply to follow_ups
# rows — Outcome/Stage/Source List are call_log-only columns that don't
# exist on a follow-up record.
_CR_FOLLOWUP_FILTERABLE_DIMS = {"caller"}

def _cr_row_matches_filters(row, filters):
    for f in filters:
        if f["field"] == "date_range":
            # Same display-timezone-aware conversion used for date/hour
            # grouping (_cr_dim_key) — SQLite-style raw UTC comparison would
            # put a call in the wrong local day near a DST boundary or when
            # display timezone isn't UTC.
            local_day = utc_to_display_str(row.get("timestamp"), "%Y-%m-%d")
            if not local_day or not (f["from"] <= local_day <= f["to"]):
                return False
            continue
        if f["field"] in _CR_CHARITY_DIMS:
            # A charity commonly belongs to several Who/What/How categories
            # or areas at once (comma-joined in the row) — match if ANY of
            # them is one of the selected values, not the whole string.
            parts = {p.strip() for p in (row.get(f["field"]) or "").split(",") if p.strip()}
            if not (parts & f["values"]):
                return False
            continue
        if (row.get(f["field"]) or "") not in f["values"]:
            return False
    return True

def _cr_followup_row_matches_filters(row, filters):
    for f in filters:
        if f["field"] == "date_range":
            local_day = utc_to_display_str(row.get("timestamp"), "%Y-%m-%d")
            if not local_day or not (f["from"] <= local_day <= f["to"]):
                return False
            continue
        if f["field"] not in _CR_FOLLOWUP_FILTERABLE_DIMS:
            continue  # not a follow-up column — ignore rather than wrongly excluding every row
        if (row.get(f["field"]) or "") not in f["values"]:
            return False
    return True

@app.route("/api/custom_report/run", methods=["POST"])
def custom_report_run():
    data = request.json or {}
    measure_raw = data.get("measure")
    rows_dim = str(data.get("rows","")).strip()
    cols_dim = str(data.get("columns") or "").strip() or None
    date_from = str(data.get("date_from","")).strip()
    date_to = str(data.get("date_to","")).strip()
    callers = [c.strip() for c in (data.get("callers") or []) if c.strip()]

    # measure is either a built-in key (string, unchanged from before) or a
    # Custom Measure definition (dict) — see _cr_validate_measure_def for the
    # accepted shapes. No eval() involved anywhere.
    if isinstance(measure_raw, str):
        measure = measure_raw.strip()
    elif isinstance(measure_raw, dict):
        measure = measure_raw
    else:
        return jsonify({"ok": False, "error": "Missing measure"}), 400
    err = _cr_validate_measure_def(measure)
    if err:
        return jsonify({"ok": False, "error": err}), 400
    uses_followups = _cr_measure_uses_followups(measure)

    # rows is optional — an empty rows_dim means "no grouping, single total",
    # used for Card-style single-number tiles. Only validate it against the
    # known dimension list when something was actually provided.
    if rows_dim and rows_dim not in REPORT_DIMENSIONS:
        return jsonify({"ok": False, "error": f"Unknown field '{rows_dim}'"}), 400
    if cols_dim is not None and cols_dim not in REPORT_DIMENSIONS:
        return jsonify({"ok": False, "error": f"Unknown field '{cols_dim}'"}), 400
    # A measure that reads a Follow-Up field can only be grouped by
    # dimensions that exist on BOTH call_log and follow_ups — Outcome/Stage/
    # Source List are call-only columns, so grouping by one of those while
    # asking for a follow-up value has no sensible per-group answer.
    if uses_followups:
        _cr_fu_ok_dims = {"", "caller", "date_day", "date_week", "date_month", "hour"}
        if rows_dim not in _cr_fu_ok_dims:
            return jsonify({"ok": False, "error": "A measure using a Follow-Up field can only be grouped by Caller, Day, Week, Month, Hour of Day, or used as a Card — not Outcome/Stage/Source List."}), 400
        if cols_dim and cols_dim not in _cr_fu_ok_dims:
            return jsonify({"ok": False, "error": "A measure using a Follow-Up field can only use Caller, Day, Week, Month, or Hour of Day as Columns — not Outcome/Stage/Source List."}), 400

    # The report-wide date range picker was removed from the builder — date
    # narrowing now happens exclusively through the "Date Range" filter
    # (report-level or visual-level), which is optional. When neither the
    # caller nor any filter supplies a date range, default to a wide static
    # window covering effectively all app history rather than requiring one
    # up front — this is a fixed constant, not a DB query, so it costs
    # nothing extra per request.
    if not date_from or not date_to:
        date_from, date_to = "2000-01-01", (datetime.utcnow() + timedelta(days=1)).strftime("%Y-%m-%d")

    filters_raw = data.get("filters") or []
    filters = []
    if isinstance(filters_raw, list):
        for f in filters_raw:
            if not isinstance(f, dict):
                continue
            field = str(f.get("field","")).strip()
            if field == "date_range":
                dfrom = str(f.get("from","")).strip()
                dto = str(f.get("to","")).strip()
                if not dfrom or not dto:
                    continue  # incomplete — ignore rather than error, so an in-progress edit can't break the whole request
                filters.append({"field": "date_range", "from": dfrom, "to": dto})
                continue
            values = [str(v).strip() for v in (f.get("values") or []) if str(v).strip()]
            if not field or not values:
                continue
            if field not in _CR_FILTERABLE_DIMS:
                return jsonify({"ok": False, "error": f"Unknown filter field '{field}'"}), 400
            filters.append({"field": field, "values": set(values)})

    ts_from, ts_to = display_date_range_to_utc(date_from, date_to)
    cf, cp = "", ()
    if len(callers) == 1:
        cf, cp = "AND cl.caller=?", (callers[0],)
    elif len(callers) > 1:
        ph = ",".join(["?"]*len(callers))
        cf, cp = f"AND cl.caller IN ({ph})", tuple(callers)

    sql = f"""SELECT cl.reg_number, cl.page, cl.outcome, cl.duration_sec, cl.caller, cl.timestamp,
                     st.status, CASE WHEN cl.page='calling' THEN COALESCE(cb.category,'calling') ELSE cl.page END
              FROM call_log cl
              LEFT JOIN statuses st ON st.key = cl.page || '|' || cl.reg_number
              LEFT JOIN calling_batch cb ON cb.reg_number=cl.reg_number AND cb.active=1
              WHERE cl.timestamp>=? AND cl.timestamp<=? {cf}"""
    # Opening a saved report runs this endpoint once PER VISUAL, and every one
    # of them issued this same three-table join to Turso — a remote database,
    # so each is a network round trip, and gunicorn runs a single worker so
    # they queue rather than overlap. An eight-visual report therefore paid for
    # eight identical remote queries before drawing anything. The rows are
    # cached briefly against the parameters that actually affect them, so the
    # first visual fetches and the rest reuse it. The TTL is deliberately short:
    # a caller logging an outcome should see it reflected almost immediately.
    _cr_rows_key = f"cr_rows|{ts_from}|{ts_to}|{','.join(sorted(callers))}"
    rows_all = cache_get(_cr_rows_key, max_age=20)
    if rows_all is None:
        raw = db_query(sql, (ts_from, ts_to) + cp) or []
        # Build the full row-dict list once, with source_list already resolved to
        # its display label — both the card (no-grouping) path and the grouped
        # path need the exact same shape below for filters to match consistently,
        # since a filter on Source List is expressed in terms of the label the
        # person actually picked, not the raw stored key.
        rows_all = [{"reg_number": r[0], "page": r[1], "outcome": r[2], "duration_sec": r[3] or 0,
                     "caller": r[4], "timestamp": r[5], "stage": r[6], "source_list": r[7]} for r in raw]
        src_labels = {r["source_list"]: CALLING_CATEGORIES.get(r["source_list"], r["source_list"] or "Unknown") for r in rows_all}
        for r in rows_all: r["source_list"] = src_labels.get(r["source_list"], r["source_list"])
        cache_set(_cr_rows_key, rows_all)
    # Copy before anything below mutates rows (charity classification attaches
    # extra keys, and filters rebuild the list) so the cached version stays
    # clean for the next visual.
    rows_all = [dict(r) for r in rows_all]
    needs_charity = (rows_dim in _CR_CHARITY_DIMS) or (cols_dim in _CR_CHARITY_DIMS) or any(f["field"] in _CR_CHARITY_DIMS for f in filters)
    if needs_charity:
        _cr_attach_charity_classification(rows_all)
    if filters:
        rows_all = [r for r in rows_all if _cr_row_matches_filters(r, filters)]

    # Follow-up rows are fetched separately — follow_ups is a different
    # table, not joined per-call — and shaped with "caller"/"timestamp" keys
    # so the SAME _cr_dim_key()/_cr_sort_keys() grouping logic used for call
    # rows works unchanged on them too. "timestamp" here is follow_up_at
    # (the scheduled follow-up date/time), which is what a Day/Week/Month/
    # Hour grouping on a follow-up measure means. Only fetched when actually
    # needed, so measures that don't touch a Follow-Up field cost nothing extra.
    followup_rows = []
    if uses_followups:
        fu_ts_from, fu_ts_to = ts_from, ts_to
        fu_cf, fu_cp = "", ()
        if len(callers) == 1:
            fu_cf, fu_cp = "AND caller=?", (callers[0],)
        elif len(callers) > 1:
            ph = ",".join(["?"]*len(callers))
            fu_cf, fu_cp = f"AND caller IN ({ph})", tuple(callers)
        fu_raw = db_query(f"""SELECT caller, follow_up_at, done, days_late
                               FROM follow_ups
                               WHERE follow_up_at>=? AND follow_up_at<=? {fu_cf}""",
                           (fu_ts_from, fu_ts_to) + fu_cp) or []
        followup_rows = [{"caller": r[0], "timestamp": r[1], "completed": 1 if r[2] else 0, "days_late": r[3] or 0} for r in fu_raw]
        if filters:
            followup_rows = [r for r in followup_rows if _cr_followup_row_matches_filters(r, filters)]

    measure_label = _cr_measure_label(measure)

    if not rows_dim:
        # Card mode: one aggregate over everything matching the filters, no
        # grouping at all — used for single-number tiles.
        total = _cr_resolve_measure(measure, rows_all, followup_rows)
        return jsonify({"ok": True, "single_value": total, "measure_label": measure_label})

    if not rows_all and not followup_rows:
        return jsonify({"ok": True, "row_labels": [], "column_labels": [], "data": [],
                        "measure_label": measure_label,
                        "row_field_label": REPORT_DIMENSIONS[rows_dim]["label"],
                        "column_field_label": REPORT_DIMENSIONS[cols_dim]["label"] if cols_dim else None,
                        "note": "No calls found for this date range/caller/filter selection."})

    # Bucket rows into groups by (row_key[, col_key]) — call rows and (if
    # needed) follow-up rows are bucketed independently, by the same key
    # functions, so a composite measure can pull the matching subset of each.
    # _cr_dim_keys (plural) returns more than one key for the charity
    # classification dims, since a row can genuinely belong to several
    # groups at once there (see REPORT_DIMENSIONS's charity_who comment).
    def _bucket(rows):
        g = {}
        for r in rows:
            rks = _cr_dim_keys(rows_dim, r)
            if not rks: continue
            cks = _cr_dim_keys(cols_dim, r) if cols_dim else [None]
            if not cks: cks = [None]
            for rk in rks:
                for ck in cks:
                    g.setdefault(rk, {}).setdefault(ck, []).append(r)
        return g
    groups = _bucket(rows_all)
    fu_groups = _bucket(followup_rows) if uses_followups else {}

    row_keys = _cr_sort_keys(rows_dim, list(set(groups.keys()) | set(fu_groups.keys())))
    col_keys = None
    if cols_dim:
        all_cols = set()
        for sub in groups.values(): all_cols.update(sub.keys())
        for sub in fu_groups.values(): all_cols.update(sub.keys())
        col_keys = _cr_sort_keys(cols_dim, list(all_cols))

    def _resolve(rk, ck):
        call_sub = groups.get(rk, {}).get(ck, [])
        fu_sub = fu_groups.get(rk, {}).get(ck, [])
        return _cr_resolve_measure(measure, call_sub, fu_sub)

    _charity_note = ("A charity is often tagged with more than one Who/What/How category, or operates in "
                      "more than one area — a call to that charity counts once in every matching group, so "
                      "these totals can add up to more than the report's overall total.") if needs_charity else None

    if col_keys is None:
        computed = [(rk, _resolve(rk, None)) for rk in row_keys]
        if rows_dim not in ("date_day","date_week","date_month","hour"):
            computed.sort(key=lambda x: x[1], reverse=True)
        return jsonify({"ok": True,
            "row_labels": [c[0] for c in computed],
            "column_labels": None,
            "data": [c[1] for c in computed],
            "measure_label": measure_label,
            "row_field_label": REPORT_DIMENSIONS[rows_dim]["label"],
            "column_field_label": None,
            "note": _charity_note})
    else:
        # Sort rows by their total across all columns (for non-chronological dims)
        totals = {rk: sum(_resolve(rk, ck) for ck in col_keys) for rk in row_keys}
        if rows_dim not in ("date_day","date_week","date_month","hour"):
            row_keys = sorted(row_keys, key=lambda rk: totals[rk], reverse=True)
        matrix = [[_resolve(rk, ck) for ck in col_keys] for rk in row_keys]
        return jsonify({"ok": True,
            "row_labels": row_keys, "column_labels": col_keys, "data": matrix,
            "measure_label": measure_label,
            "row_field_label": REPORT_DIMENSIONS[rows_dim]["label"],
            "column_field_label": REPORT_DIMENSIONS[cols_dim]["label"],
            "note": _charity_note})

# ── Data model browser (Stage 1: read-only) ────────────────────────────────
# Config/plumbing tables are hidden: they hold app settings rather than
# anything you'd report on, and listing them just adds noise.
_MODEL_HIDDEN_TABLES = {"app_settings", "column_presets", "sqlite_sequence", "notify_settings"}

def _model_table_names():
    rows = db_query("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name") or []
    return [r[0] for r in rows
            if r[0] and not r[0].startswith("sqlite_") and r[0] not in _MODEL_HIDDEN_TABLES]

def _model_infer_type(values):
    """SQLite here is effectively untyped — every column was created TEXT, and
    timestamps are stored as strings. The declared type is therefore useless
    for reporting, so infer a practical one from actual values instead. This
    is what Stage 2 (typed/calculated columns) will build on."""
    seen = [v for v in values if v is not None and str(v).strip() != ""]
    if not seen:
        return "empty"
    def is_int(v):
        try: int(str(v).strip()); return True
        except Exception: return False
    def is_num(v):
        try: float(str(v).strip()); return True
        except Exception: return False
    def is_dt(v):
        t = str(v).strip()
        for f in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
            try: datetime.strptime(t, f); return True
            except Exception: pass
        return False
    if all(is_dt(v) for v in seen):  return "datetime"
    if all(is_int(v) for v in seen): return "integer"
    if all(is_num(v) for v in seen): return "number"
    return "text"

# ── Calculated column expressions ──────────────────────────────────────────
# Expressions are parsed into a syntax tree and walked node by node against a
# whitelist. Deliberately NOT eval() — these are stored and re-run server
# side, so anything that could reach imports, attributes, comprehensions or
# arbitrary calls has to be impossible by construction rather than filtered
# out by pattern matching.
import ast as _pyast
import math as _pymath

_MODEL_TYPES = {"text", "integer", "number", "datetime", "boolean"}

def _model_fn_year(v):  return _model_to_dt(v).year if _model_to_dt(v) else None
def _model_fn_month(v): return _model_to_dt(v).month if _model_to_dt(v) else None
def _model_fn_day(v):   return _model_to_dt(v).day if _model_to_dt(v) else None
def _model_fn_date(v):
    d = _model_to_dt(v)
    return d.strftime("%Y-%m-%d") if d else None
def _model_to_dt(v):
    if v is None: return None
    t = str(v).strip()
    for f in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try: return datetime.strptime(t, f)
        except Exception: pass
    return None
def _model_to_num(v):
    if v is None or str(v).strip()=="" : return 0
    try: return float(str(v).strip())
    except Exception: return 0

# Function catalogue, in the spirit of Blue Prism's Calculation stage: grouped
# by category, each with a signature and description so the builder UI can
# show what a function does before it's used.
#
# Blue Prism's File, Environment and Exception categories are deliberately not
# here. Those reach outside the calculation — the file system, the running
# process, the session — and these expressions are stored and re-run on the
# server against the database. Data functions (Text, Number, Date, Logic,
# Conversion) are the ones that make sense for a column or a measure, and
# keeping the surface to those is what makes the sandbox defensible.
def _m_str(v): return "" if v is None else str(v)
def _m_int(v):
    try: return int(float(str(v).strip()))
    except Exception: return 0
def _m_mid(v, start, length=None):
    t=_m_str(v); i=max(0,_m_int(start)-1)
    return t[i:i+_m_int(length)] if length is not None else t[i:]
def _m_replace(v, old, new): return _m_str(v).replace(_m_str(old), _m_str(new))
def _m_split_part(v, sep, idx):
    parts=_m_str(v).split(_m_str(sep))
    i=_m_int(idx)-1
    return parts[i] if 0 <= i < len(parts) else ""
def _m_datediff(unit, a, b):
    da, db_ = _model_to_dt(a), _model_to_dt(b)
    if not da or not db_: return None
    delta = db_ - da
    u=_m_str(unit).lower()
    if u.startswith("day"):    return delta.days
    if u.startswith("hour"):   return round(delta.total_seconds()/3600, 2)
    if u.startswith("min"):    return round(delta.total_seconds()/60, 2)
    if u.startswith("sec"):    return round(delta.total_seconds(), 2)
    if u.startswith("week"):   return round(delta.days/7, 2)
    return delta.days
def _m_dateadd(unit, n, v):
    d=_model_to_dt(v)
    if not d: return None
    u=_m_str(unit).lower(); k=_m_int(n)
    if u.startswith("day"):  d=d+timedelta(days=k)
    elif u.startswith("hour"): d=d+timedelta(hours=k)
    elif u.startswith("min"):  d=d+timedelta(minutes=k)
    elif u.startswith("week"): d=d+timedelta(weeks=k)
    else: d=d+timedelta(days=k)
    return d.strftime("%Y-%m-%d %H:%M:%S")
def _m_formatdate(v, fmt="%Y-%m-%d"):
    d=_model_to_dt(v)
    try: return d.strftime(_m_str(fmt)) if d else ""
    except Exception: return ""

_MODEL_FUNC_CATALOGUE = [
  # (name, category, signature, description, callable)
  ("UPPER",    "Text", "UPPER(text)", "Converts text to upper case.", lambda v: _m_str(v).upper()),
  ("LOWER",    "Text", "LOWER(text)", "Converts text to lower case.", lambda v: _m_str(v).lower()),
  ("TRIM",     "Text", "TRIM(text)", "Removes spaces from both ends of the text.", lambda v: _m_str(v).strip()),
  ("LEN",      "Text", "LEN(text)", "Number of characters in the text.", lambda v: len(_m_str(v))),
  ("LEFT",     "Text", "LEFT(text, count)", "First count characters.", lambda v,n: _m_str(v)[:max(0,_m_int(n))]),
  ("RIGHT",    "Text", "RIGHT(text, count)", "Last count characters.", lambda v,n: _m_str(v)[-max(0,_m_int(n)):] if _m_int(n)>0 else ""),
  ("MID",      "Text", "MID(text, start, [length])", "Characters from start (1-based), optionally limited to length.", _m_mid),
  ("REPLACE",  "Text", "REPLACE(text, find, replaceWith)", "Replaces every occurrence of find.", _m_replace),
  ("CONTAINS", "Text", "CONTAINS(text, find)", "True when text contains find.", lambda v,f: _m_str(f) in _m_str(v)),
  ("STARTSWITH","Text","STARTSWITH(text, prefix)", "True when text starts with prefix.", lambda v,f: _m_str(v).startswith(_m_str(f))),
  ("ENDSWITH", "Text", "ENDSWITH(text, suffix)", "True when text ends with suffix.", lambda v,f: _m_str(v).endswith(_m_str(f))),
  ("CONCAT",   "Text", "CONCAT(a, b, ...)", "Joins all the values into one piece of text.", lambda *a: "".join(_m_str(x) for x in a)),
  ("SPLITPART","Text", "SPLITPART(text, separator, index)", "The index-th piece after splitting on separator (1-based).", _m_split_part),
  ("PROPER",   "Text", "PROPER(text)", "Capitalises the first letter of each word.", lambda v: _m_str(v).title()),

  ("NUMBER",   "Number", "NUMBER(value)", "Reads the value as a number; 0 when it isn't one.", _model_to_num),
  ("ROUND",    "Number", "ROUND(number, [decimals])", "Rounds to the given number of decimal places.", lambda v,n=0: round(_model_to_num(v), _m_int(n))),
  ("ABS",      "Number", "ABS(number)", "Absolute (unsigned) value.", lambda v: abs(_model_to_num(v))),
  ("CEILING",  "Number", "CEILING(number)", "Rounds up to a whole number.", lambda v: _pymath.ceil(_model_to_num(v))),
  ("FLOOR",    "Number", "FLOOR(number)", "Rounds down to a whole number.", lambda v: _pymath.floor(_model_to_num(v))),
  ("MAXOF",    "Number", "MAXOF(a, b, ...)", "Largest of the values given.", lambda *a: max([_model_to_num(x) for x in a] or [0])),
  ("MINOF",    "Number", "MINOF(a, b, ...)", "Smallest of the values given.", lambda *a: min([_model_to_num(x) for x in a] or [0])),
  ("SIGN",     "Number", "SIGN(number)", "-1, 0 or 1 depending on the sign.", lambda v: (_model_to_num(v)>0)-(_model_to_num(v)<0)),
  ("POWER",    "Number", "POWER(number, exponent)", "Raises number to the given power.", lambda v,e: _model_to_num(v)**_model_to_num(e)),
  ("SQRT",     "Number", "SQRT(number)", "Square root; 0 for negatives.", lambda v: _pymath.sqrt(_model_to_num(v)) if _model_to_num(v)>=0 else 0),

  ("YEAR",     "Date", "YEAR(date)", "Year part of a date.", _model_fn_year),
  ("MONTH",    "Date", "MONTH(date)", "Month number (1-12).", _model_fn_month),
  ("DAY",      "Date", "DAY(date)", "Day of the month.", _model_fn_day),
  ("HOUR",     "Date", "HOUR(date)", "Hour (0-23).", lambda v: (_model_to_dt(v).hour if _model_to_dt(v) else None)),
  ("MINUTE",   "Date", "MINUTE(date)", "Minute (0-59).", lambda v: (_model_to_dt(v).minute if _model_to_dt(v) else None)),
  ("DATE",     "Date", "DATE(value)", "The date part only, as YYYY-MM-DD.", _model_fn_date),
  ("WEEKDAY",  "Date", "WEEKDAY(date)", "Day name, e.g. Monday.", lambda v: (_model_to_dt(v).strftime("%A") if _model_to_dt(v) else "")),
  ("WEEKNUM",  "Date", "WEEKNUM(date)", "ISO week number.", lambda v: (int(_model_to_dt(v).strftime("%V")) if _model_to_dt(v) else None)),
  ("DATEDIFF", "Date", "DATEDIFF(unit, startDate, endDate)", "Difference between two dates. Unit: days, hours, minutes, seconds or weeks.", _m_datediff),
  ("DATEADD",  "Date", "DATEADD(unit, amount, date)", "Adds an amount to a date. Unit: days, hours, minutes or weeks.", _m_dateadd),
  ("FORMATDATE","Date","FORMATDATE(date, [format])", "Formats a date, e.g. FORMATDATE(timestamp, '%d/%m/%Y').", _m_formatdate),
  ("NOW",      "Date", "NOW()", "The current date and time.", lambda: datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")),
  ("TODAY",    "Date", "TODAY()", "Today's date.", lambda: datetime.utcnow().strftime("%Y-%m-%d")),

  ("IF",       "Logic", "IF(condition, valueIfTrue, [valueIfFalse])", "Chooses between two values based on a condition.", lambda c,a,b=None: a if c else b),
  ("AND",      "Logic", "AND(a, b, ...)", "True when every value is true.", lambda *a: all(bool(x) for x in a)),
  ("OR",       "Logic", "OR(a, b, ...)", "True when any value is true.", lambda *a: any(bool(x) for x in a)),
  ("NOT",      "Logic", "NOT(value)", "Reverses true and false.", lambda v: not bool(v)),
  ("ISBLANK",  "Logic", "ISBLANK(value)", "True when the value is empty or missing.", lambda v: v is None or _m_str(v).strip()==""),
  ("COALESCE", "Logic", "COALESCE(a, b, ...)", "The first value that isn't empty.", lambda *a: next((x for x in a if x is not None and _m_str(x).strip()!=""), "")),

  ("TEXT",     "Conversion", "TEXT(value)", "Converts any value to text.", _m_str),
  ("INT",      "Conversion", "INT(value)", "Converts to a whole number.", _m_int),
  ("BOOL",     "Conversion", "BOOL(value)", "Converts to true/false.", lambda v: _m_str(v).strip().lower() in ("1","true","yes","y")),
  ("TODATE",   "Conversion", "TODATE(value)", "Reads text as a date; empty when it isn't one.", lambda v: (_model_to_dt(v).strftime("%Y-%m-%d %H:%M:%S") if _model_to_dt(v) else "")),
]

_MODEL_FUNCS = {name: fn for (name, _cat, _sig, _desc, fn) in _MODEL_FUNC_CATALOGUE}

_MODEL_ALLOWED_NODES = (
    _pyast.Expression, _pyast.BoolOp, _pyast.BinOp, _pyast.UnaryOp, _pyast.Compare,
    _pyast.Call, _pyast.Name, _pyast.Load, _pyast.Constant, _pyast.IfExp,
    _pyast.And, _pyast.Or, _pyast.Not, _pyast.USub, _pyast.UAdd,
    _pyast.Add, _pyast.Sub, _pyast.Mult, _pyast.Div, _pyast.Mod, _pyast.Pow,
    _pyast.Eq, _pyast.NotEq, _pyast.Lt, _pyast.LtE, _pyast.Gt, _pyast.GtE,
)

def _model_validate_expr(expr, allowed_names):
    """Returns None if the expression is safe and only references known
    columns/functions, otherwise a human-readable reason."""
    if not expr or not expr.strip():
        return "Expression is empty"
    if len(expr) > 500:
        return "Expression is too long (max 500 characters)"
    try:
        tree = _pyast.parse(expr, mode="eval")
    except SyntaxError as e:
        return f"Syntax error: {e.msg}"
    for node in _pyast.walk(tree):
        if not isinstance(node, _MODEL_ALLOWED_NODES):
            return f"{type(node).__name__} isn't allowed in an expression"
        if isinstance(node, _pyast.Call):
            if not isinstance(node.func, _pyast.Name):
                return "Only the built-in functions can be called"
            if node.func.id not in _MODEL_FUNCS:
                return f"Unknown function {node.func.id}"
            if node.keywords:
                return "Named arguments aren't supported"
        if isinstance(node, _pyast.Name):
            if node.id in _MODEL_FUNCS: continue
            if node.id not in allowed_names:
                return f"Unknown column '{node.id}'"
    return None

def _model_eval_expr(expr, row_map):
    """Evaluates a previously-validated expression for one row. Any failure
    (bad data, divide by zero) yields an empty cell rather than breaking the
    whole table."""
    try:
        env = dict(_MODEL_FUNCS)
        env.update(row_map)
        return eval(compile(_pyast.parse(expr, mode="eval"), "<calc>", "eval"),
                    {"__builtins__": {}}, env)
    except Exception:
        return None

def _model_col_types(table):
    rows = db_query("SELECT column_name, data_type FROM model_columns WHERE table_name=?", (table,)) or []
    return {r[0]: r[1] for r in rows}

def _model_calc_cols(table):
    rows = db_query("SELECT id, name, expression, data_type FROM model_calc_columns WHERE table_name=? ORDER BY id",
                    (table,)) or []
    return [{"id": r[0], "name": r[1], "expression": r[2], "data_type": r[3]} for r in rows]

def _model_cast(value, dtype):
    """Applies a column's chosen type for display. Returns (text, ok) — ok is
    False when the value couldn't be interpreted as that type, which is what
    drives the 'N values don't fit this type' warning in the UI."""
    if value is None or str(value).strip() == "":
        return "", True
    raw = str(value).strip()
    if dtype == "integer":
        try: return str(int(float(raw))), True
        except Exception: return raw, False
    if dtype == "number":
        try: return str(float(raw)), True
        except Exception: return raw, False
    if dtype == "datetime":
        d = _model_to_dt(raw)
        return (utc_to_display_str(raw, "%Y-%m-%d %H:%M") or raw, True) if d else (raw, False)
    if dtype == "boolean":
        if raw.lower() in ("1","0","true","false","yes","no"):
            return ("true" if raw.lower() in ("1","true","yes") else "false"), True
        return raw, False
    return raw, True

# ── Relationships ──────────────────────────────────────────────────────────
# Join keys the app already uses in practice. Suggestions are only offered
# where both sides genuinely exist, and every suggestion is measured against
# real data before being presented (see _model_join_quality) — a join that
# looks plausible by name but matches nothing is worse than no suggestion.
_MODEL_JOIN_HINTS = ["reg_number", "caller", "name", "page"]

def _model_table_columns(table):
    return [r[1] for r in (db_query(f'PRAGMA table_info("{table}")') or [])]

def _model_join_quality(from_table, from_col, to_table, to_col):
    """What proportion of a sample of left-hand values actually find a match on
    the right. Bounded sampling — this runs on a 512MB instance and some of
    these tables will grow.

    The empty-string comparison below MUST use single quotes. Double quotes are
    identifier quoting in SQL, so <> "" compared the column against a column
    named "" — the query failed, db_query returned an empty list, and every
    relationship reported 0% match no matter how well the keys actually lined
    up. Because the failure was swallowed, it looked like a data problem rather
    than a broken query, so the result now distinguishes 'nothing to sample'
    from 'sampled and found no matches'."""
    left = db_query(f"""SELECT DISTINCT "{from_col}" FROM "{from_table}" """
                    f"""WHERE "{from_col}" IS NOT NULL AND TRIM("{from_col}") <> '' LIMIT 200""") or []
    if not left:
        return {"sampled": 0, "matched": 0, "pct": 0,
                "reason": f"No values to compare in {from_table}.{from_col} — the column is empty, or the table has no rows."}
    right = db_query(f"""SELECT DISTINCT "{to_col}" FROM "{to_table}" """
                     f"""WHERE "{to_col}" IS NOT NULL AND TRIM("{to_col}") <> '' LIMIT 5000""") or []
    if not right:
        return {"sampled": len(left), "matched": 0, "pct": 0,
                "reason": f"No values to compare in {to_table}.{to_col} — the column is empty, or the table has no rows."}
    # Compared as trimmed strings: these columns are all TEXT, and the same
    # registration number can be stored with different padding in two tables.
    right_set = {str(r[0]).strip() for r in right}
    matched = sum(1 for r in left if str(r[0]).strip() in right_set)
    return {"sampled": len(left), "matched": matched,
            "pct": round(100.0 * matched / len(left))}

def _model_relationships():
    rows = db_query("SELECT id, from_table, from_column, to_table, to_column FROM model_relationships ORDER BY id") or []
    return [{"id": r[0], "from_table": r[1], "from_column": r[2],
             "to_table": r[3], "to_column": r[4]} for r in rows]

# ── Model query engine (Stage 4) ───────────────────────────────────────────
# Aggregation is done in Python over a bounded fetch rather than by generating
# SQL. Deliberate: column types are overrides held outside the schema,
# calculated columns don't exist in SQL at all, and joins here are lookups
# across user-defined relationships. Doing it in one place keeps types,
# calculated columns and joins behaving identically instead of half in SQL and
# half out. The row cap keeps it safe on a 512MB instance; the response says
# when it was hit rather than silently reporting a partial answer.
MODEL_QUERY_ROW_CAP = 20000

def _model_related_lookup(base_table, other_table):
    """The relationship joining two tables, from base's point of view.
    Returns (base_column, other_column) or None."""
    for r in _model_relationships():
        if r["from_table"] == base_table and r["to_table"] == other_table:
            return (r["from_column"], r["to_column"])
        if r["to_table"] == base_table and r["from_table"] == other_table:
            return (r["to_column"], r["from_column"])
    return None

def _model_rows_for_query(base_table, needed_other):
    """Rows of base_table as dicts, with calculated columns evaluated and any
    related table's columns attached under 'other.column'. Related rows are
    looked up many-to-one (the first match wins), which is the right shape for
    'describe this row' joins — it never multiplies rows, so a count of calls
    stays a count of calls."""
    cols = _model_table_columns(base_table)
    raw = db_query(f'SELECT * FROM "{base_table}" LIMIT {MODEL_QUERY_ROW_CAP + 1}') or []
    truncated = len(raw) > MODEL_QUERY_ROW_CAP
    raw = raw[:MODEL_QUERY_ROW_CAP]
    calc = _model_calc_cols(base_table)
    rows = []
    for r in raw:
        d = {cols[i]: r[i] for i in range(len(cols))}
        for cc in calc:
            d[cc["name"]] = _model_eval_expr(cc["expression"], dict(d))
        rows.append(d)

    if needed_other and needed_other != base_table:
        link = _model_related_lookup(base_table, needed_other)
        if not link:
            return rows, truncated, f"No relationship defined between {base_table} and {needed_other}"
        base_col, other_col = link
        ocols = _model_table_columns(needed_other)
        ocalc = _model_calc_cols(needed_other)
        orows = db_query(f'SELECT * FROM "{needed_other}" LIMIT {MODEL_QUERY_ROW_CAP}') or []
        index = {}
        for orow in orows:
            od = {ocols[i]: orow[i] for i in range(len(ocols))}
            for cc in ocalc:
                od[cc["name"]] = _model_eval_expr(cc["expression"], dict(od))
            key = str(od.get(other_col, "")).strip()
            if key and key not in index:
                index[key] = od
        for d in rows:
            match = index.get(str(d.get(base_col, "")).strip())
            for c in (ocols + [cc["name"] for cc in ocalc]):
                d[needed_other + "." + c] = (match or {}).get(c)
    return rows, truncated, None

def _model_group_value(value, dtype):
    """How a value is labelled when grouping. Datetimes group by day —
    grouping by a raw timestamp would give one group per row, which is never
    what's wanted."""
    if value is None or str(value).strip() == "":
        return "(blank)"
    if dtype == "datetime":
        return _model_fn_date(value) or str(value)
    if dtype == "boolean":
        return "true" if str(value).strip().lower() in ("1", "true", "yes") else "false"
    return str(value)

@app.route("/api/model/query", methods=["POST"])
def api_model_query():
    d = request.json or {}
    table = (d.get("table") or "").strip()
    group_by = (d.get("group_by") or "").strip()      # "column" or "other_table.column"
    agg = (d.get("agg") or "count").strip().lower()
    agg_col = (d.get("agg_column") or "").strip()
    if table not in _model_table_names():
        return jsonify({"ok": False, "error": "Unknown table"}), 400
    if agg not in ("count", "sum", "avg", "min", "max"):
        return jsonify({"ok": False, "error": "Unknown aggregation"}), 400
    if not group_by:
        return jsonify({"ok": False, "error": "Choose a field to group by"}), 400

    def split_ref(ref):
        if "." in ref:
            t, c = ref.split(".", 1)
            return (t, c) if t in _model_table_names() else (None, ref)
        return (None, ref)

    g_table, g_col = split_ref(group_by)
    a_table, a_col = split_ref(agg_col) if agg_col else (None, "")
    other = g_table or a_table
    if g_table and a_table and g_table != a_table:
        return jsonify({"ok": False, "error": "Group-by and the aggregated column can't come from two different related tables in one query"}), 400

    rows, truncated, err = _model_rows_for_query(table, other)
    if err:
        return jsonify({"ok": False, "error": err}), 400

    types = _model_col_types(table)
    if other:
        for c, t in _model_col_types(other).items():
            types[other + "." + c] = t
    g_key = group_by if g_table else g_col
    a_key = (agg_col if a_table else a_col) if agg_col else ""
    if rows and g_key not in rows[0]:
        return jsonify({"ok": False, "error": f"Unknown field '{group_by}'"}), 400
    if agg != "count" and rows and a_key not in rows[0]:
        return jsonify({"ok": False, "error": f"Unknown field '{agg_col}'"}), 400

    buckets = {}
    for r in rows:
        label = _model_group_value(r.get(g_key), types.get(g_key, "text"))
        buckets.setdefault(label, []).append(r)

    out = []
    for label, sub in buckets.items():
        if agg == "count":
            val = len(sub)
        else:
            nums = []
            for r in sub:
                v = r.get(a_key)
                if v is None or str(v).strip() == "": continue
                try: nums.append(float(str(v).strip()))
                except Exception: pass
            if not nums:
                val = 0
            elif agg == "sum": val = sum(nums)
            elif agg == "avg": val = sum(nums) / len(nums)
            elif agg == "min": val = min(nums)
            else:              val = max(nums)
        out.append((label, round(val, 2) if isinstance(val, float) else val))

    is_date = types.get(g_key) == "datetime"
    out.sort(key=(lambda x: x[0]) if is_date else (lambda x: -x[1]))
    out = out[:200]   # a chart or table beyond this isn't readable anyway

    agg_label = {"count": "Count", "sum": "Sum", "avg": "Average", "min": "Min", "max": "Max"}[agg]
    measure_label = agg_label if agg == "count" else f"{agg_label} of {agg_col}"
    note = (f"Showing the first {MODEL_QUERY_ROW_CAP:,} rows of {table} — this table is larger than that, "
            f"so these totals are partial.") if truncated else None
    return jsonify({"ok": True,
                    "row_labels": [o[0] for o in out],
                    "data": [o[1] for o in out],
                    "measure_label": measure_label,
                    "row_field_label": group_by,
                    "note": note})

@app.route("/api/model/query_fields", methods=["GET"])
def api_model_query_fields():
    """Fields available for a base table: its own columns, its calculated
    columns, and the columns of anything related to it."""
    table = (request.args.get("table") or "").strip()
    if table not in _model_table_names():
        return jsonify({"ok": False, "error": "Unknown table"}), 400
    types = _model_col_types(table)
    fields = [{"ref": c, "label": c, "type": types.get(c, "text"), "source": table}
              for c in _model_table_columns(table)]
    for cc in _model_calc_cols(table):
        fields.append({"ref": cc["name"], "label": cc["name"] + " (calculated)",
                       "type": types.get(cc["name"], cc["data_type"]), "source": table})
    related = []
    for r in _model_relationships():
        other = r["to_table"] if r["from_table"] == table else (r["from_table"] if r["to_table"] == table else None)
        if not other or other == table or other in related: continue
        related.append(other)
        otypes = _model_col_types(other)
        for c in _model_table_columns(other):
            fields.append({"ref": other + "." + c, "label": other + "." + c,
                           "type": otypes.get(c, "text"), "source": other})
        for cc in _model_calc_cols(other):
            fields.append({"ref": other + "." + cc["name"], "label": other + "." + cc["name"] + " (calculated)",
                           "type": otypes.get(cc["name"], cc["data_type"]), "source": other})
    return jsonify({"ok": True, "fields": fields, "related": related})

# ══ Authentication ═════════════════════════════════════════════════════════
# Password + optional authenticator-app (TOTP) sign-in. No email is involved
# anywhere, so there is no reset-by-link: an admin resets a forgotten password
# or a lost 2FA device. That is why there should always be at least two admins.

AUTH_MAX_FAILS = 8            # attempts before a temporary lock
AUTH_LOCK_MINUTES = 15
AUTH_TOKEN_DAYS = 365         # remember-me lifetime, refreshed on every visit

def _auth_hash_token(raw):
    return hashlib.sha256(raw.encode()).hexdigest()

def _auth_now():
    return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

def _auth_caller_name(user):
    """The name recorded against calls, taken from the signed-in account: the
    first word of the display name, or the part of the username before any @.
    Callers used to pick their own name from a dropdown, which meant call
    attribution depended on remembering to set it correctly."""
    if not user: return ""
    disp = (user.get("display_name") or "").strip()
    if disp: return disp.split()[0]
    uname = (user.get("username") or "").strip()
    return uname.split("@")[0] if uname else ""

def _auth_get_user(username):
    r = db_query("SELECT username, display_name, password_hash, is_admin, totp_secret, "
                 "totp_enabled, disabled, must_change, avatar FROM app_users WHERE username=?",
                 (str(username).strip().lower(),))
    if not r: return None
    u = r[0]
    return {"username": u[0], "display_name": u[1], "password_hash": u[2], "is_admin": bool(u[3]),
            "totp_secret": u[4], "totp_enabled": bool(u[5]), "disabled": bool(u[6]),
            "must_change": bool(u[7]), "avatar": u[8]}

def _auth_any_users():
    r = db_query("SELECT COUNT(*) FROM app_users")
    return bool(r and r[0][0])

def _auth_bootstrap():
    """First run only: create an admin so there is a way in. The password is
    generated and printed to the Render log rather than being a known default —
    a fixed default on a public URL is an open door."""
    if _auth_any_users(): return
    pw = _secrets.token_urlsafe(12)
    db_exec("INSERT INTO app_users(username, display_name, password_hash, is_admin, created_at, must_change) "
            "VALUES(?,?,?,?,?,?)",
            ("admin", "Administrator", generate_password_hash(pw), 1, _auth_now(), 1))
    print("=" * 66)
    print("[auth] No accounts existed, so an administrator has been created:")
    print(f"[auth]   username: admin")
    print(f"[auth]   password: {pw}")
    print("[auth] Sign in and change it immediately — this is shown only once.")
    print("=" * 66)

# ── TOTP (authenticator apps) ──────────────────────────────────────────────
# Implemented directly on Python's built-in hmac/hashlib rather than pulling in
# a library: it is a small, stable, well-specified algorithm (RFC 6238), and
# every dependency added here is another thing to keep patched on a server that
# holds personal data.
def _totp_secret_new():
    return _b64.b32encode(_secrets.token_bytes(20)).decode().rstrip("=")

def _totp_code(secret, when=None, step=30, digits=6):
    key = _b64.b32decode(secret + "=" * (-len(secret) % 8), casefold=True)
    counter = int((when or time.time()) // step)
    mac = _hmac.new(key, _struct.pack(">Q", counter), hashlib.sha1).digest()
    off = mac[-1] & 0x0F
    code = (_struct.unpack(">I", mac[off:off + 4])[0] & 0x7FFFFFFF) % (10 ** digits)
    return str(code).zfill(digits)

def _totp_verify(secret, code):
    """Accepts the previous, current and next window — clocks drift, and a
    30-second window with no tolerance produces mysterious failures."""
    code = str(code or "").strip().replace(" ", "")
    if not secret or not code.isdigit(): return False
    now = time.time()
    return any(_hmac.compare_digest(_totp_code(secret, now + off * 30), code) for off in (-1, 0, 1))

# ── Lockout ────────────────────────────────────────────────────────────────
def _auth_locked(username):
    r = db_query("SELECT fails, locked_until FROM login_attempts WHERE username=?", (username,))
    if not r: return False
    _fails, until = r[0]
    if not until: return False
    try:
        return datetime.strptime(until, "%Y-%m-%d %H:%M:%S") > datetime.utcnow()
    except Exception:
        return False

def _auth_record_fail(username):
    r = db_query("SELECT fails FROM login_attempts WHERE username=?", (username,))
    fails = (r[0][0] if r else 0) + 1
    until = ""
    if fails >= AUTH_MAX_FAILS:
        until = (datetime.utcnow() + timedelta(minutes=AUTH_LOCK_MINUTES)).strftime("%Y-%m-%d %H:%M:%S")
        fails = 0    # reset the counter alongside the lock
    db_exec("DELETE FROM login_attempts WHERE username=?", (username,))
    db_exec("INSERT INTO login_attempts(username, fails, locked_until) VALUES(?,?,?)",
            (username, fails, until))

def _auth_clear_fails(username):
    db_exec("DELETE FROM login_attempts WHERE username=?", (username,))

# ── Session / remember-me ──────────────────────────────────────────────────
def _auth_issue_token(username):
    raw = _secrets.token_urlsafe(32)
    db_exec("INSERT INTO auth_tokens(token_hash, username, created_at, last_used, user_agent) VALUES(?,?,?,?,?)",
            (_auth_hash_token(raw), username, _auth_now(), _auth_now(),
             str(request.headers.get("User-Agent", ""))[:180]))
    return raw

def _auth_user_for_token(raw):
    if not raw: return None
    r = db_query("SELECT username, last_used FROM auth_tokens WHERE token_hash=?", (_auth_hash_token(raw),))
    if not r: return None
    username, last_used = r[0]
    try:
        if datetime.strptime(last_used, "%Y-%m-%d %H:%M:%S") < datetime.utcnow() - timedelta(days=AUTH_TOKEN_DAYS):
            db_exec("DELETE FROM auth_tokens WHERE token_hash=?", (_auth_hash_token(raw),))
            return None
    except Exception:
        pass
    # Sliding renewal: a device in regular use never gets logged out, which is
    # the "forever" behaviour asked for — while a device that goes quiet for a
    # year stops working on its own.
    db_exec("UPDATE auth_tokens SET last_used=? WHERE token_hash=?", (_auth_now(), _auth_hash_token(raw)))
    return username

def current_user():
    u = session.get("auth_user")
    if u: return u
    tok = request.cookies.get("remember_token")
    if tok:
        username = _auth_user_for_token(tok)
        if username:
            user = _auth_get_user(username)
            if user and not user["disabled"]:
                session["auth_user"] = username
                session["auth_admin"] = user["is_admin"]
                return username
    return None

def current_user_is_admin():
    if not current_user(): return False
    if session.get("auth_admin") is not None: return bool(session.get("auth_admin"))
    u = _auth_get_user(session.get("auth_user"))
    return bool(u and u["is_admin"])

# Paths that must stay reachable without signing in. Locking these would break
# uptime monitoring and stop RingCentral delivering call events — both fail
# silently, so they are allowed deliberately rather than discovered later.
_AUTH_OPEN_PREFIXES = ("/login", "/static/", "/healthz", "/api/rc/webhook", "/favicon")

@app.before_request
def _auth_guard():
    p = request.path or "/"
    if any(p == x or p.startswith(x) for x in _AUTH_OPEN_PREFIXES):
        return None
    if current_user():
        return None
    if p.startswith("/api/"):
        return jsonify({"ok": False, "error": "Not signed in", "auth": False}), 401
    return redirect("/login?next=" + p)

LOGIN_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sign in &middot; 9 Mountains</title>
<script>
(function(){try{var t=localStorage.getItem('theme');
 var dark = t==='dark' || ((t==='auto'||!t) && window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches);
 if(dark) document.documentElement.setAttribute('data-theme','dark');}catch(e){}})();
</script>

<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;600;700&display=swap" rel="stylesheet">
<style>
 body{margin:0;font-family:Inter,system-ui,sans-serif;background:#303654;display:flex;align-items:center;justify-content:center;min-height:100vh}
 .card{background:#fff;border-radius:12px;padding:30px 32px;width:330px;box-shadow:0 12px 40px rgba(0,0,0,.28)}
 h1{font-size:19px;margin:0 0 4px;color:#303654}
 p.sub{font-size:12.5px;color:#667;margin:0 0 20px}
 label{display:block;font-size:12px;color:#556;margin:12px 0 4px;font-weight:600}
 input[type=text],input[type=password]{width:100%;box-sizing:border-box;padding:9px 11px;border:1px solid #d5d9e0;border-radius:6px;font-size:14px}
 input:focus{outline:none;border-color:#303654}
 .row{display:flex;align-items:center;gap:7px;margin-top:14px;font-size:12.5px;color:#556}
 button{width:100%;margin-top:18px;padding:10px;background:#303654;color:#fff;border:none;border-radius:6px;font-size:14px;font-weight:600;cursor:pointer}
 button:hover{background:#16304f}
 .err{background:#fdeaea;border:1px solid #f5c2c2;color:#a02c2c;padding:8px 10px;border-radius:6px;font-size:12.5px;margin-bottom:14px}
 .hint{font-size:11.5px;color:#889;margin-top:14px;line-height:1.45}
</style></head><body>
<div class="card">
  <h1>9 Mountains</h1>
  <p class="sub">Platform</p>
  {ERROR}
  <form method="post" action="/login">
    <input type="hidden" name="next" value="{NEXT}">
    <label>Username</label>
    <input type="text" name="username" autocomplete="username" autofocus value="{USERNAME}">
    <label>Password</label>
    <input type="password" name="password" autocomplete="current-password">
    {TOTP_FIELD}
    <label>Open</label>
    <select name="module" style="width:100%;box-sizing:border-box;padding:9px 11px;border:1px solid #d5d9e0;border-radius:6px;font-size:14px;background:#fff">
      <option value="launcher">&#9776; All applications</option>
      <option value="prospects">&#128269; Prospect Generator</option>
      <option value="admin">&#128203; Admin Briefing</option>
      <option value="finance">&#128183; Finance Briefing</option>
    </select>
    <div class="row"><input type="checkbox" name="remember" id="r" checked><label for="r" style="margin:0;font-weight:400">Keep me signed in on this device</label></div>
    <button type="submit">Sign in</button>
  </form>
  <p class="hint">Forgotten your password, or lost your authenticator? An administrator can reset it &mdash; there is no email recovery.</p>
</div></body></html>"""

def _login_render(error="", username="", next_url="/", need_totp=False):
    totp = ("<label>Authenticator code</label>"
            "<input type='text' name='totp' inputmode='numeric' autocomplete='one-time-code' "
            "pattern='[0-9]*' maxlength='6' autofocus>") if need_totp else ""
    html = (LOGIN_PAGE
            .replace("{ERROR}", f'<div class="err">{error}</div>' if error else "")
            .replace("{USERNAME}", (username or "").replace('"', "&quot;"))
            .replace("{NEXT}", (next_url or "/").replace('"', "&quot;"))
            .replace("{TOTP_FIELD}", totp))
    return Response(html, mimetype="text/html")

_ai_docs_started = [False]
def _ai_docs_bootstrap():
    """Fetches any brochure that has no cached text yet, in the background.
    Done on first sign-in rather than at import time so a slow or unreachable
    website can never delay the app starting."""
    if _ai_docs_started[0]:
        return
    _ai_docs_started[0] = True
    def _w():
        try:
            done = _ai_docs_refresh(only_missing=True)
            if done:
                ok = sum(1 for d in done if d["status"] == "ok")
                print(f"[ai-docs] fetched {ok}/{len(done)} reference documents")
                for d in done:
                    if d["status"] != "ok":
                        print(f"[ai-docs]   FAILED {d['label']}: {d['status']}")
        except Exception as e:
            print(f"[ai-docs] bootstrap error: {e}")
    threading.Thread(target=_w, daemon=True).start()

@app.route("/login", methods=["GET", "POST"])
def login_page():
    _auth_bootstrap()
    _ai_docs_bootstrap()
    try: _crm_backfill_refs()
    except Exception as _e: print(f'[crm] ref backfill skipped: {_e}')
    next_url = request.values.get("next") or "/"
    if not next_url.startswith("/"):
        next_url = "/"          # never redirect off-site after sign-in
    if request.method == "GET":
        if current_user(): return redirect(next_url)
        return _login_render(next_url=next_url)

    username = str(request.form.get("username", "")).strip().lower()
    password = str(request.form.get("password", ""))
    totp = str(request.form.get("totp", "")).strip()
    remember = bool(request.form.get("remember"))

    if _auth_locked(username):
        return _login_render("Too many failed attempts. Try again in a few minutes.", username, next_url)

    user = _auth_get_user(username)
    # Same message whether the username or the password was wrong, so this
    # can't be used to work out which accounts exist.
    if not user or user["disabled"] or not check_password_hash(user["password_hash"] or "", password):
        _auth_record_fail(username)
        return _login_render("Incorrect username or password.", username, next_url)

    if user["totp_enabled"]:
        if not totp:
            return _login_render("", username, next_url, need_totp=True)
        if not _totp_verify(user["totp_secret"], totp):
            _auth_record_fail(username)
            return _login_render("That code wasn't right \u2014 check your authenticator app.",
                                 username, next_url, need_totp=True)

    _auth_clear_fails(username)
    session.permanent = True
    session["auth_user"] = user["username"]
    session["auth_admin"] = user["is_admin"]
    db_exec("UPDATE app_users SET last_login=? WHERE username=?", (_auth_now(), user["username"]))
    # The module choice is where to LAND, not what you're allowed to see — you
    # can switch freely once inside. It's remembered so the next sign-in
    # defaults to wherever you last worked.
    chosen = str(request.form.get("module", "")).strip()
    if chosen in (_LIVE_MODULE_IDS | {"launcher"}):
        db_exec("UPDATE app_users SET landing_module=? WHERE username=?", (chosen, user["username"]))
        if next_url == "/":
            next_url = "/?module=" + chosen
    resp = make_response(redirect(next_url))
    if remember:
        raw = _auth_issue_token(user["username"])
        resp.set_cookie("remember_token", raw, max_age=AUTH_TOKEN_DAYS * 86400,
                        httponly=True, samesite="Lax", secure=bool(os.environ.get("RENDER")))
    return resp

ADMIN_USERS_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Users &middot; 9 Mountains</title>
<script>
(function(){try{var t=localStorage.getItem('theme');
 var dark = t==='dark' || ((t==='auto'||!t) && window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches);
 if(dark) document.documentElement.setAttribute('data-theme','dark');}catch(e){}})();
</script>

<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;600;700&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/qrcodejs@1.0.0/qrcode.min.js"></script>
<style>
 html[data-theme="dark"] body{background:#14171c;color:#e6e9ef}
 html[data-theme="dark"] .card{background:#1c2028;border-color:#333a45}
 html[data-theme="dark"] th{color:#a8b0bd;border-bottom-color:#333a45}
 html[data-theme="dark"] td{border-bottom-color:#242932}
 html[data-theme="dark"] .btn{background:#242932;border-color:#3a4250;color:#e6e9ef}
 html[data-theme="dark"] .btn:hover{background:#2c333e}
 html[data-theme="dark"] input,html[data-theme="dark"] select{background:#242932;border-color:#3a4250;color:#e6e9ef}
 html[data-theme="dark"] code{background:#242932;color:#e6e9ef}
 html[data-theme="dark"]{color-scheme:dark}
 body{margin:0;font-family:Inter,system-ui,sans-serif;background:#f5f6f8;color:#223}
 header{background:#303654;color:#fff;padding:14px 22px;display:flex;align-items:center;gap:14px}
 header h1{font-size:16px;margin:0;font-weight:700}
 header a{color:#cfe0f5;font-size:12.5px;text-decoration:none;margin-left:14px}
 header a:first-of-type{margin-left:auto}
 .wrap{max-width:1000px;margin:22px auto;padding:0 18px}
 .card{background:#fff;border:1px solid #e3e6ea;border-radius:9px;padding:16px 18px;margin-bottom:18px}
 h2{font-size:13px;text-transform:uppercase;letter-spacing:.4px;color:#667;margin:0 0 12px}
 table{width:100%;border-collapse:collapse;font-size:13px}
 th{text-align:left;color:#667;font-size:11px;text-transform:uppercase;padding:6px 8px;border-bottom:1px solid #e3e6ea}
 td{padding:7px 8px;border-bottom:1px solid #f0f1f3;vertical-align:middle}
 .btn{font-size:11.5px;padding:3px 9px;border:1px solid #d5d9e0;border-radius:5px;background:#fff;cursor:pointer;margin-right:4px}
 .btn:hover{background:#f0f2f5}
 .btn.danger{color:#a02c2c;border-color:#f0c6c6}
 .tag{font-size:10.5px;padding:1px 7px;border-radius:10px;background:#eef2f8;color:#3a5a80;margin-right:4px}
 .tag.off{background:#fdeaea;color:#a02c2c}
 input,select{padding:6px 9px;border:1px solid #d5d9e0;border-radius:5px;font-size:13px}
 .row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
 .msg{font-size:12.5px;margin-top:9px}
 #qr{margin:10px 0}
 code{background:#f0f2f5;padding:2px 6px;border-radius:4px;font-size:12px}
</style></head><body>
<header><h1>&#128100; User accounts</h1><a href="/">&larr; Back to dashboard</a> <a href="/logout">Sign out</a></header>
<div class="wrap">
  <div class="card">
    <h2>My details</h2>
    <div style="display:flex;align-items:center;gap:16px;margin-bottom:16px">
      <div id="avatar-wrap" style="width:64px;height:64px;border-radius:50%;background:#dde2e8;display:flex;align-items:center;justify-content:center;overflow:hidden;flex-shrink:0;font-size:22px;font-weight:700;color:#556">
        <span id="avatar-initial"></span>
        <img id="avatar-preview" style="display:none;width:100%;height:100%;object-fit:cover">
      </div>
      <div>
        <div class="row">
          <input type="file" id="avatar-file" accept="image/*" style="display:none">
          <button class="btn" onclick="document.getElementById('avatar-file').click()">Change photo</button>
          <button class="btn danger" id="avatar-remove-btn" onclick="removeAvatar()" style="display:none">Remove photo</button>
        </div>
        <div id="avatar-msg" class="msg"></div>
        <p style="font-size:11.5px;color:#889;margin:6px 0 0">JPG, PNG or GIF. Resized automatically &mdash; no need to crop first.</p>
      </div>
    </div>
    <table><tbody id="mydetails"><tr><td style="color:#889">Loading&hellip;</td></tr></tbody></table>
  </div>

  <div class="card" id="card-accounts">
    <h2>Accounts</h2>
    <table><thead><tr><th>User</th><th>Status</th><th>Devices</th><th>Last sign-in</th><th></th></tr></thead>
    <tbody id="rows"><tr><td colspan="5" style="color:#889">Loading&hellip;</td></tr></tbody></table>
  </div>

  <div class="card" id="card-adduser">
    <h2>Add a user</h2>
    <div class="row">
      <input id="nu" placeholder="username" style="width:150px" autocomplete="off">
      <input id="nd" placeholder="display name" style="width:170px" autocomplete="off">
      <input id="np" type="password" placeholder="password (min 10 chars)" style="width:210px" autocomplete="new-password">
      <label style="font-size:12.5px"><input type="checkbox" id="na"> Administrator</label>
      <button class="btn" onclick="createUser()">Create</button>
    </div>
    <div id="cmsg" class="msg"></div>
    <p style="font-size:11.5px;color:#889;margin:9px 0 0">
      Username can be an email address. Password needs 10 characters or more &mdash; any characters are allowed, including @ % &amp; $ * ! ~
    </p>
  </div>

  <div class="card">
    <h2>Password &amp; security</h2>
    <div class="row">
      <input id="cp" type="password" placeholder="current password" style="width:190px" autocomplete="current-password">
      <input id="npw" type="password" placeholder="new password" style="width:190px" autocomplete="new-password">
      <button class="btn" onclick="changePw()">Change password</button>
    </div>
    <div id="pmsg" class="msg"></div>
    <p style="font-size:11.5px;color:#889;margin:9px 0 0">10 characters or more. Any characters allowed, including @ % &amp; $ * ! ~</p>
    <div style="margin-top:16px;border-top:1px solid #f0f1f3;padding-top:14px">
      <div class="row">
        <span style="font-size:12.5px">Two-factor authentication: <strong id="tstate">&hellip;</strong></span>
        <button class="btn" id="tbtn" onclick="startTotp()">Set up</button>
      </div>
      <div id="qr"></div>
      <div id="tsetup" style="display:none" class="row">
        <input id="tcode" placeholder="6-digit code" maxlength="6" style="width:120px">
        <button class="btn" onclick="enableTotp()">Verify &amp; turn on</button>
      </div>
      <div id="tmsg" class="msg"></div>
      <p style="font-size:11.5px;color:#889;margin:10px 0 0">Optional, but strongly recommended. Scan the code with Google Authenticator or Microsoft Authenticator. There is no email recovery &mdash; if you lose the device an administrator must reset it.</p>
    </div>
  </div>
</div>
<script>
const esc=s=>String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
let ME=null;
function load(){
  fetch('/api/auth/me').then(r=>r.json()).then(d=>{ if(!d.ok) return; ME=d;
    document.getElementById('tstate').textContent=d.totp_enabled?'on':'off';
    document.getElementById('tbtn').textContent=d.totp_enabled?'Turn off':'Set up';
    document.getElementById('tbtn').onclick=d.totp_enabled?disableTotp:startTotp;
    document.getElementById('mydetails').innerHTML=[
      ['Username', esc(d.username)],
      ['Name', esc(d.display_name||'\u2014')],
      ['Role', d.is_admin?'Administrator':'Standard user'],
      ['Two-factor', d.totp_enabled?'On':'Off'],
      ['Signed-in devices', d.devices],
      ['Last sign-in', esc(d.last_login||'\u2014')],
      ['Account created', esc(d.created_at||'\u2014')],
    ].map(r=>`<tr><td style="color:#667;width:170px">${r[0]}</td><td><strong>${r[1]}</strong></td></tr>`).join('');
    renderAvatar(d.avatar, d.display_name||d.username);
    // Everyone can manage their own password and 2FA; only administrators see
    // the account list and the create-user form. The APIs behind those are
    // protected server-side too, so this is presentation rather than security.
    if(!d.is_admin){
      document.getElementById('card-accounts').style.display='none';
      document.getElementById('card-adduser').style.display='none';
      document.querySelector('header h1').innerHTML='&#128100; My account';
      return;   // don't call the admin-only endpoint
    }
    loadAccounts();
  });
}
function renderAvatar(avatar, name){
  const img=document.getElementById('avatar-preview'), initial=document.getElementById('avatar-initial'),
        rm=document.getElementById('avatar-remove-btn');
  if(avatar){
    img.src=avatar; img.style.display='block'; initial.style.display='none'; rm.style.display='inline-block';
  } else {
    img.style.display='none'; initial.style.display='block'; rm.style.display='none';
    initial.textContent=(name||'?').trim().charAt(0).toUpperCase();
  }
}
document.getElementById('avatar-file').addEventListener('change', function(e){
  const file=e.target.files[0]; if(!file) return;
  const m=document.getElementById('avatar-msg');
  if(!file.type.startsWith('image/')){ m.textContent='⚠ Please choose an image file.'; m.style.color='#a02c2c'; return; }
  const reader=new FileReader();
  reader.onload=function(ev){
    const im=new Image();
    im.onload=function(){
      // Centre-crop to a square, then downscale to 200x200 — keeps every
      // uploaded photo small and consistent regardless of the source size,
      // without needing a cropping UI or a server-side image library.
      const size=200, canvas=document.createElement('canvas');
      canvas.width=size; canvas.height=size;
      const ctx=canvas.getContext('2d');
      const side=Math.min(im.width, im.height);
      const sx=(im.width-side)/2, sy=(im.height-side)/2;
      ctx.drawImage(im, sx, sy, side, side, 0, 0, size, size);
      const dataUrl=canvas.toDataURL('image/jpeg', 0.85);
      m.textContent='Uploading…'; m.style.color='#667';
      fetch('/api/auth/avatar',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({data:dataUrl})}).then(r=>r.json()).then(d=>{
          if(!d.ok){ m.textContent='⚠ '+(d.error||'Failed'); m.style.color='#a02c2c'; return; }
          m.textContent='✓ Photo updated.'; m.style.color='#1d7a3a';
          renderAvatar(d.avatar, (ME&&(ME.display_name||ME.username))||'');
        });
    };
    im.onerror=function(){ m.textContent='⚠ Could not read that image.'; m.style.color='#a02c2c'; };
    im.src=ev.target.result;
  };
  reader.readAsDataURL(file);
});
function removeAvatar(){
  const m=document.getElementById('avatar-msg');
  fetch('/api/auth/avatar',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({data:null})}).then(r=>r.json()).then(d=>{
      if(!d.ok){ m.textContent='⚠ '+(d.error||'Failed'); m.style.color='#a02c2c'; return; }
      m.textContent='✓ Photo removed.'; m.style.color='#1d7a3a';
      renderAvatar('', (ME&&(ME.display_name||ME.username))||'');
    });
}
function loadAccounts(){
  fetch('/api/auth/users').then(r=>r.json()).then(d=>{
    const tb=document.getElementById('rows');
    if(!d.ok){ tb.innerHTML='<tr><td colspan="5" style="color:#a02c2c">'+esc(d.error)+'</td></tr>'; return; }
    if(!Array.isArray(d.users)){ tb.innerHTML='<tr><td colspan="5" style="color:#a02c2c">Unexpected response from the server.</td></tr>'; return; }
    tb.innerHTML=d.users.map(u=>`<tr>
      <td><div style="display:flex;align-items:center;gap:9px">
        <div style="width:28px;height:28px;border-radius:50%;background:#dde2e8;display:flex;align-items:center;justify-content:center;overflow:hidden;flex-shrink:0;font-size:12px;font-weight:700;color:#556">${u.avatar?`<img src="${u.avatar}" style="width:100%;height:100%;object-fit:cover">`:esc((u.display_name||u.username||'?').trim().charAt(0).toUpperCase())}</div>
        <div><strong>${esc(u.display_name||u.username)}</strong><br><span style="color:#889;font-size:11.5px">${esc(u.username)}</span></div>
      </div></td>
      <td>${u.is_admin?'<span class="tag">admin</span>':''}${u.totp_enabled?'<span class="tag">2FA</span>':''}${u.disabled?'<span class="tag off">disabled</span>':''}</td>
      <td>${u.devices}</td>
      <td style="color:#889;font-size:12px">${esc(u.last_login||'never')}</td>
      <td style="text-align:right;white-space:nowrap">
        <button class="btn" onclick="setPw('${esc(u.username)}')">Set password</button>
        <button class="btn" onclick="act('${esc(u.username)}','toggle_admin')">${u.is_admin?'Remove admin':'Make admin'}</button>
        <button class="btn" onclick="act('${esc(u.username)}','reset_2fa')">Reset 2FA</button>
        <button class="btn" onclick="act('${esc(u.username)}','revoke_devices')">Sign out devices</button>
        <button class="btn" onclick="act('${esc(u.username)}','toggle_disabled')">${u.disabled?'Enable':'Disable'}</button>
        <button class="btn danger" onclick="act('${esc(u.username)}','delete',1)">Delete</button>
      </td></tr>`).join('');
  }).catch(e=>{
    // Without this, any failure left the table saying "Loading..." for ever,
    // which gives no clue whether the request failed or the page is broken.
    document.getElementById('rows').innerHTML=
      '<tr><td colspan="5" style="color:#a02c2c">Could not load accounts: '+esc(e.message)+'</td></tr>';
  });
}
function act(username, action, confirmIt){
  if(confirmIt && !confirm('Delete '+username+'? This cannot be undone.')) return;
  fetch('/api/auth/users/'+encodeURIComponent(username),{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({action})}).then(r=>r.json()).then(d=>{ if(!d.ok) alert(d.error||'Failed'); load(); });
}
function setPw(username){
  const pw=prompt('New password for '+username+'\\n\\nAt least 10 characters. Any characters allowed, including @ % & $ * ! ~');
  if(pw===null) return;
  fetch('/api/auth/users/'+encodeURIComponent(username),{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({action:'set_password',password:pw})}).then(r=>r.json()).then(d=>{
      alert(d.ok?'Password updated. Their other devices have been signed out.':(d.error||'Failed')); load(); });
}
function createUser(){
  const m=document.getElementById('cmsg');
  fetch('/api/auth/users',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({username:document.getElementById('nu').value,display_name:document.getElementById('nd').value,
      password:document.getElementById('np').value,is_admin:document.getElementById('na').checked})})
    .then(r=>r.json()).then(d=>{
      m.textContent=d.ok?'\u2713 Created.':'\u26a0 '+(d.error||'Failed'); m.style.color=d.ok?'#1d7a3a':'#a02c2c';
      if(d.ok){ document.getElementById('nu').value='';document.getElementById('nd').value='';document.getElementById('np').value=''; load(); }
    });
}
function changePw(){
  const m=document.getElementById('pmsg');
  fetch('/api/auth/change_password',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({current:document.getElementById('cp').value,new:document.getElementById('npw').value})})
    .then(r=>r.json()).then(d=>{
      m.textContent=d.ok?'\u2713 Password changed.':'\u26a0 '+(d.error||'Failed'); m.style.color=d.ok?'#1d7a3a':'#a02c2c';
      if(d.ok){ document.getElementById('cp').value='';document.getElementById('npw').value=''; }
    });
}
function startTotp(){
  fetch('/api/auth/totp/start',{method:'POST'}).then(r=>r.json()).then(d=>{
    if(!d.ok){ alert(d.error||'Failed'); return; }
    const box=document.getElementById('qr'); box.innerHTML='';
    new QRCode(box,{text:d.uri,width:150,height:150});
    box.insertAdjacentHTML('beforeend','<p style="font-size:11.5px;color:#889;margin:8px 0 0">Can&rsquo;t scan? Enter this key manually: <code>'+esc(d.secret)+'</code></p>');
    document.getElementById('tsetup').style.display='flex';
  });
}
function enableTotp(){
  const m=document.getElementById('tmsg');
  fetch('/api/auth/totp/enable',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({code:document.getElementById('tcode').value})}).then(r=>r.json()).then(d=>{
      m.textContent=d.ok?'\u2713 Two-factor authentication is on.':'\u26a0 '+(d.error||'Failed');
      m.style.color=d.ok?'#1d7a3a':'#a02c2c';
      if(d.ok){ document.getElementById('qr').innerHTML=''; document.getElementById('tsetup').style.display='none'; load(); }
    });
}
function disableTotp(){
  const pw=prompt('Confirm your password to turn off two-factor authentication:');
  if(pw===null) return;
  fetch('/api/auth/totp/disable',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({password:pw})}).then(r=>r.json()).then(d=>{ if(!d.ok) alert(d.error||'Failed'); load(); });
}
load();
</script></body></html>"""

def _require_admin():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only"}), 403
    return None

@app.route("/admin/users")
def admin_users_page():
    # Open to every signed-in user, not just admins. A non-admin previously got
    # a dead end reading "Administrators only", which left them no way to change
    # their own password or set up 2FA — the two things they most need. The page
    # now shows only what the person is actually allowed to do; the admin APIs
    # behind it stay protected server-side regardless of what the page renders.
    if not current_user(): return redirect("/login?next=/admin/users")
    return Response(ADMIN_USERS_PAGE, mimetype="text/html")

@app.route("/api/auth/users", methods=["GET"])
def api_auth_users():
    err = _require_admin()
    if err: return err
    rows = db_query("SELECT username, display_name, is_admin, totp_enabled, disabled, created_at, last_login, avatar "
                    "FROM app_users ORDER BY username") or []
    out = []
    for r in rows:
        tok = db_query("SELECT COUNT(*) FROM auth_tokens WHERE username=?", (r[0],))
        out.append({"username": r[0], "display_name": r[1], "is_admin": bool(r[2]),
                    "totp_enabled": bool(r[3]), "disabled": bool(r[4]),
                    "created_at": r[5], "last_login": r[6], "avatar": r[7] or "",
                    "devices": (tok[0][0] if tok else 0)})
    return jsonify({"ok": True, "users": out, "me": current_user()})

@app.route("/api/auth/users", methods=["POST"])
def api_auth_create_user():
    err = _require_admin()
    if err: return err
    d = request.json or {}
    username = str(d.get("username", "")).strip().lower()
    display = str(d.get("display_name", "")).strip()[:60]
    password = str(d.get("password", ""))
    is_admin = 1 if d.get("is_admin") else 0
    # Widened to allow email addresses as usernames, which is what people
    # naturally reach for. Note this constrains the USERNAME only — passwords
    # have no character restrictions at all, just a minimum length.
    if not re.match(r"^[a-z0-9._%+@-]{3,60}$", username):
        return jsonify({"ok": False, "error": "That username isn't valid. Use 3-60 characters — letters, numbers, or . _ - % + @ (an email address is fine). This applies to the username only, not the password."}), 400
    if len(password) < 10:
        return jsonify({"ok": False, "error": "Password must be at least 10 characters. Any characters are allowed, including @ % & $ * ! ~"}), 400
    if _auth_get_user(username):
        return jsonify({"ok": False, "error": "That username already exists"}), 400
    db_exec("INSERT INTO app_users(username, display_name, password_hash, is_admin, created_at, must_change) "
            "VALUES(?,?,?,?,?,?)",
            (username, display or username, generate_password_hash(password), is_admin, _auth_now(), 1))
    return jsonify({"ok": True})

@app.route("/api/auth/users/<username>", methods=["POST"])
def api_auth_update_user(username):
    err = _require_admin()
    if err: return err
    username = str(username).strip().lower()
    u = _auth_get_user(username)
    if not u: return jsonify({"ok": False, "error": "No such user"}), 404
    d = request.json or {}
    action = str(d.get("action", "")).strip()

    if action == "set_password":
        pw = str(d.get("password", ""))
        if len(pw) < 10:
            return jsonify({"ok": False, "error": "Password must be at least 10 characters. Any characters are allowed, including @ % & $ * ! ~"}), 400
        db_exec("UPDATE app_users SET password_hash=?, must_change=1 WHERE username=?",
                (generate_password_hash(pw), username))
        # Changing a password signs that person's other devices out, which is
        # the point of a reset after a suspected compromise.
        db_exec("DELETE FROM auth_tokens WHERE username=?", (username,))
        return jsonify({"ok": True})

    if action == "toggle_admin":
        # Guard against removing the last administrator — with no email
        # recovery, an account-less tenant would need database surgery.
        if u["is_admin"]:
            r = db_query("SELECT COUNT(*) FROM app_users WHERE is_admin=1 AND disabled=0")
            if r and r[0][0] <= 1:
                return jsonify({"ok": False, "error": "This is the only administrator — promote someone else first"}), 400
        db_exec("UPDATE app_users SET is_admin=? WHERE username=?", (0 if u["is_admin"] else 1, username))
        return jsonify({"ok": True})

    if action == "toggle_disabled":
        if not u["disabled"] and u["is_admin"]:
            r = db_query("SELECT COUNT(*) FROM app_users WHERE is_admin=1 AND disabled=0")
            if r and r[0][0] <= 1:
                return jsonify({"ok": False, "error": "This is the only administrator — promote someone else first"}), 400
        newval = 0 if u["disabled"] else 1
        db_exec("UPDATE app_users SET disabled=? WHERE username=?", (newval, username))
        if newval:
            db_exec("DELETE FROM auth_tokens WHERE username=?", (username,))
        return jsonify({"ok": True})

    if action == "reset_2fa":
        db_exec("UPDATE app_users SET totp_secret=NULL, totp_enabled=0 WHERE username=?", (username,))
        return jsonify({"ok": True})

    if action == "revoke_devices":
        db_exec("DELETE FROM auth_tokens WHERE username=?", (username,))
        return jsonify({"ok": True})

    if action == "delete":
        if username == current_user():
            return jsonify({"ok": False, "error": "You can't delete your own account"}), 400
        if u["is_admin"]:
            r = db_query("SELECT COUNT(*) FROM app_users WHERE is_admin=1 AND disabled=0")
            if r and r[0][0] <= 1:
                return jsonify({"ok": False, "error": "This is the only administrator"}), 400
        db_exec("DELETE FROM app_users WHERE username=?", (username,))
        db_exec("DELETE FROM auth_tokens WHERE username=?", (username,))
        return jsonify({"ok": True})

    return jsonify({"ok": False, "error": "Unknown action"}), 400

# ── Own account: password change and 2FA setup ─────────────────────────────
@app.route("/api/auth/me", methods=["GET"])
def api_auth_me():
    if not current_user(): return jsonify({"ok": False, "error": "Not signed in"}), 401
    u = _auth_get_user(current_user())
    extra = db_query("SELECT last_login, created_at FROM app_users WHERE username=?", (u["username"],))
    devices = db_query("SELECT COUNT(*) FROM auth_tokens WHERE username=?", (u["username"],))
    return jsonify({"ok": True, "username": u["username"], "display_name": u["display_name"],
                    "is_admin": u["is_admin"], "totp_enabled": u["totp_enabled"],
                    "must_change": u["must_change"], "avatar": u.get("avatar") or "",
                    "caller_name": _auth_caller_name(u),
                    "last_login": (extra[0][0] if extra else ""),
                    "created_at": (extra[0][1] if extra else ""),
                    "devices": (devices[0][0] if devices else 0)})

@app.route("/api/auth/avatar", methods=["POST"])
def api_auth_avatar():
    # Profile photo, stored as a data URI directly in app_users.avatar. The
    # browser resizes/compresses the image to a small square before this ever
    # gets POSTed (see the upload control on the account page), so a few KB of
    # base64 text is the normal case — the length cap below is just a backstop
    # against someone bypassing the client-side resize.
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    data = d.get("data")
    if not data:
        db_exec("UPDATE app_users SET avatar=NULL WHERE username=?", (current_user(),))
        return jsonify({"ok": True, "avatar": ""})
    data = str(data)
    if not data.startswith("data:image/"):
        return jsonify({"ok": False, "error": "That doesn't look like an image."}), 400
    if len(data) > 300_000:
        return jsonify({"ok": False, "error": "Image is still too large after compression — try a smaller photo."}), 400
    db_exec("UPDATE app_users SET avatar=? WHERE username=?", (data, current_user()))
    return jsonify({"ok": True, "avatar": data})

@app.route("/api/auth/change_password", methods=["POST"])
def api_auth_change_password():
    if not current_user(): return jsonify({"ok": False, "error": "Not signed in"}), 401
    d = request.json or {}
    u = _auth_get_user(current_user())
    if not check_password_hash(u["password_hash"] or "", str(d.get("current", ""))):
        return jsonify({"ok": False, "error": "Your current password isn't right"}), 400
    new = str(d.get("new", ""))
    if len(new) < 10:
        return jsonify({"ok": False, "error": "New password must be at least 10 characters. Any characters are allowed, including @ % & $ * ! ~"}), 400
    db_exec("UPDATE app_users SET password_hash=?, must_change=0 WHERE username=?",
            (generate_password_hash(new), u["username"]))
    return jsonify({"ok": True})

@app.route("/api/auth/totp/start", methods=["POST"])
def api_auth_totp_start():
    if not current_user(): return jsonify({"ok": False, "error": "Not signed in"}), 401
    u = _auth_get_user(current_user())
    secret = _totp_secret_new()
    # Stored but not yet enabled — 2FA only switches on once a code from the
    # app has been verified, so nobody can lock themselves out with a bad scan.
    db_exec("UPDATE app_users SET totp_secret=?, totp_enabled=0 WHERE username=?", (secret, u["username"]))
    label = f"9 Mountains:{u['username']}"
    uri = f"otpauth://totp/{label}?secret={secret}&issuer=9%20Mountains&period=30&digits=6"
    return jsonify({"ok": True, "secret": secret, "uri": uri})

@app.route("/api/auth/totp/enable", methods=["POST"])
def api_auth_totp_enable():
    if not current_user(): return jsonify({"ok": False, "error": "Not signed in"}), 401
    u = _auth_get_user(current_user())
    code = str((request.json or {}).get("code", ""))
    if not u["totp_secret"]:
        return jsonify({"ok": False, "error": "Start the setup first"}), 400
    if not _totp_verify(u["totp_secret"], code):
        return jsonify({"ok": False, "error": "That code wasn't right — try the next one"}), 400
    db_exec("UPDATE app_users SET totp_enabled=1 WHERE username=?", (u["username"],))
    return jsonify({"ok": True})

@app.route("/api/auth/totp/disable", methods=["POST"])
def api_auth_totp_disable():
    if not current_user(): return jsonify({"ok": False, "error": "Not signed in"}), 401
    u = _auth_get_user(current_user())
    if not check_password_hash(u["password_hash"] or "", str((request.json or {}).get("password", ""))):
        return jsonify({"ok": False, "error": "Password isn't right"}), 400
    db_exec("UPDATE app_users SET totp_secret=NULL, totp_enabled=0 WHERE username=?", (u["username"],))
    return jsonify({"ok": True})

@app.route("/logout")
def logout_page():
    tok = request.cookies.get("remember_token")
    if tok:
        db_exec("DELETE FROM auth_tokens WHERE token_hash=?", (_auth_hash_token(tok),))
    session.clear()
    resp = make_response(redirect("/login"))
    resp.delete_cookie("remember_token")
    return resp

@app.route("/api/model/functions", methods=["GET"])
def api_model_functions():
    """The function catalogue for the expression builder, grouped by category."""
    cats = {}
    for name, cat, sig, desc, _fn in _MODEL_FUNC_CATALOGUE:
        cats.setdefault(cat, []).append({"name": name, "signature": sig, "description": desc})
    for c in cats: cats[c].sort(key=lambda f: f["name"])
    order = ["Text", "Number", "Date", "Logic", "Conversion"]
    return jsonify({"ok": True,
                    "categories": [{"name": c, "functions": cats[c]} for c in order if c in cats]})

@app.route("/api/model/test_expression", methods=["POST"])
def api_model_test_expression():
    """Validate, and where possible evaluate against a real row — the
    equivalent of Blue Prism's Validate / Evaluate Expression buttons. Showing
    the result against actual data catches the mistakes validation alone
    can't, like a column holding text where a number was assumed."""
    d = request.json or {}
    table = (d.get("table") or "").strip()
    expression = (d.get("expression") or "").strip()
    if table not in _model_table_names():
        return jsonify({"ok": False, "error": "Unknown table"}), 400
    cols = _model_table_columns(table)
    err = _model_validate_expr(expression, set(cols))
    if err:
        return jsonify({"ok": False, "error": err}), 400

    sample = db_query(f'SELECT * FROM "{table}" LIMIT 5') or []
    results = []
    for r in sample:
        row_map = {cols[i]: r[i] for i in range(len(cols))}
        val = _model_eval_expr(expression, row_map)
        results.append({
            "value": "" if val is None else str(val),
            "failed": val is None,
            "type": type(val).__name__ if val is not None else "none",
        })
    return jsonify({"ok": True, "valid": True, "results": results,
                    "sampled": len(sample),
                    "note": ("Every sampled row returned nothing — check the columns used really hold the "
                             "kind of data this expression expects.")
                            if results and all(x["failed"] for x in results) else None})

@app.route("/api/model/relationships", methods=["GET"])
def api_model_relationships():
    tables = _model_table_names()
    cols_by_table = {t: _model_table_columns(t) for t in tables}
    existing = _model_relationships()
    have = {(r["from_table"], r["from_column"], r["to_table"], r["to_column"]) for r in existing}
    for r in existing:
        r["quality"] = _model_join_quality(r["from_table"], r["from_column"], r["to_table"], r["to_column"])

    # Suggest joins on shared, meaningful column names — but only surface ones
    # that actually match data, so a suggestion is worth acting on.
    suggestions = []
    for i, t1 in enumerate(tables):
        for t2 in tables:
            if t1 >= t2: continue
            for col in _MODEL_JOIN_HINTS:
                if col in cols_by_table.get(t1, []) and col in cols_by_table.get(t2, []):
                    if (t1, col, t2, col) in have or (t2, col, t1, col) in have: continue
                    q = _model_join_quality(t1, col, t2, col)
                    if q["pct"] >= 20:
                        suggestions.append({"from_table": t1, "from_column": col,
                                            "to_table": t2, "to_column": col, "quality": q})
    suggestions.sort(key=lambda x: -x["quality"]["pct"])
    return jsonify({"ok": True, "relationships": existing,
                    "suggestions": suggestions[:12],
                    "tables": [{"name": t, "columns": cols_by_table.get(t, [])} for t in tables]})

@app.route("/api/model/relationship", methods=["POST"])
def api_model_add_relationship():
    d = request.json or {}
    ft, fc = (d.get("from_table") or "").strip(), (d.get("from_column") or "").strip()
    tt, tc = (d.get("to_table") or "").strip(), (d.get("to_column") or "").strip()
    tables = _model_table_names()
    if ft not in tables or tt not in tables:
        return jsonify({"ok": False, "error": "Unknown table"}), 400
    if fc not in _model_table_columns(ft) or tc not in _model_table_columns(tt):
        return jsonify({"ok": False, "error": "Unknown column"}), 400
    if ft == tt and fc == tc:
        return jsonify({"ok": False, "error": "A column can't be joined to itself"}), 400
    for r in _model_relationships():
        if (r["from_table"], r["from_column"], r["to_table"], r["to_column"]) == (ft, fc, tt, tc) or \
           (r["from_table"], r["from_column"], r["to_table"], r["to_column"]) == (tt, tc, ft, fc):
            return jsonify({"ok": False, "error": "That relationship already exists"}), 400
    q = _model_join_quality(ft, fc, tt, tc)
    db_exec("INSERT INTO model_relationships(from_table, from_column, to_table, to_column, created_at) VALUES(?,?,?,?,?)",
            (ft, fc, tt, tc, datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")))
    return jsonify({"ok": True, "quality": q})

@app.route("/api/model/relationship/<int:rid>", methods=["DELETE"])
def api_model_delete_relationship(rid):
    db_exec("DELETE FROM model_relationships WHERE id=?", (rid,))
    return jsonify({"ok": True})

@app.route("/api/model/column_type", methods=["POST"])
def api_model_set_column_type():
    d = request.json or {}
    table = (d.get("table") or "").strip()
    column = (d.get("column") or "").strip()
    dtype = (d.get("data_type") or "").strip().lower()
    if table not in _model_table_names():
        return jsonify({"ok": False, "error": "Unknown table"}), 400
    if dtype not in _MODEL_TYPES:
        return jsonify({"ok": False, "error": "Unknown data type"}), 400
    cols = [r[1] for r in (db_query(f'PRAGMA table_info("{table}")') or [])]
    if column not in cols and column not in [c["name"] for c in _model_calc_cols(table)]:
        return jsonify({"ok": False, "error": "Unknown column"}), 400
    db_exec("DELETE FROM model_columns WHERE table_name=? AND column_name=?", (table, column))
    db_exec("INSERT INTO model_columns(table_name, column_name, data_type) VALUES(?,?,?)",
            (table, column, dtype))
    return jsonify({"ok": True})

@app.route("/api/model/calc_column", methods=["POST"])
def api_model_add_calc_column():
    d = request.json or {}
    table = (d.get("table") or "").strip()
    name = (d.get("name") or "").strip()[:40]
    expression = (d.get("expression") or "").strip()
    dtype = (d.get("data_type") or "text").strip().lower()
    if table not in _model_table_names():
        return jsonify({"ok": False, "error": "Unknown table"}), 400
    if not name:
        return jsonify({"ok": False, "error": "Give the column a name"}), 400
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
        return jsonify({"ok": False, "error": "Name must start with a letter and contain only letters, numbers and underscores"}), 400
    if dtype not in _MODEL_TYPES:
        dtype = "text"
    base_cols = [r[1] for r in (db_query(f'PRAGMA table_info("{table}")') or [])]
    existing = [c["name"] for c in _model_calc_cols(table)]
    if name in base_cols or name in existing:
        return jsonify({"ok": False, "error": "A column with that name already exists"}), 400
    # Calculated columns may reference the real columns only — not each other.
    # Chained references would need dependency ordering and cycle detection,
    # which isn't worth it before anyone's asked for it.
    err = _model_validate_expr(expression, set(base_cols))
    if err:
        return jsonify({"ok": False, "error": err}), 400
    db_exec("INSERT INTO model_calc_columns(table_name, name, expression, data_type, created_at) VALUES(?,?,?,?,?)",
            (table, name, expression, dtype, datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")))
    return jsonify({"ok": True})

@app.route("/api/model/calc_column/<int:cid>", methods=["DELETE"])
def api_model_delete_calc_column(cid):
    db_exec("DELETE FROM model_calc_columns WHERE id=?", (cid,))
    return jsonify({"ok": True})

@app.route("/api/model/tables", methods=["GET"])
def api_model_tables():
    """Every reportable table with its row count — the left-hand list."""
    out = []
    for t in _model_table_names():
        cnt = db_query(f'SELECT COUNT(*) FROM "{t}"')  # name comes from sqlite_master, not user input
        out.append({"name": t, "rows": (cnt[0][0] if cnt else 0)})
    return jsonify({"ok": True, "tables": out})

@app.route("/api/model/table", methods=["GET"])
def api_model_table():
    """Columns (with inferred types and a fill rate) plus a page of rows."""
    name = (request.args.get("table") or "").strip()
    # Validated against the real table list rather than escaped — the table
    # name goes into the SQL text (it can't be a bound parameter), so it must
    # only ever be a value we produced ourselves.
    if name not in _model_table_names():
        return jsonify({"ok": False, "error": "Unknown table"}), 400
    try:
        limit = max(1, min(200, int(request.args.get("limit", 50))))
        offset = max(0, int(request.args.get("offset", 0)))
    except Exception:
        limit, offset = 50, 0

    cols = [r[1] for r in (db_query(f'PRAGMA table_info("{name}")') or [])]
    if not cols:
        return jsonify({"ok": False, "error": "Table has no columns"}), 400

    total_row = db_query(f'SELECT COUNT(*) FROM "{name}"')
    total = total_row[0][0] if total_row else 0

    # Type inference samples a bounded slice, never the whole table — these
    # run on a 512MB instance and some tables will grow.
    sample = db_query(f'SELECT * FROM "{name}" LIMIT 200') or []
    overrides = _model_col_types(name)
    calc = _model_calc_cols(name)
    col_meta = []
    for i, c in enumerate(cols):
        vals = [r[i] for r in sample]
        filled = sum(1 for v in vals if v is not None and str(v).strip() != "")
        inferred = _model_infer_type(vals)
        col_meta.append({
            "name": c,
            "type": overrides.get(c, inferred),
            "inferred": inferred,
            "is_set": c in overrides,   # explicitly chosen vs guessed from the data
            "calc": False,
            "fill_pct": round(100.0 * filled / len(vals)) if vals else 0,
        })
    for cc in calc:
        col_meta.append({
            "name": cc["name"], "type": overrides.get(cc["name"], cc["data_type"]),
            "inferred": cc["data_type"], "is_set": True, "calc": True,
            "expression": cc["expression"], "calc_id": cc["id"], "fill_pct": 100,
        })

    rows = db_query(f'SELECT * FROM "{name}" LIMIT ? OFFSET ?', (limit, offset)) or []
    out_rows, bad_counts = [], {c["name"]: 0 for c in col_meta}
    for r in rows:
        row_map = {cols[i]: r[i] for i in range(len(cols))}
        out = []
        for i, c in enumerate(cols):
            txt, ok = _model_cast(r[i], col_meta[i]["type"])
            if not ok: bad_counts[c] += 1
            out.append(txt)
        for j, cc in enumerate(calc):
            val = _model_eval_expr(cc["expression"], row_map)
            meta = col_meta[len(cols) + j]
            txt, ok = _model_cast(val, meta["type"])
            if not ok: bad_counts[cc["name"]] += 1
            out.append(txt)
        out_rows.append(out)
    for c in col_meta:
        c["bad"] = bad_counts.get(c["name"], 0)

    return jsonify({"ok": True, "table": name, "columns": col_meta,
                    "rows": out_rows, "types": sorted(_MODEL_TYPES),
                    "total": total, "limit": limit, "offset": offset})

@app.route("/api/custom_report/fields", methods=["GET"])
def custom_report_fields():
    # Outcome/Stage options come from the same admin-editable dropdown lists
    # used everywhere else in the app, so a filter's choices always match
    # what a caller could actually have logged. Source List options are
    # queried as distinct values actually present in the app's own call data
    # (mapped to their display labels) rather than assumed from
    # CALLING_CATEGORIES, since a couple of source_list values (e.g. the
    # "calling" fallback) aren't in that dict. Caller options are left to the
    # frontend, which already has the team roster loaded for the report-level
    # Caller filter.
    outcome_opts = [o["value"] for o in get_dropdown_options("outcome")]
    stage_opts = [o["value"] for o in get_dropdown_options("stage")]
    src_rows = db_query("""SELECT DISTINCT CASE WHEN cl.page='calling' THEN COALESCE(cb.category,'calling') ELSE cl.page END
                            FROM call_log cl
                            LEFT JOIN calling_batch cb ON cb.reg_number=cl.reg_number AND cb.active=1""") or []
    source_opts = sorted({CALLING_CATEGORIES.get(r[0], r[0]) for r in src_rows if r[0]})
    # Who/What/How options come from the same fixed Charity Commission
    # taxonomy (CC_CODE_MAP) used by Search's own classification pickers —
    # small, fixed lists, so no need to scan any data for them. Area of
    # Operation isn't included here: its full option list (~400 UK local
    # authorities/regions/countries) already lives client-side as
    # AREA_OF_OPERATION_GROUPS for Search's own Area picker, so the frontend
    # reuses that directly rather than this endpoint duplicating it.
    who_opts = sorted({v for k, v in CC_CODE_MAP.items() if k.startswith("2")})
    what_opts = sorted({v for k, v in CC_CODE_MAP.items() if k.startswith("1")})
    how_opts = sorted({v for k, v in CC_CODE_MAP.items() if k.startswith("3")})
    return jsonify({"ok": True,
        "measures": [{"value": k, "label": v["label"]} for k, v in REPORT_MEASURES.items()],
        "dimensions": [{"value": k, "label": v["label"]} for k, v in REPORT_DIMENSIONS.items()],
        "filter_fields": [
            {"value": "outcome", "label": "Outcome", "options": outcome_opts},
            {"value": "stage", "label": "Stage", "options": stage_opts},
            {"value": "source_list", "label": "Source List", "options": source_opts},
            {"value": "charity_who", "label": "Who (Charity)", "options": who_opts},
            {"value": "charity_what", "label": "What (Charity)", "options": what_opts},
            {"value": "charity_how", "label": "How (Charity)", "options": how_opts},
        ],
        # For the Custom Measure builder (Power BI-measure-style): pick an
        # aggregation + a raw field, or combine two measures with an
        # arithmetic operator. Fields are tagged by source since a
        # follow-up field restricts which dimensions the measure can be
        # grouped by (see custom_report_run) — the builder UI surfaces that
        # restriction before the request is even sent.
        "cr_fields": (
            [{"value": k, "label": v["label"], "source": "call"} for k, v in CR_FIELDS.items()] +
            [{"value": k, "label": v["label"], "source": "followup"} for k, v in CR_FOLLOWUP_FIELDS.items()]
        ),
        "cr_aggregations": [{"value": k, "label": v} for k, v in _CR_AGGS.items()],
        "cr_operators": [{"value": k, "label": v} for k, v in _CR_OPS.items()],
    })

# Chart types an AI suggestion is allowed to pick — deliberately excludes the
# three Slicer types (slicer_dropdown/slicer_list/slicer_timeline), since AI
# Visual builds a data visual from a description, not an interactive filter
# tile with its own field/multi-select settings.
CR_AI_CHART_TYPES = ["card","col_clustered","col_stacked","col_stacked100","bar_clustered",
                      "bar_stacked","bar_stacked100","line","area","pie","doughnut","radar","polarArea","table"]

@app.route("/api/custom_report/ai_suggest", methods=["POST"])
def custom_report_ai_suggest():
    """Translates a plain-English request ('meetings secured by caller as a
    bar chart') into a visual configuration (measure, rows, columns, chart
    type) for the person to review before applying — it never applies
    anything itself. The AI's output is treated as untrusted input and
    validated against the exact same allow-lists (_cr_validate_measure_def,
    REPORT_DIMENSIONS, CR_AI_CHART_TYPES) the manually-built version of this
    request would be checked against — a hallucinated field name is
    rejected, not silently accepted."""
    if not OPENAI_API_KEY:
        return jsonify({"ok": False,
            "error": "AI is not configured. Add the OPENAI_API_KEY environment variable in Render."}), 400
    data = request.json or {}
    prompt = str(data.get("prompt","")).strip()[:400]
    if not prompt:
        return jsonify({"ok": False, "error": "Type what you'd like to see first."}), 400

    measures_list = "\n".join(f'- "{k}": {v["label"]}' for k, v in REPORT_MEASURES.items())
    dims_list = "\n".join(f'- "{k}": {v["label"]}' for k, v in REPORT_DIMENSIONS.items())
    fields_list = "\n".join(f'- "{k}": {v["label"]} (call-level)' for k, v in CR_FIELDS.items()) + "\n" + \
                  "\n".join(f'- "{k}": {v["label"]} (follow-up-level)' for k, v in CR_FOLLOWUP_FIELDS.items())
    aggs_list = ", ".join(f'"{k}"' for k in _CR_AGGS)
    ops_list = ", ".join(f'"{k}"' for k in _CR_OPS)
    chart_types_list = ", ".join(f'"{t}"' for t in CR_AI_CHART_TYPES)

    system_prompt = f"""You translate a person's plain-English request into a chart configuration for a reporting tool. Reply with ONLY a JSON object, no other text, matching exactly this shape:
{{"measure": <string or object>, "rows": <string, may be empty>, "columns": <string, may be empty or null>, "chart_type": <string>, "explanation": <short string>}}

"measure" is EITHER one of these built-in keys (a plain string):
{measures_list}

OR a Custom Measure object if the request needs an aggregation of a raw field, or two measures combined:
- Simple: {{"type":"simple","agg":<agg>,"field":<field>}}
- Composite: {{"type":"composite","op":<op>,"a":<measure>,"b":<measure>}} — "a"/"b" can each be a built-in key string OR a simple object (never another composite)

Allowed aggregations: {aggs_list}
Allowed operators: {ops_list}
Allowed raw fields:
{fields_list}

"rows" and "columns" must each be one of these keys, or an empty string if not needed:
{dims_list}
A measure using a follow-up-level field can ONLY use "caller", "date_day", "date_week", "date_month", "hour", or an empty "rows" — never outcome/stage/source_list or any charity_* field.

"chart_type" must be exactly one of: {chart_types_list}
Use "card" only for a single overall number with no breakdown. Prefer "col_clustered" for a simple one-field breakdown, "pie" or "doughnut" for a share-of-whole with few categories, "line" for a trend over Day/Week/Month, "table" when there'd be many rows/columns.

"explanation" is one short sentence (under 20 words), in plain English, describing what you built.

Never invent a key that isn't listed above. If the request is ambiguous, make your best reasonable choice — you cannot ask a follow-up question."""

    try:
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
            json={"model": OPENAI_MODEL, "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": prompt},
            ], "temperature": 0.2, "max_tokens": 400, "response_format": {"type": "json_object"}},
            timeout=30)
        if resp.status_code != 200:
            return jsonify({"ok": False, "error": f"OpenAI error {resp.status_code}: {resp.text[:200]}"}), 502
        out = resp.json()
        content = (out.get("choices") or [{}])[0].get("message", {}).get("content", "").strip()
        if not content:
            return jsonify({"ok": False, "error": "Empty response from AI"}), 502
        try:
            suggestion = json.loads(content)
        except Exception:
            return jsonify({"ok": False, "error": "AI returned something that wasn't valid JSON — try rephrasing."}), 502
    except Exception as e:
        return jsonify({"ok": False, "error": f"AI request failed: {str(e)[:200]}"}), 500

    if not isinstance(suggestion, dict):
        return jsonify({"ok": False, "error": "AI response wasn't in the expected format — try rephrasing."}), 502
    measure = suggestion.get("measure")
    err = _cr_validate_measure_def(measure) if measure is not None else "Missing measure"
    if err:
        return jsonify({"ok": False, "error": f"AI suggested an invalid measure ({err}) — try rephrasing."}), 502
    rows_dim = str(suggestion.get("rows") or "").strip()
    cols_dim = str(suggestion.get("columns") or "").strip()
    if rows_dim and rows_dim not in REPORT_DIMENSIONS:
        return jsonify({"ok": False, "error": "AI suggested an unrecognised Rows field — try rephrasing."}), 502
    if cols_dim and cols_dim not in REPORT_DIMENSIONS:
        return jsonify({"ok": False, "error": "AI suggested an unrecognised Columns field — try rephrasing."}), 502
    chart_type = str(suggestion.get("chart_type") or "").strip()
    if chart_type not in CR_AI_CHART_TYPES:
        chart_type = "table" if rows_dim else "card"  # sane fallback rather than rejecting outright
    if _cr_measure_uses_followups(measure):
        ok_dims = {"", "caller", "date_day", "date_week", "date_month", "hour"}
        if rows_dim not in ok_dims or (cols_dim and cols_dim not in ok_dims):
            return jsonify({"ok": False,
                "error": "That combination mixes a Follow-Up measure with a field it can't be grouped by (only Caller/Day/Week/Month/Hour of Day work there) — try rephrasing."}), 502

    return jsonify({"ok": True,
        "measure": measure, "measure_label": _cr_measure_label(measure),
        "rows": rows_dim, "rows_label": REPORT_DIMENSIONS.get(rows_dim, {}).get("label", "") if rows_dim else "",
        "columns": cols_dim, "columns_label": REPORT_DIMENSIONS.get(cols_dim, {}).get("label", "") if cols_dim else "",
        "chart_type": chart_type,
        "explanation": str(suggestion.get("explanation") or "").strip()[:200]})

@app.route("/api/custom_report/tiles", methods=["GET"])
def custom_report_tiles_list():
    rows = db_query("SELECT name, config FROM custom_report_tiles ORDER BY id ASC") or []
    tiles = []
    for name, config in rows:
        try: cfg = json.loads(config)
        except Exception: cfg = {}
        # Migrate old, pre-multi-visual single-chart configs (flat measure/rows
        # at the top level) into the current {visuals:[...]} shape on the fly,
        # so anything saved before this change still opens correctly instead
        # of silently disappearing.
        if isinstance(cfg, dict) and cfg.get("measure") and not cfg.get("visuals"):
            m, rw, co = cfg.get("measure"), cfg.get("rows"), cfg.get("columns","")
            cfg = {
                "date_from": cfg.get("date_from",""), "date_to": cfg.get("date_to",""),
                "callers": cfg.get("callers", []),
                "visuals": [{"id":"v1","x":0,"y":0,"w":4,"h":4,
                    "measure":m, "measureLabel":REPORT_MEASURES.get(m,{}).get("label",m),
                    "rows":rw, "rowsLabel":REPORT_DIMENSIONS.get(rw,{}).get("label",rw),
                    "columns":co, "columnsLabel":REPORT_DIMENSIONS.get(co,{}).get("label",co) if co else "",
                    "chart_type":cfg.get("chart_type","bar")}],
            }
        tiles.append({"name": name, "config": cfg})
    return jsonify({"ok": True, "tiles": tiles})

@app.route("/api/custom_report/tiles", methods=["POST"])
def custom_report_tiles_save():
    data = request.json or {}
    name = str(data.get("name","")).strip()[:80]
    config = data.get("config") or {}
    if not name:
        return jsonify({"ok": False, "error": "Name is required"}), 400
    if not isinstance(config, dict):
        return jsonify({"ok": False, "error": "Add at least one configured visual before saving"}), 400

    def _visual_ok(v):
        if not isinstance(v, dict):
            return False
        if v.get("isSlicer"):
            return bool(v.get("slicerField"))
        if v.get("measure") == "custom":
            return v.get("measureDef") is not None \
                and _cr_validate_measure_def(v.get("measureDef")) is None \
                and (bool(v.get("rows")) or v.get("chart_type") == "card")
        return bool(v.get("measure")) and (bool(v.get("rows")) or v.get("chart_type") == "card")

    # Multi-page reports store visuals nested under "pages" (each page its
    # own canvas); reports saved before multiple pages existed have a flat
    # "visuals" list at the top level instead — accept either shape.
    pages = config.get("pages")
    if isinstance(pages, list) and pages:
        all_visuals = []
        for pg in pages:
            if not isinstance(pg, dict):
                return jsonify({"ok": False, "error": "Malformed page data"}), 400
            pv = pg.get("visuals")
            if isinstance(pv, list):
                all_visuals.extend(pv)
        if not all_visuals:
            return jsonify({"ok": False, "error": "Add at least one configured visual (on any page) before saving"}), 400
        if not all(_visual_ok(v) for v in all_visuals):
            return jsonify({"ok": False, "error": "Every visual needs at least a measure (and a field, unless it's a Card or Slicer)"}), 400
    else:
        visuals = config.get("visuals")
        if not isinstance(visuals, list) or not visuals:
            return jsonify({"ok": False, "error": "Add at least one configured visual before saving"}), 400
        if not all(_visual_ok(v) for v in visuals):
            return jsonify({"ok": False, "error": "Every visual needs at least a measure (and a field, unless it's a Card or Slicer)"}), 400

    db_exec("DELETE FROM custom_report_tiles WHERE name=?", (name,))
    db_exec("INSERT INTO custom_report_tiles(name, config, created_at) VALUES(?,?,?)",
            (name, json.dumps(config), datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")))
    return jsonify({"ok": True})

@app.route("/api/custom_report/tiles/<name>", methods=["DELETE"])
def custom_report_tiles_delete(name):
    db_exec("DELETE FROM custom_report_tiles WHERE name=?", (name,))
    return jsonify({"ok": True})

@app.route("/api/ai/coach_chat", methods=["POST"])
def ai_coach_chat():
    """Follow-up Q&A on the AI Performance Coach report — lets the caller push
    back, add context ("it was low because X"), or ask a specific question,
    grounded in the exact same stats as the original report."""
    if not OPENAI_API_KEY:
        return jsonify({"ok": False,
            "error": "AI is not configured. Add the OPENAI_API_KEY environment variable in Render."}), 400
    data = request.json or {}
    callers = [c.strip() for c in (data.get("callers") or []) if c.strip()]
    date_from = str(data.get("from","")).strip()
    date_to   = str(data.get("to","")).strip()
    coaching  = str(data.get("coaching","")).strip()[:3000]
    history   = data.get("history") or []
    message   = str(data.get("message","")).strip()[:800]
    if not date_from or not date_to:
        return jsonify({"ok": False, "error": "Missing date range"}), 400
    if not message:
        return jsonify({"ok": False, "error": "Message is empty"}), 400

    stats_block, who, stats_summary, type_ranked, err = _build_coach_stats(callers, date_from, date_to)
    if err:
        return jsonify({"ok": False, "error": err}), 400

    messages = [
        {"role": "system", "content": COACH_SYSTEM_PROMPT + _coach_docs_safe(message) + " "
         "You already gave the caller an initial coaching report (shown below) and they may now be "
         "pushing back, adding context, or asking a follow-up question. Take what they say seriously — "
         "if they explain a reason behind a number (e.g. \"that week was mostly hard-to-reach trusts\"), "
         "accept it and tailor your advice accordingly rather than repeating your original point. "
         "Keep replies SHORT — 2-4 sentences, or a couple of short bullets. This is a conversation, "
         "not another report."},
        {"role": "user", "content": f"PERFORMANCE DATA:\n{stats_block}\n\nMY INITIAL COACHING REPORT TO THEM:\n{coaching}"},
    ]
    for turn in (history or [])[-10:]:
        role = turn.get("role")
        content = str(turn.get("content","")).strip()[:800]
        if role in ("user","assistant") and content:
            messages.append({"role": role, "content": content})
    messages.append({"role": "user", "content": message})

    try:
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
            json={"model": OPENAI_MODEL, "messages": messages, "temperature": 0.6, "max_tokens": 350},
            timeout=45)
        if resp.status_code != 200:
            return jsonify({"ok": False, "error": f"OpenAI error {resp.status_code}: {resp.text[:200]}"}), 502
        out = resp.json()
        reply = (out.get("choices") or [{}])[0].get("message", {}).get("content", "").strip()
        if not reply:
            return jsonify({"ok": False, "error": "Empty response from OpenAI"}), 502
        return jsonify({"ok": True, "reply": reply})
    except Exception as e:
        return jsonify({"ok": False, "error": f"AI request failed: {str(e)[:200]}"}), 500

@app.route("/api/ai/analyze", methods=["POST"])
def ai_analyze():
    """Generate a pre-call sales briefing for a charity using OpenAI."""
    if not OPENAI_API_KEY:
        return jsonify({"ok": False,
            "error": "AI is not configured. Add the OPENAI_API_KEY environment variable in Render."}), 400
    data = request.json or {}
    c = dict(data.get("charity") or {})
    reg = str(c.get("reg_number", "")).strip()
    if not reg:
        return jsonify({"ok": False, "error": "Missing charity reg_number"}), 400

    # Enrich with full Charity Commission data (purposes, address, financials, etc.)
    try:
        c = enrich_charity_from_cc(c)
    except Exception as e:
        print(f"  ai enrich error: {e}")

    # Gather dashboard comments + call history (separating out call transcripts)
    comments, calls, transcripts = [], [], []
    try:
        for text, cname, ts in db_query(
            "SELECT text, caller, timestamp FROM comment_history WHERE reg_number=? ORDER BY id ASC", (reg,)):
            if str(text).startswith("📝 Call transcript:"):
                transcripts.append((ts, cname or "Unknown", str(text)))
            else:
                comments.append(f"[{ts}] {cname or 'Unknown'}: {text}")
    except Exception: pass
    try:
        for outcome, dur, cname, ts in db_query(
            "SELECT outcome, duration_sec, caller, timestamp FROM call_log WHERE reg_number=? ORDER BY id ASC", (reg,)):
            d = f" ({int(dur or 0)//60}m {int(dur or 0)%60}s)" if dur else ""
            calls.append(f"[{ts}] {cname or 'Unknown'}: {outcome}{d}")
    except Exception: pass

    # Include the 2 most recent transcripts (newest first), trimmed for cost
    trans_for_prompt = [(ts, cname, _trim_transcript(text))
                        for ts, cname, text in transcripts[-2:][::-1]]
    has_transcripts = len(trans_for_prompt) > 0

    profile = _build_charity_profile_text(c, comments, calls, trans_for_prompt)

    # Category / list context — why this charity is a prospect
    category      = str(data.get("category", "")).strip()
    category_note = str(data.get("category_note", "")).strip()
    all_lists     = str(data.get("all_lists", "")).strip()
    source_detail = str(c.get("source_detail", "")).strip()
    cat_block = ""
    if category:
        cat_block = (f"\n\nPROSPECT LIST CONTEXT — this charity surfaced in 9 Mountains' "
                     f"'{category}' list. What that list means: {category_note}")
        if source_detail:
            cat_block += (f"\nSPECIFIC LIST DETAIL for this charity: {source_detail}. "
                          "Reference this concretely (e.g. a 1-year anniversary is a natural, timely reason to reach out; "
                          "an overdue filing suggests they may need support).")
        if all_lists and all_lists != category:
            cat_block += f"\n(It also qualifies for: {all_lists}.)"
        cat_block += ("\nThis is the SPECIFIC reason 9 Mountains is calling — make the "
                      "'Why they're a fit' and 'Talking points' sections speak directly to it.")
    elif source_detail:
        cat_block = (f"\n\nWHY THIS CHARITY IS ON THE LIST: {source_detail}. "
                     "Use this as a timely, concrete hook in the talking points.")

    # Known contact person + their job role (so the briefing is tuned to who we're calling)
    contact_block = ""
    try:
        cov = _contact_overrides.get(reg, {}) or {}
        cname2 = cov.get("name") or ""
        crole = cov.get("role") or ""
        if cname2 or crole:
            contact_block = (f"\n\nPERSON BEING CALLED: {cname2 or '(name unknown)'}"
                             + (f" — {crole}" if crole else "")
                             + ".\nTune the talking points and tone to this person's seniority and role: "
                             "a CEO/Founder wants strategic, big-picture, outcome-focused conversation; "
                             "a Fundraising/Development lead wants funding, donor and campaign specifics; "
                             "an Operations/Finance lead wants efficiency, cost and process angles; "
                             "a Chair/Trustee wants governance and mission alignment. "
                             "Address what THIS role typically cares about most.")
    except Exception: pass

    system_prompt = (
        "You are a sharp, concise sales-intelligence analyst preparing a caller from 9 Mountains "
        "for a phone call to a UK charity. " + NINEM_PITCH + " "
        "Give the caller a focused pre-call briefing so they sound informed and can quickly establish "
        "relevance and rapport. Be specific and practical. Use ONLY the charity data provided — do not "
        "invent facts, figures, names, or programmes. Where useful data is missing, briefly note it rather "
        "than guessing. Keep the whole briefing tight and scannable (UK English)."
    )
    user_prompt = (
        "Prepare a pre-call briefing from the data below.\n\n"
        f"{profile}"
        f"{cat_block}"
        f"{contact_block}\n\n"
        "Structure it with these short sections (use the exact headings):\n"
        + ("**Last call recap** — what was discussed on the previous call(s) from the transcript: "
           "key points, any interest/objections/commitments, and what to follow up on now. "
           "Reference specifics from what was actually said.\n" if has_transcripts else "")
        + "**Snapshot** — 1-2 sentences on what they do, who they serve, and their size.\n"
        "**Financial picture** — income, funding mix, and any notable trend or risk.\n"
        "**Why they're a fit for 9 Mountains** — likely needs or pain points, grounded in the data "
        "and the prospect-list reason above.\n"
        "**Talking points** — 3-4 specific, concrete things to mention or ask on the call, tuned to this list"
        + (" and to where the last conversation left off" if has_transcripts else "") + ".\n"
        "**Watch-outs** — anything to be tactful about, or gaps in what we know.\n"
    )

    try:
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
            json={"model": OPENAI_MODEL,
                  "messages": [{"role": "system", "content": system_prompt},
                               {"role": "user", "content": user_prompt}],
                  "temperature": 0.6, "max_tokens": 900},
            timeout=60)
        if resp.status_code != 200:
            return jsonify({"ok": False,
                "error": f"OpenAI error {resp.status_code}: {resp.text[:200]}"}), 502
        out = resp.json()
        analysis = (out.get("choices") or [{}])[0].get("message", {}).get("content", "").strip()
        if not analysis:
            return jsonify({"ok": False, "error": "Empty response from OpenAI"}), 502
        return jsonify({"ok": True, "analysis": analysis,
                        "model": OPENAI_MODEL, "name": c.get("name", "")})
    except Exception as e:
        return jsonify({"ok": False, "error": f"AI request failed: {str(e)[:200]}"}), 500

@app.route("/api/calling/exclude", methods=["POST"])
def calling_exclude():
    data = request.get_json(force=True) or {}
    reg = str(data.get("reg_number","")).strip()
    excl = bool(data.get("exclude", True))
    caller = str(data.get("caller","")).strip() or "Unknown"
    if not reg: return jsonify({"ok":False,"error":"Missing reg_number"}),400
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    if excl:
        _calling_excl.add(reg)
        db_exec("INSERT OR REPLACE INTO calling_exclusions(reg_number,excluded_by,excluded_at) VALUES(?,?,?)",
                (reg, caller, ts))
    else:
        _calling_excl.discard(reg)
        db_exec("DELETE FROM calling_exclusions WHERE reg_number=?", (reg,))
    return jsonify({"ok":True,"excluded":excl})

@app.route("/api/calling/exclusions", methods=["GET"])
def calling_exclusions_bulk():
    return jsonify(list(_calling_excl))

@app.route("/api/report")
def api_report():
    """Weekly calling performance report for a given caller + date range."""
    callers = [c.strip() for c in request.args.getlist("caller") if c.strip()]
    date_from = request.args.get("from","").strip()   # YYYY-MM-DD
    date_to   = request.args.get("to","").strip()     # YYYY-MM-DD
    if not date_from or not date_to:
        return jsonify({"ok":False,"error":"Missing from/to dates"}),400
    # Expand to full day range — using the DISPLAY timezone's calendar days
    # (what the caller actually sees/picks), not raw UTC days. Otherwise a
    # call made near midnight in the display timezone could be silently
    # excluded because its UTC timestamp falls on the adjacent UTC date.
    ts_from, ts_to = display_date_range_to_utc(date_from, date_to)
    def q(sql, params=()):
        return db_query(sql, params)
    # Caller filter (empty = all callers)
    if len(callers)==1:
        cal_filter = "AND caller=?"
        cal_params = (callers[0],)
    elif len(callers)>1:
        ph=','.join(['?']*len(callers))
        cal_filter = f"AND caller IN ({ph})"
        cal_params = tuple(callers)
    else:
        cal_filter = ""
        cal_params = ()
    caller = ", ".join(callers) if callers else "All callers"
    # ── Call metrics ────────────────────────────────────────────────────────
    base = f"FROM call_log WHERE timestamp>=? AND timestamp<=? {cal_filter}"
    bp = (ts_from, ts_to) + cal_params
    calls_made      = (q(f"SELECT COUNT(*) {base}", bp) or [[0]])[0][0]
    total_dur_sec   = (q(f"SELECT COALESCE(SUM(duration_sec),0) {base}", bp) or [[0]])[0][0]
    conv_2min       = (q(f"SELECT COUNT(*) {base} AND duration_sec>=120", bp) or [[0]])[0][0]
    # A call counts as "meaningful" only if it lasted 2+ minutes AND EITHER the
    # outcome itself was positive OR the charity's current Stage shows real
    # engagement (Contacted/Call back/Interested/Meeting secured/Client) — the
    # duration requirement applies to both paths, so a call to a charity that
    # happens to currently be at an engaged Stage doesn't count just because
    # of that, if the call itself was short.
    meaningful      = (q(f"""SELECT COUNT(*) FROM call_log
        LEFT JOIN statuses st ON st.key = call_log.page || '|' || call_log.reg_number
        WHERE timestamp>=? AND timestamp<=? {cal_filter}
        AND duration_sec>=120
        AND (outcome IN ('Connected','Engaged','Interested','Meeting secured')
             OR st.status IN ('Contacted','Call back','Interested','Meeting secured','Client'))""", bp) or [[0]])[0][0]
    # A meeting counts if EITHER this call's own outcome was 'Meeting secured'
    # OR the charity's current Stage is 'Meeting secured' (it may have been set
    # separately from the specific call that led to it) — no duration
    # requirement, since booking a meeting isn't inherently tied to call length.
    meetings        = (q(f"""SELECT COUNT(*) FROM call_log
        LEFT JOIN statuses st ON st.key = call_log.page || '|' || call_log.reg_number
        WHERE timestamp>=? AND timestamp<=? {cal_filter}
        AND (outcome='Meeting secured' OR st.status='Meeting secured')""", bp) or [[0]])[0][0]
    # A-Grade: same idea as Meaningful Interactions but scoped to the stronger
    # outcomes only (Interested/Meeting secured) — the 2-minute requirement
    # still applies regardless of which path (outcome or Stage) qualifies it.
    a_grade         = (q(f"""SELECT COUNT(*) FROM call_log
        LEFT JOIN statuses st ON st.key = call_log.page || '|' || call_log.reg_number
        WHERE timestamp>=? AND timestamp<=? {cal_filter}
        AND duration_sec>=120
        AND (outcome IN ('Interested','Meeting secured') OR st.status IN ('Interested','Meeting secured'))""", bp) or [[0]])[0][0]
    voicemail       = (q(f"SELECT COUNT(*) {base} AND outcome='Voicemail'", bp) or [[0]])[0][0]
    no_answer       = (q(f"SELECT COUNT(*) {base} AND outcome='No Answer'", bp) or [[0]])[0][0]
    engaged_ct      = (q(f"SELECT COUNT(*) {base} AND outcome='Engaged'", bp) or [[0]])[0][0]
    # Actual calls = Calls Made minus No Answer minus Voicemail minus Engaged (a
    # busy/engaged line — not an actual conversation — every other outcome means
    # she actually got through to someone, even if it was a quick decline).
    actual_calls    = max(0, calls_made - voicemail - no_answer - engaged_ct)
    # Follow-up / SLT emails sent (replaces the manual promo-email figure)
    email_followups = (q(f"""SELECT COUNT(*) {base} AND outcome IN
        ('Email Sent Follow Up','SLT Unavailable - Send Email')""", bp) or [[0]])[0][0]
    # Outcome breakdown
    outcome_rows = q(f"SELECT outcome, COUNT(*) {base} AND outcome IS NOT NULL AND outcome!='' GROUP BY outcome", bp)
    outcomes = {r[0]:r[1] for r in (outcome_rows or [])}
    # Lists used
    # Lists used — join with calling_batch to get the real source category
    # For calls made from Daily Calling (page='calling'), the source is in calling_batch.category
    # For other pages (prospects, new, late etc.) page IS the source
    list_rows = q(f"""SELECT
        CASE WHEN cl.page='calling' THEN COALESCE(cb.category, 'calling') ELSE cl.page END as src,
        COUNT(*)
        FROM call_log cl
        LEFT JOIN calling_batch cb ON cb.reg_number=cl.reg_number AND cb.active=1
        WHERE cl.timestamp>=? AND cl.timestamp<=? {cal_filter}
        GROUP BY src ORDER BY COUNT(*) DESC""", (ts_from, ts_to)+cal_params)
    lists_used = [{"list": CALLING_CATEGORIES.get(r[0], r[0] or "Unknown"), "calls": r[1]} for r in (list_rows or [])]

    # Per-caller per-list breakdown for stacked bar chart
    callers_q = q(f"SELECT DISTINCT caller {base} AND caller IS NOT NULL AND caller!=''", bp) or []
    all_callers = [r[0] for r in callers_q]
    list_caller_rows = q(f"""SELECT
        CASE WHEN cl.page='calling' THEN COALESCE(cb.category, 'calling') ELSE cl.page END as src,
        cl.caller, COUNT(*)
        FROM call_log cl
        LEFT JOIN calling_batch cb ON cb.reg_number=cl.reg_number AND cb.active=1
        WHERE cl.timestamp>=? AND cl.timestamp<=? {cal_filter} AND cl.caller IS NOT NULL
        GROUP BY src, cl.caller""", (ts_from, ts_to)+cal_params) or []
    list_caller = {}
    for row in list_caller_rows:
        pg = CALLING_CATEGORIES.get(row[0], row[0] or "Unknown"); cr = row[1]; cnt = row[2]
        if pg not in list_caller: list_caller[pg] = {}
        list_caller[pg][cr] = cnt
    # ── Follow-ups ───────────────────────────────────────────────────────────
    followups = (q(f"SELECT COUNT(*) FROM follow_ups WHERE created_at>=? AND created_at<=? {cal_filter}",
                   (ts_from, ts_to)+cal_params) or [[0]])[0][0]
    # ── Newsletter sign-ups ───────────────────────────────────────────────────
    nl_filter = cal_filter.replace("caller","updated_by") if cal_filter else ""
    newsletter = (q(f"SELECT COUNT(*) FROM newsletter_flags WHERE flag=1 AND updated_at>=? AND updated_at<=? {nl_filter}",
                    (ts_from, ts_to)+cal_params) or [[0]])[0][0]
    # ── Stage counts ─────────────────────────────────────────────────────────
    stage_rows = q(f"SELECT status, COUNT(*) FROM statuses WHERE status!='' {cal_filter} GROUP BY status ORDER BY COUNT(*) DESC", cal_params)
    stages = [{"stage":r[0],"count":r[1]} for r in (stage_rows or [])]
    # ── RC call time (hours) ──────────────────────────────────────────────────
    hours_on_rc = round(total_dur_sec / 3600, 2)

    # ══ CEO: CONVERSION FUNNEL ════════════════════════════════════════════════
    connected = (q(f"SELECT COUNT(*) {base} AND outcome IN ('Connected','Engaged','Interested','Meeting secured','Not interested')", bp) or [[0]])[0][0]
    interested = (q(f"SELECT COUNT(*) {base} AND outcome IN ('Interested','Meeting secured')", bp) or [[0]])[0][0]
    clients_won = (q(f"SELECT COUNT(*) FROM statuses WHERE status='Client' {cal_filter}", cal_params) or [[0]])[0][0]
    funnel = [
        {"stage":"Calls Made",          "count": calls_made},
        {"stage":"Connected",           "count": connected},
        {"stage":"Conversations >2min", "count": conv_2min},
        {"stage":"Interested+",         "count": interested},
        {"stage":"Meetings Booked",     "count": meetings},
        {"stage":"Clients Won",         "count": clients_won},
    ]

    # ══ CEO: PIPELINE £ VALUE (by stage) ══════════════════════════════════════
    # Pull income from calling_batch.data JSON for charities at each warm stage.
    # Estimated fundraising value = 2% of total income (rough heuristic; configurable).
    PIPELINE_PCT = 0.02
    pipeline = {"Interested":{"count":0,"income":0.0,"value":0.0},
                "Meeting secured":{"count":0,"income":0.0,"value":0.0},
                "Client":{"count":0,"income":0.0,"value":0.0}}
    try:
        st_rows = q(f"SELECT key, status FROM statuses WHERE status IN ('Interested','Meeting secured','Client') {cal_filter}", cal_params) or []
        # Build reg→income map from calling_batch data
        inc_rows = q("SELECT reg_number, data FROM calling_batch WHERE active=1") or []
        inc_map = {}
        for r in inc_rows:
            try:
                obj = json.loads(r[1] or "{}")
                inc = obj.get("total_income") or obj.get("latest_income") or 0
                inc_map[r[0]] = float(inc) if inc else 0.0
            except: pass
        for r in st_rows:
            key = r[0]; status = r[1]
            reg = key.split("|")[-1] if "|" in key else key
            inc = inc_map.get(reg, 0.0)
            if status in pipeline:
                pipeline[status]["count"] += 1
                pipeline[status]["income"] += inc
                pipeline[status]["value"] += inc * PIPELINE_PCT
    except Exception as e:
        print(f"  pipeline calc error: {e}")
    pipeline_total_value = round(sum(p["value"] for p in pipeline.values()), 0)

    # ══ COO: WEEKLY TRENDS (calls + connect rate per day) ═════════════════════
    trend_rows = q(f"""SELECT substr(timestamp,1,10) as day, COUNT(*),
        SUM(CASE WHEN outcome IN ('Connected','Engaged','Interested','Meeting secured','Not interested') THEN 1 ELSE 0 END),
        COALESCE(SUM(duration_sec),0)
        {base} GROUP BY day ORDER BY day ASC""", bp) or []
    daily_trend = [{"day":r[0], "calls":r[1], "connected":r[2],
                    "connect_rate": round(r[2]/r[1]*100) if r[1] else 0,
                    "hours": round(r[3]/3600,1)} for r in trend_rows]

    # ══ COO: BEST TIME OF DAY (connect rate by hour) ══════════════════════════
    hour_rows = q(f"""SELECT substr(timestamp,12,2) as hr, COUNT(*),
        SUM(CASE WHEN outcome IN ('Connected','Engaged','Interested','Meeting secured','Not interested') THEN 1 ELSE 0 END)
        {base} GROUP BY hr ORDER BY hr ASC""", bp) or []
    by_hour = [{"hour":r[0], "calls":r[1], "connected":r[2],
                "connect_rate": round(r[2]/r[1]*100) if r[1] else 0} for r in hour_rows if r[0]]

    # ══ COO: FOLLOW-UP DISCIPLINE ═════════════════════════════════════════════
    today = datetime.utcnow().strftime("%Y-%m-%d %H:%M")
    fu_total = (q(f"SELECT COUNT(*) FROM follow_ups WHERE 1=1 {cal_filter}", cal_params) or [[0]])[0][0]
    fu_done  = (q(f"SELECT COUNT(*) FROM follow_ups WHERE done=1 {cal_filter}", cal_params) or [[0]])[0][0]
    fu_overdue = (q(f"SELECT COUNT(*) FROM follow_ups WHERE done=0 AND follow_up_at<? {cal_filter}",
                    (today,)+cal_params) or [[0]])[0][0]
    fu_completion = round(fu_done/fu_total*100) if fu_total else 0

    # ══ FUNDRAISER: HOT LEADS (Interested / Meeting secured) ══════════════════
    hot_leads = []
    try:
        hl_rows = q(f"SELECT key, status, updated_at FROM statuses WHERE status IN ('Interested','Meeting secured') {cal_filter} ORDER BY updated_at DESC LIMIT 50", cal_params) or []
        # reg→name/phone from calling_batch data
        meta_rows = q("SELECT reg_number, data FROM calling_batch WHERE active=1") or []
        meta = {}
        for r in meta_rows:
            try:
                o = json.loads(r[1] or "{}")
                meta[r[0]] = {"name": o.get("name") or o.get("charity_name") or "",
                              "phone": o.get("phone") or o.get("contact_phone") or "",
                              "income": o.get("total_income") or o.get("latest_income") or 0}
            except: pass
        for r in hl_rows:
            key=r[0]; reg=key.split("|")[-1] if "|" in key else key
            m=meta.get(reg,{})
            hot_leads.append({"reg":reg, "name":m.get("name",""), "phone":m.get("phone",""),
                              "income":m.get("income",0), "stage":r[1], "updated":r[2]})
    except Exception as e:
        print(f"  hot leads error: {e}")

    # ══ FUNDRAISER: FOLLOW-UPS DUE (next 7 days + overdue) ════════════════════
    due_rows = q(f"""SELECT reg_number, name, follow_up_at, caller, notes
        FROM follow_ups WHERE done=0 {cal_filter}
        ORDER BY follow_up_at ASC LIMIT 50""", cal_params) or []
    followups_due = [{"reg":r[0], "name":r[1], "at":r[2], "caller":r[3], "notes":r[4] or "",
                      "overdue": (r[2] or "") < today} for r in due_rows]

    # ══ FUNDRAISER: COMPLETED FOLLOW-UPS (successful) ═════════════════════════
    done_rows = q(f"""SELECT reg_number, name, follow_up_at, caller, notes, completed_at, days_late
        FROM follow_ups WHERE done=1 {cal_filter}
        ORDER BY completed_at DESC LIMIT 50""", cal_params) or []
    followups_completed = [{"reg":r[0], "name":r[1], "at":r[2], "caller":r[3],
                            "notes":r[4] or "", "completed_at": r[5] or "",
                            "days_late": r[6] if r[6] is not None else 0} for r in done_rows]
    # On-time vs late stats
    fu_ontime = sum(1 for f in followups_completed if (f["days_late"] or 0)==0)
    fu_late   = sum(1 for f in followups_completed if (f["days_late"] or 0)>0)
    fu_avg_late = round(sum(f["days_late"] or 0 for f in followups_completed)/len(followups_completed),1) if followups_completed else 0

    return jsonify({
        "ok": True,
        "period": {"from": date_from, "to": date_to},
        "caller": caller or "All callers",
        "calls_made": calls_made,
        "actual_calls": actual_calls,
        "email_followups": email_followups,
        "total_duration_sec": total_dur_sec,
        "hours_on_rc": hours_on_rc,
        "conversations_2min": conv_2min,
        "meaningful_interactions": meaningful,
        "meetings_booked": meetings,
        "a_grade_calls": a_grade,
        "voicemail": voicemail,
        "no_answer": no_answer,
        "engaged_count": engaged_ct,
        "connected": connected,
        "interested": interested,
        "clients_won": clients_won,
        "followups_set": followups,
        "newsletter_signups": newsletter,
        "outcome_breakdown": outcomes,
        "lists_used": lists_used,
        "all_callers": all_callers,
        "list_caller": list_caller,
        "stage_totals": stages,
        # CEO
        "funnel": funnel,
        "pipeline": pipeline,
        "pipeline_total_value": pipeline_total_value,
        "pipeline_pct": PIPELINE_PCT,
        # COO
        "daily_trend": daily_trend,
        "by_hour": by_hour,
        "followup_total": fu_total,
        "followup_done": fu_done,
        "followup_overdue": fu_overdue,
        "followup_completion": fu_completion,
        # Fundraiser
        "hot_leads": hot_leads,
        "followups_due": followups_due,
        "followups_completed": followups_completed,
        "fu_ontime": fu_ontime,
        "fu_late": fu_late,
        "fu_avg_late": fu_avg_late,
    })

@app.route("/api/newsletter/bulk", methods=["GET"])
def newsletter_bulk():
    return jsonify({reg: 1 for reg in _newsletter})

@app.route("/api/newsletter", methods=["POST"])
def newsletter_set():
    data = request.get_json(force=True) or {}
    reg = str(data.get("reg_number", "")).strip()
    on  = bool(data.get("on", False))
    caller = str(data.get("caller", "")).strip() or "Unknown"
    if not reg:
        return jsonify({"ok": False, "error": "Missing reg_number"}), 400
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    if on:
        _newsletter[reg] = 1
        db_exec("INSERT OR REPLACE INTO newsletter_flags(reg_number,flag,updated_by,updated_at) VALUES(?,?,?,?)",
                (reg, 1, caller, ts))
    else:
        _newsletter.pop(reg, None)
        db_exec("DELETE FROM newsletter_flags WHERE reg_number=?", (reg,))
    return jsonify({"ok": True, "on": on})

@app.route("/api/report/export", methods=["POST"])
def report_export():
    """Export a dashboard view to a 2-sheet Excel file:
    Sheet 1 = the dashboard summary (named after the view),
    Sheet 2 = 'Called list' with every call in the date range."""
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from openpyxl.utils import get_column_letter
    except Exception:
        return jsonify({"ok": False, "error": "openpyxl not installed. Add 'openpyxl' to requirements.txt and redeploy."}), 500

    data = request.get_json(force=True) or {}
    view = str(data.get("view", "Overview")).strip() or "Overview"
    callers = [c.strip() for c in (data.get("callers") or []) if c.strip()]
    date_from = str(data.get("from", "")).strip()
    date_to   = str(data.get("to", "")).strip()
    promo     = int(data.get("promo", 0) or 0)
    if not date_from or not date_to:
        return jsonify({"ok": False, "error": "Missing date range"}), 400
    ts_from, ts_to = display_date_range_to_utc(date_from, date_to)
    # Reuse the report logic by calling the same internal data via a fresh request context
    # Simpler: re-query what each sheet needs directly.
    if len(callers)==1:
        cf="AND caller=?"; cp=(callers[0],)
    elif len(callers)>1:
        ph=','.join(['?']*len(callers)); cf=f"AND caller IN ({ph})"; cp=tuple(callers)
    else:
        cf=""; cp=()
    who = ", ".join(callers) if callers else "All callers"
    base = f"FROM call_log WHERE timestamp>=? AND timestamp<=? {cf}"
    bp = (ts_from, ts_to) + cp
    def one(sql, p=bp):
        r = db_query(sql, p); return (r or [[0]])[0][0]

    # ── Styling helpers ──
    NAVY="1E3A5F"; GOLD="E8B339"; GREEN="1D7A3A"; LIGHT="F2F4F7"
    thin=Side(style="thin", color="D5DAE0")
    border=Border(left=thin,right=thin,top=thin,bottom=thin)
    def style_header(cell):
        cell.font=Font(name="Arial", bold=True, color="FFFFFF", size=11)
        cell.fill=PatternFill("solid", fgColor=NAVY)
        cell.alignment=Alignment(horizontal="left", vertical="center")
        cell.border=border
    def style_title(cell):
        cell.font=Font(name="Arial", bold=True, color=NAVY, size=16)
    def style_label(cell):
        cell.font=Font(name="Arial", bold=True, color="555555", size=10)
    def style_val(cell):
        cell.font=Font(name="Arial", size=11, color="000000")

    wb = Workbook()
    ws = wb.active
    # Sheet name max 31 chars, no special chars
    safe_view = view.replace("&","and")[:31]
    ws.title = safe_view

    # ── SHEET 1: Dashboard summary ──
    ws["A1"] = "9 Mountains — " + view
    style_title(ws["A1"]); ws.merge_cells("A1:D1")
    ws["A2"] = f"Period: {date_from} to {date_to}    |    Caller(s): {who}"
    ws["A2"].font = Font(name="Arial", italic=True, color="777777", size=10)
    ws.merge_cells("A2:D2")

    row = 4
    def kpi(label, value):
        nonlocal row
        ws.cell(row=row, column=1, value=label); style_label(ws.cell(row=row,column=1))
        ws.cell(row=row, column=2, value=value); style_val(ws.cell(row=row,column=2))
        row += 1

    # Common metrics
    total       = one(f"SELECT COUNT(*) {base}")
    total_dur   = one(f"SELECT COALESCE(SUM(duration_sec),0) {base}")
    conv2       = one(f"SELECT COUNT(*) {base} AND duration_sec>=120")
    connected   = one(f"SELECT COUNT(*) {base} AND outcome IN ('Connected','Engaged','Interested','Meeting secured','Not interested')")
    meetings    = one(f"""SELECT COUNT(*) FROM call_log
        LEFT JOIN statuses st ON st.key = call_log.page || '|' || call_log.reg_number
        WHERE timestamp>=? AND timestamp<=? {cf}
        AND (outcome='Meeting secured' OR st.status='Meeting secured')""")
    interested  = one(f"SELECT COUNT(*) {base} AND outcome='Interested'")
    voicemail   = one(f"SELECT COUNT(*) {base} AND outcome='Voicemail'")
    noans       = one(f"SELECT COUNT(*) {base} AND outcome='No Answer'")
    meaningful  = one(f"""SELECT COUNT(*) FROM call_log
        LEFT JOIN statuses st ON st.key = call_log.page || '|' || call_log.reg_number
        WHERE timestamp>=? AND timestamp<=? {cf}
        AND duration_sec>=120
        AND (outcome IN ('Connected','Engaged','Interested','Meeting secured')
             OR st.status IN ('Contacted','Call back','Interested','Meeting secured','Client'))""")
    a_grade     = one(f"""SELECT COUNT(*) FROM call_log
        LEFT JOIN statuses st ON st.key = call_log.page || '|' || call_log.reg_number
        WHERE timestamp>=? AND timestamp<=? {cf}
        AND duration_sec>=120
        AND (outcome IN ('Interested','Meeting secured') OR st.status IN ('Interested','Meeting secured'))""")
    hours = round(total_dur/3600,2)
    connect_rate = round(connected/total*100) if total else 0

    ws.cell(row=row, column=1, value="KEY METRICS"); ws.cell(row=row,column=1).font=Font(name="Arial",bold=True,color=NAVY,size=12); row+=1
    kpi("Calls Made", total)
    kpi("Hours on RingCentral", hours)
    kpi("Connect Rate", f"{connect_rate}%")
    kpi("Conversations >2min", conv2)
    kpi("Meaningful Interactions", meaningful)
    kpi("A-Grade Calls", a_grade)
    kpi("Meetings Booked", meetings)
    kpi("Interested", interested)
    kpi("Voicemail", voicemail)
    kpi("No Answer", noans)
    kpi("Promo Emails Sent (manual)", promo)
    row += 1

    # View-specific section
    if view.lower().startswith("funnel") or "pipeline" in view.lower():
        ws.cell(row=row,column=1,value="CONVERSION FUNNEL"); ws.cell(row=row,column=1).font=Font(name="Arial",bold=True,color=NAVY,size=12); row+=1
        clients = one(f"SELECT COUNT(*) FROM statuses WHERE status='Client' {cf}", cp)
        for stg,val in [("Calls Made",total),("Connected",connected),("Conversations >2min",conv2),
                        ("Interested+",a_grade),("Meetings Booked",meetings),("Clients Won",clients)]:
            kpi(stg, val)
    elif view.lower().startswith("efficiency"):
        ws.cell(row=row,column=1,value="EFFICIENCY"); ws.cell(row=row,column=1).font=Font(name="Arial",bold=True,color=NAVY,size=12); row+=1
        cph = round(total/hours) if hours>0 else 0
        kpi("Calls per Hour", cph)
        fu_total=one(f"SELECT COUNT(*) FROM follow_ups WHERE 1=1 {cf}", cp)
        fu_done=one(f"SELECT COUNT(*) FROM follow_ups WHERE done=1 {cf}", cp)
        kpi("Follow-ups Total", fu_total)
        kpi("Follow-ups Completed", fu_done)
    elif view.lower().startswith("hot"):
        ws.cell(row=row,column=1,value="HOT LEADS (Interested / Meeting secured)"); ws.cell(row=row,column=1).font=Font(name="Arial",bold=True,color=NAVY,size=12); row+=1
        hdr=["Charity Reg","Stage","Last Updated"]
        for ci,h in enumerate(hdr,1): style_header(ws.cell(row=row,column=ci,value=h))
        row+=1
        hl=db_query(f"SELECT key, status, updated_at FROM statuses WHERE status IN ('Interested','Meeting secured') {cf} ORDER BY updated_at DESC LIMIT 100", cp) or []
        for k,st,ua in hl:
            reg=k.split("|")[-1] if "|" in k else k
            ws.cell(row=row,column=1,value=reg); ws.cell(row=row,column=2,value=st); ws.cell(row=row,column=3,value=(ua or "")[:16])
            for ci in range(1,4): ws.cell(row=row,column=ci).border=border
            row+=1

    # Outcome breakdown table (all views)
    row += 1
    ws.cell(row=row,column=1,value="OUTCOME BREAKDOWN"); ws.cell(row=row,column=1).font=Font(name="Arial",bold=True,color=NAVY,size=12); row+=1
    for ci,h in enumerate(["Outcome","Count"],1): style_header(ws.cell(row=row,column=ci,value=h))
    row+=1
    for oc,cnt in (db_query(f"SELECT outcome, COUNT(*) {base} AND outcome!='' GROUP BY outcome ORDER BY COUNT(*) DESC", bp) or []):
        ws.cell(row=row,column=1,value=oc); ws.cell(row=row,column=2,value=cnt)
        ws.cell(row=row,column=1).border=border; ws.cell(row=row,column=2).border=border
        row+=1

    ws.column_dimensions["A"].width=34
    ws.column_dimensions["B"].width=22
    ws.column_dimensions["C"].width=20
    ws.column_dimensions["D"].width=18

    # ── SHEET 2: Called list ──
    ws2 = wb.create_sheet("Called list")
    headers = [f"Date/Time ({get_display_tz_name()})","Caller","Charity Name","Reg Number","Source List",
               "Phone","Outcome","Duration","Stage","Notes"]
    for ci,h in enumerate(headers,1): style_header(ws2.cell(row=1,column=ci,value=h))
    # Pull every call in range, join calling_batch for source + name
    call_rows = db_query(f"""SELECT cl.timestamp, cl.caller, cl.reg_number, cl.phone_used,
        cl.outcome, cl.duration_sec, cl.notes,
        CASE WHEN cl.page='calling' THEN COALESCE(cb.category,'calling') ELSE cl.page END as src,
        cb.data
        FROM call_log cl
        LEFT JOIN calling_batch cb ON cb.reg_number=cl.reg_number AND cb.active=1
        WHERE cl.timestamp>=? AND cl.timestamp<=? {cf}
        ORDER BY cl.timestamp DESC""", (ts_from, ts_to)+cp) or []
    # Build a reliable reg_number -> name map from called_log (the durable record
    # of every charity ever called), since the active-batch JOIN below only covers
    # charities in the CURRENT list — a charity called from a previous, since-
    # replaced list would otherwise export with a blank name.
    name_by_reg = {}
    for _reg, _nm in (db_query("SELECT reg_number, name FROM called_log") or []):
        if _reg is not None and _nm:
            name_by_reg[str(_reg).strip()] = _nm
    r2 = 2
    for ts, caller_n, reg, phone, outcome, dur, notes, src, cbdata in call_rows:
        name=""
        try:
            if cbdata:
                o=json.loads(cbdata); name=o.get("name") or o.get("charity_name") or ""
        except Exception: pass
        if not name:
            name = name_by_reg.get(str(reg).strip(), "")
        key=f"calling|{reg}"
        stage=_statuses.get(key,"")
        dn=int(dur or 0)
        ws2.cell(row=r2,column=1,value=utc_to_display_str(ts))
        ws2.cell(row=r2,column=2,value=caller_n or "")
        ws2.cell(row=r2,column=3,value=name)
        ws2.cell(row=r2,column=4,value=reg)
        ws2.cell(row=r2,column=5,value=CALLING_CATEGORIES.get(src, src or ""))
        ws2.cell(row=r2,column=6,value=phone or "")
        ws2.cell(row=r2,column=7,value=outcome or "")
        ws2.cell(row=r2,column=8,value=f"{dn//60}:{dn%60:02d}")
        ws2.cell(row=r2,column=9,value=stage)
        ws2.cell(row=r2,column=10,value=(notes or "")[:500])
        for ci in range(1,11): ws2.cell(row=r2,column=ci).font=Font(name="Arial",size=10)
        r2+=1
    widths=[18,14,30,12,18,16,16,10,16,50]
    for ci,w in enumerate(widths,1):
        ws2.column_dimensions[get_column_letter(ci)].width=w
    ws2.freeze_panes="A2"
    ws.freeze_panes="A4"

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    tstamp = datetime.utcnow().strftime("%Y%m%d_%H%M")
    fname = f"{safe_view.replace(' ','_')}_report_{tstamp}.xlsx"
    return Response(buf.getvalue(),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename={fname}"})

@app.route("/api/calling/export", methods=["POST"])
def calling_export():
    """Export the active Daily Calling list to CSV — all fields, status, and full history."""
    data = request.get_json(force=True) or {}
    regs_filter = data.get("regs")
    regs_set = set(str(r) for r in regs_filter) if regs_filter else None

    rows = db_query("SELECT reg_number, data, completed FROM calling_batch WHERE active=1 ORDER BY position ASC")
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["Reg Number","Charity Name","Priority Band","Priority Score",
                "Phone","Email","Website","Contact Person","Job Role","Contact Phone","Contact Email",
                "Total Income","Statutory Income","Source","Stage","Called","Called By",f"Called At ({get_display_tz_name()})",
                "Newsletter","Current Comment","Full History"])
    for reg, d, completed in rows:
        if regs_set is not None and str(reg) not in regs_set:
            continue
        try: c = json.loads(d) if d else {}
        except Exception: c = {}
        ov = _contact_overrides.get(reg, {})
        key = f"calling|{reg}"
        status = _statuses.get(key, "")
        called = _called_log.get(key)
        called_yes = "Yes" if (called or completed) else "No"
        called_by = (called or {}).get("called_by", "")
        called_at = utc_to_display_str((called or {}).get("timestamp", ""))
        newsletter = "Yes" if _newsletter.get(reg) else "No"
        cur_comment = _comments.get(key, "")
        hist = []
        try:
            for ts, cname, text in db_query("SELECT timestamp, caller, text FROM comment_history WHERE reg_number=? ORDER BY id ASC", (reg,)):
                hist.append(f"[{utc_to_display_str(ts)}] NOTE by {cname or '?'}: {text or ''}")
        except Exception: pass
        try:
            for ts, cname, outcome, dur, notes in db_query("SELECT timestamp, caller, outcome, duration_sec, notes FROM call_log WHERE reg_number=? ORDER BY id ASC", (reg,)):
                dn = int(dur or 0)
                line = f"[{utc_to_display_str(ts)}] CALL: {outcome or ''} ({dn//60}:{dn%60:02d}) by {cname or '?'}"
                if notes: line += f" — {notes}"
                hist.append(line)
        except Exception: pass
        full_hist = "\n".join(hist)
        phone   = ov.get("phone")   or c.get("phone", "")
        email   = ov.get("email")   or c.get("email", "")
        website = ov.get("website") or c.get("website", "")
        w.writerow([reg, c.get("name",""), c.get("band",""), c.get("priority",""),
                    phone, email, website, ov.get("name",""), ov.get("role",""), ov.get("cphone",""), ov.get("cemail",""),
                    c.get("total_income",""), c.get("statutory",""), c.get("source",""),
                    status, called_yes, called_by, called_at, newsletter, cur_comment, full_hist])
    out = "\ufeff" + buf.getvalue()   # BOM so Excel reads UTF-8 (£, emojis) correctly
    ts = datetime.utcnow().strftime("%Y%m%d_%H%M")
    return Response(out, mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename=daily_calling_{ts}.csv"})

@app.route("/api/ai/find_contact", methods=["POST"])
def api_ai_find_contact():
    """Use a web-search-grounded model to find the most senior contactable person
    at a charity (name, role, phone, email). Persists results + a Maximizer note."""
    data = request.get_json(force=True) or {}
    reg  = (data.get("reg_number") or "").strip()
    name = (data.get("name") or "").strip()
    caller = (data.get("caller") or "AI lookup")
    if not reg and not name:
        return jsonify({"ok": False, "error": "Missing charity"}), 400
    if not OPENAI_API_KEY:
        return jsonify({"ok": False, "error": "AI is not configured. Add OPENAI_API_KEY in Render."}), 400

    search_model = os.environ.get("OPENAI_SEARCH_MODEL", "gpt-4o-mini-search-preview")
    prompt = (
        "You are helping a UK charity-fundraising team find the best people to call at a charity.\n"
        f"Charity name: {name}\n"
        f"Charity Commission registration number: {reg}\n\n"
        "Find up to THREE most senior contactable people, ranked by seniority (most senior first), "
        "using this strict priority order: "
        "1) CEO / Chief Executive (highest); 2) Founder; 3) COO / Chief Operating Officer; "
        "4) Executive Director / Managing Director; 5) Director of Fundraising / Head of Fundraising; "
        "6) other senior Directors or VPs; 7) Chair of Trustees; 8) the charity's main named contact. "
        "List the highest job grade first and work downward. Only include people who genuinely exist. "
        "Check the charity's official website and the Charity Commission register "
        "(register-of-charities.charitycommission.gov.uk).\n\n"
        "Return ONLY a compact JSON object, no prose, with this exact shape: "
        '{"contacts": [{"name":"", "role":"", "phone":"", "email":""}, ...]}. '
        "Include 1 to 3 contacts in the contacts array, most senior first. "
        "Use an empty string for anything you cannot find on a real, current web page. "
        "NEVER guess or invent a phone number or email — only include them if they actually appear on a real page. "
        "A general charity phone/email is acceptable if no personal one is published."
    )
    try:
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
            json={"model": search_model,
                  "web_search_options": {"user_location": {"type": "approximate",
                                                           "approximate": {"country": "GB"}}},
                  "messages": [{"role": "user", "content": prompt}]},
            timeout=90)
        if resp.status_code != 200:
            return jsonify({"ok": False, "error": f"OpenAI error {resp.status_code}: {resp.text[:200]}"}), 502
        content = ((resp.json().get("choices") or [{}])[0].get("message", {}) or {}).get("content", "") or ""
        m = re.search(r"\{.*\}", content, re.DOTALL)
        parsed = {}
        if m:
            try: parsed = json.loads(m.group(0))
            except Exception: parsed = {}
        # Support both new {contacts:[...]} and legacy flat shape
        raw_contacts = parsed.get("contacts") if isinstance(parsed.get("contacts"), list) else None
        if raw_contacts is None:
            raw_contacts = [parsed] if any(parsed.get(k) for k in ("name","role","phone","email")) else []
        contacts = []
        for c in raw_contacts[:3]:
            cc = {"name":  str(c.get("name")  or "").strip()[:CONTACT_LIMITS["name"]],
                  "role":  str(c.get("role")  or "").strip()[:CONTACT_LIMITS["role"]],
                  "phone": str(c.get("phone") or "").strip()[:CONTACT_LIMITS["cphone"]],
                  "email": str(c.get("email") or "").strip()[:CONTACT_LIMITS["cemail"]]}
            if any(cc.values()): contacts.append(cc)
        if not contacts:
            return jsonify({"ok": True, "found": False, "contacts": [],
                            "note": "The AI couldn't find a verifiable contact for this charity.",
                            "name":"","role":"","phone":"","email":""})
        # Top contact is stored in the row's contact fields
        out = contacts[0]
        if reg:
            existing = db_query("SELECT phone,email,website,contact_name,contact_role,contact_phone,contact_email FROM phone_overrides WHERE reg_number=?", (reg,))
            e0 = existing[0] if existing else ("","","","","","","")
            def _g(i): return (e0[i] if len(e0)>i else "") or ""
            cur = {"phone":_g(0),"email":_g(1),"website":_g(2),"name":_g(3),"role":_g(4),"cphone":_g(5),"cemail":_g(6)}
            if out["name"]:  cur["name"]   = out["name"]
            if out["role"]:  cur["role"]   = out["role"]
            if out["phone"]: cur["cphone"] = out["phone"]
            if out["email"]: cur["cemail"] = out["email"]
            ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
            contacts_json = json.dumps(contacts)
            db_exec("""INSERT OR REPLACE INTO phone_overrides
                       (reg_number,phone,email,website,contact_name,contact_role,contact_phone,contact_email,contacts_json,updated_by,updated_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                    (reg, cur["phone"], cur["email"], cur["website"], cur["name"], cur["role"], cur["cphone"], cur["cemail"], contacts_json, caller, ts))
            _contact_overrides[reg] = {k:v for k,v in cur.items() if v}
            _contact_overrides[reg]["contacts"] = contacts
            try:
                found = mx_find_by_org_number(reg)
                if found and found.get("key"):
                    lines = ["🤖 AI-suggested contacts (most senior first):"]
                    for i,c in enumerate(contacts,1):
                        seg = f"{i}. {c['name'] or '(name not found)'}" + (f" — {c['role']}" if c['role'] else "")
                        if c["phone"]: seg += f"  ☎ {c['phone']}"
                        if c["email"]: seg += f"  ✉ {c['email']}"
                        lines.append(seg)
                    lines.append("(verify before use)")
                    mx_create_note(found["key"], "  |  ".join(lines), caller, timestamp=ts)
            except Exception as e:
                print(f"  find_contact→mx note error: {e}")
        return jsonify({"ok": True, "found": True, "contacts": contacts, **out})
    except Exception as e:
        return jsonify({"ok": False, "error": f"AI lookup failed: {str(e)[:200]}"}), 502

@app.route("/api/contact", methods=["POST"])
def contact_override():
    """Save a manual phone/email/website override → Turso + Maximizer (if entry exists)."""
    data = request.json or {}
    return _save_contact(
        reg=str(data.get("reg_number","")).strip(),
        field=str(data.get("field","")).strip().lower(),
        val=str(data.get("value","")).strip(),
        caller=str(data.get("caller","")).strip() or "Unknown",
    )

# ── Call log ──────────────────────────────────────────────────────────────────
@app.route("/api/call", methods=["POST"])
def save_call():
    """Save a completed call, log notes as a comment, store any follow-up,
    then run a full Maximizer sync (create/update + push notes & call)."""
    data = request.json or {}
    reg     = str(data.get("reg_number","")).strip()
    page    = str(data.get("page","")).strip()
    phone   = str(data.get("phone","")).strip()
    outcome = str(data.get("outcome","")).strip()[:40]
    notes   = str(data.get("notes","")).strip()[:800]
    caller  = str(data.get("caller","")).strip() or "Unknown"
    status  = str(data.get("status","")).strip()
    fu_at   = str(data.get("follow_up_at","")).strip()   # "YYYY-MM-DD HH:MM", entered in display tz
    if fu_at:
        fu_at = display_to_utc_str(fu_at, fmt="%Y-%m-%d %H:%M")  # store as UTC, consistent with everything else
    retry_at_in = str(data.get("retry_at","")).strip()   # optional custom retry time
    name    = str(data.get("name","")).strip()
    try: duration = max(0, int(data.get("duration_sec", 0) or 0))
    except: duration = 0
    if not reg or not outcome:
        return jsonify({"ok": False, "error": "Missing reg_number or outcome"}), 400
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    # Flag: should we try to fetch duration from RC call log?
    fetch_rc_duration = (duration == 0 and phone and _rc_configured())

    # Retry cooldown: for "didn't get through" outcomes, work out when this
    # charity becomes eligible to be called again — the caller's own custom time
    # if they set one, otherwise the default cooldown from now.
    retry_at = ""
    if outcome in RETRY_OUTCOMES:
        if retry_at_in:
            retry_at = retry_at_in if len(retry_at_in) > 10 else retry_at_in + " 09:00"
        else:
            retry_at = (datetime.utcnow() + timedelta(hours=DEFAULT_RETRY_HOURS)).strftime("%Y-%m-%d %H:%M:%S")
        print(f"  [save_call] reg={reg} outcome={outcome!r} server_now_utc={ts!r} "
              f"retry_at_from_client={retry_at_in!r} retry_at_stored={retry_at!r}")

    # 1) Log the call (synced=0 — the sync below will push it)
    db_exec("""INSERT INTO call_log
        (reg_number,page,phone_used,outcome,notes,duration_sec,caller,timestamp,synced_to_maximizer,retry_at)
        VALUES(?,?,?,?,?,?,?,?,0,?)""",
        (reg, page, phone, outcome, notes, duration, caller, ts, retry_at or None))

    # 2) Capture the call notes as a dashboard comment (so it shows in comment history
    #    AND gets pushed to Maximizer as a Note by the sync below)
    if notes:
        db_exec("INSERT INTO comment_history(reg_number,page,text,caller,timestamp,synced_to_maximizer) VALUES(?,?,?,?,?,0)",
                (reg, page, notes, caller, ts))

    # 3) Store a follow-up if one was scheduled
    if fu_at:
        db_exec("""INSERT INTO follow_ups(reg_number,name,page,follow_up_at,caller,notes,created_at,done)
                   VALUES(?,?,?,?,?,?,?,0)""",
                (reg, name, page, fu_at, caller, notes, ts))

    # 4) Mark called
    key = f"{page}|{reg}"
    _called_log[key] = {"reg_number": reg, "page": page, "name": name,
                        "called_by": caller, "timestamp": ts}
    _called_log_changed()
    db_exec("INSERT OR REPLACE INTO called_log(key,reg_number,page,name,called_by,timestamp,data) VALUES(?,?,?,?,?,?,?)",
            (key, reg, page, name, caller, ts, "{}"))
    # Mark this charity completed in the active calling batch (if it's in one)
    db_exec("UPDATE calling_batch SET completed=1 WHERE active=1 AND reg_number=?", (reg,))

    # 5) Full Maximizer sync — create/update entry + push the comment & call note
    synced = 0; sync_error = ""
    try:
        charity = dict(data.get("charity") or {})
        charity["reg_number"] = reg
        charity["_called"] = True
        charity["_caller"] = caller
        charity["_status"] = status
        do_sync_one(reg, charity, caller, page)
        synced = 1
    except Exception as e:
        sync_error = str(e)[:200]
        print(f"  call→full sync error: {e}")

    # 6) If duration wasn't captured in browser (RC desktop app calling),
    #    fetch the real duration from RC call log in a background thread
    if fetch_rc_duration:
        def _bg_duration(phone_n, reg_n, page_n, ts_n):
            rc_dur, err = _rc_fetch_call_duration(phone_n, max_wait=20)
            if rc_dur and rc_dur > 0:
                db_exec("UPDATE call_log SET duration_sec=? WHERE reg_number=? AND page=? AND timestamp=?",
                        (rc_dur, reg_n, page_n, ts_n))
                print(f"  RC duration fetched: {rc_dur}s for {reg_n}")
            else:
                print(f"  RC duration fetch failed: {err}")
        threading.Thread(target=_bg_duration, args=(phone, reg, page, ts), daemon=True).start()

    # 7) Meeting booked -> email the team (background; never blocks or breaks saving the call)
    _start_notify_rules(reg, caller, stage=status, outcome=outcome)

    return jsonify({"ok": True, "synced_to_maximizer": synced, "sync_error": sync_error,
                    "rc_duration_pending": fetch_rc_duration})

# ── Meeting-booked notification email (v2.97: settings live in the app) ─────
# When a caller saves a call with the outcome "Meeting secured", email the team.
# An administrator edits the settings in Settings -> Notifications; they are kept in the
# notify_settings table (the SMTP key encrypted). Anything not saved there falls back to the
# environment variables (SMTP_*, MEETING_NOTIFY_TO) so the earlier setup keeps working.
# Read from the database on every use: the 2 gunicorn workers each keep their own in-memory
# copy of everything else, so a cached value could be stale in the other worker.
MEETING_NOTIFY_TO = os.environ.get("MEETING_NOTIFY_TO", "")

def _notify_saved():
    out = {}
    try:
        db_exec("CREATE TABLE IF NOT EXISTS notify_settings (key TEXT PRIMARY KEY, value TEXT)")
        for k, v in (db_query("SELECT key, value FROM notify_settings") or []):
            out[k] = "" if v is None else str(v)
    except Exception as e:
        print(f"[notify] could not read settings: {str(e)[:120]}")
    return out

def _notify_cfg():
    """Effective settings: saved in the app wins, otherwise the environment variables."""
    s = _notify_saved()
    def pick(key, env_value):
        return s[key] if key in s else env_value
    try:
        port = int(pick("smtp_port", SMTP_PORT) or 587)
    except Exception:
        port = 587
    sec = (pick("smtp_security", "") or "").lower()
    if sec not in ("starttls", "ssl", "none"):
        sec = "ssl" if port == 465 else "starttls"
    pw = _email_decrypt(s.get("smtp_pass_enc", "")) if s.get("smtp_pass_enc") else ""
    user = pick("smtp_user", SMTP_USER)
    # the server's own key is only used while the login and server are still the server's own
    env_pw = SMTP_PASS if (pick("smtp_user", SMTP_USER) == SMTP_USER and pick("smtp_host", SMTP_HOST) == SMTP_HOST) else ""
    return {
        "enabled": s.get("enabled", "1") != "0",
        "to": [a.strip() for a in str(pick("to", MEETING_NOTIFY_TO)).replace(";", ",").replace("\n", ",").split(",") if a.strip()],
        "host": pick("smtp_host", SMTP_HOST), "port": port, "security": sec,
        "user": user, "password": pw or env_pw,
        "from": pick("smtp_from", SMTP_FROM) or user,
        "from_name": pick("smtp_from_name", SMTP_FROM_NAME) or "9 Mountains",
        "key_source": "app" if pw else ("server" if env_pw else "none"),
    }

def _notify_ready(cfg):
    return bool(cfg["host"] and cfg["user"] and cfg["password"] and cfg["from"])

def _notify_send(cfg, to, subject, body, cc=None, html=None):
    """Send one email through the configured SMTP server. 'body' is the plain-text version; 'html' (optional)
    is the rich version. Cc addresses are added to the headers and the envelope."""
    to = [a for a in (to or []) if a]
    seen = {a.lower() for a in to}
    cc = [a for a in (cc or []) if a and a.lower() not in seen]
    msg = MIMEMultipart("alternative") if html else MIMEMultipart()
    msg["From"] = formataddr((cfg["from_name"], cfg["from"]))
    msg["To"] = ", ".join(to)
    if cc: msg["Cc"] = ", ".join(cc)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain", "utf-8"))
    if html: msg.attach(MIMEText(html, "html", "utf-8"))
    if cfg["security"] == "ssl":
        srv = smtplib.SMTP_SSL(cfg["host"], cfg["port"], timeout=30)
    else:
        srv = smtplib.SMTP(cfg["host"], cfg["port"], timeout=30)
        srv.ehlo()
        if cfg["security"] == "starttls":
            srv.starttls(); srv.ehlo()
    try:
        srv.login(cfg["user"], cfg["password"])
        srv.sendmail(cfg["from"], to + cc, msg.as_string())
    finally:
        try: srv.quit()
        except Exception: pass

def _meeting_charity_data(reg):
    """The charity's record from the active calling list (website, income, contacts, what/who/how)."""
    try:
        r = db_query("SELECT data FROM calling_batch WHERE reg_number=? AND active=1 LIMIT 1", (str(reg),))
        if r and r[0][0]:
            d = json.loads(r[0][0])
            return d if isinstance(d, dict) else {}
    except Exception as e:
        print(f"[meeting-notify] could not read calling-list record: {str(e)[:100]}")
    return {}

def _meeting_email_text(reg, name, caller, phone, notes, ts_utc, follow_up_at, charity=None):
    """Plain-text 'meeting secured' email in the team's usual layout. Returns (subject, body)."""
    c = _meeting_charity_data(reg)
    c.update({k: v for k, v in dict(charity or {}).items() if v not in ("", None, [], {})})
    ov = _contact_overrides.get(str(reg), {}) or {}
    who = name or c.get("name") or c.get("charity_name") or f"Charity {reg}"
    website = ov.get("website") or c.get("website") or ""
    main_email = ov.get("email") or c.get("email") or ""
    contacts = ov.get("contacts") or []
    if contacts:
        p = contacts[0]
        con_name, con_role, con_phone, con_email = p.get("name", ""), p.get("role", ""), p.get("phone", ""), p.get("email", "")
    else:
        con_name, con_role = ov.get("name", ""), ov.get("role", "")
        con_phone, con_email = ov.get("cphone", ""), ov.get("cemail", "")
    email = con_email or main_email
    tel = con_phone or phone or ov.get("phone") or c.get("phone") or ""
    fin = c.get("financials") or {}
    inc = c.get("total_income") or c.get("latest_income") or c.get("income") or fin.get("income") or ""
    income = _fmt_money(inc) if inc not in ("", None, 0, "0") else ""
    what = [("What they do", c.get("what") or fin.get("what") or ""),
            ("Who they help", c.get("who") or fin.get("who") or ""),
            ("How they work", c.get("how") or fin.get("how") or "")]
    when = utc_to_display_str(ts_utc) if ts_utc else ""
    fu = utc_to_display_str(follow_up_at) if follow_up_at else ""
    L = ["Hi all,", "", "Meeting secured.", "", "Please see the details below ahead of the meeting.", "",
         "Organisation Details:",
         f"* Organisation: {who}",
         f"* Charity Registration Number: {reg}"]
    if website:  L.append(f"* Website: {website}")
    if con_name: L.append(f"* Contact Name: {con_name}")
    if con_role: L.append(f"* Job Title / Role: {con_role}")
    if email:    L.append(f"* Contact Email: {email}")
    if tel:      L.append(f"* Contact Number: {tel}")
    if income:   L.append(f"* Annual Income: {income}")
    wl = [f"* {k}: {v}" for k, v in what if v]
    if wl:
        L += ["", "What the Organisation Does"] + wl
    L += ["", "Meeting Details",
          f"* Booked by: {caller}",
          f"* Call logged at: {when} ({get_display_tz_name()})"]
    if fu: L.append(f"* Follow-up / meeting due: {fu}")
    L += ["", "Meeting Brief:", notes or "(no call notes were entered)", "",
          "Best,", caller, "", "- Sent automatically by the 9 Mountains Prospect Generator"]
    return f"Meeting Secured - {who} · Reg {reg}", "\n".join(L)

MEETING_STAGE = "meeting secured"
MEETING_NOTIFY_DELAY = 45          # seconds to wait so call notes saved just after the stage change are included
MEETING_NOTIFY_WINDOW_DAYS = 14    # (kept for older code; each rule now has its own "don't repeat" days)

# ── Notification rules (v3.2): who gets which email, when, with what content ──
# A rule says: WHEN (a charity's Stage is set to X, or a call is saved with outcome Y), WHO (To / Cc),
# WHAT (subject + rich-text body with {{merge fields}}). Rules are edited in Settings -> Notifications
# (administrators only) and stored as JSON in the notify_settings table.
NOTIFY_MERGE_FIELDS = [
    ("charity_name", "Charity name"), ("reg_number", "Charity registration number"), ("website", "Website"),
    ("contact_name", "Contact name"), ("contact_role", "Contact job title / role"), ("contact_email", "Contact email"),
    ("contact_number", "Contact number"), ("annual_income", "Annual income"), ("what_they_do", "What they do"),
    ("who_they_help", "Who they help"), ("how_they_work", "How they work"), ("caller", "Caller / booked by"),
    ("call_time", "Call logged at"), ("follow_up", "Follow-up / meeting due"), ("call_notes", "Call notes"),
    ("stage", "Stage"), ("outcome", "Call outcome")]
_NT_PH = re.compile(r"\{\{\s*([a-z_]+)\s*\}\}")

NOTIFY_DEFAULT_SUBJECT = "Meeting Secured - {{charity_name}} · Reg {{reg_number}}"
NOTIFY_DEFAULT_BODY = (
    "<p>Hi all,</p><p>Meeting secured.</p><p>Please see the details below ahead of the meeting.</p>"
    "<p><b>Organisation Details:</b></p><ul>"
    "<li>Organisation: {{charity_name}}</li><li>Charity Registration Number: {{reg_number}}</li>"
    "<li>Website: {{website}}</li><li>Contact Name: {{contact_name}}</li><li>Job Title / Role: {{contact_role}}</li>"
    "<li>Contact Email: {{contact_email}}</li><li>Contact Number: {{contact_number}}</li>"
    "<li>Annual Income: {{annual_income}}</li></ul>"
    "<p><b>What the Organisation Does</b></p><ul>"
    "<li>What they do: {{what_they_do}}</li><li>Who they help: {{who_they_help}}</li>"
    "<li>How they work: {{how_they_work}}</li></ul>"
    "<p><b>Meeting Details</b></p><ul>"
    "<li>Booked by: {{caller}}</li><li>Call logged at: {{call_time}}</li>"
    "<li>Follow-up / meeting due: {{follow_up}}</li></ul>"
    "<p><b>Meeting Brief:</b></p><p>{{call_notes}}</p>"
    "<p>Best,<br>{{caller}}</p>"
    '<p><span style="color:#888888">- Sent automatically by the 9 Mountains Prospect Generator</span></p>')

def _notify_default_rule(to=""):
    return {"id": "meeting-secured", "name": "Meeting secured", "enabled": True,
            "stage": "Meeting secured", "outcome": "Meeting secured", "to": to, "cc": "",
            "subject": NOTIFY_DEFAULT_SUBJECT, "body": NOTIFY_DEFAULT_BODY, "once_days": 14, "maximizer_note": True}

# -- tiny allow-list HTML sanitiser (the body is rich text typed by an admin and sent as email) --
from html.parser import HTMLParser as _HTMLParser
import html as _html_mod

class _NtSanitizer(_HTMLParser):
    ALLOWED = {"p", "div", "br", "b", "strong", "i", "em", "u", "s", "span", "ul", "ol", "li", "a", "h3", "font", "hr"}
    VOID = {"br", "hr"}
    _COLOR = re.compile(r"^(#[0-9a-fA-F]{3,8}|rgba?\([0-9 ,.%]+\)|[a-zA-Z]{3,20})$")
    _STYLE_OK = {"color": _COLOR, "background-color": _COLOR,
                 "font-weight": re.compile(r"^(bold|normal|[1-9]00)$"),
                 "font-style": re.compile(r"^(italic|normal)$"),
                 "text-decoration": re.compile(r"^(underline|line-through|none)( (underline|line-through))*$"),
                 "text-align": re.compile(r"^(left|right|center)$")}
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.out = []; self._skip = 0; self._open = []
    def _style(self, v):
        keep = []
        for part in str(v or "").split(";"):
            if ":" not in part: continue
            k, val = part.split(":", 1)
            k = k.strip().lower(); val = val.strip()
            if k == "text-decoration-line": k = "text-decoration"      # what Chrome writes; email clients know the short form
            rx = self._STYLE_OK.get(k)
            if rx and rx.match(val): keep.append(f"{k}:{val}")
        return "; ".join(keep)
    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self._skip += 1; return
        if self._skip or tag not in self.ALLOWED: return
        a = dict(attrs); out = ""
        if tag == "a":
            href = str(a.get("href") or "").strip()
            if re.match(r"^(https?://|mailto:)", href, re.I):
                out += ' href="' + _html_mod.escape(href, quote=True) + '"'
        if tag == "font":
            col = str(a.get("color") or "").strip()
            if self._COLOR.match(col): out += ' color="' + col + '"'
        st = self._style(a.get("style")) if tag in ("p", "div", "span", "li", "ul", "ol", "a", "h3", "font", "b", "strong", "i", "em", "u") else ""
        if st: out += ' style="' + _html_mod.escape(st, quote=True) + '"'
        self.out.append(f"<{tag}{out}>")
        if tag not in self.VOID: self._open.append(tag)
    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in self.VOID and tag in self.ALLOWED and not self._skip:
            self.handle_endtag(tag)
    def handle_endtag(self, tag):
        if tag in ("script", "style"):
            self._skip = max(0, self._skip - 1); return
        if self._skip or tag not in self.ALLOWED or tag in self.VOID: return
        if tag in self._open:
            while self._open:
                t = self._open.pop(); self.out.append(f"</{t}>")
                if t == tag: break
    def handle_data(self, data):
        if not self._skip: self.out.append(_html_mod.escape(data, quote=False))
    def result(self):
        while self._open: self.out.append(f"</{self._open.pop()}>")
        return "".join(self.out)

def _notify_sanitize_html(raw):
    p = _NtSanitizer()
    try:
        p.feed(str(raw or "")); p.close()
    except Exception:
        return ""
    return p.result()

def _notify_html_to_text(html_s):
    t = re.sub(r"(?i)<br\s*/?>", "\n", html_s)
    t = re.sub(r"(?i)<li\b[^>]*>", "* ", t)
    t = re.sub(r"(?i)</p>", "\n\n", t)
    t = re.sub(r"(?i)</(div|li|ul|ol|h3)>", "\n", t)
    t = re.sub(r"<[^>]+>", "", t)
    t = _html_mod.unescape(t)
    t = re.sub(r"\n{3,}", "\n\n", t)
    return t.strip()

def _notify_render_rule(rule, fields):
    """(subject, html, text) for a rule and a dict of merge-field values. A line (paragraph or list item) whose
    merge fields are ALL empty is left out, so a missing website/contact doesn't leave an empty 'Website:' line."""
    body = _notify_sanitize_html(rule.get("body") or "")
    def drop_empty(m):
        phs = _NT_PH.findall(m.group(3))
        if phs and all(not str(fields.get(p, "")).strip() for p in phs):
            return ""
        return m.group(0)
    body = re.sub(r"<(li|p|div)(\b[^>]*)>(.*?)</\1>", drop_empty, body, flags=re.S)
    def fill(m):
        v = str(fields.get(m.group(1), ""))
        return _html_mod.escape(v, quote=False).replace("\r\n", "\n").replace("\n", "<br>")
    body = _NT_PH.sub(fill, body)
    body = re.sub(r"(?is)<p\b[^>]*>\s*<(b|strong)\b[^>]*>[^<]*</\1>\s*</p>\s*(?=<(ul|ol)\b[^>]*>\s*</\2>)", "", body)
    body = re.sub(r"(?is)<(ul|ol)\b[^>]*>\s*</\1>", "", body)
    subject = _NT_PH.sub(lambda m: re.sub(r"\s+", " ", str(fields.get(m.group(1), ""))).strip(), str(rule.get("subject") or ""))
    subject = (subject or "Notification").strip()[:250]
    html_full = ('<div style="font-family:Segoe UI,Arial,sans-serif;font-size:14px;color:#222222;line-height:1.45">'
                 + body + "</div>")
    return subject, html_full, _notify_html_to_text(body)

def _notify_sample_fields():
    return {"charity_name": "EXAMPLE CHARITY (sample)", "reg_number": "1234567", "website": "www.example.org",
            "contact_name": "Alex Example", "contact_role": "Fundraising Manager", "contact_email": "alex@example.org",
            "contact_number": "07000 000000", "annual_income": "£1.7m",
            "what_they_do": "Education/training", "who_they_help": "Children/young people", "how_they_work": "Provides services",
            "caller": "Muhanna", "call_time": datetime.utcnow().strftime("%Y-%m-%d %H:%M") + f" ({get_display_tz_name()})",
            "follow_up": "", "call_notes": "This is a sample call note. Nothing was booked and no data was changed.",
            "stage": "Meeting secured", "outcome": "Connected"}

def _notify_field_values(reg, ts=None, caller_hint="", prefer_outcome=""):
    """Merge-field values for a charity, from its stored call and contact records."""
    reg = str(reg)
    base = "SELECT phone_used, notes, caller, timestamp, outcome FROM call_log WHERE reg_number=?"
    row = None
    if ts:
        r = db_query(base + " AND timestamp=? LIMIT 1", (reg, ts)); row = r[0] if r else None
    if not row and prefer_outcome:
        r = db_query(base + " AND outcome=? ORDER BY timestamp DESC LIMIT 1", (reg, prefer_outcome)); row = r[0] if r else None
    if not row:
        r = db_query(base + " ORDER BY timestamp DESC LIMIT 1", (reg,)); row = r[0] if r else None
    if row:
        phone, notes, caller, call_ts, outcome = row
    else:
        phone, notes, caller, call_ts, outcome = "", "", "", datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"), ""
    nm = db_query("SELECT name FROM called_log WHERE reg_number=? AND name<>'' LIMIT 1", (reg,))
    fu = db_query("SELECT follow_up_at FROM follow_ups WHERE reg_number=? AND created_at=? LIMIT 1", (reg, call_ts)) if row else []
    stg = db_query("SELECT status FROM statuses WHERE key LIKE ? LIMIT 1", (f"%|{reg}",))
    c = _meeting_charity_data(reg)
    ov = _contact_overrides.get(reg, {}) or {}
    contacts = ov.get("contacts") or []
    if contacts:
        p = contacts[0]
        con_name, con_role, con_phone, con_email = p.get("name", ""), p.get("role", ""), p.get("phone", ""), p.get("email", "")
    else:
        con_name, con_role, con_phone, con_email = ov.get("name", ""), ov.get("role", ""), ov.get("cphone", ""), ov.get("cemail", "")
    fin = c.get("financials") or {}
    inc = c.get("total_income") or c.get("latest_income") or c.get("income") or fin.get("income") or ""
    return {
        "charity_name": (nm[0][0] if nm else "") or c.get("name") or c.get("charity_name") or f"Charity {reg}",
        "reg_number": reg,
        "website": ov.get("website") or c.get("website") or "",
        "contact_name": con_name, "contact_role": con_role,
        "contact_email": con_email or ov.get("email") or c.get("email") or "",
        "contact_number": con_phone or phone or ov.get("phone") or c.get("phone") or "",
        "annual_income": _fmt_money(inc) if inc not in ("", None, 0, "0") else "",
        "what_they_do": c.get("what") or fin.get("what") or "",
        "who_they_help": c.get("who") or fin.get("who") or "",
        "how_they_work": c.get("how") or fin.get("how") or "",
        "caller": caller or caller_hint or "Unknown",
        "call_time": (utc_to_display_str(call_ts) + f" ({get_display_tz_name()})") if call_ts else "",
        "follow_up": utc_to_display_str(fu[0][0]) if (fu and fu[0][0]) else "",
        "call_notes": notes or "",
        "stage": (stg[0][0] if stg else "") or "", "outcome": outcome or ""}

def _notify_clean_rule(r):
    """Validate/normalise one rule from the settings page. Returns (rule, error)."""
    if not isinstance(r, dict): return None, "Invalid rule."
    name = str(r.get("name", "")).strip()[:80] or "Untitled rule"
    to, bad = _notify_clean_recipients(r.get("to", ""))
    if bad: return None, f"Rule “{name}”: '{bad[:80]}' in To doesn't look like an email address."
    cc, bad = _notify_clean_recipients(r.get("cc", ""))
    if bad: return None, f"Rule “{name}”: '{bad[:80]}' in Cc doesn't look like an email address."
    stage = str(r.get("stage", "")).strip()[:60]; outcome = str(r.get("outcome", "")).strip()[:60]
    enabled = bool(r.get("enabled", True))
    if enabled and not (stage or outcome):
        return None, f"Rule “{name}”: choose when it should be sent (a Stage and/or a call outcome)."
    if enabled and not to:
        return None, f"Rule “{name}”: add at least one address in To."
    try: once = max(0, min(365, int(r.get("once_days", 14))))
    except Exception: once = 14
    body = _notify_sanitize_html(r.get("body", ""))[:30000]
    if enabled and not _notify_html_to_text(body):
        return None, f"Rule “{name}”: the email body is empty."
    rid = re.sub(r"[^a-zA-Z0-9_-]", "", str(r.get("id", "")))[:40] or ("r" + _secrets.token_hex(4))
    return {"id": rid, "name": name, "enabled": enabled, "stage": stage, "outcome": outcome,
            "to": ", ".join(to), "cc": ", ".join(cc), "subject": str(r.get("subject", "")).strip()[:250] or NOTIFY_DEFAULT_SUBJECT,
            "body": body, "once_days": once,
            "maximizer_note": bool(r.get("maximizer_note", r.get("id") == "meeting-secured"))}, ""

def _notify_rules():
    raw = _notify_saved().get("rules", "")
    if raw:
        try:
            rules = json.loads(raw)
            if isinstance(rules, list): return [x for x in rules if isinstance(x, dict)]
        except Exception:
            pass
    return [_notify_default_rule(", ".join(_notify_cfg()["to"]))]

def _notify_rule_matches(rule, stage, outcome):
    rs = str(rule.get("stage") or "").strip().lower(); ro = str(rule.get("outcome") or "").strip().lower()
    return bool((rs and rs == str(stage or "").strip().lower()) or (ro and ro == str(outcome or "").strip().lower()))

def _notify_rules_run(reg, caller_hint="", stage="", outcome=""):
    """Background: find the rules this event matches, wait a little (so call notes saved straight after are
    included), then send each rule's email - at most once per charity per the rule's 'don't repeat' period."""
    reg = str(reg)
    try:
        cfg = _notify_cfg()
        if not cfg["enabled"]: return
        matched = [r["id"] for r in _notify_rules() if r.get("enabled") and _notify_rule_matches(r, stage, outcome)]
        if not matched: return
        time.sleep(MEETING_NOTIFY_DELAY)
        rules = {r.get("id"): r for r in _notify_rules()}
        if not _notify_ready(cfg):
            print("[notify] email server not fully set up - no email sent"); return
        db_exec("CREATE TABLE IF NOT EXISTS notify_sent (rule_id TEXT, reg_number TEXT, sent_at TEXT, PRIMARY KEY(rule_id, reg_number))")
        db_exec("CREATE TABLE IF NOT EXISTS meeting_notified (reg_number TEXT PRIMARY KEY, sent_at TEXT)")
        for rid in matched:
            rule = rules.get(rid)
            if not rule or not rule.get("enabled"): continue
            to, _b = _notify_clean_recipients(rule.get("to", "")); cc, _b = _notify_clean_recipients(rule.get("cc", ""))
            if not to:
                print(f"[notify] rule '{rule.get('name')}': no recipients - skipped"); continue
            days = int(rule.get("once_days", 14) or 0)
            if days > 0:
                last = db_query("SELECT sent_at FROM notify_sent WHERE rule_id=? AND reg_number=?", (rid, reg))
                if not last and rid == "meeting-secured":
                    last = db_query("SELECT sent_at FROM meeting_notified WHERE reg_number=?", (reg,))   # sent before rules existed
                if last and last[0][0]:
                    try: age = datetime.utcnow() - datetime.strptime(str(last[0][0])[:19], "%Y-%m-%d %H:%M:%S")
                    except Exception: age = None
                    if age is not None and age < timedelta(days=days):
                        print(f"[notify] rule '{rule.get('name')}' {reg}: already sent {age.days}d ago - skipped"); continue
            db_exec("INSERT OR REPLACE INTO notify_sent(rule_id, reg_number, sent_at) VALUES(?,?,?)",
                    (rid, reg, datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")))
            try:
                fields = _notify_field_values(reg, None, caller_hint, str(rule.get("outcome") or ""))
                subject, html_s, text_s = _notify_render_rule(rule, fields)
                _notify_send(cfg, to, subject, text_s, cc=cc, html=html_s)
            except Exception as e:
                db_exec("DELETE FROM notify_sent WHERE rule_id=? AND reg_number=?", (rid, reg))   # allow a retry
                print(f"[notify] FAILED rule '{rule.get('name')}' for {reg}: {str(e)[:200]}"); continue
            print(f"[notify] rule '{rule.get('name')}' sent for {reg} to {len(to)} To + {len(cc)} Cc")
            if rule.get("maximizer_note", rid == "meeting-secured"):
                print(f"[notify] Maximizer note for {reg}: " + _notify_log_to_maximizer(reg, fields.get("caller", caller_hint), to, cc, subject, text_s))
    except Exception as e:
        print(f"[notify] FAILED for {reg}: {str(e)[:200]}")

def _notify_log_to_maximizer(reg, caller, to, cc, subject, text_body):
    """After a rule's email has been sent: make sure the charity exists in Maximizer (create the address-book entry
    if it is missing) and add a Note recording the email. Never raises; returns a short status for the log."""
    reg = str(reg)
    try:
        found = mx_find_by_org_number(reg)
        key = (found or {}).get("key", "")
        created = False
        if not key:
            c = dict(_meeting_charity_data(reg)); c["reg_number"] = reg
            if not c.get("name"):
                nm = db_query("SELECT name FROM called_log WHERE reg_number=? AND name<>'' LIMIT 1", (reg,))
                if nm: c["name"] = nm[0][0]
            do_sync_one(reg, c, caller or "", "calling")          # creates the entry (and pushes pending call notes)
            found = mx_find_by_org_number(reg)
            key = (found or {}).get("key", ""); created = bool(key)
        if not key:
            return "charity not in Maximizer and could not be created"
        ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        log = "✉️ Notification email sent\nTo: " + ", ".join(to)
        if cc: log += "\nCc: " + ", ".join(cc)
        log += f"\nSubject: {subject}\n\n{text_body}"
        resp = mx_create_note(key, log, caller or "", timestamp=ts)
        ok = bool(resp and resp.get("Code") == 0)
        db_exec("INSERT INTO comment_history(reg_number,page,text,caller,timestamp,synced_to_maximizer) VALUES(?,?,?,?,?,?)",
                (reg, "calling", log, caller or "", ts, 1 if ok else 0))
        return ("created the Maximizer entry and " if created else "") + ("added the note" if ok else "note was not accepted by Maximizer (kept in dashboard history)")
    except Exception as e:
        return f"Maximizer step failed: {str(e)[:160]}"

def _start_notify_rules(reg, caller_hint="", stage="", outcome=""):
    threading.Thread(target=_notify_rules_run, args=(reg, caller_hint, stage, outcome), daemon=True).start()

@app.route("/api/admin/notify_rules", methods=["GET"])
def api_notify_rules_get():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only."}), 403
    return jsonify({"ok": True, "rules": _notify_rules(), "saved": "rules" in _notify_saved(),
                    "fields": [{"key": k, "label": l} for k, l in NOTIFY_MERGE_FIELDS],
                    "stages": [o.get("value", "") for o in get_dropdown_options("stage") if o.get("value")],
                    "outcomes": [o.get("value", "") for o in get_dropdown_options("outcome") if o.get("value")],
                    "default_subject": NOTIFY_DEFAULT_SUBJECT, "default_body": NOTIFY_DEFAULT_BODY})

@app.route("/api/admin/notify_rules", methods=["POST"])
def api_notify_rules_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only."}), 403
    raw = (request.json or {}).get("rules")
    if not isinstance(raw, list) or len(raw) > 30:
        return jsonify({"ok": False, "error": "Send between 0 and 30 rules."}), 400
    clean, seen = [], set()
    for r in raw:
        rule, err = _notify_clean_rule(r)
        if err: return jsonify({"ok": False, "error": err}), 400
        while rule["id"] in seen: rule["id"] = "r" + _secrets.token_hex(4)
        seen.add(rule["id"]); clean.append(rule)
    _notify_saved()   # makes sure the table exists
    db_exec("INSERT OR REPLACE INTO notify_settings(key,value) VALUES(?,?)", ("rules", json.dumps(clean)))
    print(f"[notify] {len(clean)} rule(s) saved by {current_user()}")
    return jsonify({"ok": True, "rules": clean})

@app.route("/api/admin/notify_preview", methods=["POST"])
def api_notify_preview():
    """Admin test of a rule's email. Sends ONLY to the address(es) typed in - never the rule's To/Cc, and the
    once-per-charity record is not touched. With a charity (reg) it uses that charity's real call data, otherwise sample data.
    A 'rule' in the request is used as-is (so unsaved edits can be tested); otherwise the saved rule is used."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only."}), 403
    d = request.json or {}
    to, bad = _notify_clean_recipients(d.get("to", ""))
    if bad:
        return jsonify({"ok": False, "error": f"'{bad[:80]}' doesn't look like an email address."}), 400
    if not to:
        return jsonify({"ok": False, "error": "Type the address to send the test to."}), 400
    cfg = _notify_cfg()
    if not _notify_ready(cfg):
        return jsonify({"ok": False, "error": "The email server isn't fully set up (Settings → Notifications → Email server)."}), 400
    rule = None
    if isinstance(d.get("rule"), dict):
        probe = dict(d["rule"]); probe["enabled"] = False
        rule, err = _notify_clean_rule(probe)
        if err: return jsonify({"ok": False, "error": err}), 400
    if rule is None:
        rules = _notify_rules(); rid = str(d.get("rule_id", "")).strip()
        rule = next((r for r in rules if r.get("id") == rid), None) if rid else None
        if rule is None:
            rule = next((r for r in rules if r.get("enabled") and _notify_rule_matches(r, MEETING_STAGE, "Meeting secured")), None) \
                   or (rules[0] if rules else _notify_default_rule())
    reg = str(d.get("reg", "")).strip(); ts = str(d.get("timestamp", "")).strip()
    if reg:
        if not db_query("SELECT 1 FROM call_log WHERE reg_number=? LIMIT 1", (reg,)):
            return jsonify({"ok": False, "error": "No calls found for that charity."}), 404
        fields = _notify_field_values(reg, ts or None, "", str(rule.get("outcome") or ""))
        note = "built from a real call logged earlier"
    else:
        fields = _notify_sample_fields(); note = "sample data"
    subject, html_s, text_s = _notify_render_rule(rule, fields)
    banner = f"*** TEST - {note}. Sent only to you; the team was NOT emailed. ***"
    try:
        _notify_send(cfg, to, "TEST - " + subject, banner + "\n\n" + text_s,
                     html='<p style="background:#fff3cd;border:1px solid #e0c36a;padding:6px 10px;font:12px Arial">'
                          + _html_mod.escape(banner, quote=False) + "</p>" + html_s)
    except Exception as e:
        return jsonify({"ok": False, "error": f"Send failed: {str(e)[:300]}"}), 400
    return jsonify({"ok": True, "message": f"Test email sent to {', '.join(to)}."})

def _notify_clean_recipients(raw):
    """Split on commas / semicolons / new lines; returns (clean list, first bad entry or '')."""
    import re as _re
    good, seen = [], set()
    for a in _re.split(r"[,;\n\r]+", str(raw or "")):
        a = a.strip()
        if not a: continue
        if not _re.match(r"^[^@\s,;<>]+@[^@\s,;<>]+\.[^@\s,;<>]+$", a):
            return good, a
        if a.lower() not in seen:
            seen.add(a.lower()); good.append(a)
    return good, ""

@app.route("/api/admin/notify_settings", methods=["GET"])
def api_notify_settings_get():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only."}), 403
    c = _notify_cfg()
    st = _email_crypto_status()
    return jsonify({"ok": True, "settings": {
        "enabled": c["enabled"], "to": ", ".join(c["to"]),
        "smtp_host": c["host"], "smtp_port": c["port"], "smtp_security": c["security"],
        "smtp_user": c["user"], "smtp_from": c["from"], "smtp_from_name": c["from_name"],
        "has_password": c["key_source"] != "none", "key_source": c["key_source"],
        "encryption_available": st["ok"], "encryption_detail": st["detail"]}})

@app.route("/api/admin/notify_settings", methods=["POST"])
def api_notify_settings_save():
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only."}), 403
    d = request.json or {}
    to, bad = _notify_clean_recipients(d.get("to", ""))
    if bad:
        return jsonify({"ok": False, "error": f"'{bad[:80]}' doesn't look like an email address."}), 400
    host = str(d.get("smtp_host", "")).strip()[:200]
    user = str(d.get("smtp_user", "")).strip()[:200]
    frm = str(d.get("smtp_from", "")).strip()[:200]
    if frm and "@" not in frm:
        return jsonify({"ok": False, "error": "The sender address doesn't look like an email address."}), 400
    try:
        port = max(1, min(65535, int(d.get("smtp_port") or 587)))
    except Exception:
        return jsonify({"ok": False, "error": "The port must be a number (for example 587)."}), 400
    sec = str(d.get("smtp_security", "starttls")).lower()
    if sec not in ("starttls", "ssl", "none"):
        sec = "starttls"
    pw = str(d.get("password", "")).strip()
    if pw:
        st = _email_crypto_status()
        if not st["ok"]:
            return jsonify({"ok": False, "error": "Can't store the key securely yet.",
                            "detail": st["detail"]}), 400
    _notify_saved()   # makes sure the table exists
    rows = {"enabled": "1" if d.get("enabled", True) else "0", "to": ", ".join(to),
            "smtp_host": host, "smtp_port": str(port), "smtp_security": sec,
            "smtp_user": user, "smtp_from": frm,
            "smtp_from_name": str(d.get("smtp_from_name", "")).strip()[:80]}
    if "to" not in d:
        rows.pop("to", None)      # recipients now live in the rules; don't wipe them when only the server settings are saved
    if pw:
        rows["smtp_pass_enc"] = _email_encrypt(pw)
        if not rows["smtp_pass_enc"]:
            return jsonify({"ok": False, "error": "Could not encrypt the key - nothing was saved."}), 400
    elif str(d.get("clear_password", "")) == "1":
        rows["smtp_pass_enc"] = ""
    for k, v in rows.items():
        db_exec("INSERT OR REPLACE INTO notify_settings(key,value) VALUES(?,?)", (k, v))
    print(f"[notify] settings saved by {current_user()} ({len(to)} recipient(s))")
    return jsonify({"ok": True})

@app.route("/api/admin/notify_test", methods=["POST"])
def api_notify_test():
    """Sends one clearly-marked test email using the SAVED settings (save first)."""
    if not current_user():
        return jsonify({"ok": False, "error": "Not signed in"}), 401
    if not current_user_is_admin():
        return jsonify({"ok": False, "error": "Administrators only."}), 403
    c = _notify_cfg()
    only, bad = _notify_clean_recipients((request.json or {}).get("to", ""))
    if bad:
        return jsonify({"ok": False, "error": f"'{bad[:80]}' doesn't look like an email address."}), 400
    to = only or c["to"]
    if not to:
        return jsonify({"ok": False, "error": "Add at least one recipient and Save first."}), 400
    if not _notify_ready(c):
        return jsonify({"ok": False, "error": "Fill in the server, login, key and sender address, then Save first."}), 400
    try:
        _sub, _body = _meeting_email_text(
            "1234567", "EXAMPLE CHARITY (sample)", current_user(), "07000 000000",
            "This is a sample call note. Nothing was booked and no data was changed.",
            datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"), "",
            {"website": "www.example.org", "email": "contact@example.org", "latest_income": 1700000,
             "what": "Education/training", "who": "Children/young people"})
        _notify_send(c, to, "TEST - " + _sub,
                     "*** TEST EMAIL - sample data, nothing was booked ***\n\n" + _body)
    except Exception as e:
        m = str(e)[:300]
        hint = ""
        low = m.lower()
        if "535" in m or "authentication" in low:
            hint = "The server rejected the login or key. Paste the SMTP key again as plain text (no spaces) and Save."
        elif "timed out" in low or "unreachable" in low or "refused" in low:
            hint = "Could not reach the server. Check the server name and port (Brevo: smtp-relay.brevo.com, 587, STARTTLS)."
        elif "sender" in low or "not verified" in low or "not valid" in low:
            hint = "The sender address may not be verified with your email provider."
        return jsonify({"ok": False, "error": f"Send failed: {m}", "hint": hint}), 400
    return jsonify({"ok": True, "message": f"Test email sent to {', '.join(to)}."})

# ── Retry cooldown for "didn't get through" outcomes ─────────────────────────
# No Answer / Voicemail / Busy / Engaged all mean the charity was never
# actually reached, so — rather than marking them permanently done — they're
# eligible for a fresh attempt after a cooling-off period, up to a capped
# number of attempts, then treated as exhausted (needs another channel, e.g.
# email) rather than falsely marked "done" as if a real conversation happened.
RETRY_OUTCOMES = {"No Answer", "Voicemail", "Busy", "Engaged"}
DEFAULT_RETRY_HOURS = 24
MAX_RETRY_ATTEMPTS = 3

_retry_backfill_done = False

def _backfill_retry_at_if_needed():
    """One-time correction for existing call_log rows: recompute retry_at from
    each call's OWN timestamp + the standard cooldown. This fixes rows whose
    retry_at was stored by the earlier browser-local-time-based calculation
    (since removed), which could produce an incorrect — sometimes already-past
    — retry time. Runs once per server lifetime, triggered lazily so it never
    touches the early app-startup sequence."""
    global _retry_backfill_done
    if _retry_backfill_done: return
    _retry_backfill_done = True
    try:
        placeholders = ",".join("?" for _ in RETRY_OUTCOMES)
        rows = db_query(f"SELECT id, timestamp, outcome, retry_at FROM call_log WHERE outcome IN ({placeholders})",
                        tuple(RETRY_OUTCOMES)) or []
        fixed = 0
        for rid, ts, oc, retry_at in rows:
            if not ts: continue
            try:
                call_dt = datetime.strptime(str(ts)[:19], "%Y-%m-%d %H:%M:%S")
            except Exception:
                continue
            correct = (call_dt + timedelta(hours=DEFAULT_RETRY_HOURS)).strftime("%Y-%m-%d %H:%M:%S")
            if str(retry_at or "") != correct:
                db_exec("UPDATE call_log SET retry_at=? WHERE id=?", (correct, rid))
                fixed += 1
        print(f"  [retry backfill] corrected {fixed} of {len(rows)} existing call_log retry_at values")
    except Exception as e:
        print(f"  [retry backfill] error: {e}")

def _retry_states_map():
    """reg_number -> {retry_count, retry_at, retry_due, retry_exhausted}, computed
    from the most recent CONSECUTIVE retry-eligible calls per charity (a real
    conversation outcome resets the streak). Groups and sorts in Python rather
    than relying on the database's multi-column ORDER BY, so grouping is always
    correct regardless of how reg_number is stored/typed."""
    _backfill_retry_at_if_needed()
    rows = db_query("SELECT reg_number, timestamp, outcome, retry_at FROM call_log") or []
    now_full = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    by_reg = {}
    for reg, ts, oc, retry_at in rows:
        reg = str(reg or "").strip()
        if not reg: continue
        by_reg.setdefault(reg, []).append((str(ts or ""), str(oc or "").strip(), retry_at))
    out = {}
    for reg, calls in by_reg.items():
        calls.sort(key=lambda x: x[0], reverse=True)  # most recent call first, guaranteed
        streak = 0
        latest_retry_at = None
        for ts, oc, retry_at in calls:
            if oc in RETRY_OUTCOMES:
                streak += 1
                if latest_retry_at is None:
                    latest_retry_at = retry_at or ts  # most recent row for this reg
                if streak >= MAX_RETRY_ATTEMPTS:
                    break
            else:
                break  # a real outcome (or blank) — streak ends here
        if streak > 0:
            exhausted = streak >= MAX_RETRY_ATTEMPTS
            due = (not exhausted) and bool(latest_retry_at) and str(latest_retry_at) <= now_full
            out[reg] = {"retry_count": streak, "retry_at": latest_retry_at,
                        "retry_due": due, "retry_exhausted": exhausted}
    return out

def _latest_outcomes_map():
    """reg_number -> most recent call outcome, from call_log. Used to show a Call
    Outcome column/filter on both Daily Calling and Call History."""
    out = {}
    for reg, ts, oc in (db_query(
            "SELECT reg_number, timestamp, outcome FROM call_log ORDER BY timestamp ASC") or []):
        reg = str(reg or "").strip()
        if reg and oc: out[reg] = oc  # ascending scan, last write = most recent
    return out

def _charity_snapshots_for_regs(regs, allow_cc_fallback=True):
    """Build full charity row dicts (same shape as Daily Calling rows) for a specific
    set of reg numbers, using whatever data we already have on file (calling_batch
    snapshot, contact overrides, called_log name, call_log for last-dialled number).
    Used to enrich the follow-up list so the caller always has a phone number to
    dial and can see full charity info, even if the charity isn't in today's
    active 100.

    allow_cc_fallback: whether to fall back to scanning the Charity Commission
    bulk file for website/phone/email when a charity has no calling_batch
    snapshot at all. This is the one potentially-slow part of this function —
    callers that just need a quick browsing view (e.g. the calendar, which can
    cover many charities across a whole month) should pass False and accept
    possibly-blank contact fields, rather than pay for a bulk scan just to
    render a grid. The actionable "today" follow-up list keeps it enabled."""
    regset = {str(r) for r in regs if r}
    if not regset: return {}
    batch_data = {}
    for reg, data in (db_query("SELECT reg_number, data FROM calling_batch") or []):
        if reg not in regset or reg in batch_data: continue
        try:
            o = json.loads(data) if data else {}
            if o: batch_data[reg] = o
        except Exception: pass
    names = {}
    for reg, nm in (db_query("SELECT reg_number, name FROM called_log") or []):
        if reg in regset and nm: names[reg] = nm
    # Last dialled number per charity — most recent call_log entry that has a number
    last_dialled = {}
    for reg, ts, phone in (db_query(
            "SELECT reg_number, timestamp, phone_used FROM call_log ORDER BY timestamp ASC") or []):
        if reg in regset and phone:
            last_dialled[reg] = phone  # ascending order → ends up holding the most recent
    outcomes = _latest_outcomes_map()
    retry_states = _retry_states_map()
    out = {}
    # Fallback for charities that were never part of any generated Daily Calling
    # list (e.g. a follow-up scheduled from a Search result) — their calling_batch
    # snapshot doesn't exist at all, so basic fields like website/phone/email would
    # otherwise be silently missing.
    missing_basic = {reg for reg in regset
                     if not (batch_data.get(reg) or {}).get("website")
                     or not (batch_data.get(reg) or {}).get("phone")} if allow_cc_fallback else set()
    cc_fallback = {}
    # Serve whatever we already have cached from a previous scan — free, no I/O.
    still_missing = set()
    for reg in missing_basic:
        cached = _cc_basic_fields_cache.get(reg)
        if cached is not None:
            cc_fallback[reg] = cached
        else:
            still_missing.add(reg)
    # Scan the bulk file only when something is genuinely not cached yet. This
    # deliberately does NOT stop early once the regs we need are found — it
    # keeps going and caches every row it passes over, so the cache becomes
    # comprehensive after one full pass and essentially all future lookups
    # (for any charity, not just today's) are served from memory instead of
    # triggering another scan. Only the first such scan after a restart pays
    # the full cost.
    if still_missing:
        try:
            cols = {"registered_charity_number","charity_contact_web","charity_contact_phone","charity_contact_email"}
            for row in stream_zip_csv(CHARITY_URL, cols):
                reg = row.get("registered_charity_number","").strip()
                if not reg: continue
                fields = {"website": row.get("charity_contact_web",""),
                          "phone": row.get("charity_contact_phone",""),
                          "email": row.get("charity_contact_email","")}
                _cc_basic_fields_cache[reg] = fields
                if reg in still_missing:
                    cc_fallback[reg] = fields
                    still_missing.discard(reg)
        except Exception as e:
            print(f"  _charity_snapshots_for_regs CC fallback error: {e}")

    for reg in regset:
        base = dict(batch_data.get(reg, {}))
        base["reg_number"] = reg
        if not base.get("name"): base["name"] = names.get(reg, reg)
        fb = cc_fallback.get(reg) or {}
        if not base.get("website"): base["website"] = fb.get("website","")
        if not base.get("phone"):   base["phone"]   = fb.get("phone","")
        if not base.get("email"):   base["email"]   = fb.get("email","")
        ov = _contact_overrides.get(reg) or {}
        if ov.get("phone"):   base["phone"]   = ov["phone"]
        if ov.get("email"):   base["email"]   = ov["email"]
        if ov.get("website"): base["website"] = ov["website"]
        base["completed"]    = 1 if _called_today(reg) else 0
        base["called_today"] = _called_today(reg)
        base["ever_called"]  = _ever_called(reg)
        base["last_dialled"] = last_dialled.get(reg, "") or base.get("phone","")
        base["outcome"]      = outcomes.get(str(reg), "")
        rs = retry_states.get(str(reg)) or {}
        base["retry_count"]     = rs.get("retry_count", 0)
        base["retry_at"]        = rs.get("retry_at", "")
        base["retry_due"]       = rs.get("retry_due", False)
        base["retry_exhausted"] = rs.get("retry_exhausted", False)
        # Closest available proxy for "who we last spoke to" — the contact on file
        contacts = ov.get("contacts") or []
        if contacts:
            base["last_contact_name"] = contacts[0].get("name","")
            base["last_contact_role"] = contacts[0].get("role","")
        else:
            base["last_contact_name"] = ov.get("name","")
            base["last_contact_role"] = ov.get("role","")
        if not base.get("source_detail"):
            base["source_detail"] = "📞 " + (base.get("source") or "Follow-up")
        out[reg] = base
    return out

def _backfill_followup_tz_if_needed():
    """One-time migration: existing follow_ups.follow_up_at values were stored
    exactly as typed (never UTC-converted) — and since Europe/London has been
    the only timezone ever in use, they were effectively entered in London
    time. Convert them to genuine UTC once, so they behave consistently with
    everything else and correctly respect the configurable display timezone
    going forward (including if the admin later changes it to something else).

    CRITICAL: the "already done" flag MUST be persisted to the database, not
    just held in memory — an in-memory-only flag resets on every server
    restart (every deploy, and every time a free-tier instance sleeps and
    wakes), which would silently re-run this conversion against data that's
    already been converted, shifting it further each time. This bug existed
    briefly and corrupted existing follow-up times — see the fix that
    reverses it, applied right after this function is defined."""
    if _app_settings.get("followup_tz_backfill_done") == "1":
        return
    try:
        london = ZoneInfo("Europe/London") if ZoneInfo else None
        if london is None: return
        rows = db_query("SELECT id, follow_up_at FROM follow_ups WHERE follow_up_at IS NOT NULL AND follow_up_at != ''") or []
        fixed = 0
        for fid, fat in rows:
            s = str(fat or "").strip()
            dt = None
            for slice_len, parse_fmt in ((19, "%Y-%m-%d %H:%M:%S"), (16, "%Y-%m-%d %H:%M")):
                try:
                    dt = datetime.strptime(s[:slice_len], parse_fmt)
                    break
                except Exception:
                    continue
            if dt is None: continue
            try:
                utc_val = dt.replace(tzinfo=london).astimezone(ZoneInfo("UTC")).strftime("%Y-%m-%d %H:%M")
            except Exception:
                continue
            if utc_val != s[:16]:
                db_exec("UPDATE follow_ups SET follow_up_at=? WHERE id=?", (utc_val, fid))
                fixed += 1
        print(f"  [followup tz backfill] converted {fixed} of {len(rows)} follow_up_at values to UTC")
    except Exception as e:
        print(f"  [followup tz backfill] error: {e}")
    finally:
        # Mark done in the DATABASE regardless of outcome, so a transient error
        # above can't cause endless retries — same as how it's guarded now.
        _app_settings["followup_tz_backfill_done"] = "1"
        db_exec("INSERT OR REPLACE INTO app_settings(key,value) VALUES(?,?)", ("followup_tz_backfill_done", "1"))

@app.route("/api/followups")
def followups_list():
    """Upcoming follow-ups. ?scope=today (default), ?scope=all (today + future),
    or ?from=YYYY-MM-DD&to=YYYY-MM-DD for the calendar (any range, includes past)."""
    _backfill_followup_tz_if_needed()
    scope = str(request.args.get("scope","today")).strip()
    dfrom = str(request.args.get("from","")).strip()
    dto   = str(request.args.get("to","")).strip()
    _tz = get_display_tz()
    _now_utc = datetime.utcnow().replace(tzinfo=ZoneInfo("UTC")) if _tz else datetime.utcnow()
    today = (_now_utc.astimezone(_tz) if _tz else _now_utc).strftime("%Y-%m-%d")
    now_full = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    try:
        if dfrom or dto:
            # Calendar range — compare full UTC timestamps against the display-
            # timezone day boundaries (not a raw date-string prefix match),
            # so a follow-up near midnight in the display timezone lands on
            # the calendar day the caller actually sees it on.
            where=["done=0"]; params=[]
            if dfrom:
                ts_f, _ = display_date_range_to_utc(dfrom, dfrom)
                where.append("follow_up_at>=?"); params.append(ts_f)
            if dto:
                _, ts_t = display_date_range_to_utc(dto, dto)
                where.append("follow_up_at<=?"); params.append(ts_t)
            rows = db_query("SELECT id,reg_number,name,page,follow_up_at,caller,notes FROM follow_ups WHERE "
                            + " AND ".join(where) + " ORDER BY follow_up_at ASC", tuple(params))
        elif scope == "all":
            ts_f, _ = display_date_range_to_utc(today, today)
            rows = db_query("""SELECT id,reg_number,name,page,follow_up_at,caller,notes
                               FROM follow_ups WHERE done=0 AND follow_up_at>=?
                               ORDER BY follow_up_at ASC""", (ts_f,))
        else:
            # "today" now also includes OVERDUE follow-ups (dates before today that
            # are still not done), so the caller is nudged to clear them.
            _, ts_t = display_date_range_to_utc(today, today)
            rows = db_query("""SELECT id,reg_number,name,page,follow_up_at,caller,notes
                               FROM follow_ups WHERE done=0 AND follow_up_at<=?
                               ORDER BY follow_up_at ASC""", (ts_t,))
        followup_rows = rows or []
        # The calendar view (explicit from/to range) can cover many charities
        # across a whole month — skip the CC bulk fallback there so it stays
        # fast; the actionable "today"/"all" scopes keep it enabled since
        # that's where having a phone number/website actually matters.
        is_calendar_range = bool(dfrom or dto)
        snapshots = _charity_snapshots_for_regs([r[1] for r in followup_rows], allow_cc_fallback=not is_calendar_range)
        out = []
        for r in followup_rows:
            fid, reg, nm, pg, fat, caller, notes = r
            snap = dict(snapshots.get(str(reg)) or {})
            # follow_ups.name is the reliable fallback if no snapshot name is on file
            if not snap.get("name"): snap["name"] = nm or str(reg)
            item = {"id": fid, "reg_number": reg, "name": snap.get("name"), "page": pg,
                    "follow_up_at": fat, "caller": caller, "notes": notes,
                    "overdue": bool(fat) and str(fat) < now_full}
            item.update(snap)  # phone, email, website, source, source_detail, income, etc.
            # Re-assert the follow-up's OWN fields after the merge — this specific
            # follow-up's id/date/caller/note must never be silently overwritten by
            # data from the charity snapshot (which reflects the charity in general,
            # not this particular scheduled follow-up).
            item["id"] = fid
            item["reg_number"] = reg
            item["page"] = pg
            item["follow_up_at"] = fat
            item["caller"] = caller
            item["notes"] = notes
            item["fu_notes"] = notes  # explicit alias so the UI can label it clearly
            item["overdue"] = bool(fat) and str(fat) < now_full
            out.append(item)
        return jsonify({"followups": out})
    except Exception as e:
        return jsonify({"followups": [], "error": str(e)[:120]})

@app.route("/api/followup/done", methods=["POST"])
def followup_done():
    """Mark a follow-up as completed, recording when and how late vs the scheduled date."""
    data = request.json or {}
    fid = data.get("id")
    done = data.get("done", True)
    if not fid: return jsonify({"ok": False}), 400
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    if done:
        # Compute days late (completed date minus scheduled date)
        days_late = 0
        try:
            row = db_query("SELECT follow_up_at FROM follow_ups WHERE id=?", (fid,))
            if row and row[0][0]:
                sched = str(row[0][0])[:10]
                comp  = ts[:10]
                from datetime import datetime as _dt
                d1 = _dt.strptime(sched, "%Y-%m-%d")
                d2 = _dt.strptime(comp, "%Y-%m-%d")
                days_late = max(0, (d2 - d1).days)
        except Exception as e:
            print(f"  days_late calc error: {e}")
        db_exec("UPDATE follow_ups SET done=1, completed_at=?, days_late=? WHERE id=?", (ts, days_late, fid))
        return jsonify({"ok": True, "days_late": days_late})
    else:
        db_exec("UPDATE follow_ups SET done=0, completed_at=NULL, days_late=NULL WHERE id=?", (fid,))
        return jsonify({"ok": True})

@app.route("/api/followup/reschedule", methods=["POST"])
def followup_reschedule():
    """Change the date/time of an existing follow-up."""
    data = request.json or {}
    fid = data.get("id")
    new_at = str(data.get("follow_up_at", "")).strip()  # 'YYYY-MM-DD HH:MM', entered in display tz
    if not fid or not new_at:
        return jsonify({"ok": False, "error": "Missing id or date/time"}), 400
    new_at_utc = display_to_utc_str(new_at, fmt="%Y-%m-%d %H:%M")  # store as UTC
    db_exec("UPDATE follow_ups SET follow_up_at=? WHERE id=?", (new_at_utc, fid))
    return jsonify({"ok": True, "follow_up_at": new_at_utc})

@app.route("/api/followup/delete", methods=["POST"])
def followup_delete():
    """Permanently delete a follow-up (e.g. created during testing)."""
    data = request.json or {}
    fid = data.get("id")
    if not fid: return jsonify({"ok": False, "error": "Missing id"}), 400
    db_exec("DELETE FROM follow_ups WHERE id=?", (fid,))
    return jsonify({"ok": True})

# ── Email sending (SMTP) ──────────────────────────────────────────────────────
SMTP_HOST      = os.environ.get("SMTP_HOST", "")
SMTP_PORT      = int(os.environ.get("SMTP_PORT", "587") or 587)
SMTP_USER      = os.environ.get("SMTP_USER", "")
SMTP_PASS      = os.environ.get("SMTP_PASS", "")
SMTP_FROM      = os.environ.get("SMTP_FROM", "") or SMTP_USER
SMTP_FROM_NAME = os.environ.get("SMTP_FROM_NAME", "9 Mountains")

def _smtp_configured():
    return bool(SMTP_HOST and SMTP_USER and SMTP_PASS)

@app.route("/api/email/config")
def email_config():
    """Tell the frontend whether sending is configured (so it can show a helpful message)."""
    return jsonify({"configured": _smtp_configured(),
                    "from": SMTP_FROM if _smtp_configured() else ""})

@app.route("/api/email/send", methods=["POST"])
def email_send():
    """Send an email directly from the dashboard via SMTP, and log it to
    the charity's history + Maximizer Notes."""
    if not _smtp_configured():
        return jsonify({"ok": False, "error":
            "Email sending isn't configured yet. Add SMTP_HOST, SMTP_USER, SMTP_PASS "
            "(and SMTP_FROM) as environment variables in Render."}), 400
    data = request.json or {}
    to      = str(data.get("to", "")).strip()
    subject = str(data.get("subject", "")).strip()
    body    = str(data.get("body", "")).strip()
    reg     = str(data.get("reg", "")).strip()
    page    = str(data.get("page", "")).strip()
    caller  = str(data.get("caller", "")).strip() or "Unknown"
    if not to or not body:
        return jsonify({"ok": False, "error": "Missing recipient or message body"}), 400
    try:
        msg = MIMEMultipart()
        msg["From"]    = formataddr((SMTP_FROM_NAME, SMTP_FROM))
        msg["To"]      = to
        msg["Subject"] = subject or "(no subject)"
        msg.attach(MIMEText(body, "plain", "utf-8"))
        if SMTP_PORT == 465:
            srv = smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=30)
        else:
            srv = smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30)
            srv.ehlo(); srv.starttls(); srv.ehlo()
        srv.login(SMTP_USER, SMTP_PASS)
        srv.sendmail(SMTP_FROM, [a.strip() for a in to.split(",") if a.strip()], msg.as_string())
        srv.quit()
    except Exception as e:
        return jsonify({"ok": False, "error": f"Send failed: {str(e)[:220]}"}), 500

    # Log to dashboard history + Maximizer Note
    logged = False; synced = 0
    if reg:
        ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        log = f"✉️ Email sent to {to}\nSubject: {subject}\n\n{body}"
        try:
            found = mx_find_by_org_number(reg)
            if found and found.get("key"):
                resp = mx_create_note(found["key"], log, caller, timestamp=ts)
                if resp and resp.get("Code") == 0: synced = 1
        except Exception as e:
            print(f"  email→mx note error: {e}")
        db_exec("INSERT INTO comment_history(reg_number,page,text,caller,timestamp,synced_to_maximizer) VALUES(?,?,?,?,?,?)",
                (reg, page, log, caller, ts, synced))
        logged = True
    return jsonify({"ok": True, "logged": logged, "mx_synced": synced})

@app.route("/api/call_history_all")
def call_history_all():
    """All calls with optional date-range / caller / outcome filters (history viewer)."""
    dfrom  = str(request.args.get("from","")).strip()
    dto    = str(request.args.get("to","")).strip()
    caller = str(request.args.get("caller","")).strip()
    outcome= str(request.args.get("outcome","")).strip()
    where=[]; params=[]
    if dfrom:  where.append("substr(timestamp,1,10)>=?"); params.append(dfrom)
    if dto:    where.append("substr(timestamp,1,10)<=?"); params.append(dto)
    if caller: where.append("caller=?"); params.append(caller)
    if outcome:where.append("outcome=?"); params.append(outcome)
    sql="SELECT reg_number,page,phone_used,outcome,notes,duration_sec,caller,timestamp FROM call_log"
    if where: sql+=" WHERE "+" AND ".join(where)
    sql+=" ORDER BY timestamp DESC LIMIT 2000"
    try:
        rows=db_query(sql, tuple(params))
    except Exception as e:
        return jsonify({"calls":[], "count":0, "error":str(e)[:120], "callers":[], "outcomes":[]})
    names={}
    for reg,nm in db_query("SELECT reg_number,name FROM called_log"):
        if nm: names[reg]=nm
    calls=[{"reg_number":r[0],"page":r[1],"phone":r[2],"outcome":r[3],"notes":r[4],
            "duration_sec":r[5] or 0,"caller":r[6],"timestamp":r[7],
            "name":names.get(r[0],"")} for r in rows]
    try:
        _ms = {k.split("|", 1)[1] for k, v in (db_query("SELECT key, status FROM statuses") or [])
               if v and "|" in k and str(v).strip().lower() == MEETING_STAGE}
    except Exception:
        _ms = set()
    _seen = set()
    for _c in calls:
        _first = _c["reg_number"] not in _seen
        _seen.add(_c["reg_number"])
        _c["meeting"] = (_c["outcome"] == "Meeting secured") or (_first and _c["reg_number"] in _ms)
    callers=[r[0] for r in db_query("SELECT DISTINCT caller FROM call_log WHERE caller IS NOT NULL AND caller<>'' ORDER BY caller")]
    outcomes=[r[0] for r in db_query("SELECT DISTINCT outcome FROM call_log WHERE outcome IS NOT NULL AND outcome<>'' ORDER BY outcome")]
    return jsonify({"calls":calls,"count":len(calls),"callers":callers,"outcomes":outcomes,"is_admin":bool(current_user_is_admin())})

@app.route("/api/call_history_all/export")
def call_history_export():
    """Export full call history as CSV, including all Daily Calling main-page fields
    (charity details, contacts, income, source, stage) joined to each call."""
    dfrom  = str(request.args.get("from","")).strip()
    dto    = str(request.args.get("to","")).strip()
    caller = str(request.args.get("caller","")).strip()
    outcome= str(request.args.get("outcome","")).strip()
    where=[]; params=[]
    if dfrom:  ts_f,_ = display_date_range_to_utc(dfrom, dfrom); where.append("cl.timestamp>=?"); params.append(ts_f)
    if dto:    _,ts_t = display_date_range_to_utc(dto, dto); where.append("cl.timestamp<=?"); params.append(ts_t)
    if caller: where.append("cl.caller=?"); params.append(caller)
    if outcome:where.append("cl.outcome=?"); params.append(outcome)
    sql = """SELECT cl.timestamp, cl.caller, cl.reg_number, cl.phone_used, cl.outcome,
                    cl.notes, cl.duration_sec, cl.synced_to_maximizer,
                    CASE WHEN cl.page='calling' THEN COALESCE(cb.category,'calling') ELSE cl.page END as src,
                    cb.data
             FROM call_log cl
             LEFT JOIN calling_batch cb ON cb.reg_number=cl.reg_number AND cb.active=1"""
    if where: sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY cl.timestamp DESC LIMIT 10000"
    try:
        rows = db_query(sql, tuple(params)) or []
    except Exception as e:
        return jsonify({"error": str(e)[:200]}), 500
    # name lookup fallback from called_log
    names = {}
    for reg, nm in (db_query("SELECT reg_number,name FROM called_log") or []):
        if nm: names[reg] = nm

    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow([
        f"Call Date/Time ({get_display_tz_name()})","Caller","Charity Name","Reg Number","Source List","Stage",
        "Main Phone","Main Email","Website",
        "Contact Person","Job Role","Contact Phone","Contact Email",
        "Total Income (£)","Statutory (£)",
        "Call Outcome","Call Duration","Synced to Maximizer","Call Notes"
    ])
    for r in rows:
        ts, cllr, reg, phone_used, oc, notes, dur, synced, src, cbdata = r
        c = {}
        try:
            if cbdata: c = json.loads(cbdata)
        except Exception: c = {}
        name = c.get("name") or c.get("charity_name") or names.get(reg,"") or ""
        ov = _contact_overrides.get(reg, {}) or {}
        main_phone = ov.get("phone") or c.get("phone") or ""
        main_email = ov.get("email") or c.get("email") or ""
        website    = ov.get("website") or c.get("website") or ""
        # primary contact (first of the 3 if present)
        contacts = ov.get("contacts") or []
        if contacts:
            cp = contacts[0]
            con_name, con_role = cp.get("name",""), cp.get("role","")
            con_phone, con_email = cp.get("phone",""), cp.get("email","")
            # append extra contacts inline
            extras = []
            for x in contacts[1:]:
                seg = (x.get("name","") or "")
                if x.get("role"): seg += f" ({x['role']})"
                if x.get("phone"): seg += f" {x['phone']}"
                if x.get("email"): seg += f" {x['email']}"
                if seg.strip(): extras.append(seg.strip())
            if extras:
                con_name = con_name + "  ||  " + "  ||  ".join(extras)
        else:
            con_name  = ov.get("name","")
            con_role  = ov.get("role","")
            con_phone = ov.get("cphone","")
            con_email = ov.get("cemail","")
        stage = _statuses.get(f"calling|{reg}","") or _statuses.get(f"{src}|{reg}","")
        income = c.get("total_income","") or c.get("latest_income","")
        statutory = c.get("statutory","") or (c.get("financials",{}) or {}).get("statutory","")
        dn = int(dur or 0)
        w.writerow([
            utc_to_display_str(ts), cllr or "", name, reg, CALLING_CATEGORIES.get(src, src or ""), stage,
            main_phone, main_email, website,
            con_name, con_role, con_phone, con_email,
            income, statutory,
            oc or "", f"{dn//60}:{dn%60:02d}", ("Yes" if synced else "No"), (notes or "")
        ])
    ts_now = datetime.utcnow().strftime("%Y%m%d_%H%M")
    return Response(buf.getvalue(), mimetype="text/csv",
        headers={"Content-Disposition": f"attachment; filename=call_history_{ts_now}.csv"})

@app.route("/api/call/history")
def call_history():
    """Get all calls for a charity, most recent first."""
    reg = str(request.args.get("reg","")).strip()
    if not reg: return jsonify({"calls": []})
    rows = db_query("""SELECT phone_used, outcome, notes, duration_sec, caller, timestamp, synced_to_maximizer
                       FROM call_log WHERE reg_number=? ORDER BY id DESC""", (reg,))
    return jsonify({"reg_number": reg, "calls": [
        {"phone": r[0], "outcome": r[1], "notes": r[2],
         "duration_sec": r[3], "caller": r[4],
         "timestamp": r[5], "synced": bool(r[6])}
        for r in rows
    ]})

@app.route("/api/comment/edit", methods=["POST"])
def comment_edit():
    """Edit an existing dashboard comment_history note. Maximizer notes cannot be edited."""
    data = request.json or {}
    note_id = data.get("id")
    new_text = str(data.get("text", "")).strip()
    if not note_id:
        return jsonify({"ok": False, "error": "Missing note id"}), 400
    if not new_text:
        return jsonify({"ok": False, "error": "Note text cannot be empty"}), 400
    # Verify the note exists and is a dashboard note (has an id in our table)
    row = db_query("SELECT reg_number FROM comment_history WHERE id=?", (note_id,))
    if not row:
        return jsonify({"ok": False, "error": "Note not found"}), 404
    # Mark as not-synced since the text changed (so it re-syncs to Maximizer)
    db_exec("UPDATE comment_history SET text=?, synced_to_maximizer=0 WHERE id=?", (new_text[:2000], note_id))
    return jsonify({"ok": True})

@app.route("/api/comment/history")
def comment_history():
    import re as _re
    reg = str(request.args.get("reg","")).strip()
    if not reg: return jsonify({"history": []})

    # Local DB history
    rows = db_query("SELECT id, text, caller, timestamp, synced_to_maximizer FROM comment_history WHERE reg_number=? ORDER BY id DESC", (reg,))
    local = [
        {"id": r[0], "text": r[1], "caller": r[2], "timestamp": r[3],
         "synced": bool(r[4]), "source": "dashboard"}
        for r in rows
    ]

    # Maximizer notes
    mx_notes = []
    try:
        found = mx_find_by_org_number(reg)
        if found and found.get("key"):
            notes = mx_read_notes(found["key"], top=50)
            for n in notes:
                rich = n.get("RichText","") or ""
                # Strip HTML for clean display
                clean = _re.sub(r"<br\s*/?>", "\n", rich)
                clean = _re.sub(r"</p>\s*<p[^>]*>", "\n", clean)
                clean = _re.sub(r"<[^>]+>", "", clean).strip()
                dt = n.get("DateTime","")
                # Try to extract caller name from "<strong>NAME</strong>" pattern
                caller_match = _re.search(r"<strong>([^<]+)</strong>", rich)
                caller = caller_match.group(1) if caller_match else (n.get("Creator","") or "Maximizer User")
                mx_notes.append({
                    "text": clean,
                    "caller": caller,
                    "timestamp": dt.replace("T"," ")[:19] if dt else "",
                    "synced": True,
                    "source": "maximizer",
                    "category": n.get("Category","")
                })
    except Exception as e:
        print(f"  history maximizer fetch error: {e}")

    # Merge - dashboard notes already in DB are duplicates of synced Maximizer notes
    # Deduplicate by matching text content
    seen_texts = set()
    merged = []
    # Show Maximizer notes first (they're the authoritative source for synced items)
    for item in mx_notes:
        key = item["text"].strip()[:100]
        seen_texts.add(key)
        merged.append(item)
    # Then any dashboard notes that aren't already represented
    for item in local:
        key = item["text"].strip()[:100]
        if key not in seen_texts:
            merged.append(item)
            seen_texts.add(key)

    # Sort by timestamp descending
    merged.sort(key=lambda x: x.get("timestamp",""), reverse=True)

    return jsonify({"reg_number": reg, "history": merged,
                    "dashboard_count": len(local),
                    "maximizer_count": len(mx_notes)})

@app.route("/api/status",methods=["POST"])
def save_status():
    data=request.json or {}; reg=str(data.get("reg_number","")).strip(); page=str(data.get("page","")).strip()
    status=str(data.get("status","")).strip()
    caller=str(data.get("caller","")).strip() or "Unknown"
    if not reg or not page: return jsonify({"ok":False}),400
    key=f"{page}|{reg}"
    if status:
        _prev_status = _statuses.get(key, "")
        _statuses[key]=status
        db_exec("INSERT OR REPLACE INTO statuses(key,status) VALUES(?,?)", (key, status))
        if str(_prev_status).strip().lower() != status.strip().lower():
            _start_notify_rules(reg, caller, stage=status, outcome="")
        if key not in _called_log:
            ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
            _called_log[key]={"reg_number":reg,"page":page,"called_by":caller,"timestamp":ts}
            _called_log_changed()
            db_exec("INSERT OR REPLACE INTO called_log(key,reg_number,page,name,called_by,timestamp,data) VALUES(?,?,?,?,?,?,?)",
                    (key, reg, page, "", caller, ts, "{}"))
    else:
        _statuses.pop(key,None)
        db_exec("DELETE FROM statuses WHERE key=?", (key,))
    return jsonify({"ok":True})

@app.route("/api/db/test_write")
def db_test_write():
    """Test writing and reading to confirm DB works end-to-end."""
    import time
    test_name = f"TEST_{int(time.time())}"
    result = {"test_name": test_name}

    # Write
    result["write_result"] = db_exec("INSERT OR IGNORE INTO users(name) VALUES(?)", (test_name,))

    # Read back
    rows = db_query("SELECT name FROM users WHERE name=?", (test_name,))
    result["read_back"] = [r[0] for r in rows] if rows else "NOT FOUND"

    # All users
    all_rows = db_query("SELECT name, added_at FROM users")
    result["all_users"] = [{"name": r[0], "added_at": r[1]} for r in all_rows]
    result["all_count"] = len(all_rows)

    # Cleanup
    db_exec("DELETE FROM users WHERE name=?", (test_name,))

    return jsonify(result)

@app.route("/api/db/stats")
def db_stats():
    """Show row counts for all DB tables."""
    if not TURSO_URL or not TURSO_TOKEN:
        return jsonify({"connected": False, "error": "TURSO_DATABASE_URL/TOKEN env vars not set"})
    stats = {"connected": True, "url": TURSO_URL[:60] + "…"}
    for tbl in ("users","called_log","comments","statuses","saved_searches"):
        try:
            r = db_query(f"SELECT COUNT(*) FROM {tbl}")
            stats[tbl] = r[0][0] if r else 0
        except Exception as e:
            stats[tbl] = f"err: {e}"
    return jsonify(stats)

@app.route("/api/db/export/<table>")
def db_export(table):
    """Export a table as JSON for backup or viewing."""
    if table not in ("users","called_log","comments","statuses","saved_searches"):
        return jsonify({"error": "Invalid table"}), 400
    # Get columns + rows via libsql_client ResultSet
    try:
        client = _new_conn()
        if not client:
            return jsonify({"error": "No DB connection"}), 500
        rs = client.execute(f"SELECT * FROM {table}")
        cols = list(rs.columns) if hasattr(rs, 'columns') else []
        rows = [dict(zip(cols, tuple(r))) for r in rs.rows]
        client.close()
        return jsonify({"table": table, "columns": cols,
                        "row_count": len(rows), "rows": rows})
    except Exception as e:
        return jsonify({"error": str(e), "table": table}), 500

# Saved searches: the DATABASE is the source of truth. The app runs several gunicorn
# workers, each with its own in-memory copy, so a search saved through one worker was
# invisible to the others until restart — the list looked random and "missing the last
# save". Every read below therefore goes to the database (the dict is only kept in step).
SS_KEYS = ("name","reg_number","postcode","location","area_of_operation","what_class","who_class",
           "how_class","what","reg_status","charity_type","inc_min","inc_max","exp_min","exp_max",
           "reg_date_from","reg_date_to","accounts")
SS_LIST_KEYS = ("area_of_operation","what_class","who_class","how_class")

def _ss_now(): return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

def _ss_clean_criteria(c):
    """Only known keys; lists stay lists of strings, everything else a trimmed string."""
    out = {}
    c = c if isinstance(c, dict) else {}
    for k in SS_KEYS:
        v = c.get(k)
        if k in SS_LIST_KEYS:
            if isinstance(v, str): v = [x.strip() for x in v.split(",")]
            out[k] = [str(x).strip() for x in (v or []) if str(x).strip()][:200]
        else:
            out[k] = "" if v is None else str(v).strip()[:4000]
    return out

def _ss_name_ok(name):
    name = str(name or "").strip()
    return name if 0 < len(name) <= 80 else ""

def _ss_history_add(name, criteria, action):
    """Record a version (skips an identical repeat of the latest one); keeps the newest 40."""
    try:
        cj = json.dumps(criteria, sort_keys=True)
        last = db_query("SELECT criteria FROM saved_search_history WHERE name=? ORDER BY id DESC LIMIT 1", (name,))
        if last and last[0][0] == cj and action in ("saved", "created"): return
        db_exec("INSERT INTO saved_search_history(name,criteria,saved_at,saved_by,action) VALUES(?,?,?,?,?)",
                (name, cj, _ss_now(), current_user() or "", action))
        db_exec("DELETE FROM saved_search_history WHERE name=? AND id NOT IN "
                "(SELECT id FROM saved_search_history WHERE name=? ORDER BY id DESC LIMIT 40)", (name, name))
    except Exception as e:
        print(f"  saved_search history: {e}")

def _ss_history_seed(name, old_criteria):
    """Searches saved before version history existed have no history: record the
    existing criteria as the 'original' version before the first edit overwrites it."""
    try:
        if not db_query("SELECT 1 FROM saved_search_history WHERE name=? LIMIT 1", (name,)) and isinstance(old_criteria, dict):
            db_exec("INSERT INTO saved_search_history(name,criteria,saved_at,saved_by,action) VALUES(?,?,?,?,?)",
                    (name, json.dumps(_ss_clean_criteria(old_criteria), sort_keys=True), _ss_now(), "", "original"))
    except Exception as e:
        print(f"  saved_search seed: {e}")

def _saved_search_names(for_calling=False):
    """Saved search names. Pinned first, then NEWEST saved first. Hidden ones are left
    out when for_calling (the Daily Calling dropdown); soft-deleted ones are never listed."""
    try:
        q = "SELECT name FROM saved_searches WHERE deleted_at IS NULL"
        if for_calling: q += " AND COALESCE(hidden,0)=0"
        q += " ORDER BY COALESCE(pinned,0) DESC, COALESCE(updated_at,created_at) DESC, rowid DESC"
        return [r[0] for r in (db_query(q) or []) if r and r[0]]
    except Exception as e:
        print(f"  saved_searches list fallback: {e}")
    return list(reversed(list(_saved_searches.keys())))

def _saved_search_get(name):
    """Criteria dict for one (non-deleted) saved search, or None."""
    try:
        rows = db_query("SELECT criteria FROM saved_searches WHERE name=? AND deleted_at IS NULL", (name,))
        if rows:
            try: return json.loads(rows[0][0]) if rows[0][0] else {}
            except Exception: return {}
        _saved_searches.pop(name, None)
        return None
    except Exception as e:
        print(f"  saved_search get fallback: {e}")
    c = _saved_searches.get(name)
    return c if isinstance(c, dict) else None

def _no_store(resp):
    resp.headers["Cache-Control"] = "no-store, max-age=0"
    return resp

@app.route("/api/saved_searches",methods=["GET"])
def get_saved_searches():
    return _no_store(jsonify(_saved_search_names(for_calling=(request.args.get("for","") == "calling"))))

@app.route("/api/saved_searches",methods=["POST"])
def save_search():
    """Save (create or overwrite) a search. Overwriting keeps its pin / hidden / notes."""
    data=request.json or {}; name=_ss_name_ok(data.get("name",""))
    criteria=_ss_clean_criteria(data.get("criteria",{}))
    if not name: return jsonify({"ok":False,"error":"Name is required (max 80 characters)."}),400
    who = current_user() or ""; now = _ss_now(); cj = json.dumps(criteria)
    ex = db_query("SELECT deleted_at FROM saved_searches WHERE name=?", (name,))
    if ex:
        _ss_history_seed(name, _saved_search_get(name))
        db_exec("UPDATE saved_searches SET criteria=?, updated_at=?, updated_by=?, deleted_at=NULL WHERE name=?",
                (cj, now, who, name)); act = "saved"
    else:
        db_exec("INSERT INTO saved_searches(name,criteria,created_at,updated_at,created_by,updated_by,hidden,pinned) "
                "VALUES(?,?,?,?,?,?,0,0)", (name, cj, now, now, who, who)); act = "created"
    _saved_searches[name]=criteria
    _ss_history_add(name, criteria, act)
    return jsonify({"ok":True})

# ── Manage Saved Searches ────────────────────────────────────────────────────
def _ss_record(r):
    (name, crit, created_at, updated_at, created_by, updated_by, hidden, pinned, notes, deleted_at) = r
    try: c = json.loads(crit) if crit else {}
    except Exception: c = {}
    return {"name": name, "criteria": c, "created_at": created_at or "", "updated_at": updated_at or created_at or "",
            "created_by": created_by or "", "updated_by": updated_by or created_by or "",
            "hidden": bool(hidden), "pinned": bool(pinned), "notes": notes or "", "deleted_at": deleted_at or ""}

_SS_COLS = "name,criteria,created_at,updated_at,created_by,updated_by,hidden,pinned,notes,deleted_at"

@app.route("/api/saved_search_mgr/list")
def ss_mgr_list():
    inc_del = request.args.get("deleted","") == "1"
    q = f"SELECT {_SS_COLS} FROM saved_searches"
    if not inc_del: q += " WHERE deleted_at IS NULL"
    q += " ORDER BY COALESCE(pinned,0) DESC, COALESCE(updated_at,created_at) DESC, rowid DESC"
    recs = [_ss_record(r) for r in (db_query(q) or [])]
    counts = {r[0]: r[1] for r in (db_query("SELECT name, COUNT(*) FROM saved_search_history GROUP BY name") or [])}
    for r in recs: r["versions"] = counts.get(r["name"], 0)
    return _no_store(jsonify({"ok": True, "searches": recs}))

def _ss_get_record(name):
    rows = db_query(f"SELECT {_SS_COLS} FROM saved_searches WHERE name=?", (name,))
    return _ss_record(rows[0]) if rows else None

@app.route("/api/saved_search_mgr/update", methods=["POST"])
def ss_mgr_update():
    """Edit one saved search: criteria, rename, hide/show in Daily Calling, pin, notes."""
    d = request.json or {}
    name = str(d.get("name","")).strip()
    rec = _ss_get_record(name)
    if not rec or rec["deleted_at"]: return jsonify({"ok":False,"error":"Saved search not found."}),404
    who = current_user() or ""; now = _ss_now(); cur_name = name
    new_name = _ss_name_ok(d.get("new_name")) if "new_name" in d else name
    if "new_name" in d and not new_name:
        return jsonify({"ok":False,"error":"Name is required (max 80 characters)."}),400
    if new_name != name:
        clash = _ss_get_record(new_name)
        if clash and not clash["deleted_at"]:
            return jsonify({"ok":False,"error":f"A saved search called “{new_name}” already exists."}),409
        if clash:   # a deleted one with that name is purged to free the name
            db_exec("DELETE FROM saved_searches WHERE name=?", (new_name,))
            db_exec("DELETE FROM saved_search_history WHERE name=?", (new_name,))
        db_exec("UPDATE saved_searches SET name=?, updated_at=?, updated_by=? WHERE name=?", (new_name, now, who, name))
        db_exec("UPDATE saved_search_history SET name=? WHERE name=?", (new_name, name))
        if name in _saved_searches: _saved_searches[new_name] = _saved_searches.pop(name)
        cur_name = new_name
        _ss_history_add(cur_name, rec["criteria"], "renamed from “%s”" % name)
    sets, vals = [], []
    if "criteria" in d:
        crit = _ss_clean_criteria(d.get("criteria"))
        _ss_history_seed(cur_name, rec["criteria"])
        sets += ["criteria=?","updated_at=?","updated_by=?"]; vals += [json.dumps(crit), now, who]
        _saved_searches[cur_name] = crit
        _ss_history_add(cur_name, crit, "saved")
    if "hidden" in d: sets.append("hidden=?"); vals.append(1 if d.get("hidden") else 0)
    if "pinned" in d: sets.append("pinned=?"); vals.append(1 if d.get("pinned") else 0)
    if "notes" in d:  sets.append("notes=?");  vals.append(str(d.get("notes") or "")[:2000])
    if sets:
        db_exec("UPDATE saved_searches SET " + ", ".join(sets) + " WHERE name=?", tuple(vals) + (cur_name,))
    out = _ss_get_record(cur_name)
    return jsonify({"ok": True, "search": out})

@app.route("/api/saved_search_mgr/history", methods=["POST"])
def ss_mgr_history():
    name = str((request.json or {}).get("name","")).strip()
    rows = db_query("SELECT id, criteria, saved_at, saved_by, action FROM saved_search_history "
                    "WHERE name=? ORDER BY id DESC", (name,)) or []
    out = []
    for i, c, t, u, a in rows:
        try: cc = json.loads(c) if c else {}
        except Exception: cc = {}
        out.append({"id": i, "criteria": cc, "saved_at": t or "", "saved_by": u or "", "action": a or ""})
    return jsonify({"ok": True, "versions": out})

@app.route("/api/saved_search_mgr/restore_version", methods=["POST"])
def ss_mgr_restore_version():
    d = request.json or {}; name = str(d.get("name","")).strip()
    try: vid = int(d.get("version_id"))
    except Exception: return jsonify({"ok":False,"error":"Bad version."}),400
    rows = db_query("SELECT criteria FROM saved_search_history WHERE id=? AND name=?", (vid, name))
    rec = _ss_get_record(name)
    if not rows or not rec or rec["deleted_at"]: return jsonify({"ok":False,"error":"Version not found."}),404
    try: crit = _ss_clean_criteria(json.loads(rows[0][0]))
    except Exception: return jsonify({"ok":False,"error":"That version is unreadable."}),500
    db_exec("UPDATE saved_searches SET criteria=?, updated_at=?, updated_by=? WHERE name=?",
            (json.dumps(crit), _ss_now(), current_user() or "", name))
    _saved_searches[name] = crit
    _ss_history_add(name, crit, "restored")
    return jsonify({"ok": True, "search": _ss_get_record(name)})

@app.route("/api/saved_search_mgr/duplicate", methods=["POST"])
def ss_mgr_duplicate():
    d = request.json or {}; name = str(d.get("name","")).strip()
    new_name = _ss_name_ok(d.get("new_name"))
    rec = _ss_get_record(name)
    if not rec or rec["deleted_at"]: return jsonify({"ok":False,"error":"Saved search not found."}),404
    if not new_name: return jsonify({"ok":False,"error":"Name is required (max 80 characters)."}),400
    clash = _ss_get_record(new_name)
    if clash and not clash["deleted_at"]:
        return jsonify({"ok":False,"error":f"A saved search called “{new_name}” already exists."}),409
    if clash:
        db_exec("DELETE FROM saved_searches WHERE name=?", (new_name,))
        db_exec("DELETE FROM saved_search_history WHERE name=?", (new_name,))
    now = _ss_now(); who = current_user() or ""
    db_exec("INSERT INTO saved_searches(name,criteria,created_at,updated_at,created_by,updated_by,hidden,pinned,notes) "
            "VALUES(?,?,?,?,?,?,?,0,?)", (new_name, json.dumps(rec["criteria"]), now, now, who, who,
                                          1 if rec["hidden"] else 0, rec["notes"]))
    _saved_searches[new_name] = rec["criteria"]
    _ss_history_add(new_name, rec["criteria"], "created")
    return jsonify({"ok": True, "search": _ss_get_record(new_name)})

@app.route("/api/saved_search_mgr/delete", methods=["POST"])
def ss_mgr_delete():
    """Delete = move to 'Deleted' (restorable). forever=true removes it for good."""
    d = request.json or {}; name = str(d.get("name","")).strip()
    if d.get("forever"):
        db_exec("DELETE FROM saved_searches WHERE name=?", (name,))
        db_exec("DELETE FROM saved_search_history WHERE name=?", (name,))
    else:
        db_exec("UPDATE saved_searches SET deleted_at=? WHERE name=?", (_ss_now(), name))
    _saved_searches.pop(name, None)
    return jsonify({"ok": True})

@app.route("/api/saved_search_mgr/undelete", methods=["POST"])
def ss_mgr_undelete():
    name = str((request.json or {}).get("name","")).strip()
    rec = _ss_get_record(name)
    if not rec: return jsonify({"ok":False,"error":"Not found."}),404
    db_exec("UPDATE saved_searches SET deleted_at=NULL WHERE name=?", (name,))
    _saved_searches[name] = rec["criteria"]
    return jsonify({"ok": True, "search": _ss_get_record(name)})

@app.route("/api/saved_search_mgr/bulk", methods=["POST"])
def ss_mgr_bulk():
    d = request.json or {}
    names = [str(n).strip() for n in (d.get("names") or []) if str(n).strip()][:500]
    act = str(d.get("action","")).strip()
    sql = {"hide": "UPDATE saved_searches SET hidden=1 WHERE name=?",
           "show": "UPDATE saved_searches SET hidden=0 WHERE name=?",
           "pin": "UPDATE saved_searches SET pinned=1 WHERE name=?",
           "unpin": "UPDATE saved_searches SET pinned=0 WHERE name=?",
           "delete": "UPDATE saved_searches SET deleted_at='%s' WHERE name=?" % _ss_now()}.get(act)
    if not sql or not names: return jsonify({"ok":False,"error":"Nothing to do."}),400
    for n in names:
        db_exec(sql, (n,))
        if act == "delete": _saved_searches.pop(n, None)
    return jsonify({"ok": True, "count": len(names)})

# ── Column layout presets (Daily Calling / Call History — shareable) ────────────
@app.route("/api/column_presets", methods=["GET"])
def list_column_presets():
    """Return presets visible to the given caller: their own private ones, all
    public ones, and any 'selected' ones that name them."""
    caller = str(request.args.get("caller","")).strip()
    rows = db_query("SELECT id,name,config_json,created_by,created_at,visibility,allowed_users_json FROM column_presets") or []
    out = []
    for pid, name, cfg, creator, created_at, vis, allowed_json in rows:
        vis = vis or "private"
        if vis == "public":
            visible = True
        elif vis == "private":
            visible = (creator == caller)
        else:  # 'selected'
            try: allowed = json.loads(allowed_json) if allowed_json else []
            except Exception: allowed = []
            visible = (creator == caller) or (caller in allowed)
        if not visible: continue
        try: config = json.loads(cfg) if cfg else {}
        except Exception: config = {}
        out.append({"id": pid, "name": name, "config": config, "created_by": creator,
                    "created_at": created_at, "visibility": vis,
                    "allowed_users": (json.loads(allowed_json) if allowed_json else []),
                    "mine": (creator == caller)})
    out.sort(key=lambda x: x["created_at"] or "", reverse=True)
    return jsonify(out)

@app.route("/api/column_presets", methods=["POST"])
def save_column_preset():
    data = request.json or {}
    name = str(data.get("name","")).strip()
    config = data.get("config") or {}
    creator = str(data.get("created_by","")).strip() or "Unknown"
    visibility = str(data.get("visibility","private")).strip().lower()
    if visibility not in ("private","public","selected"): visibility = "private"
    allowed_users = data.get("allowed_users") or []
    if not name: return jsonify({"ok": False, "error": "Name is required"}), 400
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    db_exec("""INSERT INTO column_presets(name,config_json,created_by,created_at,visibility,allowed_users_json)
               VALUES(?,?,?,?,?,?)""",
            (name, json.dumps(config), creator, now, visibility, json.dumps(allowed_users)))
    return jsonify({"ok": True})

@app.route("/api/column_presets/<int:pid>", methods=["DELETE"])
def delete_column_preset(pid):
    caller = str(request.args.get("caller","")).strip()
    row = db_query("SELECT created_by FROM column_presets WHERE id=?", (pid,))
    if not row: return jsonify({"ok": False, "error": "Not found"}), 404
    if row[0][0] != caller:
        return jsonify({"ok": False, "error": "Only the creator can delete this preset"}), 403
    db_exec("DELETE FROM column_presets WHERE id=?", (pid,))
    return jsonify({"ok": True})

@app.route("/api/saved_searches/<name>",methods=["GET"])
def get_saved_search(name):
    c = _saved_search_get(name)
    if c is None: return jsonify({"error":"Not found"}),404
    return _no_store(jsonify(c))

@app.route("/api/saved_searches/<name>",methods=["DELETE"])
def delete_saved_search(name):
    # Soft delete: moves it to "Deleted" in Manage Saved Searches, where it can be restored
    _saved_searches.pop(name,None)
    db_exec("UPDATE saved_searches SET deleted_at=? WHERE name=?", (_ss_now(), name))
    return jsonify({"ok":True})

CONTACT_HDRS=["Phone","Email","Address 1","Address 2","Town","County","Postcode",
              "Activities","Call Status","Comment","Called By","Call Timestamp"]

def get_contact_details(reg):
    COLS={"registered_charity_number","charity_contact_phone","charity_contact_email",
          "charity_contact_address1","charity_contact_address2","charity_contact_address3",
          "charity_contact_address4","charity_contact_postcode","charity_activities"}
    for row in stream_zip_csv(CHARITY_URL,COLS):
        if row.get("registered_charity_number","").strip()==str(reg).strip():
            return {"phone":row.get("charity_contact_phone",""),"email":row.get("charity_contact_email",""),
                    "address1":row.get("charity_contact_address1",""),"address2":row.get("charity_contact_address2",""),
                    "town":row.get("charity_contact_address3",""),"county":row.get("charity_contact_address4",""),
                    "postcode":row.get("charity_contact_postcode",""),"activities":row.get("charity_activities","")}
    return {}

def contact_row(reg,page):
    d=get_contact_details(reg); key=f"{page}|{reg}"; cal=_called_log.get(key,{})
    return[d.get("phone",""),d.get("email",""),d.get("address1",""),d.get("address2",""),
           d.get("town",""),d.get("county",""),d.get("postcode",""),d.get("activities",""),
           _statuses.get(key,""),_comments.get(key,""),cal.get("called_by",""),cal.get("timestamp","")]

def csv_response(rows,headers,filename):
    def gen():
        buf=io.StringIO(); w=csv.writer(buf)
        w.writerow(headers); yield buf.getvalue(); buf.seek(0); buf.truncate()
        for row in rows:
            w.writerow(row); yield buf.getvalue(); buf.seek(0); buf.truncate()
    return Response(stream_with_context(gen()),mimetype="text/csv",
                    headers={"Content-Disposition":f"attachment; filename={filename}"})

@app.route("/download/prospects")
def dl_prospects():
    lf=request.args.get("list","all"); cached=cache_get("prospects")
    if not cached: return "Load Prospects tab first.",400
    map_={"best":"Best Immediate","readiness":"Readiness Package","contract":"Contract Growth","retention":"Retention/Replacement"}
    items=[]; seen=set()
    if lf=="all":
        for k,l in map_.items():
            for c in cached["lists"].get(k,[]):
                if c["reg_number"] not in seen: seen.add(c["reg_number"]); items.append((c,l))
    else:
        l=map_.get(lf,lf)
        for c in cached["lists"].get(lf,[]): items.append((c,l))
    hdrs=["Charity Number","Charity Name","Website","Prospect List","Total Income","Total Expenditure",
          "Gov Grants","Gov Contracts","Statutory Total","Statutory %","Prev Statutory","Financial Year"]+CONTACT_HDRS
    rows=[]
    for c,label in items:
        f=c.get("financials",{}); reg=c.get("reg_number","")
        rows.append([reg,c.get("name",""),c.get("website",""),label,f.get("total_income",0),
                     f.get("total_expenditure",0),f.get("gov_grants",0),f.get("gov_contracts",0),
                     f.get("statutory",0),f.get("stat_pct",0),f.get("prev_statutory",0),f.get("fin_year","")]
                    +contact_row(reg,"prospects"))
    return csv_response(rows,hdrs,f"Statutory_Prospects_{datetime.utcnow().strftime('%Y%m%d')}.csv")

@app.route("/download/new_charities")
def dl_new():
    days=request.args.get("days","30"); cached=cache_get(f"new_{days}")
    if not cached: return "Load New Charities tab first.",400
    hdrs=["Charity Number","Charity Name","Date Registered","Website","Status"]+CONTACT_HDRS
    rows=[[c["reg_number"],c["name"],c["date_registered"],c["website"],c["status"]]
          +contact_row(c["reg_number"],"new") for c in cached["charities"]]
    return csv_response(rows,hdrs,f"New_Charities_{days}days_{datetime.utcnow().strftime('%Y%m%d')}.csv")

@app.route("/download/late_accounts")
def dl_late():
    cached=cache_get("late")
    if not cached: return "Load Late Accounts tab first.",400
    def sev(m): return "Severe" if m>12 else "Moderate" if m>=6 else "Recent"
    hdrs=["Charity Number","Charity Name","Due Date","Months Late","Latest Income","Severity"]+CONTACT_HDRS
    rows=[[c["reg_number"],c["name"],c["due_date"],c["months_late"],c["latest_income"],sev(c["months_late"])]
          +contact_row(c["reg_number"],"late") for c in cached["charities"]]
    return csv_response(rows,hdrs,f"Late_Accounts_{datetime.utcnow().strftime('%Y%m%d')}.csv")

@app.route("/download/old_charities")
def dl_old():
    cached=cache_get("old_charities")
    if not cached: return "Load Old Charities tab first.",400
    hdrs=["Charity Number","Charity Name","Website","Date Registered","Age (Years)","Latest Income","Financial Year"]+CONTACT_HDRS
    rows=[[c["reg_number"],c["name"],c["website"],c["date_registered"],c["age_years"],c["total_income"],c["fin_year"]]
          +contact_row(c["reg_number"],"old") for c in cached["charities"]]
    return csv_response(rows,hdrs,f"Old_Charities_{datetime.utcnow().strftime('%Y%m%d')}.csv")

@app.route("/api/debug")
def debug(): return jsonify({"status":dict(_bg_status),"cache":list(_cache.keys())})

# ── Users / Callers API ────────────────────────────────────────────────────────
@app.route("/api/users", methods=["GET"])
def get_users():
    """Caller names, used for the Caller filter in reports.

    Callers now come from the login accounts rather than the old editable
    caller list — whoever is signed in is who the call is attributed to. Names
    already present in the call log are included as well, so historical calls
    made under the previous system can still be filtered on."""
    names = []
    for r in (db_query("SELECT display_name, username FROM app_users WHERE disabled=0") or []):
        n = _auth_caller_name({"display_name": r[0], "username": r[1]})
        if n and n not in names: names.append(n)
    for r in (db_query("SELECT DISTINCT called_by FROM called_log WHERE called_by IS NOT NULL AND TRIM(called_by) <> ''") or []):
        n = str(r[0]).strip()
        if n and n not in names: names.append(n)
    global _users
    _users = sorted(names, key=lambda x: x.lower())
    return jsonify(_users)

@app.route("/api/db/refresh", methods=["GET","POST"])
def db_refresh():
    """Reload all in-memory state from DB. Call this after editing the DB manually."""
    try:
        db_load_state()
        return jsonify({"ok": True, "users": len(_users),
                        "statuses": len(_statuses),
                        "comments": len(_comments),
                        "called_log": len(_called_log),
                        "saved_searches": len(_saved_search_names())})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/api/users", methods=["POST"])
def add_user():
    data = request.json or {}
    name = str(data.get("name","")).strip()
    if not name or len(name) > 60:
        return jsonify({"ok":False,"error":"Invalid name"}), 400
    if name not in _users:
        _users.append(name)
        db_exec("INSERT OR IGNORE INTO users(name) VALUES(?)", (name,))
    return jsonify({"ok":True,"users":_users})

@app.route("/api/users/<name>", methods=["DELETE"])
def delete_user(name):
    if name in _users and name != "Muhanna":
        _users.remove(name)
        db_exec("DELETE FROM users WHERE name=?", (name,))
    return jsonify({"ok":True,"users":_users})

# ── Called log now stores caller name ─────────────────────────────────────────
@app.route("/api/mark_called_by", methods=["POST"])
def mark_called_by():
    """Mark called with a specific caller name. toggle=False means always set (JS handles toggle)."""
    data   = request.json or {}
    reg    = str(data.get("reg_number","")).strip()
    page   = str(data.get("page","")).strip()
    name   = str(data.get("name","")).strip()
    caller = str(data.get("caller","")).strip() or "Unknown"
    do_toggle = data.get("toggle", True)
    set_called = data.get("called", None)   # explicit desired state, if provided
    if not reg or not page:
        return jsonify({"ok":False,"error":"Missing reg_number or page"}), 400
    key = f"{page}|{reg}"
    # Un-mark: explicit called=False, or legacy toggle of an already-called row
    if set_called is False or (set_called is None and do_toggle and key in _called_log):
        if key in _called_log:
            del _called_log[key]
            _called_log_changed()
            db_exec("DELETE FROM called_log WHERE key=?", (key,))
        try:
            db_exec("UPDATE calling_batch SET completed=0 WHERE active=1 AND reg_number=?", (reg,))
        except Exception: pass
        return jsonify({"ok":True,"marked":False})
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    _called_log[key] = {
        "reg_number": reg, "name": name, "page": page,
        "called_by": caller, "timestamp": ts
    }
    _called_log_changed()
    db_exec("INSERT OR REPLACE INTO called_log(key,reg_number,page,name,called_by,timestamp,data) VALUES(?,?,?,?,?,?,?)",
            (key, reg, page, name, caller, ts, "{}"))
    # Also flag the active Daily-Calling batch row as completed so the X/100 progress
    # count and the "✓ done" chip stay consistent with the green called-row state.
    try:
        db_exec("UPDATE calling_batch SET completed=1 WHERE active=1 AND reg_number=?", (reg,))
    except Exception as e:
        print(f"  mark_called_by batch-complete error: {e}")
    return jsonify({"ok":True,"marked":True,"caller":caller})

# ── Milestone charities (approaching age anniversary with zero statutory) ──────
def compute_milestones(milestone_years):
    """Find charities reaching milestone_years around now.
    Normally: anniversary in the next 12 months.
    For the 1-year milestone we also include charities whose anniversary passed in the
    last 7 days (so callers can catch 'just turned 1') — i.e. a small look-back window."""
    today      = datetime.utcnow().date()
    # Upcoming window: registered between (today - years - 1yr) and (today - years)
    cutoff_hi = today.replace(year=today.year - milestone_years)
    cutoff_lo = today.replace(year=today.year - milestone_years - 1)
    # Small look-back: also catch anniversaries that passed in the last 7 days.
    # A charity that turned `years` exactly N days ago was registered `years` years
    # before (today - N). So extend the high cutoff forward by 7 days.
    from datetime import timedelta as _td
    cutoff_hi = cutoff_hi + _td(days=7)

    PC={"registered_charity_number","income_from_government_grants",
        "income_from_government_contracts","total_gross_income","fin_period_end_date"}
    CC={"registered_charity_number","charity_name","date_of_registration",
        "charity_registration_status","charity_contact_web",
        "charity_contact_phone","charity_contact_email",
        "charity_contact_address3","charity_contact_address4",
        "charity_activities","charity_type"}

    # Get parta latest per charity
    pl = {}
    for row in stream_zip_csv(PARTA_URL, PC):
        reg = row.get("registered_charity_number","").strip()
        if not reg: continue
        yr = row.get("fin_period_end_date","")[:10]
        if reg not in pl or yr > pl[reg].get("fin_period_end_date",""): pl[reg] = row

    results = []
    for row in stream_zip_csv(CHARITY_URL, CC):
        if row.get("charity_registration_status","").upper().strip() not in ("REGISTERED","R"): continue
        dt = row.get("date_of_registration","")[:10]
        if not dt or len(dt) < 10: continue
        try:
            reg_date = datetime.strptime(dt, "%Y-%m-%d").date()
        except: continue
        # Check if registration date falls in the milestone window
        if not (cutoff_lo < reg_date <= cutoff_hi): continue
        reg = row.get("registered_charity_number","").strip()
        if not reg: continue
        fin = pl.get(reg,{})
        gg  = float(fin.get("income_from_government_grants","") or 0)
        gc  = float(fin.get("income_from_government_contracts","") or 0)
        if gg + gc > 0: continue  # skip if has statutory income
        ti  = float(fin.get("total_gross_income","") or 0)
        # Calculate exact anniversary date
        try:
            anniversary = reg_date.replace(year=reg_date.year + milestone_years)
        except ValueError:
            anniversary = reg_date.replace(year=reg_date.year + milestone_years, day=28)
        months_to_go = round((anniversary - today).days / 30.4, 1)
        days_to_go = (anniversary - today).days
        web = row.get("charity_contact_web","")
        results.append({
            "reg_number":   reg,
            "name":         row.get("charity_name","") or reg,
            "website":      web if web not in ("nan","None") else "",
            "phone":        row.get("charity_contact_phone",""),
            "email":        row.get("charity_contact_email",""),
            "town":         row.get("charity_contact_address3",""),
            "county":       row.get("charity_contact_address4",""),
            "date_registered": dt,
            "age_years":    today.year - reg_date.year,
            "milestone":    milestone_years,
            "anniversary_date": str(anniversary),
            "months_to_anniversary": months_to_go,
            "days_to_anniversary": days_to_go,
            "just_completed": (-7 <= days_to_go < 0),   # anniversary passed in last 7 days
            "within_week":    (0 <= days_to_go <= 7),    # anniversary within next 7 days
            "total_income": ti,
            "fin_year":     fin.get("fin_period_end_date","")[:4],
            "activities":   row.get("charity_activities",""),
            "charity_type": row.get("charity_type",""),
        })
    results.sort(key=lambda x: x.get("anniversary_date",""))
    return {"charities": results, "count": len(results),
            "milestone": milestone_years, "generated": datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")}

# ── Daily Calling — top 100 priority-ranked contacts ────────────────────────────
import math as _math

# Both of these used to scan the whole call log for every charity they were
# asked about. Loading a 100-row calling batch calls them once per row, so with
# ~1,500 log entries that was ~300,000 scans per request — the reason Daily
# Calling felt slow, and it got worse with every call logged. They now share an
# index built once and rebuilt only when the log actually changes or the day
# rolls over, turning each check into a single set lookup.
_called_index = {"stamp": None, "ever": set(), "today": set()}
_called_log_version = [0]
def _called_log_changed():
    """Called wherever _called_log is mutated. Length alone isn't enough to
    detect a change — overwriting an existing entry leaves it identical — so a
    version counter is bumped explicitly instead."""
    _called_log_version[0] += 1
def _called_index_get():
    today = datetime.utcnow().strftime("%Y-%m-%d")
    stamp = (len(_called_log), today, _called_log_version[0])
    if _called_index["stamp"] != stamp:
        ever, todays = set(), set()
        for v in _called_log.values():
            reg = str(v.get("reg_number"))
            if not reg: continue
            ever.add(reg)
            if str(v.get("timestamp","")).startswith(today):
                todays.add(reg)
        _called_index.update({"stamp": stamp, "ever": ever, "today": todays})
    return _called_index

def _called_today(reg):
    """True if this charity was called today (UTC), per call_log timestamps."""
    return str(reg) in _called_index_get()["today"]

def _ever_called(reg):
    return str(reg) in _called_index_get()["ever"]

def priority_score(c):
    """
    Composite 0–100 score blending Opportunity (40), Urgency (30), Freshness (30).
    Adapts to whatever fields a charity has — missing fields use neutral defaults
    so no list type is unfairly penalised. Returns (score, breakdown).
    """
    ti   = flt(c.get("total_income"))
    stat = flt(c.get("statutory"))
    pstat= flt(c.get("prev_statutory"))
    reg  = c.get("reg_number","")

    # ── Opportunity (0–40): deal size via log-scaled income + statutory exposure ──
    # £50k→~10pts, £500k→~25pts, £3m→~38pts (log curve). Statutory adds up to +12.
    opp = 0.0
    if ti > 0:
        opp = min(28.0, (_math.log10(max(ti,1)) - 4.0) * 14.0)   # log10(10k)=4 → 0
        opp = max(0.0, opp)
    if stat > 0:
        opp += min(12.0, (_math.log10(max(stat,1)) - 4.0) * 8.0)
        opp = min(40.0, opp)
    if ti <= 0 and stat <= 0:
        opp = 14.0   # neutral default for lists without financials (e.g. Newly Registered)

    # ── Urgency (0–30): declining trend, lateness, approaching anniversary ────────
    urg = 0.0
    if pstat > 0 and stat < pstat:                       # statutory funding declining
        drop = (pstat - stat) / pstat
        urg += min(16.0, drop * 16.0)
    ml = flt(c.get("months_late"))
    if ml > 0:                                           # late accounts
        urg += min(16.0, ml * 1.2)
    mta = c.get("months_to_anniversary")
    if mta is not None and mta != "":
        try:
            m = float(mta)
            if 0 <= m <= 12: urg += (12.0 - m) / 12.0 * 14.0   # closer = more urgent
        except: pass
    if c.get("spend_over_income"):
        urg += 8.0
    urg = min(30.0, urg)
    if urg == 0.0:
        urg = 6.0    # small neutral baseline

    # ── Freshness (0–30): uncalled floats to top; called-today drops ─────────────
    if _called_today(reg):
        fresh = 0.0
    elif _ever_called(reg):
        fresh = 12.0
    else:
        fresh = 30.0

    total = round(opp + urg + fresh, 1)
    return total, {"opportunity": round(opp,1), "urgency": round(urg,1), "freshness": fresh}

def _normalize_for_calling(c, source):
    """Map any list's charity dict into the common shape the calling page uses."""
    fin = c.get("financials",{}) or {}
    ti   = c.get("total_income", fin.get("total_income", c.get("latest_income","")))
    stat = fin.get("statutory","")
    pstat= fin.get("prev_statutory","")
    spend_over = any(f.get("label","").startswith("Spend") for f in fin.get("flags",[]))
    # Human-readable "which data from the source" label, shown in its own column
    # and fed to the AI insight so the caller knows why this charity is on the list.
    detail = ""
    try:
        if source == "Anniversary Watch" or c.get("milestone"):
            ms = c.get("milestone")
            if ms:
                yr = int(ms)
                yrtxt = "1 year" if yr == 1 else f"{yr} years"
                dta = c.get("days_to_anniversary")
                when = ""
                if c.get("within_week"): when = " · due within a week"
                elif c.get("just_completed"): when = " · just reached"
                elif isinstance(c.get("months_to_anniversary"), (int, float)):
                    m = c.get("months_to_anniversary")
                    if m is not None and m >= 0: when = f" · in ~{round(m)} mo"
                detail = f"🎂 {yrtxt} anniversary{when}"
        elif source == "Late Accounts" or c.get("months_late") not in ("", None):
            ml = c.get("months_late")
            try:
                mlv = float(ml)
                band = "Over 12 mo late" if mlv >= 12 else ("6–12 mo late" if mlv >= 6 else "Under 6 mo late")
                detail = f"⏰ {band} ({round(mlv)} mo)"
            except Exception:
                if ml: detail = f"⏰ {ml} months late"
        elif source == "Newly Registered":
            dr = str(c.get("date_registered","") or "")[:10]
            if dr:
                try:
                    from datetime import datetime as _dt
                    days = (_dt.utcnow().date() - _dt.strptime(dr, "%Y-%m-%d").date()).days
                    detail = f"📰 Registered {days} days ago"
                except Exception:
                    detail = f"📰 Registered {dr}"
        elif source == "40+ Yrs Zero Statutory":
            detail = "🏛️ 40+ yrs · no statutory income"
        elif source == "Prospect Lists":
            detail = "📋 Prospect list"
        elif source == "Charity Search":
            detail = "🔍 Saved search"
    except Exception:
        detail = ""
    return {
        "reg_number": c.get("reg_number",""),
        "name": c.get("name",""),
        "phone": c.get("phone",""),
        "email": c.get("email",""),
        "website": c.get("website",""),
        "town": c.get("town",""),
        "county": c.get("county",""),
        "total_income": ti,
        "statutory": stat,
        "prev_statutory": pstat,
        "months_late": c.get("months_late",""),
        "months_to_anniversary": c.get("months_to_anniversary",""),
        "milestone": c.get("milestone",""),
        "date_registered": c.get("date_registered",""),
        "days_to_anniversary": c.get("days_to_anniversary",""),
        "within_week": c.get("within_week", False),
        "just_completed": c.get("just_completed", False),
        "spend_over_income": spend_over,
        "removed": bool(c.get("removed", False)),
        "source": source,
        "source_detail": detail,
        "activities": c.get("activities",""),
        "latest_expenditure": c.get("latest_expenditure",""),
        "charity_type": c.get("charity_type",""),
    }

def _collect_from_cache():
    """Gather charities from all cached lists, tagged by source. Returns dict source→list."""
    pools = {}
    # Prospects (nested lists)
    p = cache_get("prospects", max_age=86400)
    if p and p.get("lists"):
        merged = {}
        for sub in ("best","readiness","contract","retention"):
            for c in p["lists"].get(sub,[]):
                merged[c.get("reg_number")] = c   # dedupe across sublists
        pools["Prospect Lists"] = list(merged.values())
    # Newly Registered (default 30d window)
    for k in ("new_30","new_60","new_90"):
        n = cache_get(k, max_age=86400)
        if n and n.get("charities"):
            pools["Newly Registered"] = n["charities"]; break
    # Late Accounts
    l = cache_get("late", max_age=86400)
    if l and l.get("charities"):
        pools["Late Accounts"] = l["charities"]
    # 40+ Zero Statutory
    o = cache_get("old_charities", max_age=86400)
    if o and o.get("charities"):
        pools["40+ Yrs Zero Statutory"] = o["charities"]
    # Anniversary Watch — merge any cached milestone windows (incl. 1-year)
    anniv = {}
    for k in ("milestones_1","milestones_5","milestones_10","milestones_15","milestones_20",
              "milestones_25","milestones_30","milestones_40","milestones_45","milestones_50"):
        m = cache_get(k, max_age=86400)
        if m and m.get("charities"):
            for c in m["charities"]:
                anniv[c.get("reg_number")] = c
    if anniv:
        pools["Anniversary Watch"] = list(anniv.values())
    return pools

CALLING_CATEGORIES = {
    "all": "All combined",
    "prospects": "Prospect Lists",
    "new": "Newly Registered",
    "late": "Late Accounts",
    "old": "40+ Yrs Zero Statutory",
    "milestones": "Anniversary Watch",
    "search": "Charity Search (saved)",
}

def _rank_calling_pool(category, filters=None):
    """Return (scored_sorted_list, error_response_or_None) for a calling category."""
    filters = filters or {}
    pools = _collect_from_cache()
    if category == "search":
        saved_name = str(filters.get("saved_search","")).strip()
        if not saved_name:
            names = _saved_search_names(for_calling=True)
            return [], jsonify({"charities":[], "count":0, "category":category,
                "category_label": CALLING_CATEGORIES.get(category,category),
                "note": ("Pick a saved search from the 'Saved Search' filter above, then Generate."
                         if names else
                         "No saved searches yet. Save one from the Charity Search (Advanced) page first.")})
        crit = _saved_search_get(saved_name)
        if not isinstance(crit, dict):
            return [], jsonify({"charities":[], "count":0, "category":category,
                "category_label": CALLING_CATEGORIES.get(category,category),
                "note": f"Saved search '{saved_name}' was not found — it may have been deleted."})
        # Run the saved search live (saved searches only store filter criteria, not
        # results, so results always reflect the current Charity Commission data).
        # This limit needs enough headroom to skip PAST every charity already
        # called from this search and still reach a full next 100. It used to be
        # 300, on the reasoning that "Daily Calling only ever uses the top 100" —
        # but that assumed already-called charities stayed in the list. Now that
        # they're correctly excluded (see api_calling_batch_generate), a caller
        # 200 calls into a saved search had only 100 candidates left, and once
        # past 300 would have had none at all, which is what caused "the next 100
        # isn't coming up". Still bounded, so a broad saved search can't pull
        # unbounded rows into memory.
        rows, _truncated = _run_advanced_search(crit, limit=3000)
        if not rows:
            return [], jsonify({"charities":[], "count":0, "category":category,
                "category_label": CALLING_CATEGORIES.get(category,category),
                "note": f"Saved search '{saved_name}' returned no charities."})
        src_map = {f"Charity Search (saved: {saved_name})": rows}
    elif category == "all":
        src_map = pools
    else:
        label = CALLING_CATEGORIES.get(category)
        if label and label in pools:
            src_map = {label: pools[label]}
        else:
            return [], jsonify({"charities":[], "count":0, "category":category,
                "category_label": CALLING_CATEGORIES.get(category,category), "status":"not_loaded",
                "note":f"Open the '{CALLING_CATEGORIES.get(category,category)}' tab once to load its data, then return here."})
    if not src_map:
        return [], jsonify({"charities":[], "count":0, "category":category,
            "category_label": CALLING_CATEGORIES.get(category,category), "status":"not_loaded",
            "note":"No list data is loaded yet. Open the list tabs once to load them, then return here."})
    seen = {}
    for source, rows in src_map.items():
        for c in rows:
            reg = c.get("reg_number","")
            if not reg or reg in seen: continue
            if c.get("removed"): continue
            seen[reg] = _normalize_for_calling(c, source)
    scored = []
    for reg, c in seen.items():
        sc, breakdown = priority_score(c)
        c["priority"] = sc
        c["priority_breakdown"] = breakdown
        c["called_today"] = _called_today(reg)
        c["ever_called"] = _ever_called(reg)
        c["band"] = "high" if sc>=65 else ("med" if sc>=45 else "low")
        scored.append(c)
    scored.sort(key=lambda x: x["priority"], reverse=True)
    return scored, None

@app.route("/api/daily_calling")
def api_daily_calling():
    category = request.args.get("category","all").strip().lower()
    filters = {"saved_search": request.args.get("saved_search","")}
    scored, err = _rank_calling_pool(category, filters)
    if err is not None:
        return err
    # Apply the same already-called exclusion the batch generator uses, so this
    # preview shows what would actually be generated rather than the raw pool.
    # Without this the preview listed charities that had already been worked
    # through — the "it's showing the previous call list" symptom — even though
    # generating would (now) correctly skip them.
    retry_states = _retry_states_map()
    def _eligible(reg):
        if not _ever_called(reg): return True
        rs = retry_states.get(str(reg))
        return bool(rs and rs.get("retry_due"))
    scored = [c for c in scored
              if _eligible(c["reg_number"]) and c["reg_number"] not in _calling_excl]
    top = scored[:100]
    called_today_count = sum(1 for c in top if c["called_today"])
    return jsonify({
        "charities": top,
        "count": len(top),
        "total_pool": len(scored),
        "called_today": called_today_count,
        "category": category,
        "category_label": CALLING_CATEGORIES.get(category, category),
        "generated": datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC"),
    })

def _load_active_batch():
    """Read the active batch from DB, freshen called/contact state, return list."""
    rows = db_query("SELECT reg_number,position,completed,data FROM calling_batch WHERE active=1 ORDER BY position ASC")
    outcomes = _latest_outcomes_map()
    retry_states = _retry_states_map()
    out = []
    for reg, pos, completed, data in rows:
        try: c = json.loads(data) if data else {}
        except Exception: c = {}
        c["reg_number"] = reg
        ov = _contact_overrides.get(reg) or {}
        if ov.get("phone"):   c["phone"]   = ov["phone"]
        if ov.get("email"):   c["email"]   = ov["email"]
        if ov.get("website"): c["website"] = ov["website"]
        c["completed"]    = int(completed or 0)
        c["called_today"] = _called_today(reg)
        c["ever_called"]  = _ever_called(reg)
        c["outcome"]      = outcomes.get(str(reg), "")
        rs = retry_states.get(str(reg)) or {}
        c["retry_count"]     = rs.get("retry_count", 0)
        c["retry_at"]        = rs.get("retry_at", "")
        c["retry_due"]       = rs.get("retry_due", False)
        c["retry_exhausted"] = rs.get("retry_exhausted", False)
        # Safe, additive-only repair: if the ground-truth call log shows this
        # charity WAS genuinely called today but the batch row's completed flag
        # doesn't reflect that (e.g. left over from an earlier bug), restore it.
        # This only ever SETS completed — it never clears/resets it — so it can
        # only repair missing data, never remove genuine progress.
        if c["called_today"] and not c["completed"]:
            c["completed"] = 1
            db_exec("UPDATE calling_batch SET completed=1 WHERE active=1 AND reg_number=?", (reg,))
        out.append(c)
    return out

def _history_export_regs(data):
    """Resolve which charities an export covers: the ticked ones, or — for "all items" —
    the full list matching the filters the History view is using (not just one page)."""
    regs = [str(r).strip() for r in (data.get("regs") or []) if str(r).strip()]
    mode = str(data.get("mode","")).strip()
    if mode == "all" or not regs:
        flt = data.get("filters") or {}
        full = _build_call_history_rows(
            called_from=str(flt.get("called_from","")).strip(),
            called_to=str(flt.get("called_to","")).strip(),
            fu_from=str(flt.get("fu_from","")).strip(),
            fu_to=str(flt.get("fu_to","")).strip(),
            q=str(flt.get("q","")).strip(),
            outcome_filter=str(flt.get("outcome","")).strip(),
            xf=_hist_filters_from(flt))
        regs = [r["reg_number"] for r in full]
    return list(dict.fromkeys(regs))

# ── Charity Commission data for the Call History export ───────────────────────
# One bulk file per dataset on the register download page. Every column in every file
# is exported (column names are read from the file itself, so nothing is dropped and
# nothing has to be hard-coded). Each file is read with a fast pre-filter that only
# builds a row for the charities being exported.
CC_FILE = lambda name: f"{BULK_BASE}/publicextract.{name}.zip"
_CC_DROP = {"registered_charity_number","linked_charity_number","date_of_extract","organisation_number"}

def _cc_label(col):
    return str(col).replace("_", " ").strip().title()

def _cc_clean(v):
    """CC dates arrive as 2024-03-31T00:00:00 — keep just the date."""
    v = str(v or "").strip()
    if len(v) == 19 and v[10] == "T" and v.endswith("T00:00:00"):
        return v[:10]
    return v

_ILLEGAL_XL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
def _xl(v, limit=32000):
    """Make a value safe for an Excel cell (no control chars; under Excel's 32,767-char cap)."""
    if v is None or isinstance(v, (bool, int, float)): return v
    v = _ILLEGAL_XL.sub("", str(v))
    return v if len(v) <= limit else v[:limit] + " … [truncated]"

_NUM_RE = re.compile(r"^-?(0|[1-9]\d{0,14})(\.\d+)?$")
def _cc_numify(col, v):
    """Financial columns become real numbers so Excel can sort/sum them; identifiers stay text."""
    if v and _NUM_RE.match(v) and not any(t in col for t in ("number","phone","postcode","code","fax")):
        try: return float(v) if "." in v else int(v)
        except Exception: return v
    return v

def _cc_fetch(url, reg_bytes, handler):
    """Download one CC bulk file and call handler(cols, row) for the rows of the wanted
    charities only. Splits each line with a C-speed bytes split and only builds a dict on a
    hit — several times faster than parsing every row of a 200,000-row file."""
    tmp = tempfile.NamedTemporaryFile(prefix="ccx_", suffix=".zip", delete=False)
    path = tmp.name
    try:
        r = requests.get(url, timeout=240, stream=True)
        r.raise_for_status()
        for chunk in r.iter_content(chunk_size=1024*1024):
            if chunk: tmp.write(chunk)
        tmp.close()
        with zipfile.ZipFile(path) as z:
            with z.open(z.namelist()[0]) as f:
                cols = [c.strip().lower() for c in f.readline().decode("utf-8-sig", errors="replace").rstrip("\r\n").split("\t")]
                if "registered_charity_number" not in cols:
                    raise ValueError("no registered_charity_number column in " + url.split("/")[-1])
                ri, n = cols.index("registered_charity_number"), len(cols)
                for raw in f:
                    fields = raw.rstrip(b"\r\n").split(b"\t")
                    if ri >= len(fields) or fields[ri].strip() not in reg_bytes: continue
                    vals = [x.decode("utf-8", errors="replace").strip() for x in fields]
                    if len(vals) < n: vals += [""] * (n - len(vals))
                    handler(cols, {c: ("" if v.lower() in ("nan", "none") else v) for c, v in zip(cols, vals)})
        return cols
    finally:
        try:
            if not tmp.closed: tmp.close()
        except Exception: pass
        try: os.unlink(path)
        except Exception: pass

def _cc_dataset(key, name, reg_set, mode, cap=8):
    """mode: 'single' (the main register row), 'latest' (newest by financial period end),
    'join' (several rows per charity — kept, newest `cap`)."""
    t0 = time.time(); rows = {}
    reg_bytes = {r.encode() for r in reg_set}
    def h(cols, row):
        reg = row["registered_charity_number"]
        if mode == "single":
            cur = rows.get(reg)
            if cur is None or (str(cur.get("linked_charity_number","")) not in ("", "0")
                               and str(row.get("linked_charity_number","")) in ("", "0")):
                rows[reg] = row
        elif mode == "latest":
            cur = rows.get(reg)
            if cur is None or row.get("fin_period_end_date","") >= cur.get("fin_period_end_date",""):
                rows[reg] = row
        else:
            rows.setdefault(reg, []).append(row)
    cols = _cc_fetch(CC_FILE(name), reg_bytes, h)
    if mode == "join":
        rows = {k: v[-cap:][::-1] for k, v in rows.items()}
    return key, cols, rows, round(time.time() - t0, 1)

_CC_DATASETS = [  # key, file, mode, cap, friendly label
    ("charity",   "charity",                         "single", 0, "Register entry (all fields)"),
    ("parta",     "charity_annual_return_parta",     "latest", 0, "Annual return Part A (latest)"),
    ("partb",     "charity_annual_return_partb",     "latest", 0, "Annual return Part B (latest)"),
    ("gov",       "charity_governing_document",      "latest", 0, "Governing document"),
    ("names",     "charity_other_names",             "join",  20, "Other names"),
    ("regulators","charity_other_regulators",        "join",  10, "Other regulators"),
    ("trustees",  "charity_trustee",                 "join", 200, "Trustees"),
    ("reports",   "charity_published_report",        "join",   6, "Published reports"),
    ("arhist",    "charity_annual_return_history",   "join",   8, "Annual return history"),
    ("events",    "charity_event_history",           "join",   8, "Event history"),
]

def _cc_collect_all(regs, progress=None):
    """Read every CC dataset for the given charities (in parallel). A dataset that fails is
    reported on the 'Export info' sheet instead of failing the whole export."""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    reg_set = {str(r).strip() for r in regs if str(r).strip()}
    out = {"info": [], "enrich": {}}
    total = len(_CC_DATASETS) + 1
    done = [0]
    def tick(label):
        done[0] += 1
        if progress: progress(done[0], total, label)
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = {}
        for key, name, mode, cap, label in _CC_DATASETS:
            futs[ex.submit(_cc_dataset, key, name, reg_set, mode, cap)] = (key, label)
        futs[ex.submit(enrich_regs_for_export, list(reg_set))] = ("enrich", "What / Who / How, areas and policies")
        for fut in as_completed(futs):
            key, label = futs[fut]
            try:
                res = fut.result()
                if key == "enrich":
                    out["enrich"] = res
                    out["info"].append((label, "OK", len([1 for v in res.values() if any(v.values())]), ""))
                else:
                    _k, cols, rows, secs = res
                    out[key] = {"cols": cols, "rows": rows}
                    out["info"].append((label, "OK", len(rows), f"{secs}s"))
            except Exception as e:
                print(f"[history export] {label} failed: {e}")
                out["info"].append((label, "FAILED", 0, str(e)[:200]))
            tick(label)
    return out

def _build_history_workbook(regs, cc=None, progress=None):
    """The Call History workbook (bytes). Sheets: Call History (one row per charity: call
    data + caller notes + Charity Commission data when `cc` is given), CC Part B, Notes
    (every dashboard note), Calls (every call), Export info."""
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter
    regset = set(regs)
    tz = get_display_tz_name()

    # ── supporting data from our own database ──
    last_called, last_outcome, first_called, call_count, last_caller = {}, {}, {}, {}, {}
    call_rows, outcome_at = [], {}
    for rid, reg, page, phone, oc, notes, dur, cl, ts, synced in (db_query(
            "SELECT id, reg_number, page, phone_used, outcome, notes, duration_sec, caller, timestamp, synced_to_maximizer "
            "FROM call_log ORDER BY timestamp ASC, id ASC") or []):
        if reg not in regset: continue
        ts = str(ts or "")
        last_called[reg] = ts; first_called.setdefault(reg, ts); call_count[reg] = call_count.get(reg, 0) + 1
        if oc: last_outcome[reg] = oc
        if cl: last_caller[reg] = cl
        outcome_at[(reg, ts)] = oc or ""
        call_rows.append((reg, ts, cl or "", oc or "", phone or "", int(dur or 0), notes or "", "Yes" if synced else "No", page or ""))
    for reg, ts in (db_query("SELECT reg_number, MAX(timestamp) FROM called_log GROUP BY reg_number") or []):
        if reg in regset and ts and str(ts) > last_called.get(reg, ""):
            last_called[reg] = str(ts)
    followup = {}
    for reg, fat, done in (db_query("SELECT reg_number, follow_up_at, done FROM follow_ups ORDER BY follow_up_at ASC") or []):
        if reg in regset and not done and reg not in followup:
            followup[reg] = str(fat)
    batch_data, names = {}, {}
    for reg, d in (db_query("SELECT reg_number, data FROM calling_batch") or []):
        if reg in regset and reg not in batch_data:
            try:
                o = json.loads(d) if d else {}
                if o: batch_data[reg] = o
            except Exception: pass
    for reg, nm in (db_query("SELECT reg_number, name FROM called_log") or []):
        if reg in regset and nm: names[reg] = nm
    note_rows = []          # (reg, ts, caller, page, synced, text)
    notes_by_reg = {}
    for reg, page, text, cl, ts, synced in (db_query(
            "SELECT reg_number, page, text, caller, timestamp, synced_to_maximizer FROM comment_history ORDER BY id ASC") or []):
        if reg not in regset or not (text or "").strip(): continue
        note_rows.append((reg, str(ts or ""), cl or "", page or "", "Yes" if synced else "No", text))
        notes_by_reg.setdefault(reg, []).append((str(ts or ""), cl or "", text))
    current_comment = {}
    for k, t in _comments.items():
        reg = k.split("|", 1)[-1]
        if reg in regset and t and (reg not in current_comment or k.startswith("calling|")):
            current_comment[reg] = t
    sd_map = {}
    try:
        for r in _build_call_history_rows(): sd_map[r["reg_number"]] = r.get("source_detail", "")
    except Exception: pass

    cc = cc or {}
    cc_charity = (cc.get("charity") or {}); cc_a = (cc.get("parta") or {}); cc_b = (cc.get("partb") or {})
    cc_gov = (cc.get("gov") or {}); enrich = cc.get("enrich") or {}

    # ── column plan: (group, header, getter(reg) -> value) ──
    NAVY, TEAL, PURPLE, GREEN, ORANGE, GREY = "1E3A5F", "0F766E", "6B21A8", "15803D", "C2410C", "475569"
    cols_plan = []
    _used_hdr = set()
    def add(group, color, header, fn):
        if header in _used_hdr: header = f"{header} (CC)"     # e.g. "Charity Name" exists in both groups
        _used_hdr.add(header); cols_plan.append((group, color, header, fn))
    def name_of(reg):
        return (batch_data.get(reg, {}).get("name") or (cc_charity.get("rows", {}).get(reg) or {}).get("charity_name")
                or names.get(reg, "") or reg)
    def contacts_of(reg):
        ov = _contact_overrides.get(reg, {}) or {}
        contacts = ov.get("contacts") or []
        if contacts:
            cp = contacts[0]; cn, cr, cph, cem = cp.get("name",""), cp.get("role",""), cp.get("phone",""), cp.get("email","")
            extras = []
            for x in contacts[1:]:
                seg = x.get("name","") or ""
                if x.get("role"): seg += f" ({x['role']})"
                if x.get("phone"): seg += f" {x['phone']}"
                if x.get("email"): seg += f" {x['email']}"
                if seg.strip(): extras.append(seg.strip())
            if extras: cn = cn + "  ||  " + "  ||  ".join(extras)
            return ov, (cn, cr, cph, cem)
        return ov, (ov.get("name",""), ov.get("role",""), ov.get("cphone",""), ov.get("cemail",""))
    G1 = "Call History"
    add(G1, NAVY, "Charity Name", name_of)
    add(G1, NAVY, "Reg Number", lambda r: r)
    add(G1, NAVY, "Source", lambda r: batch_data.get(r, {}).get("source", ""))
    add(G1, NAVY, "Source Detail", lambda r: sd_map.get(r, ""))
    add(G1, NAVY, f"Last Called ({tz})", lambda r: utc_to_display_str(last_called.get(r, "")))
    add(G1, NAVY, "Latest Outcome", lambda r: last_outcome.get(r, ""))
    add(G1, NAVY, f"Follow-up Due ({tz})", lambda r: utc_to_display_str(followup.get(r, "")))
    add(G1, NAVY, "Stage", lambda r: _statuses.get(f"calling|{r}", ""))
    add(G1, NAVY, "Main Phone", lambda r: contacts_of(r)[0].get("phone") or batch_data.get(r, {}).get("phone", ""))
    add(G1, NAVY, "Main Email", lambda r: contacts_of(r)[0].get("email") or batch_data.get(r, {}).get("email", ""))
    add(G1, NAVY, "Website", lambda r: contacts_of(r)[0].get("website") or batch_data.get(r, {}).get("website", ""))
    add(G1, NAVY, "Contact Person", lambda r: contacts_of(r)[1][0])
    add(G1, NAVY, "Job Role", lambda r: contacts_of(r)[1][1])
    add(G1, NAVY, "Contact Phone", lambda r: contacts_of(r)[1][2])
    add(G1, NAVY, "Contact Email", lambda r: contacts_of(r)[1][3])
    add(G1, NAVY, "Total Income", lambda r: batch_data.get(r, {}).get("total_income", ""))
    add(G1, NAVY, "Statutory", lambda r: batch_data.get(r, {}).get("statutory", ""))
    add(G1, NAVY, "Newsletter", lambda r: bool(_newsletter.get(r)))
    G2 = "Caller Notes"
    add(G2, ORANGE, "Number of Calls", lambda r: call_count.get(r, 0))
    add(G2, ORANGE, f"First Called ({tz})", lambda r: utc_to_display_str(first_called.get(r, "")))
    add(G2, ORANGE, "Last Caller", lambda r: last_caller.get(r, ""))
    add(G2, ORANGE, "Current Comment", lambda r: current_comment.get(r, ""))
    def all_notes(r):
        lines = []
        for ts, cl, text in reversed(notes_by_reg.get(r, [])):
            oc = outcome_at.get((r, ts), "")
            lines.append(f"[{utc_to_display_str(ts)} · {cl or 'unknown'}{(' · ' + oc) if oc else ''}] {text.strip()}")
        return "\n\n".join(lines)
    add(G2, ORANGE, "All Notes (newest first)", all_notes)
    notes_col_idx = len(cols_plan)   # 1-based index of the All Notes column
    if cc:
        G3 = "Charity Commission — Register"
        for c in (cc_charity.get("cols") or []):
            if c == "registered_charity_number": continue
            add(G3, TEAL, _cc_label(c), (lambda c: lambda r: _cc_clean((cc_charity["rows"].get(r) or {}).get(c, "")))(c))
        G4 = "Charity Commission — What / Who / How, areas, policies"
        for k, lbl in (("what","What it does"),("who","Who it helps"),("how","How it helps"),("region","Region"),
                       ("local_authority","Local authority"),("country","Country"),("policy","Policies")):
            add(G4, GREEN, lbl, (lambda k: lambda r: (enrich.get(r) or {}).get(k, ""))(k))
        G5 = "Charity Commission — Annual return Part A (latest)"
        for c in (cc_a.get("cols") or []):
            if c in _CC_DROP: continue
            add(G5, PURPLE, _cc_label(c), (lambda c: lambda r: _cc_numify(c, _cc_clean((cc_a["rows"].get(r) or {}).get(c, ""))))(c))
        G6 = "Charity Commission — Governing document"
        for c in (cc_gov.get("cols") or []):
            if c in _CC_DROP: continue
            add(G6, GREY, _cc_label(c), (lambda c: lambda r: _cc_clean((cc_gov["rows"].get(r) or {}).get(c, "")))(c))
        G7 = "Charity Commission — Trustees, other names & regulators, filings"
        def condense(row):
            return "; ".join(f"{_cc_label(k)}: {_cc_clean(v)}" for k, v in row.items() if v and k not in _CC_DROP)
        def trustee_names(r):
            rows = ((cc.get("trustees") or {}).get("rows") or {}).get(r) or []
            out = []
            for row in reversed(rows):   # back to file order
                nm = row.get("trustee_name") or row.get("name") or ""
                out.append(nm if nm else condense(row))
            return "; ".join(dict.fromkeys(x for x in out if x))
        add(G7, GREY, "Trustees", trustee_names)
        add(G7, GREY, "Number of Trustees", lambda r: len(((cc.get("trustees") or {}).get("rows") or {}).get(r) or []))
        for key, lbl in (("names","Other names"),("regulators","Other regulators"),("reports","Published reports"),
                         ("arhist","Annual return history"),("events","Event history")):
            add(G7, GREY, lbl, (lambda key: lambda r: "\n".join(dict.fromkeys(condense(x) for x in (((cc.get(key) or {}).get("rows") or {}).get(r) or []))))(key))

    wb = Workbook(write_only=True)
    def hdr_cell(ws, text, color):
        c = WriteOnlyCell(ws, value=text)
        c.font = Font(name="Arial", bold=True, color="FFFFFF", size=11)
        c.fill = PatternFill("solid", fgColor=color)
        c.alignment = Alignment(horizontal="left", vertical="center", wrap_text=False)
        return c
    def width_for(header):
        return max(12, min(40, len(header) + 4))

    # ── Sheet 1: Call History ──
    ws = wb.create_sheet("Call History")
    for i, (g, color, h, fn) in enumerate(cols_plan, 1):
        w = 80 if i == notes_col_idx else (50 if "Activities" in h or "Objects" in h else width_for(h))
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.freeze_panes = "C3"
    seen = set(); grow = []
    for g, color, h, fn in cols_plan:
        grow.append(hdr_cell(ws, g if g not in seen else None, color)); seen.add(g)
    ws.append(grow)
    ws.append([hdr_cell(ws, h, color) for g, color, h, fn in cols_plan])
    for n_, reg in enumerate(regs, 1):
        row = []
        for g, color, h, fn in cols_plan:
            try: v = fn(reg)
            except Exception: v = ""
            row.append(_xl(v))
        ws.append(row)
        if progress and n_ % 500 == 0: progress(None, None, f"Writing rows {n_} of {len(regs)}")
    ws.auto_filter.ref = f"A2:{get_column_letter(len(cols_plan))}{len(regs) + 2}"

    # ── Sheet 2: Part B ──
    if cc_b.get("cols"):
        ws2 = wb.create_sheet("CC Financials (Part B)")
        bcols = [c for c in cc_b["cols"] if c not in _CC_DROP]
        ws2.column_dimensions["A"].width = 30; ws2.column_dimensions["B"].width = 12
        for i, c in enumerate(bcols, 3): ws2.column_dimensions[get_column_letter(i)].width = width_for(_cc_label(c))
        ws2.freeze_panes = "C2"
        ws2.append([hdr_cell(ws2, "Charity Name", PURPLE), hdr_cell(ws2, "Reg Number", PURPLE)] + [hdr_cell(ws2, _cc_label(c), PURPLE) for c in bcols])
        for reg in regs:
            r_ = cc_b["rows"].get(reg)
            if not r_: continue
            ws2.append([_xl(name_of(reg)), reg] + [_xl(_cc_numify(c, _cc_clean(r_.get(c, "")))) for c in bcols])

    # ── Sheet 3: Notes (every dashboard note, newest first per charity) ──
    ws3 = wb.create_sheet("Notes")
    for L, w in zip("ABCDEFG", (30, 12, 18, 18, 14, 12, 100)): ws3.column_dimensions[L].width = w
    ws3.freeze_panes = "A2"
    ws3.append([hdr_cell(ws3, h, ORANGE) for h in ("Charity Name", "Reg Number", f"Date/Time ({tz})", "Caller", "Page", "Synced to Maximizer", "Note")])
    order = {r: i for i, r in enumerate(regs)}
    for reg, ts, cl, page, synced, text in sorted(note_rows, key=lambda x: (order.get(x[0], 0), x[1]), reverse=False):
        ws3.append([_xl(name_of(reg)), reg, utc_to_display_str(ts), cl, page, synced, _xl(text)])

    # ── Sheet 4: Calls ──
    ws4 = wb.create_sheet("Calls")
    for L, w in zip("ABCDEFGHI", (30, 12, 18, 18, 22, 16, 10, 12, 90)): ws4.column_dimensions[L].width = w
    ws4.freeze_panes = "A2"
    ws4.append([hdr_cell(ws4, h, NAVY) for h in ("Charity Name", "Reg Number", f"Date/Time ({tz})", "Caller", "Outcome", "Phone Used", "Duration", "Synced to Maximizer", "Call Notes")])
    for reg, ts, cl, oc, phone, dur, notes, synced, page in sorted(call_rows, key=lambda x: (order.get(x[0], 0), x[1])):
        ws4.append([_xl(name_of(reg)), reg, utc_to_display_str(ts), cl, oc, phone, f"{dur//60}:{dur%60:02d}", synced, _xl(notes)])

    # ── Sheet 5: Export info ──
    if cc:
        ws5 = wb.create_sheet("Export info")
        for L, w in zip("ABCD", (52, 12, 22, 60)): ws5.column_dimensions[L].width = w
        ws5.append([hdr_cell(ws5, h, GREY) for h in ("Charity Commission dataset", "Status", "Charities with data", "Detail")])
        for lbl, st, n, detail in sorted(cc.get("info", [])): ws5.append([lbl, st, n, detail])
        ws5.append([]); ws5.append([f"Exported {datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC for {len(regs)} charities. Charity Commission data is the latest public register extract."])
    buf = io.BytesIO(); wb.save(buf)
    return buf.getvalue()

_XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

@app.route("/api/call_history_list/export", methods=["POST"])
def api_call_history_list_export():
    """QUICK export (no Charity Commission data): call/contact data, caller notes and call log.
    The full export, with every Charity Commission field, runs as a background job below."""
    try:
        import openpyxl  # noqa: F401
    except Exception:
        return jsonify({"error": "openpyxl not installed. Add 'openpyxl' to requirements.txt and redeploy."}), 500
    regs = _history_export_regs(request.get_json(force=True) or {})
    if not regs:
        return jsonify({"error": "No charities to export"}), 400
    data = _build_history_workbook(regs, cc=None)
    tstamp = datetime.utcnow().strftime("%Y%m%d_%H%M")
    return Response(data, mimetype=_XLSX_MIME,
        headers={"Content-Disposition": f"attachment; filename=call_history_{tstamp}.xlsx"})

# ── Full export = background job (reading the Charity Commission files takes a minute or
# two — longer than a web request may last). State lives in small files in the temp
# folder, so any of the server's worker processes can answer a status/download request. ──
_EXP_ID_RE = re.compile(r"^[0-9a-f]{16}$")
def _exp_dir():
    d = os.path.join(tempfile.gettempdir(), "9m_exports"); os.makedirs(d, exist_ok=True); return d
def _exp_status(job, **kw):
    p = os.path.join(_exp_dir(), job + ".json"); cur = {}
    try:
        with open(p) as f: cur = json.load(f)
    except Exception: pass
    cur.update(kw); cur["updated"] = time.time()
    with open(p + ".tmp", "w") as f: json.dump(cur, f)
    os.replace(p + ".tmp", p)
def _exp_read(job):
    try:
        with open(os.path.join(_exp_dir(), job + ".json")) as f: return json.load(f)
    except Exception: return None
def _exp_cleanup():
    cutoff = time.time() - 2 * 3600
    try:
        for fn in os.listdir(_exp_dir()):
            fp = os.path.join(_exp_dir(), fn)
            if os.path.getmtime(fp) < cutoff:
                try: os.unlink(fp)
                except Exception: pass
    except Exception: pass

def _run_history_export_job(job, regs):
    try:
        def prog(done, total, label):
            if done is None: _exp_status(job, message=label)
            else: _exp_status(job, message=f"Reading Charity Commission files ({done} of {total} done) — latest: {label}", done=done, total=total)
        cc = _cc_collect_all(regs, prog)
        _exp_status(job, message="Building the Excel file…")
        data = _build_history_workbook(regs, cc=cc, progress=prog)
        with open(os.path.join(_exp_dir(), job + ".xlsx"), "wb") as f: f.write(data)
        _exp_status(job, state="done", message="Ready", size=len(data), count=len(regs))
    except Exception as e:
        import traceback; print(f"[history export job {job}] {traceback.format_exc()}")
        _exp_status(job, state="error", message=str(e)[:300])

@app.route("/api/call_history_list/export_start", methods=["POST"])
def api_call_history_export_start():
    regs = _history_export_regs(request.get_json(force=True) or {})
    if not regs: return jsonify({"ok": False, "error": "No charities to export"}), 400
    if len(regs) > EXPORT_ENRICH_MAX:
        return jsonify({"ok": False, "error": f"Too many charities ({len(regs)}) for one full export — narrow the filters (max {EXPORT_ENRICH_MAX})."}), 400
    _exp_cleanup()
    job = _secrets.token_hex(8)
    _exp_status(job, state="running", user=current_user() or "", message="Starting…", done=0, total=len(_CC_DATASETS) + 1, count=len(regs))
    threading.Thread(target=_run_history_export_job, args=(job, regs), daemon=True).start()
    return jsonify({"ok": True, "job": job, "count": len(regs)})

@app.route("/api/call_history_list/export_status")
def api_call_history_export_status():
    job = str(request.args.get("job", ""))
    st = _exp_read(job) if _EXP_ID_RE.match(job) else None
    if not st: return jsonify({"ok": False, "state": "error", "message": "Export not found (it may have expired)."}), 404
    if st.get("state") == "running" and time.time() - st.get("updated", 0) > 180:
        st["state"] = "error"; st["message"] = "The export stopped responding (the server may have restarted). Please try again."
    return _no_store(jsonify({"ok": True, **{k: st.get(k) for k in ("state", "message", "done", "total", "count")}}))

@app.route("/api/call_history_list/export_download")
def api_call_history_export_download():
    job = str(request.args.get("job", ""))
    st = _exp_read(job) if _EXP_ID_RE.match(job) else None
    fp = os.path.join(_exp_dir(), job + ".xlsx") if st else ""
    if not st or st.get("state") != "done" or not os.path.exists(fp):
        return jsonify({"error": "Export not ready or expired."}), 404
    with open(fp, "rb") as f: data = f.read()
    tstamp = datetime.utcnow().strftime("%Y%m%d_%H%M")
    return Response(data, mimetype=_XLSX_MIME,
        headers={"Content-Disposition": f"attachment; filename=call_history_full_{tstamp}.xlsx"})

# ═══════════════════════════════════════════════════════════════
# SMART NEXT 100 — learns from call history, scores UNCALLED charities
# ═══════════════════════════════════════════════════════════════
SN_POS  = {"meeting secured","interested","info requested - will reach out","not looked at details yet, call back"}
SN_CONV = SN_POS | {"engaged","connected","not interested","no budget","email sent follow up"}
SN_INC_BANDS = [(0,100e3,"under £100k"),(100e3,250e3,"£100k–£250k"),(250e3,500e3,"£250k–£500k"),
                (500e3,1e6,"£500k–£1m"),(1e6,2e6,"£1m–£2m"),(2e6,5e6,"£2m–£5m"),(5e6,1e18,"over £5m")]

def _sn_incband(v):
    for lo,hi,lab in SN_INC_BANDS:
        if lo <= v < hi: return lab
    return "unknown"

def _sn_ageband(reg_date):
    try: y = int(str(reg_date)[:4]); age = datetime.utcnow().year - y
    except Exception: return "unknown"
    if age <= 0: return "registered this year"
    if age == 1: return "1 year old (1st anniversary)"
    if age < 5: return "2–4 years old"
    if age < 10: return "5–9 years old"
    if age < 20: return "10–19 years old"
    if age < 40: return "20–39 years old"
    if age == 40: return "40 years old (40th anniversary)"
    return "over 40 years old"

def _sn_features(row, inc):
    pc = (row.get("charity_contact_postcode","") or "").upper().strip()
    m = re.match(r"^[A-Z]{1,2}", pc)
    ga = (row.get("charity_gift_aid","") or "").strip().lower() in ("true","t","1","yes","y")
    land = (row.get("charity_has_land","") or "").strip().lower() in ("true","t","1","yes","y")
    f = {
        "Income band": _sn_incband(inc),
        "Charity type": (row.get("charity_type","") or "").strip().title() or "unknown",
        "Age of charity": _sn_ageband(row.get("date_of_registration","")),
        "Postcode area": ("postcode area " + m.group(0)) if m else "unknown",
        "Gift Aid": "claims Gift Aid" if ga else "no Gift Aid",
        "Owns land": "owns land" if land else "no land",
        "Website": "has website" if (row.get("charity_contact_web","") or "").strip() else "no website",
        "Email": "has email" if (row.get("charity_contact_email","") or "").strip() else "no email",
    }
    return f

def _sn_read_upload(fobj):
    """Parse an uploaded Call History export. Returns (reg->best_score dict, called regs set)."""
    import openpyxl
    wb = openpyxl.load_workbook(fobj, read_only=True, data_only=True)
    best, called = {}, set()
    def hdr(ws, need):
        for i, row in enumerate(ws.iter_rows(min_row=1, max_row=4, values_only=True)):
            vals = [str(c).strip().lower() if c is not None else "" for c in row]
            if all(n in vals for n in need): return i + 1, vals
        return None, None
    if "Calls" in wb.sheetnames:
        ws = wb["Calls"]; hr, h = hdr(ws, ["reg number", "outcome"])
        if hr:
            ri, oi = h.index("reg number"), h.index("outcome")
            for row in ws.iter_rows(min_row=hr+1, values_only=True):
                if not row or len(row) <= max(ri, oi) or row[ri] is None: continue
                reg = str(row[ri]).strip(); called.add(reg)
                o = str(row[oi] or "").strip().lower()
                s = 2 if o in SN_POS else (1 if o in SN_CONV else 0)
                if s > best.get(reg, 0): best[reg] = s
    if "Call History" in wb.sheetnames:
        ws = wb["Call History"]; hr, h = hdr(ws, ["reg number"])
        if hr:
            ri = h.index("reg number")
            for row in ws.iter_rows(min_row=hr+1, values_only=True):
                if row and len(row) > ri and row[ri] is not None: called.add(str(row[ri]).strip())
    wb.close()
    return best, called

def _sn_read_db():
    best, called = {}, set()
    for reg, o in (db_query("SELECT reg_number, outcome FROM call_log") or []):
        if not reg: continue
        reg = str(reg).strip(); called.add(reg)
        o = str(o or "").strip().lower()
        s = 2 if o in SN_POS else (1 if o in SN_CONV else 0)
        if s > best.get(reg, 0): best[reg] = s
    for (reg,) in (db_query("SELECT DISTINCT reg_number FROM called_log") or []):
        if reg: called.add(str(reg).strip())
    return best, called

def _sn_run(job, upload_path, p):
    import openpyxl
    try:
        _exp_status(job, state="running", message="Reading call history…")
        best, called = {}, set()
        if upload_path:
            with open(upload_path, "rb") as f: b1, c1 = _sn_read_upload(f)
            best.update(b1); called |= c1
        b2, c2 = _sn_read_db()
        for k, v in b2.items():
            if k not in best: best[k] = v        # file wins when both have the charity
        called |= c2
        if len(called) < 50:
            raise RuntimeError("Not enough call history to learn from (need at least 50 called charities).")
        excl = set(_calling_excl)
        _exp_status(job, message="Scanning the Charity Commission register…")
        COLS = {"registered_charity_number","charity_name","charity_registration_status","date_of_registration",
                "charity_contact_web","charity_contact_phone","charity_contact_email","charity_contact_address3",
                "charity_contact_address4","charity_contact_postcode","charity_activities","charity_type",
                "latest_income","charity_gift_aid","charity_has_land","linked_charity_number"}
        train, cands = [], []
        imin, imax = p["inc_min"], p["inc_max"]
        for row in stream_zip_csv(CHARITY_URL, COLS):
            st = (row.get("charity_registration_status","") or "").upper().strip()
            if st not in ("REGISTERED","R"): continue
            if (row.get("linked_charity_number","") or "0").strip() not in ("","0"): continue
            reg = (row.get("registered_charity_number","") or "").strip()
            inc = flt(row.get("latest_income",""))
            if reg in called:
                train.append((_sn_features(row, inc), best.get(reg, 0)))
            elif reg not in excl and (row.get("charity_contact_phone","") or "").strip() and imin <= inc <= imax:
                cands.append((reg, row, inc, _sn_features(row, inc)))
        if len(train) < 50: raise RuntimeError("Could not match enough called charities to the register.")
        _exp_status(job, message="Learning from outcomes…")
        # target: positive outcome = 1, other real conversation = 0.25, everything else = 0
        ys = [1.0 if s == 2 else (0.25 if s == 1 else 0.0) for _, s in train]
        n_tr = len(train); base = max(sum(ys) / n_tr, 1e-6)
        npos = sum(1 for _, s in train if s == 2)
        K = 40.0  # shrinkage: small groups are pulled towards the average
        stats = {}
        for (f, _), y in zip(train, ys):
            for k, v in f.items():
                d = stats.setdefault((k, v), [0, 0.0, 0, 0]); d[0] += 1; d[1] += y
        for (f, s) in train:
            if s >= 1:
                for k, v in f.items():
                    stats[(k, v)][3] += 1
                    if s == 2: stats[(k, v)][2] += 1
        lift = {}
        for key, (n, sy, pc_, cv_) in stats.items():
            rate = (sy + K * base) / (n + K)
            lift[key] = (rate / base, n, pc_, cv_)
        import math
        W = 0.6  # dampens double-counting between correlated features
        scored = []
        for reg, row, inc, f in cands:
            contrib = []
            tot = 0.0
            for k, v in f.items():
                l = lift.get((k, v))
                if not l or l[1] < 25: continue
                c = W * math.log(l[0]); tot += c; contrib.append((c, k, v, l))
            scored.append((tot, reg, row, inc, f, contrib))
        scored.sort(key=lambda x: -x[0])
        # spread: max N per postcode area so the 100 aren't all one town
        cap = p["per_area"]; per = {}; out = []
        for sc in scored:
            area = sc[4].get("Postcode area", "?")
            if cap and per.get(area, 0) >= cap: continue
            per[area] = per.get(area, 0) + 1; out.append(sc)
            if len(out) >= p["count"]: break
        rows = []
        for i, (tot, reg, row, inc, f, contrib) in enumerate(out, 1):
            contrib.sort(key=lambda x: -x[0])
            good = [c for c in contrib if c[0] > 0.02][:3]
            bits = []
            nconv = sum(1 for _, s_ in train if s_ >= 1)
            for c, k, v, (lf, n, pc_, cv_) in good:
                bits.append(f"{k}: {v} — of {n} similar charities called, {pc_/n*100:.1f}% gave a positive outcome and {cv_/n*100:.1f}% reached a real conversation (average {npos/n_tr*100:.1f}% / {nconv/n_tr*100:.1f}%)")
            bad = [c for c in contrib if c[0] < -0.1]
            reason = "; ".join(bits) if bits else "Matches the typical profile of charities that responded (no single standout factor)."
            if bad: reason += f". Weaker point: {bad[-1][1]}: {bad[-1][2]}."
            est = min(base * math.exp(tot) , 0.95) / base * (npos / n_tr) * 100
            addr = ", ".join(x for x in [row.get("charity_contact_address3",""), row.get("charity_contact_address4","")] if x)
            rows.append({"rank": i, "reg_number": reg, "name": row.get("charity_name",""),
                         "phone": row.get("charity_contact_phone",""), "email": row.get("charity_contact_email",""),
                         "website": row.get("charity_contact_web",""), "location": addr,
                         "postcode": row.get("charity_contact_postcode",""), "income": inc,
                         "charity_type": row.get("charity_type",""), "registered": (row.get("date_of_registration","") or "")[:10],
                         "score": round(tot, 3), "est_hit_rate": round(est, 1), "reason": reason,
                         "activities": (row.get("charity_activities","") or "")[:300]})
        # model insights
        ins = []
        for (k, v), (lf, n, pc_, cv_) in lift.items():
            if n >= 25: ins.append({"feature": k, "value": v, "called": n, "positive": pc_,
                                    "pos_rate": round(pc_ / n * 100, 1), "conv_rate": round(cv_ / n * 100, 1), "lift": round(lf, 2)})
        ins.sort(key=lambda r: -r["lift"])
        summary = {"trained_on": n_tr, "positives": npos, "base_rate": round(npos / n_tr * 100, 2),
                   "pool": len(cands), "insights": ins}
        _exp_status(job, message="Building Excel…")
        wb = openpyxl.Workbook(write_only=True)
        ws = wb.create_sheet("Next 100")
        hd = ["Rank","Reg Number","Charity Name","Phone","Email","Website","Location","Postcode","Latest Income",
              "Charity Type","Registered","Score","Est. positive rate %","Reason for picking","Activities"]
        ws.append(hd)
        for r in rows:
            ws.append([r["rank"], r["reg_number"], r["name"], r["phone"], r["email"], r["website"], r["location"],
                       r["postcode"], r["income"], r["charity_type"], r["registered"], r["score"],
                       r["est_hit_rate"], r["reason"], r["activities"]])
        ws2 = wb.create_sheet("What the data says")
        ws2.append(["Feature","Value","Charities called","Positive outcomes","Positive rate %","Conversation rate %","Lift vs average (shrunk)"])
        for r in ins: ws2.append([r["feature"], r["value"], r["called"], r["positive"], r["pos_rate"], r["conv_rate"], r["lift"]])
        ws3 = wb.create_sheet("About")
        for line in [
            f"Learned from {n_tr} called charities ({npos} positive outcomes = {npos/n_tr*100:.1f}%).",
            "Positive = Meeting secured, Interested, Info Requested, Call Back. Other real conversations count as a quarter-point.",
            f"Candidates: registered, not yet called, not excluded, has a phone number, income £{imin:,.0f}–£{imax:,.0f} ({len(cands)} charities).",
            "Each charity's score adds up how much better than average each of its traits performed in your history (small groups are shrunk towards the average).",
            "Only traits known BEFORE calling are used (income, type, age, location, Gift Aid, land, website, email). Contact person and call count are results of a good call, not causes, so they are not used.",
            "Treat this as a prioritised starting point, not a guarantee: positives are rare so the differences are modest.",
        ]: ws3.append([line])
        bio = io.BytesIO(); wb.save(bio)
        with open(os.path.join(_exp_dir(), job + ".xlsx"), "wb") as f: f.write(bio.getvalue())
        with open(os.path.join(_exp_dir(), job + ".res.json"), "w") as f:
            json.dump({"rows": rows, "summary": summary}, f)
        _exp_status(job, state="done", message="Ready", count=len(rows))
    except Exception as e:
        import traceback; print(f"[smart100 {job}] {traceback.format_exc()}")
        _exp_status(job, state="error", message=str(e)[:300])
    finally:
        if upload_path:
            try: os.unlink(upload_path)
            except Exception: pass

@app.route("/api/smart_next/start", methods=["POST"])
def api_smart_next_start():
    f = request.files.get("file")
    path = ""
    if f and f.filename:
        _exp_cleanup()
        path = os.path.join(_exp_dir(), "up_" + _secrets.token_hex(6) + ".xlsx"); f.save(path)
    def num(k, d):
        try: return float(str(request.form.get(k, "") or "").replace(",", "")) 
        except Exception: return d
    p = {"count": int(max(10, min(500, num("count", 100)))), "inc_min": num("inc_min", 100000),
         "inc_max": num("inc_max", 5000000) or 1e18, "per_area": int(max(0, min(100, num("per_area", 12))))}
    _exp_cleanup()
    job = _secrets.token_hex(8)
    _exp_status(job, state="running", user=current_user() or "", message="Starting…")
    threading.Thread(target=_sn_run, args=(job, path, p), daemon=True).start()
    return jsonify({"ok": True, "job": job})

@app.route("/api/smart_next/status")
def api_smart_next_status():
    job = str(request.args.get("job", ""))
    st = _exp_read(job) if _EXP_ID_RE.match(job) else None
    if not st: return jsonify({"ok": False, "state": "error", "message": "Job not found (it may have expired)."}), 404
    if st.get("state") == "running" and time.time() - st.get("updated", 0) > 240:
        st["state"] = "error"; st["message"] = "Stopped responding — please try again."
    out = {"ok": True, "state": st.get("state"), "message": st.get("message")}
    if st.get("state") == "done":
        try:
            with open(os.path.join(_exp_dir(), job + ".res.json")) as f: out.update(json.load(f))
        except Exception: pass
    return _no_store(jsonify(out))

@app.route("/api/smart_next/download")
def api_smart_next_download():
    job = str(request.args.get("job", ""))
    st = _exp_read(job) if _EXP_ID_RE.match(job) else None
    fp = os.path.join(_exp_dir(), job + ".xlsx") if st else ""
    if not st or st.get("state") != "done" or not os.path.exists(fp):
        return jsonify({"error": "Not ready or expired."}), 404
    with open(fp, "rb") as f: data = f.read()
    return Response(data, mimetype=_XLSX_MIME, headers={"Content-Disposition":
        f"attachment; filename=smart_next_100_{datetime.utcnow().strftime('%Y%m%d_%H%M')}.xlsx"})

HIST_FILTER_KEYS = ("newsletter","source","stage","caller","has_phone","has_email","has_contact",
                    "has_followup","has_comment","retry","excluded","called_today",
                    "income_min","income_max","stat_min","min_calls")

def _hist_filters_from(src):
    """Pull the extra Call History filters out of a request.args / JSON dict."""
    return {k: str((src or {}).get(k, "") or "").strip() for k in HIST_FILTER_KEYS}

def _build_call_history_rows(called_from="", called_to="", fu_from="", fu_to="", q="", outcome_filter="", xf=None, facets=None):
    """Return the full filtered + sorted list of previously-called charities (no paging).
    q filters by charity name or reg number (case-insensitive substring), applied
    across the WHOLE history — not just whatever page happens to be loaded — so a
    search always finds a match regardless of the chosen page size."""
    # Last-called timestamp per charity
    last_called = {}
    for reg, ts in (db_query("SELECT reg_number, MAX(timestamp) FROM call_log GROUP BY reg_number") or []):
        if reg and ts: last_called[reg] = str(ts)
    for reg, ts in (db_query("SELECT reg_number, MAX(timestamp) FROM called_log GROUP BY reg_number") or []):
        if reg and ts:
            cur = last_called.get(reg, "")
            if str(ts) > cur: last_called[reg] = str(ts)
    # Follow-ups
    followups = {}
    for reg, fat, done in (db_query("SELECT reg_number, follow_up_at, done FROM follow_ups ORDER BY follow_up_at ASC") or []):
        if not reg: continue
        followups.setdefault(reg, {"next": None, "any": None})
        followups[reg]["any"] = str(fat)
        if not done and followups[reg]["next"] is None:
            followups[reg]["next"] = str(fat)
    regs = set(last_called.keys())
    if not regs: return []
    batch_data = {}
    for reg, data in (db_query("SELECT reg_number, data FROM calling_batch") or []):
        if reg in batch_data: continue
        try:
            o = json.loads(data) if data else {}
            if o: batch_data[reg] = o
        except Exception: pass
    names = {}
    for reg, nm in (db_query("SELECT reg_number, name FROM called_log") or []):
        if nm: names[reg] = nm
    outcomes = _latest_outcomes_map()
    retry_states = _retry_states_map()
    xf = xf or {}
    # Last caller + number of calls per charity (for the Caller / Min-calls filters)
    last_caller, call_counts, _lc_ts = {}, {}, {}
    for reg, ts, who in (db_query("SELECT reg_number, timestamp, caller FROM call_log") or []):
        if not reg: continue
        call_counts[reg] = call_counts.get(reg, 0) + 1
        if who and str(ts) >= _lc_ts.get(reg, ""):
            _lc_ts[reg] = str(ts); last_caller[reg] = who
    for v in _called_log.values():
        reg = str(v.get("reg_number") or "")
        if reg and reg not in last_caller and v.get("called_by"):
            last_caller[reg] = v.get("called_by")
    def _num(x):
        try: return float(str(x).replace(",", "").replace("£", "").strip())
        except Exception: return None
    inc_min, inc_max = _num(xf.get("income_min")), _num(xf.get("income_max"))
    stat_min, min_calls = _num(xf.get("stat_min")), _num(xf.get("min_calls"))
    def _yn(key, val):
        """True/False if the filter is 'yes'/'no', None when unset."""
        f = str(xf.get(key, "")).lower()
        return None if f not in ("yes", "no") else ((f == "yes") == bool(val))
    # Convert display-timezone calendar-day filters to proper UTC timestamp
    # boundaries once, up front — comparing a raw UTC date-prefix against a
    # display-timezone date string would misplace anything near midnight.
    called_from_ts = display_date_range_to_utc(called_from, called_from)[0] if called_from else ""
    called_to_ts   = display_date_range_to_utc(called_to, called_to)[1]     if called_to   else ""
    fu_from_ts     = display_date_range_to_utc(fu_from, fu_from)[0]        if fu_from     else ""
    fu_to_ts       = display_date_range_to_utc(fu_to, fu_to)[1]            if fu_to       else ""
    rows = []
    for reg in regs:
        lc = last_called.get(reg, "")
        fu = followups.get(reg, {})
        fu_next = fu.get("next")
        if called_from_ts and (not lc or lc < called_from_ts): continue
        if called_to_ts   and (not lc or lc > called_to_ts):   continue
        if fu_from_ts or fu_to_ts:
            fdate = (fu_next or fu.get("any") or "")
            if not fdate: continue
            if fu_from_ts and fdate < fu_from_ts: continue
            if fu_to_ts   and fdate > fu_to_ts:   continue
        base = dict(batch_data.get(reg, {}))
        base["reg_number"] = reg
        if not base.get("name"): base["name"] = names.get(reg, reg)
        ov = _contact_overrides.get(reg) or {}
        if ov.get("phone"):   base["phone"]   = ov["phone"]
        if ov.get("email"):   base["email"]   = ov["email"]
        if ov.get("website"): base["website"] = ov["website"]
        base["completed"]    = 1
        base["called_today"] = _called_today(reg)
        base["ever_called"]  = True
        base["last_called"]  = lc
        base["follow_up_at"] = fu_next or ""
        base["outcome"]        = outcomes.get(str(reg), "")
        base["latest_outcome"] = outcomes.get(str(reg), "")
        rs = retry_states.get(str(reg)) or {}
        base["retry_count"]     = rs.get("retry_count", 0)
        base["retry_at"]        = rs.get("retry_at", "")
        base["retry_due"]       = rs.get("retry_due", False)
        base["retry_exhausted"] = rs.get("retry_exhausted", False)
        # Ensure a Source Detail: use the stored one, else reconstruct from stored
        # fields (milestone / months_late / date_registered), else a light fallback.
        if not base.get("source_detail"):
            sd = ""
            try:
                ms = base.get("milestone")
                if ms:
                    yr = int(ms)
                    sd = f"🎂 {'1 year' if yr==1 else str(yr)+' years'} anniversary"
                elif base.get("months_late") not in ("", None):
                    mlv = float(base.get("months_late"))
                    bandl = "Over 12 mo late" if mlv>=12 else ("6–12 mo late" if mlv>=6 else "Under 6 mo late")
                    sd = f"⏰ {bandl}"
                elif base.get("date_registered"):
                    dr = str(base.get("date_registered"))[:10]
                    from datetime import datetime as _dt
                    days = (_dt.utcnow().date() - _dt.strptime(dr, "%Y-%m-%d").date()).days
                    if 0 <= days <= 400: sd = f"📰 Registered {days} days ago"
            except Exception:
                sd = ""
            base["source_detail"] = sd or ("📞 " + (base.get("source") or "Previously called"))
        # Name / reg number search — matches across the FULL history, not a page
        if q:
            ql = q.strip().lower()
            if ql not in str(base.get("name","")).lower() and ql not in str(reg).lower():
                continue
        # Extra fields exposed on the row (also useful to the UI)
        stage_v = _statuses.get(f"calling|{reg}", "") or ""
        caller_v = last_caller.get(reg, "") or ""
        base["newsletter"] = bool(_newsletter.get(reg))
        base["stage"] = base.get("stage") or stage_v
        base["last_caller"] = caller_v
        base["call_count"] = call_counts.get(reg, 0)
        if facets is not None:
            facets.setdefault("sources", set()).add(str(base.get("source") or ""))
            facets.setdefault("stages", set()).add(stage_v)
            facets.setdefault("callers", set()).add(caller_v)
        # ── Extra filters ──
        ok = True
        for key, val in (("newsletter", base["newsletter"]),
                         ("has_phone", base.get("phone")), ("has_email", base.get("email")),
                         ("has_followup", fu_next), ("has_comment", _comments.get(f"calling|{reg}", "")),
                         ("excluded", reg in _calling_excl), ("called_today", base["called_today"])):
            r_ = _yn(key, val)
            if r_ is False: ok = False; break
        if not ok: continue
        if xf.get("has_contact"):
            ct = ov.get("contacts") or []
            has_ct = bool(ct or ov.get("name") or ov.get("cphone") or ov.get("cemail"))
            if _yn("has_contact", has_ct) is False: continue
        if xf.get("source") and str(base.get("source") or "") != xf["source"]: continue
        if xf.get("stage"):
            if xf["stage"] == "__none__":
                if stage_v: continue
            elif stage_v != xf["stage"]: continue
        if xf.get("caller") and caller_v != xf["caller"]: continue
        if xf.get("retry"):
            rv = xf["retry"]
            if rv == "due" and not base["retry_due"]: continue
            if rv == "waiting" and not (base["retry_at"] and not base["retry_due"] and not base["retry_exhausted"]): continue
            if rv == "exhausted" and not base["retry_exhausted"]: continue
        ti_v = _num(base.get("total_income"))
        if inc_min is not None and (ti_v is None or ti_v < inc_min): continue
        if inc_max is not None and (ti_v is None or ti_v > inc_max): continue
        if stat_min is not None:
            sv = _num(base.get("statutory"))
            if sv is None or sv < stat_min: continue
        if min_calls is not None and base["call_count"] < min_calls: continue
        # Outcome filter
        if outcome_filter:
            oc = base.get("outcome","")
            if outcome_filter == "__none__":
                if oc: continue
            elif oc != outcome_filter:
                continue
        rows.append(base)
    rows.sort(key=lambda x: x.get("last_called",""), reverse=True)
    if facets is not None:
        # Dropdown options come from ALL called charities, not just the filtered rows
        for reg in regs:
            b = batch_data.get(reg) or {}
            facets.setdefault("sources", set()).add(str(b.get("source") or ""))
            facets.setdefault("stages", set()).add(_statuses.get(f"calling|{reg}", "") or "")
            facets.setdefault("callers", set()).add(last_caller.get(reg, "") or "")
    return rows

@app.route("/api/call_history_list")
def api_call_history_list():
    """Charities that have EVER been called, in the same row shape as Daily Calling,
    so the History sub-tab can show them with full call functionality. Supports
    optional date filters (last-called range, follow-up range), a page size and offset."""
    try:
        called_from = str(request.args.get("called_from","")).strip()
        called_to   = str(request.args.get("called_to","")).strip()
        fu_from     = str(request.args.get("fu_from","")).strip()
        fu_to       = str(request.args.get("fu_to","")).strip()
        q           = str(request.args.get("q","")).strip()
        outcome_f   = str(request.args.get("outcome","")).strip()
        try: limit = min(1000, max(10, int(request.args.get("limit", "100"))))
        except: limit = 100
        try: offset = max(0, int(request.args.get("offset", "0")))
        except: offset = 0

        facets = {}
        rows = _build_call_history_rows(called_from, called_to, fu_from, fu_to, q, outcome_f,
                                        xf=_hist_filters_from(request.args), facets=facets)
        total = len(rows)
        page_rows = rows[offset:offset+limit]
        return jsonify({"charities": page_rows, "count": len(page_rows),
                        "facets": {k: sorted(x for x in v if x) for k, v in facets.items()},
                        "total_called": total, "total_filtered": total,
                        "offset": offset, "limit": limit, "is_admin": bool(current_user_is_admin())})
    except Exception as e:
        print(f"  /api/call_history_list error: {e}")
        import traceback; traceback.print_exc()
        return jsonify({"charities": [], "count": 0, "total_called": 0,
                        "error": f"Could not load call history: {str(e)[:200]}"}), 200

@app.route("/api/calling_batch")
def api_calling_batch():
    """Return the current active calling batch (persisted, stable until regenerated)."""
    try:
        batch = _load_active_batch()
        if not batch:
            return jsonify({"charities": [], "count": 0, "has_batch": False,
                            "note": "No active calling list yet. Pick a source and generate your first 100."})
        meta = db_query("SELECT batch_no,created_at,category FROM calling_batch WHERE active=1 LIMIT 1")
        batch_no, created_at, category = (meta[0] if meta else (1, "", "all"))
        # A charity counts as "done" if it's been called TODAY, in this batch —
        # NOT simply "ever called", since a retry-due charity can be legitimately
        # ever_called (from days ago) while still being pending a fresh attempt
        # today. Using ever_called here would wrongly count retry-due charities
        # as done and make the X/Y counter (and green highlighting) misleading.
        # (The completed flag itself is kept in sync by the safe, additive-only
        # repair inside _load_active_batch — no further self-heal needed here.)
        done = sum(1 for c in batch if c.get("completed") or c.get("called_today"))
        # This endpoint is hit constantly while calling, and it was printing a
        # header plus fifteen full rows EVERY time. Writing ~16 lines to the log
        # on every request costs real time on Render and buried anything
        # genuinely worth seeing. Kept behind a flag so it can be switched back
        # on for diagnosis without editing code: set CALLING_BATCH_DEBUG=1.
        if os.environ.get("CALLING_BATCH_DEBUG") == "1":
            print(f"  [calling_batch] active batch created_at={created_at!r}, {len(batch)} rows, done={done}")
            for c in batch[:15]:
                print(f"    reg={c.get('reg_number')} name={(c.get('name') or '')[:30]!r} "
                      f"completed={c.get('completed')} called_today={c.get('called_today')} "
                      f"outcome={c.get('outcome')!r} retry_due={c.get('retry_due')}")
        return jsonify({
            "charities": batch, "count": len(batch), "has_batch": True,
            "batch_no": batch_no, "created_at": created_at, "category": category,
            "completed": done, "remaining": len(batch) - done,
            "category_label": CALLING_CATEGORIES.get(category, category),
        })
    except Exception as e:
        print(f"  /api/calling_batch error: {e}")
        import traceback; traceback.print_exc()
        return jsonify({"charities": [], "count": 0, "has_batch": False,
                        "error": f"Could not load calling list: {str(e)[:200]}"}), 200

@app.route("/api/calling_batch/status")
def api_calling_batch_status():
    rows = db_query("SELECT completed FROM calling_batch WHERE active=1")
    total = len(rows)
    done = sum(1 for r in rows if r[0])
    return jsonify({"has_batch": total > 0, "total": total,
                    "completed": done, "remaining": total - done,
                    "all_done": total > 0 and done >= total})

@app.route("/api/calling_batch/generate", methods=["POST"])
def api_calling_batch_generate():
    """Generate a new batch of 100. mode: 'fresh' (ignore leftovers),
    'leftovers' (carry uncompleted forward first), or 'new' (all done → next 100)."""
    data = request.json or {}
    category = str(data.get("category", "all")).strip().lower() or "all"
    mode = str(data.get("mode", "fresh")).strip().lower()
    filters = data.get("filters") or {}

    # When Anniversary Watch is the source AND a specific milestone year is chosen,
    # compute that milestone window fresh (like the Anniversary tab does) so the data
    # is always available even if it wasn't pre-cached. This fixes "1 year + within a
    # week returns nothing in Daily Calling" when milestones_1 hadn't been cached.
    if category == "milestones" and filters.get("years"):
        try:
            yr = int(filters.get("years"))
            fresh = compute_milestones(yr)
            rows = (fresh or {}).get("charities", []) if isinstance(fresh, dict) else (fresh or [])
            if rows:
                cache_set(f"milestones_{yr}", {"charities": rows,
                    "milestone": yr, "generated": datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")})
        except Exception as e:
            print(f"  fresh milestone compute error: {e}")

    scored, err = _rank_calling_pool(category, filters)
    if err is not None:
        return err

    # Name-based exclusions (Women's Institute, schools, colleges, men's shed, Rotary, …)
    EXCLUDE_PATTERNS = {
        "wi":        ["womens institute", "woman institute"],
        "schools":   ["school"],
        "colleges":  ["college"],
        "mens_shed": ["mens shed", "man shed"],
        "rotary":    ["rotary"],
        "childcare": ["childcare", "child care", "nursery", "pre-school", "preschool", "playgroup", "play group"],
        "churches":  ["church", "parochial", "parish", "chapel", "cathedral", "methodist", "baptist", "catholic"],
        "trusts":    ["trust"],
        "school_pta":["pta", "parent teacher", "friends of"],
        "pfa":       ["pfa", "parents and friends", "parent and friends"],
        "foundation":["foundation"],
    }
    exclude_keys = data.get("exclude") or []
    excl_kw = []
    for k in exclude_keys:
        excl_kw += EXCLUDE_PATTERNS.get(str(k), [])
    def _norm(s):
        return (s or "").lower().replace("'", "").replace("\u2019", "")
    def _name_excluded(c):
        if not excl_kw: return False
        nm = _norm(c.get("name"))
        return any(kw in nm for kw in excl_kw)

    leftover_rows = db_query("SELECT reg_number,data FROM calling_batch WHERE active=1 AND completed=0 ORDER BY position ASC")
    leftovers = []
    for reg, d in leftover_rows:
        try: c = json.loads(d) if d else {}
        except Exception: c = {}
        c["reg_number"] = reg
        if _name_excluded(c): continue   # drop excluded leftovers too
        leftovers.append(c)
    leftover_regs = set(c["reg_number"] for c in leftovers)

    # A charity is eligible for a fresh list if it's never been called, OR its
    # retry cooldown has passed (retry_due). Charities still cooling down, or
    # that have exhausted their 3 retry attempts, stay excluded — exhausted ones
    # are shown separately (in light red) rather than silently vanishing.
    retry_states = _retry_states_map()
    def _retry_ok(reg):
        if not _ever_called(reg): return True
        rs = retry_states.get(str(reg))
        return bool(rs and rs.get("retry_due"))

    # Saved searches used to be exempt from the already-called exclusion below,
    # so a saved search showed the same full set the Charity Search page does.
    # In practice that meant re-serving charities the caller had already worked
    # through: after finishing the first 100 of "Wiltshire & England" she'd get
    # those same charities back instead of the next 100. Daily Calling is a
    # work queue, not a search result — a charity that's been called belongs
    # back in it only when it's genuinely due a retry. So _retry_ok now applies
    # to every source, saved searches included: never-called charities are
    # eligible, plus any whose retry cooldown has come due ("Retry now — missed
    # once"); charities still cooling down, or that have used up their retry
    # attempts, are held back. Explicit caller-controlled exclusions
    # (Exclude-from-list checkboxes, permanent exclusions) still apply on top.
    pool = [c for c in scored
            if _retry_ok(c["reg_number"])
            and not _name_excluded(c) and c["reg_number"] not in _calling_excl]

    # ── Source-specific filters (Anniversary milestone/timing, Late months, New days) ──
    def _num(v, default=None):
        try: return float(v)
        except: return default
    _gen_areas = filters.get("area_of_operation") or []
    if isinstance(_gen_areas, str): _gen_areas=[a.strip() for a in _gen_areas.split(",") if a.strip()]
    _gen_area_regs = _get_regs_for_areas(_gen_areas) if _gen_areas else None
    _gen_what = filters.get("what_class") or []
    if isinstance(_gen_what, str): _gen_what=[a.strip() for a in _gen_what.split(",") if a.strip()]
    _gen_what_regs = _get_regs_for_classification("what", _gen_what) if _gen_what else None
    _gen_who = filters.get("who_class") or []
    if isinstance(_gen_who, str): _gen_who=[a.strip() for a in _gen_who.split(",") if a.strip()]
    _gen_who_regs = _get_regs_for_classification("who", _gen_who) if _gen_who else None
    _gen_how = filters.get("how_class") or []
    if isinstance(_gen_how, str): _gen_how=[a.strip() for a in _gen_how.split(",") if a.strip()]
    _gen_how_regs = _get_regs_for_classification("how", _gen_how) if _gen_how else None
    def _passes_filters(c):
        if _gen_area_regs is not None and str(c.get("reg_number","")) not in _gen_area_regs: return False
        if _gen_what_regs is not None and str(c.get("reg_number","")) not in _gen_what_regs: return False
        if _gen_who_regs is not None and str(c.get("reg_number","")) not in _gen_who_regs: return False
        if _gen_how_regs is not None and str(c.get("reg_number","")) not in _gen_how_regs: return False
        # Anniversary milestone (exact years) + timing (months to anniversary)
        yrs = filters.get("years")
        if yrs:
            try:
                if int(c.get("milestone", 0) or 0) != int(yrs): return False
            except: pass
        timing = filters.get("timing")
        if timing:
            if timing == "within_week":
                if not c.get("within_week"):
                    # fallback to days_to_anniversary if flag not present
                    dta = _num(c.get("days_to_anniversary"), None)
                    if dta is None or not (0 <= dta <= 7): return False
            elif timing == "just_completed":
                if not c.get("just_completed"):
                    dta = _num(c.get("days_to_anniversary"), None)
                    if dta is None or not (-7 <= dta < 0): return False
            else:
                mta = _num(c.get("months_to_anniversary"), None)
                if mta is None or mta > _num(timing, 999): return False
        # Late accounts: months_late bands
        latem = filters.get("latemonths")
        if latem:
            ml = _num(c.get("months_late"), None)
            if ml is None: return False
            if latem == "over12" and ml < 12: return False
            if latem == "6to12" and not (6 <= ml < 12): return False
            if latem == "under6" and ml >= 6: return False
        # Newly registered: days since registration
        newdays = filters.get("newdays")
        if newdays:
            dr = str(c.get("date_registered","") or "")[:10]
            if not dr: return False
            try:
                from datetime import datetime as _dt
                days = (_dt.utcnow().date() - _dt.strptime(dr, "%Y-%m-%d").date()).days
                if days > int(newdays): return False
            except: return False
        # ── Advanced-Search-style criteria (same fields/matching as Charity Search),
        # available as extra narrowing filters on top of ANY source category ──
        nq = str(filters.get("name","")).upper().strip()
        if nq and nq not in str(c.get("name","")).upper(): return False
        rqf = _split_regs(filters.get("reg_number",""))
        if rqf and str(c.get("reg_number","")) not in rqf: return False
        pq = str(filters.get("postcode","")).upper().strip()
        if pq and not str(c.get("postcode","")).upper().startswith(pq): return False
        cq = str(filters.get("county","")).upper().strip()
        if cq and cq not in str(c.get("county","")).upper(): return False
        wq = str(filters.get("what","")).upper().strip()
        if wq and wq not in str(c.get("activities","")).upper(): return False
        lq = str(filters.get("location","")).upper().strip()
        if lq:
            addr_blob = (str(c.get("town","")) + " " + str(c.get("county",""))).upper()
            if lq not in addr_blob: return False
        tq = str(filters.get("charity_type","")).upper().strip()
        if tq and tq not in str(c.get("charity_type","")).upper(): return False
        imin = _num(filters.get("inc_min"), None)
        imax = _num(filters.get("inc_max"), None)
        if imin is not None or imax is not None:
            inc = _num(c.get("total_income"), None)
            if inc is None: inc = _num(c.get("latest_income"), None)
            if inc is None: return False
            if imin is not None and inc < imin: return False
            if imax is not None and inc > imax: return False
        emin = _num(filters.get("exp_min"), None)
        emax = _num(filters.get("exp_max"), None)
        if emin is not None or emax is not None:
            exp = _num(c.get("latest_expenditure"), None)
            if exp is None: return False
            if emin is not None and exp < emin: return False
            if emax is not None and exp > emax: return False
        adv_df = str(filters.get("reg_date_from","")).strip()
        adv_dt = str(filters.get("reg_date_to","")).strip()
        if adv_df or adv_dt:
            dr2 = str(c.get("date_registered","") or "")[:10]
            if not dr2: return False
            if adv_df and dr2 < adv_df: return False
            if adv_dt and dr2 > adv_dt: return False
        return True
    if filters:
        pool = [c for c in pool if _passes_filters(c)]

    selected = []; used = set()
    if mode == "leftovers":
        # Leftovers come from whatever the PREVIOUS active batch was (which may
        # have used a different source or no filters at all) — so they must be
        # checked against THIS generation's filters too, same as everything
        # else. Without this, carrying leftovers forward would silently defeat
        # any advanced filter, since these charities never passed through
        # _passes_filters() in the first place.
        for c in leftovers:
            if c["reg_number"] not in used and (not filters or _passes_filters(c)):
                selected.append(c); used.add(c["reg_number"])
    excl = set(used)
    # Reserve most of the list for genuinely fresh (never-called) charities —
    # otherwise a backlog of retry-due charities (e.g. from a heavy testing/
    # calling session) can flood every freshly generated list and crowd out new
    # prospects entirely. Retry-due charities still get pulled back in, just
    # capped at a share of the list rather than potentially filling all of it.
    RETRY_SHARE_CAP = 0.25
    retry_cap = max(5, int(100 * RETRY_SHARE_CAP))
    fresh_added = 0
    retry_added = 0
    if mode == "retries":
        # "Missed calls first": the caller has deliberately asked to work the
        # retry backlog — the ones shown in yellow — so the usual 25% cap is
        # lifted and they're taken FIRST, uncapped. Any remaining slots are
        # then filled with fresh charities so a short backlog still produces a
        # full list rather than a nearly-empty one.
        for c in pool:
            if len(selected) >= 100: break
            reg = c["reg_number"]
            if reg in excl or reg in used: continue
            if not c.get("ever_called"): continue   # fresh — second pass
            selected.append(c); used.add(reg); retry_added += 1
        for c in pool:
            if len(selected) >= 100: break
            reg = c["reg_number"]
            if reg in excl or reg in used: continue
            if c.get("ever_called"): continue
            selected.append(c); used.add(reg); fresh_added += 1
    else:
        # First pass: fresh (never-called) charities, in priority order, uncapped
        # other than the overall list size.
        for c in pool:
            if len(selected) >= 100: break
            reg = c["reg_number"]
            if reg in excl or reg in used: continue
            if c.get("ever_called"): continue  # retry-due — handled in the second pass
            selected.append(c); used.add(reg); fresh_added += 1
        # Second pass: retry-due charities fill any remaining slots, capped so they
        # can never dominate the list even when the pool is mostly backlog.
        for c in pool:
            if len(selected) >= 100 or retry_added >= retry_cap: break
            reg = c["reg_number"]
            if reg in excl or reg in used: continue
            selected.append(c); used.add(reg); retry_added += 1
    print(f"  [generate] mode={mode} fresh={fresh_added} retry_due={retry_added} "
          f"(cap={'none' if mode=='retries' else retry_cap}) leftovers={len(used)-fresh_added-retry_added}")

    selected = selected[:100]
    if not selected:
        return jsonify({"ok": False, "error": "No charities available to generate a new list for this source."}), 200

    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    bno_rows = db_query("SELECT COALESCE(MAX(batch_no),0) FROM calling_batch")
    batch_no = (bno_rows[0][0] if bno_rows else 0) + 1
    db_exec("UPDATE calling_batch SET active=0 WHERE active=1")
    for i, c in enumerate(selected):
        db_exec("INSERT INTO calling_batch(batch_no,reg_number,position,completed,created_at,category,active,data) VALUES(?,?,?,?,?,?,1,?)",
                (batch_no, c["reg_number"], i, 0, now, category, json.dumps(c)))
    return jsonify({"ok": True, "batch_no": batch_no, "count": len(selected),
                    "category": category, "carried_leftovers": (mode == "leftovers")})

@app.route("/api/milestones")
def api_milestones():
    years = int(request.args.get("years","40"))
    key   = f"milestones_{years}"
    r = bg_check(key, {"charities":[],"count":0,"milestone":years})
    if r: return r
    bg_run(key, lambda: compute_milestones(years))
    return jsonify({"status":"loading","message":f"Loading {years}-year milestone charities…",
                    "charities":[],"count":0,"milestone":years}), 202

@app.route("/download/milestones")
def dl_milestones():
    years = int(request.args.get("years","40"))
    cached = cache_get(f"milestones_{years}")
    if not cached: return "Load milestones tab first.", 400
    hdrs = ["Charity Number","Charity Name","Website","Date Registered","Current Age (Yrs)",
            f"Milestone ({years} yrs)","Anniversary Date","Months Until Anniversary",
            "Latest Income","Fin Year"] + CONTACT_HDRS
    rows = []
    for c in cached["charities"]:
        rows.append([c["reg_number"],c["name"],c["website"],c["date_registered"],
                     c["age_years"],f"{years} years",c["anniversary_date"],
                     c["months_to_anniversary"],c["total_income"],c["fin_year"]]
                    + contact_row(c["reg_number"],"milestones"))
    return csv_response(rows, hdrs, f"Milestones_{years}yr_{datetime.utcnow().strftime('%Y%m%d')}.csv")

if __name__=="__main__":
    port=int(os.environ.get("PORT",5000))
    app.run(host="0.0.0.0",port=port,debug=False)


if __name__=="__main__":
    port=int(os.environ.get("PORT",5000))
    app.run(host="0.0.0.0",port=port,debug=False)

# ═══════════════════════════════════════════════════════════════════════
# MAXIMIZER CRM SYNC — Octopus API
# ═══════════════════════════════════════════════════════════════════════
MX_TOKEN = os.environ.get("MAXIMIZER_TOKEN",
    "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJteHB5ZjV6MGFwbWpub29jO"
    "XM3NCIsImlhdCI6MTc3ODUyNzEyMywiZXhwIjoxODczMDY1NjAwLCJteC1jaWQiOiJEMzIx"
    "RDMxRS04QzRBLTQyRTMtQUU5Ny03NjMzRDk5Qjk5QjIiLCJteC13c2lkIjoiOENDNkVBRkY"
    "tQkFERi00RDY5LTgyRTktNzQxREFERUU2QjU0IiwibXgtZGIiOiJjZmM0MWQwY2Y0OWQ0MjV"
    "iYjQ0ZTQ0YzA3ZDdiMTBmZCIsIm14LXVpZCI6Ik1BSEVTSCIsIm14LXBsIjoiY2xvdWQifQ"
    ".hEwCX0Yg35m_QoPa1yXiCoumJ-_9tP1OL3YM8MgOjMU"
)
MX_DB   = "cfc41d0cf49d425bb44e44c07d7b10fd"
MX_BASE = os.environ.get("MAXIMIZER_BASE","https://api.maximizer.com/octopus")

# ── UDF option maps from UDFOptionList.xml ────────────────────────────────────
# TYPEID(111)=What, (112)=Who, (113)=How, (107)=Country, (108)=LocalAuth,
# (109)=Region, (261)=Policy, (264)=IsSync

WHAT_MAP = {
    "accommodation/housing":"1","amateur sport":"2","animals":"3",
    "armed forces/emergency service efficiency":"4",
    "arts/culture/heritage/science":"5","disability":"6",
    "economic/community development/employment":"7","education/training":"8",
    "environment/conservation/heritage":"9","general charitable purposes":"10",
    "human rights/religious or racial harmony/equality or diversity":"11",
    "other charitable purposes":"12","overseas aid/famine relief":"13",
    "recreation":"14","religious activities":"15",
    "the advancement of health or saving of lives":"16",
    "the prevention or relief of poverty":"17",
}
WHO_MAP = {
    "children/young people":"1","elderly/old people":"2",
    "other charities or voluntary bodies":"3","other defined groups":"4",
    "people of a particular ethnic or racial origin":"5",
    "people with disabilities":"6","the general public/mankind":"7",
}
HOW_MAP = {
    "acts as an umbrella or resource body":"1",
    "makes grants to individuals":"2","makes grants to organisations":"3",
    "other charitable activities":"4",
    "provides advocacy/advice/information":"5",
    "provides buildings/facilities/open space":"6",
    "provides human resources":"7","provides other finance":"8",
    "provides services":"9","sponsors or undertakes research":"10",
}
REGION_MAP = {
    "throughout england":"1","throughout england and wales":"2",
    "throughout london":"3","throughout wales":"4",
}
LOCAL_AUTH_MAP = {
    "barking and dagenham":"1","barnet":"2","barnsley":"3",
    "bath and north east somerset":"4","bedford":"5","bexley":"6",
    "birmingham city":"7","blackburn with darwen":"8","blackpool":"9",
    "blaenau gwent":"10","bolton":"11","bournemouth":"12",
    "bracknell forest":"13","bradford city":"14","brent":"15",
    "bridgend":"16","brighton and hove":"17","bristol city":"18",
    "bromley":"19","buckinghamshire":"20","bury":"21","caerphilly":"22",
    "calderdale":"23","cambridgeshire":"24","camden":"25","cardiff":"26",
    "carmarthenshire":"27","central bedfordshire":"28","ceredigion":"29",
    "cheshire east":"30","cheshire west & chester":"31",
    "city of london":"32","city of swansea":"33","city of wakefield":"34",
    "city of westminster":"35","city of york":"36","conwy":"37",
    "cornwall":"38","coventry city":"39","croydon":"40","cumbria":"41",
    "darlington":"42","denbighshire":"43","derby city":"44",
    "derbyshire":"45","devon":"46","doncaster":"47","dorset":"48",
    "dudley":"49","durham":"50","ealing":"51",
    "east riding of yorkshire":"52","east sussex":"53","enfield":"54",
    "essex":"55","flintshire":"56","gateshead":"57","gloucestershire":"58",
    "greenwich":"59","gwynedd":"60","hackney":"61","halton":"62",
    "hammersmith and fulham":"63","hampshire":"64","haringey":"65",
    "harrow":"66","hartlepool":"67","havering":"68","herefordshire":"69",
    "hertfordshire":"70","hillingdon":"71","hounslow":"72",
    "isle of anglesey":"73","isle of wight":"74","isles of scilly":"75",
    "islington":"76","kensington and chelsea":"77","kent":"78",
    "kingston upon hull city":"79","kingston upon thames":"80",
    "kirklees":"81","knowsley":"82","lambeth":"83","lancashire":"84",
    "leeds city":"85","leicester city":"86","leicestershire":"87",
    "lewisham":"88","lincolnshire":"89","liverpool city":"90","luton":"91",
    "manchester city":"92","medway":"93","merthyr tydfil":"94",
    "merton":"95","middlesbrough":"96","milton keynes":"97",
    "monmouthshire":"98","neath port talbot":"99",
    "newcastle upon tyne city":"100","newham":"101","newport city":"102",
    "norfolk":"103","north east lincolnshire":"104",
    "north lincolnshire":"105","north somerset":"106",
    "north tyneside":"107","north yorkshire":"108",
    "northamptonshire":"109","northumberland":"110",
    "nottingham city":"111","nottinghamshire":"112","oldham":"113",
    "oxfordshire":"114","pembrokeshire":"115","peterborough city":"116",
    "plymouth city":"117","poole":"118","portsmouth city":"119",
    "powys":"120","reading":"121","redbridge":"122",
    "redcar and cleveland":"123","rhondda cynon taff":"124",
    "richmond upon thames":"125","rochdale":"126","rotherham":"127",
    "rutland":"128","salford city":"129","sandwell":"130","sefton":"131",
    "sheffield city":"132","shropshire":"133","slough":"134",
    "solihull":"135","somerset":"136","south gloucestershire":"137",
    "south tyneside":"138","southampton city":"139",
    "southend-on-sea":"140","southwark":"141","st helens":"142",
    "staffordshire":"143","stockport":"144","stockton-on-tees":"145",
    "stoke-on-trent city":"146","suffolk":"147","sunderland":"148",
    "surrey":"149","sutton":"150","swindon":"151","tameside":"152",
    "telford & wrekin":"153","thurrock":"154","torbay":"155",
    "torfaen":"156","tower hamlets":"157","trafford":"158",
    "vale of glamorgan":"159","walsall":"160","waltham forest":"161",
    "wandsworth":"162","warrington":"163","warwickshire":"164",
    "west berkshire":"165","west sussex":"166","wigan":"167",
    "wiltshire":"168","windsor and maidenhead":"169","wirral":"170",
    "wokingham":"171","wolverhampton":"172","worcestershire":"173",
    "wrexham":"174",
}
POLICY_MAP = {
    "bullying and harassment policy and procedures":"1",
    "conflicting interests":"2",
    "financial reserves policy and procedures":"3",
    "internal charity financial controls policy and procedures":"4",
    "internal risk management policy and procedures":"5",
    "investing charity funds policy and procedures":"6","investment":"7",
    "risk management":"8","safeguarding policy and procedures":"9",
    "safeguarding vulnerable beneficiaries":"10",
    "serious incident reporting policy and procedures":"11",
    "trustee conflicts of interest policy and procedures":"12",
    "volunteer management":"13","complaints handling":"14",
    "paying staff":"15",
    "campaigns and political activity policy and procedures":"16",
    "complaints policy and procedures":"17",
    "engaging external speakers at charity events policy and procedures":"18",
    "social media policy and procedures":"19",
    "trustee expenses policy and procedures":"20",
}

COUNTRY_MAP = {
    "abu dhabi":"1","afghanistan":"2","ajman":"3",
    "akrotiri":"4","aland islands":"5","albania":"6",
    "algeria":"7","american samoa":"8","andorra":"9",
    "angola":"10","anguilla":"11","antarctica":"12",
    "antigua and barbuda":"13","argentina":"14","armenia":"15",
    "aruba":"16","ascension":"17","australia":"18",
    "austria":"19","azerbaijan":"20","bahrain":"21",
    "baker island":"22","bangladesh":"23","barbados":"24",
    "belarus":"25","belgium":"26","belize":"27",
    "benin":"28","bermuda":"29","bhutan":"30",
    "bolivia":"31","bonaire":"32","bosnia and herzegovina":"33",
    "botswana":"34","bouvet island":"35","brazil":"36",
    "british antarctic territory":"37","british indian ocean territory":"38","british virgin islands":"39",
    "brunei":"40","bulgaria":"41","burkina faso":"42",
    "burma":"43","burundi":"44","cambodia":"45",
    "cameroon":"46","canada":"47","cape verde":"48",
    "cayman islands":"49","central african republic":"50","ceuta":"51",
    "chad":"52","chile":"53","china":"54",
    "christmas island":"55","cocos (keeling) islands":"56","colombia":"57",
    "comoros":"58","congo":"59","congo (democratic republic)":"60",
    "cook islands":"61","costa rica":"62","croatia":"63",
    "cuba":"64","cyprus":"65","czech republic":"66",
    "denmark":"67","dhekelia":"68","djibouti":"69",
    "dominica":"70","dominican republic":"71","dubai":"72",
    "east timor":"73","easter island":"74","ecuador":"75",
    "egypt":"76","el salvador":"77","equatorial guinea":"78",
    "eritrea":"79","estonia":"80","eswatini":"81",
    "ethiopia":"82","falkland islands":"83","faroe islands":"84",
    "fiji":"85","finland":"86","france":"87",
    "french guiana":"88","french polynesia":"89","french southern territories":"90",
    "fujairah":"91","gabon":"92","georgia":"93",
    "germany":"94","ghana":"95","gibraltar":"96",
    "greece":"97","greenland":"98","grenada":"99",
    "guadeloupe":"100","guam":"101","guatemala":"102",
    "guernsey":"103","guinea":"104","guinea-bissau":"105",
    "guyana":"106","haiti":"107","heard island and mcdonald islands":"108",
    "honduras":"109","hong kong":"110","howland island":"111",
    "hungary":"112","iceland":"113","india":"114",
    "indonesia":"115","iran":"116","iraq":"117",
    "ireland":"118","isle of man":"119","israel":"120",
    "italy":"121","ivory coast":"122","jamaica":"123",
    "japan":"124","jarvis island":"125","jersey":"126",
    "johnston atoll":"127","jordan":"128","kazakhstan":"129",
    "kenya":"130","kingman reef":"131","kiribati":"132",
    "kosovo":"133","kuwait":"134","kyrgyzstan":"135",
    "laos":"136","latvia":"137","lebanon":"138",
    "lesotho":"139","liberia":"140","libya":"141",
    "liechtenstein":"142","lithuania":"143","luxembourg":"144",
    "macau":"145","macedonia":"146","madagascar":"147",
    "malawi":"148","malaysia":"149","maldives":"150",
    "mali":"151","malta":"152","marshall islands":"153",
    "martinique":"154","mauritania":"155","mauritius":"156",
    "mayotte":"157","melilla":"158","mexico":"159",
    "micronesia":"160","midway islands":"161","moldova":"162",
    "monaco":"163","mongolia":"164","montenegro":"165",
    "montserrat":"166","morocco":"167","mozambique":"168",
    "namibia":"169","nauru":"170","navassa island":"171",
    "nepal":"172","netherlands":"173","netherlands antilles":"174",
    "new caledonia":"175","new zealand":"176","nicaragua":"177",
    "niger":"178","nigeria":"179","niue":"180",
    "norfolk island":"181","north korea":"182","northern ireland":"183",
    "northern mariana islands":"184","norway":"185","occupied palestinian territories":"186",
    "oman":"187","pakistan":"188","palau":"189",
    "palmyra atoll":"190","panama":"191","papua new guinea":"192",
    "paraguay":"193","peru":"194","philippines":"195",
    "pitcairn, henderson, ducie and oeno islands":"196","poland":"197","portugal":"198",
    "puerto rico":"199","qatar":"200","reunion":"201",
    "ras al-khaimah":"202","romania":"203","russia":"204",
    "rwanda":"205","são tomé and principe":"206","saba":"207",
    "saint barthélemy":"208","saint helena":"209","saint pierre and miquelon":"210",
    "saint vincent":"211","saint-martin":"212","samoa":"213",
    "san marino":"214","saudi arabia":"215","scotland":"216",
    "senegal":"217","serbia":"218","seychelles":"219",
    "sierra leone":"220","singapore":"221","sint eustatius":"222",
    "sint maarten":"223","slovakia":"224","slovenia":"225",
    "solomon islands":"226","somalia":"227","south africa":"228",
    "south georgia and south sandwich islands":"229","south korea":"230","south sudan":"231",
    "spain":"232","sri lanka":"233","st kitts and nevis":"234",
    "st lucia":"235","sudan":"236","suriname":"237",
    "svalbard and jan mayen":"238","sweden":"239","switzerland":"240",
    "syria":"241","taiwan":"242","tajikistan":"243",
    "tanzania":"244","thailand":"245","the bahamas":"246",
    "the gambia":"247","togo":"248","tokelau":"249",
    "tonga":"250","trinidad and tobago":"251","tristan da cunha":"252",
    "tunisia":"253","turkey":"254","turkmenistan":"255",
    "turks and caicos islands":"256","tuvalu":"257","uganda":"258",
    "ukraine":"259","umm al-quwain":"260","united arab emirates":"261",
    "united states":"262","united states virgin islands":"263","uruguay":"264",
    "uzbekistan":"265","vanuatu":"266","vatican city":"267",
    "venezuela":"268","vietnam":"269","wake island":"270",
    "wallis and futuna":"271","western sahara":"272","yemen":"273",
    "zambia":"274","zimbabwe":"275","ducie and oeno islands":"276",
    "henderson":"277","pitcairn":"278","réunion":"279",
    "saint barthélemy":"280",
}

GIFT_AID_MAP = {"no":"1","yes":"2"}

def _lookup(mapping, text):
    if not text: return None
    return mapping.get(str(text).lower().strip())

def _multi_keys(mapping, text_or_list):
    """Return list of option keys for multiple CC values."""
    if not text_or_list: return []
    if isinstance(text_or_list, str):
        items = [x.strip() for x in text_or_list.replace(';',',').split(',') if x.strip()]
    else:
        items = list(text_or_list)
    return [k for k in (_lookup(mapping, i) for i in items) if k]

# CC classification cache — loaded lazily
_classif_cache = {}
_classif_loaded = False

# load_classif_cache() removed. It downloaded and parsed the entire national
# classification file into memory (~269,000 charities) and was defined twice,
# so the second silently replaced the first. Its only consumer,
# get_charity_classification(), now uses the bounded called-charities map.




# ── CC API — full charity detail lookup ──────────────────────────────────────
_cc_detail_cache = {}

def fetch_cc_charity(reg_no):
    """Fetch full charity details from CC API: who/what/how, address, dates, etc."""
    reg_no = str(reg_no)
    if reg_no in _cc_detail_cache:
        return _cc_detail_cache[reg_no]
    hdrs = {"Ocp-Apim-Subscription-Key": API_KEY}
    try:
        r = requests.get(f"{CC_API_BASE}/allcharitydetails/{reg_no}/0",
                         headers=hdrs, timeout=15)
        if r.status_code == 200:
            data = r.json()
            _cc_detail_cache[reg_no] = data
            return data
        print(f"  fetch_cc_charity({reg_no}): HTTP {r.status_code}")
    except Exception as e:
        print(f"  fetch_cc_charity({reg_no}): {e}")
    return {}

_cc_policy_cache = {}  # per-charity live policy lookup cache

def fetch_cc_policy(reg_no):
    """Fetch a single charity's policies from the CC API (a separate endpoint from
    allcharitydetails). Used for one charity at a time — e.g. Daily Calling AI
    insight or a Maximizer sync trigger — never for bulk search exports, which use
    the bounded bulk-file scan instead. The exact response shape isn't confirmed,
    so we defensively look for text anywhere in the response that matches a known
    policy label, the same value-matching approach used for the bulk export."""
    reg_no = str(reg_no)
    if reg_no in _cc_policy_cache:
        return _cc_policy_cache[reg_no]
    hdrs = {"Ocp-Apim-Subscription-Key": API_KEY}
    found = []
    try:
        r = requests.get(f"{CC_API_BASE}/charitypolicyinformation/{reg_no}/0",
                         headers=hdrs, timeout=15)
        if r.status_code == 200:
            data = r.json()
            items = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
            for item in items:
                if not isinstance(item, dict): continue
                for val in item.values():
                    if isinstance(val, str) and val.strip().lower() in KNOWN_POLICY_LABELS:
                        if val.strip() not in found: found.append(val.strip())
        else:
            print(f"  fetch_cc_policy({reg_no}): HTTP {r.status_code}")
    except Exception as e:
        print(f"  fetch_cc_policy({reg_no}): {e}")
    _cc_policy_cache[reg_no] = found
    return found

def enrich_charity_from_cc(c):
    """Enrich a charity dict with full CC API data."""
    reg_no = str(c.get("reg_number","")).strip()
    if not reg_no:
        return c
    cc = fetch_cc_charity(reg_no)
    if not cc or not isinstance(cc, dict):
        return c
    # Basic contact fields
    if not c.get("phone")   and cc.get("phone"):   c["phone"]   = cc["phone"]
    if not c.get("email")   and cc.get("email"):   c["email"]   = cc["email"]
    if not c.get("website") and cc.get("web"):     c["website"] = cc["web"]
    # Address lines
    c["address1"]  = cc.get("address_line_one") or ""
    c["address2"]  = cc.get("address_line_two") or ""
    c["address3"]  = cc.get("address_line_three") or ""
    c["city"]      = (cc.get("address_line_five") or "") or (cc.get("address_line_four") or "")
    c["county"]    = cc.get("address_line_four") or ""
    c["postcode"]  = cc.get("address_post_code") or ""
    # Registration details
    dor = cc.get("date_of_registration") or ""
    if dor: c["date_of_registration"] = dor[:10]
    c["organisation_number"] = str(cc.get("organisation_number") or "")
    c["linked_charity"] = "Yes" if (cc.get("group_subsid_suffix") or 0) != 0 else "No"
    # Financials
    c["latest_income"]      = cc.get("latest_income") or ""
    c["latest_expenditure"] = cc.get("latest_expenditure") or ""
    c["fin_year_start"]     = (cc.get("latest_acc_fin_year_start_date") or "")[:10]
    c["fin_year_end"]       = (cc.get("latest_acc_fin_year_end_date") or "")[:10]
    # What / Who / How from who_what_where array
    wwh = cc.get("who_what_where") or []
    if not isinstance(wwh, list): wwh = []
    def _wwh(kind):
        out=[]
        for x in wwh:
            if isinstance(x, dict) and str(x.get("classification_type","")).lower()==kind:
                d=x.get("classification_desc")
                if d: out.append(str(d))
        return out
    whats, whos, hows = _wwh("what"), _wwh("who"), _wwh("how")
    if whats: c["what"] = ",".join(whats)
    if whos:  c["who"]  = ",".join(whos)
    if hows:  c["how"]  = ",".join(hows)
    # Local Authority / Region / Country — embedded arrays in the same response
    la_list = cc.get("CharityAoOLocalAuthority") or []
    if isinstance(la_list, list) and la_list and isinstance(la_list[0], dict):
        c["local_authority"] = la_list[0].get("local_authority","")
    region_list = cc.get("CharityAoORegion") or []
    if isinstance(region_list, list) and region_list:
        names = [r.get("region","") for r in region_list if isinstance(r, dict) and r.get("region")]
        if names: c["region"] = ", ".join(dict.fromkeys(names))
    country_list = cc.get("CharityAoOCountryContinent") or []
    if isinstance(country_list, list) and country_list:
        names = [r.get("country","") for r in country_list if isinstance(r, dict) and r.get("country")]
        if names: c["country"] = ", ".join(dict.fromkeys(names))
    # Gift Aid / Land & property — try a few plausible field names defensively,
    # since these aren't confirmed in the live API response the way others are.
    ga = cc.get("gift_aid")
    if ga is None: ga = cc.get("charity_gift_aid")
    if ga is not None: c["gift_aid"] = "Yes" if ga in (True,"true","True","Y","1",1) else "No"
    hl = cc.get("has_land")
    if hl is None: hl = cc.get("charity_has_land")
    if hl is not None: c["has_land"] = "Yes" if hl in (True,"true","True","Y","1",1) else "No"
    # Policy — separate live endpoint (not part of allcharitydetails)
    pol = fetch_cc_policy(reg_no)
    if pol: c["policy"] = ", ".join(pol)
    print(f"  CC enriched: what={(c.get('what') or '')[:30]} who={(c.get('who') or '')[:20]} "
          f"la={c.get('local_authority') or ''} region={c.get('region') or ''} "
          f"country={c.get('country') or ''} policy={(c.get('policy') or '')[:30]} "
          f"addr={(c.get('address1') or '')[:20]}")
    return c

# ── CC classification cache (what/who/how) ────────────────────────────────────
_classif_cache = {}
_classif_loaded = False

# load_classif_cache() removed. It downloaded and parsed the entire national
# classification file into memory (~269,000 charities) and was defined twice,
# so the second silently replaced the first. Its only consumer,
# get_charity_classification(), now uses the bounded called-charities map.


# CC classification code → name (from CC bulk schema)
CC_CODE_MAP = {
    # What — per Charity Commission API reference data (classification_type='What')
    "101":"general charitable purposes","102":"education/training",
    "103":"the advancement of health or saving of lives","104":"disability",
    "105":"the prevention or relief of poverty","106":"overseas aid/famine relief",
    "107":"accommodation/housing","108":"religious activities",
    "109":"arts/culture/heritage/science","110":"amateur sport","111":"animals",
    "112":"environment/conservation/heritage",
    "113":"economic/community development/employment",
    "114":"armed forces/emergency service efficiency",
    "115":"human rights/religious or racial harmony/equality or diversity",
    "116":"recreation","117":"other charitable purposes",
    # Who
    "201":"children/young people","202":"elderly/old people",
    "203":"people with disabilities",
    "204":"people of a particular ethnic or racial origin",
    "205":"other charities or voluntary bodies","206":"other defined groups",
    "207":"the general public/mankind",
    # How
    "301":"makes grants to individuals","302":"makes grants to organisations",
    "303":"provides other finance","304":"provides human resources",
    "305":"provides buildings/facilities/open space","306":"provides services",
    "307":"provides advocacy/advice/information","308":"sponsors or undertakes research",
    "309":"acts as an umbrella or resource body","310":"other charitable activities",
}

def get_charity_classification(reg_no):
    """What/who/how for one charity.

    This used to call load_classif_cache(), which downloads and parses the
    ENTIRE national classification file — 1.7 million rows, ~269,000 charities
    — into memory. Its only caller is the AI coach, which asks about the few
    hundred charities that have actually been called, so the whole country was
    being loaded to answer a handful of lookups. That is why generating a
    report or coaching was slow to the point of timing out, and why the
    instance ran out of memory: when it did, Render returned an HTML error
    page, which is what produced the "Unexpected token '<'" message in the UI.

    It now uses the same bounded, cached map already built for Custom Report
    (called charities only). Kept for the small number of places that want a
    single charity's classification."""
    reg = str(reg_no).strip()
    c = _get_called_classification_map().get(reg, {})
    return {"what": c.get("what", ""), "who": c.get("who", ""), "how": c.get("how", "")}

# ── Bounded, on-demand enrichment for CSV export only ────────────────────────────
# IMPORTANT: earlier versions of this code cached the ENTIRE national Region/Local
# Authority/Country and Policy datasets permanently in memory (hundreds of thousands
# of charities), triggered the first time any search ran. Combined with the existing
# classification cache, this pushed the server past Render's 512MB free-tier limit
# and caused repeated out-of-memory crashes. This version instead does a single
# bounded, targeted pass per export — filtered down to just the charities actually
# being exported (capped) — and never retains data for charities outside that set.
# This only bounds an extreme edge case (e.g. exporting the entire national
# register with no filters at all). The retained memory for a normal export scales
# with the export size itself (a few bytes per charity), not with this ceiling, so
# it's set generously high rather than tightly — the earlier 1,000 cap was overly
# cautious for a mechanism that was already safe well beyond that.
EXPORT_ENRICH_MAX = 25000  # hard cap on how many charities one export can enrich

def _scan_classification_for(reg_set):
    """What / Who / How — from the classification bulk file, filtered to reg_set."""
    out = {}
    try:
        cols = {"registered_charity_number","classification_code","classification_type"}
        tmp = {}
        for row in stream_zip_csv(CLASSIF_URL, cols):
            reg = row.get("registered_charity_number","").strip()
            if reg not in reg_set: continue
            ctype = row.get("classification_type","").strip().lower()
            code = row.get("classification_code","").strip()
            if not code: continue
            tmp.setdefault(reg, {"what":[],"who":[],"how":[]})
            if ctype in ("what","who","how"):
                tmp[reg][ctype].append(CC_CODE_MAP.get(code, code))
        for reg, d in tmp.items():
            out[reg] = {"what": ",".join(dict.fromkeys(d["what"])),
                        "who":  ",".join(dict.fromkeys(d["who"])),
                        "how":  ",".join(dict.fromkeys(d["how"]))}
    except Exception as e:
        print(f"enrich_regs_for_export classification error: {e}")
    return out

def _scan_area_for(reg_set):
    """Region / Local Authority / Country — from the area-of-operation bulk file."""
    out = {}
    try:
        cols = {"registered_charity_number","geographic_area_type","geographic_area_description"}
        tmp = {}
        for row in stream_zip_csv(AREA_URL, cols):
            reg = row.get("registered_charity_number","").strip()
            if reg not in reg_set: continue
            atype = row.get("geographic_area_type","").strip().lower()
            adesc = row.get("geographic_area_description","").strip()
            if not adesc: continue
            tmp.setdefault(reg, {"region":[], "local_authority":[], "country":[]})
            bucket = "region" if atype=="region" else ("local_authority" if atype=="local authority" else ("country" if atype=="country" else None))
            if bucket and adesc not in tmp[reg][bucket]:
                tmp[reg][bucket].append(adesc)
        for reg, d in tmp.items():
            out[reg] = {"region": ", ".join(d["region"]),
                        "local_authority": ", ".join(d["local_authority"]),
                        "country": ", ".join(d["country"])}
    except Exception as e:
        print(f"enrich_regs_for_export area error: {e}")
    return out

def _get_regs_for_areas(area_names):
    """Given a list of 'where the charity operates' area names (matching the
    Charity Commission's own taxonomy — national/England local authorities/
    London boroughs/Wales local authorities/countries), return the set of
    registered_charity_number that operate in ANY of them. Scans the
    area-of-operation bulk file once per distinct area selection and caches
    the resulting reg-number set (much lighter than caching a full per-charity
    map, since this is just a set of ID strings) — subject to the same
    large-source eviction as Prospects/Late/etc. so it can't accumulate
    unbounded memory across many different searches over a day."""
    area_names = sorted({str(a).strip() for a in (area_names or []) if str(a).strip()})
    if not area_names: return set()
    wanted_lower = {a.lower() for a in area_names}
    cache_key = "area_regs_" + "|".join(area_names)
    cached = cache_get(cache_key, max_age=1440)  # 24h — this data changes rarely
    if cached is not None: return cached
    matched = set()
    try:
        cols = {"registered_charity_number","geographic_area_description"}
        for row in stream_zip_csv(AREA_URL, cols):
            adesc = row.get("geographic_area_description","").strip()
            if adesc.lower() in wanted_lower:
                reg = row.get("registered_charity_number","").strip()
                if reg: matched.add(reg)
    except Exception as e:
        print(f"_get_regs_for_areas error: {e}")
    cache_set(cache_key, matched)
    return matched

# Reverse of CC_CODE_MAP (defined further below) is built lazily on first use,
# since CC_CODE_MAP itself is defined later in the file.
_CC_NAME_TO_CODE = None
def _cc_name_to_code():
    global _CC_NAME_TO_CODE
    if _CC_NAME_TO_CODE is None:
        _CC_NAME_TO_CODE = {v.lower(): k for k, v in CC_CODE_MAP.items()}
    return _CC_NAME_TO_CODE

def _get_regs_for_classification(kind, names):
    """kind: 'what' / 'who' / 'how'. names: human-readable classification
    labels (e.g. ['Disability', 'Education/training'], matching the
    Charity Commission's own What/Who/How taxonomy — see CC_CODE_MAP below,
    which is the same reference data the official site itself uses). Returns
    the set of registered_charity_number classified under ANY of them.
    Same scan-once-per-selection-and-cache pattern as _get_regs_for_areas."""
    names = sorted({str(n).strip() for n in (names or []) if str(n).strip()})
    if not names: return set()
    name_to_code = _cc_name_to_code()
    codes = {name_to_code.get(n.lower()) for n in names}
    codes = {c for c in codes if c}
    if not codes: return set()
    cache_key = f"classif_regs_{kind}_" + "|".join(sorted(codes))
    cached = cache_get(cache_key, max_age=1440)
    if cached is not None: return cached
    matched = set()
    try:
        cols = {"registered_charity_number","classification_code","classification_type"}
        for row in stream_zip_csv(CLASSIF_URL, cols):
            if row.get("classification_type","").strip().lower() != kind: continue
            if row.get("classification_code","").strip() in codes:
                reg = row.get("registered_charity_number","").strip()
                if reg: matched.add(reg)
    except Exception as e:
        print(f"_get_regs_for_classification error: {e}")
    cache_set(cache_key, matched)
    return matched

# The Charity Commission's fixed set of policy category labels (confirmed from a
# charity's own XML annual-return export). Used to detect which column in the
# policy bulk file actually holds this data, since the column NAME itself was
# never confirmed — the exact column can vary, but the VALUES are a fixed set.
KNOWN_POLICY_LABELS = {
    "bullying and harassment policy and procedures",
    "conflicting interests",
    "financial reserves policy and procedures",
    "internal charity financial controls policy and procedures",
    "internal risk management policy and procedures",
    "investing charity funds policy and procedure",
    "investing charity funds policy and procedures",
    "investment",
    "risk management",
    "safeguarding policy and procedures",
    "safeguarding vulnerable beneficiaries",
    "serious incident reporting policy and procedures",
    "trustee conflicts of interest policy and procedures",
    "volunteer management",
    "complaints handling",
    "paying staff",
    "campaigns and political activity policy and procedures",
    "complaints policy and procedures",
    "engaging external speakers at charity events policy and procedures",
    "social media policy and procedures",
    "trustee expenses policy and procedures",
}

def _scan_policy_for(reg_set):
    """Policy — from the policy bulk file. The exact column name was never
    confirmed, so instead of guessing a name, we request every column and detect
    which one actually holds policy text by matching its values against the known
    set of Charity Commission policy labels."""
    out = {}
    try:
        tmp = {}
        policy_col = None
        rows_seen = 0
        sample_row = None
        for row in stream_zip_csv(POLICY_URL, None):  # None = keep every column
            rows_seen += 1
            if sample_row is None: sample_row = row
            reg = row.get("registered_charity_number","").strip()
            if reg not in reg_set: continue
            desc = ""
            # Once we've identified the right column, use it directly (fast path)
            if policy_col and row.get(policy_col, "").strip().lower() in KNOWN_POLICY_LABELS:
                desc = row[policy_col].strip()
            else:
                # Find the column whose value matches a known policy label
                for col, val in row.items():
                    if val and val.strip().lower() in KNOWN_POLICY_LABELS:
                        desc = val.strip()
                        if not policy_col:
                            policy_col = col
                            print(f"  [policy] detected policy column: {col!r}")
                        break
            if not desc: continue
            tmp.setdefault(reg, [])
            if desc not in tmp[reg]: tmp[reg].append(desc)
        for reg, lst in tmp.items():
            out[reg] = {"policy": ", ".join(lst)}
        if not tmp:
            print(f"  [policy] WARNING: no matches found among {rows_seen} rows scanned. "
                  f"Sample row columns/values: {sample_row}")
    except Exception as e:
        print(f"enrich_regs_for_export policy error: {e}")
    return out

def enrich_regs_for_export(regs):
    """Look up What/Who/How, Region/Local Authority/Country, and Policy for a
    bounded list of specific charities (used only when exporting search results to
    CSV — never for a live/on-screen search). Streams each CC bulk file once and
    keeps data only for the requested reg numbers, so memory stays proportional to
    the export size rather than the whole national register. The three source
    files are independent, so they're scanned in parallel to keep total wait time
    close to the slowest single file rather than the sum of all three."""
    reg_set = {str(r).strip() for r in regs if str(r).strip()}
    out = {r: {"what":"","who":"","how":"","region":"","local_authority":"","country":"","policy":""} for r in reg_set}
    if not reg_set:
        return out
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=3) as ex:
        fut_cls = ex.submit(_scan_classification_for, reg_set)
        fut_area = ex.submit(_scan_area_for, reg_set)
        fut_pol = ex.submit(_scan_policy_for, reg_set)
        for reg, d in fut_cls.result().items(): out[reg].update(d)
        for reg, d in fut_area.result().items(): out[reg].update(d)
        for reg, d in fut_pol.result().items(): out[reg].update(d)
    return out

def mx_hdrs():
    return {"Authorization":f"Bearer {MX_TOKEN}",
            "Content-Type":"application/json","Accept":"application/json"}

def mx_call(endpoint, body):
    url = f"{MX_BASE.rstrip('/')}/{endpoint}"
    # Add Compatibility header required by Octopus API
    if "Compatibility" not in body:
        body["Compatibility"] = {"AbEntryKey": "2.0"}
    r = requests.post(url, headers=mx_hdrs(), json=body, timeout=20)
    if not r.ok: raise Exception(f"{r.status_code}: {r.text[:200]}")
    return r.json()

def mx_read(search_query=None, fields=None, top=1, entry_type=None):
    """Read AbEntry — includes Compatibility header to make Company entries visible."""
    sq = dict(search_query or {})
    if entry_type:
        sq["type"] = entry_type
    body = {
        "abEntry": {
            "criteria": {"searchQuery": sq, "top": top},
            "scope": {"fields": fields or {"key":1,"companyName":1}}
        },
        "Compatibility": {"AbEntryKey": "2.0"}
    }
    return mx_call("AbEntryRead", body)

def mx_write_create(data_dict):
    resp = mx_call("AbEntryCreate",{"AbEntry":{"Data":data_dict}})
    # Extract key from response: resp["AbEntry"]["Data"]["Key"]
    try:
        key = resp.get("AbEntry",{}).get("Data",{}).get("Key","")
        if key:
            print(f"  AbEntryCreate key: {key[:30]}")
            resp["_extracted_key"] = key
    except: pass
    return resp

def _extract_key_from_create_resp(resp):
    """Try every possible location for the key in an AbEntryCreate response."""
    import json
    # Log full response for debugging
    print(f"  Create resp: {json.dumps(resp)[:300]}")
    # Try all known locations
    candidates = [
        resp.get("AbEntry",{}).get("Data",{}).get("Key",""),
        resp.get("abEntry",{}).get("Data",{}).get("Key",""),
        resp.get("Data",{}).get("Key",""),
        resp.get("Key",""),
    ]
    # Also check if Data is a list
    data = resp.get("AbEntry",resp.get("abEntry",{})).get("Data",{})
    if isinstance(data, list) and data:
        candidates.append(data[0].get("Key",""))
    for c in candidates:
        if c: return c
    return ""

def mx_write_update(data_dict):
    return mx_call("AbEntryUpdate",{"AbEntry":{"Data":data_dict}})

def title_case(s):
    if not s: return s
    minor = {"a","an","the","and","or","but","of","in","on","at","to","for",
             "by","with","from","as","its"}
    acronyms = {"uk","cio","nhs","ymca","rspca","rspb","rnli","rnib","nspcc",
                "hmrc","plc","ltd","raf","rbl"}
    words = s.strip().split()
    result = []
    for i, w in enumerate(words):
        wl = w.lower().strip("',.")
        if wl in acronyms: result.append(w.upper())
        elif i==0 or wl not in minor: result.append(w.capitalize())
        else: result.append(w.lower())
    return " ".join(result)

# Set via env var once TYPEID is discovered via /probe_org_number_typeid
MX_ORG_NUM_TYPEID = os.environ.get("MX_ORG_NUM_TYPEID","")

def mx_find_by_org_number(reg_no):
    """Find Company entry by TYPEID(114) — confirmed working format."""
    import requests as req
    try:
        reg_int = int(str(reg_no).strip())
    except:
        return None
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    body = {
        "AbEntry": {
            "Scope": {"Fields": {"Key": 1, "CompanyName": 1, "/AbEntry/Udf/$TYPEID(114)": 1}},
            "Criteria": {"SearchQuery": {"$AND": [
                {"Type": {"$EQ": "Company"}},
                {"/AbEntry/Udf/$TYPEID(114)": {"$EQ": reg_int}}
            ]}}
        },
        "Configuration": {"Drivers": {"IAbEntrySearcher": "Maximizer.Model.Access.Sql.AbEntrySearcher"}},
        "Compatibility": {"AbEntryKey": "2.0"}
    }
    try:
        r = req.post(f"{MX_BASE}/AbEntryRead", headers=hdrs, json=body, timeout=15)
        d = r.json()
        items = d.get("AbEntry",{}).get("Data",[])
        if not isinstance(items, list): items = [items] if items else []
        if items:
            key  = items[0].get("Key","")
            name = items[0].get("CompanyName","")
            print(f"  Found by TYPEID(114): {name}")
            return {"key": key, "companyName": name}
    except Exception as e:
        print(f"  mx_find error: {e}")
    return None

def _clean_email_for_mx(e):
    """Return a single valid email or '' (Maximizer rejects malformed emails)."""
    import re
    e = str(e or "").strip()
    if not e: return ""
    # take first if multiple separated by , ; / space
    first = re.split(r"[,;/\s]+", e)[0].strip()
    if re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", first):
        return first[:100]
    return ""

def _clean_phone_for_mx(p):
    """Return a cleaned single phone number or '' for Maximizer Phone field."""
    import re
    p = str(p or "").strip()
    if not p: return ""
    # If multiple numbers mashed together, take the first chunk before a double-space/comma/semicolon
    first = re.split(r"[,;]|\s{2,}|\s(?=\d{6,})", p)[0].strip()
    # keep only valid phone chars
    cleaned = re.sub(r"[^0-9+()\- ]", "", first).strip()
    return cleaned[:30]

def _clean_website_for_mx(w):
    w = str(w or "").strip()
    return w[:200]

def build_charity_data_full(c):
    """Build complete Company entry data with ALL UDFs for single create/update call."""
    name = title_case(c.get("name","") or "Unknown Charity")[:79]
    data = {"Type": "Company", "CompanyName": name}
    _ph = _clean_phone_for_mx(c.get("phone"))
    if _ph: data["Phone1"] = _ph
    _em = _clean_email_for_mx(c.get("email"))
    if _em: data["Email1"] = _em
    _web = _clean_website_for_mx(c.get("website"))
    if _web: data["WebSite"] = _web

    # Address fields — all capped at 79 chars per Maximizer limit
    # From CCToMaximizerCRM.exe: AddressLine1 = lines 1+2+3 joined, City=line4, State=line5
    a1 = str(c.get("address1","") or "")
    a2 = str(c.get("address2","") or "")
    a3 = str(c.get("address3","") or "")
    combined = " ".join(p for p in [a1, a2, a3] if p).strip()
    # Split at word boundary before 79 chars
    if len(combined) <= 79:
        line1, line2 = combined, ""
    else:
        split_at = combined.rfind(" ", 0, 79)
        if split_at == -1: split_at = 79
        line1 = combined[:split_at].strip()
        line2 = combined[split_at:].strip()[:79]
    city    = str(c.get("county","") or "")[:79]   # address_line_four
    state   = str(c.get("city","") or "")[:79]     # address_line_five
    zipcode = str(c.get("postcode","") or "")[:10]
    if line1 or zipcode or city:
        addr_dict = {
            "AddressLine1": line1,
            "City":          city,
            "StateProvince": state,
            "ZipCode":       zipcode,
            "Country":       "England"   # All CC charities are in England/Wales
        }
        if line2:
            addr_dict["AddressLine2"] = line2
        data["Address"] = addr_dict

    fin = c.get("financials") or {}
    what = c.get("what","") or fin.get("what","")
    who  = c.get("who","")  or fin.get("who","")
    how  = c.get("how","")  or fin.get("how","")
    region = str(c.get("geo_area","") or c.get("region","") or "throughout england").strip()
    la = str(c.get("local_authority","") or c.get("town","") or "").strip()

    # Organisation Number = TYPEID(114) as integer (from CCToMaximizerCRM.exe)
    # Charity Suffix = TYPEID(263) = 0 for main charity
    reg = str(c.get("reg_number","")).strip()
    if reg:
        try:
            data["/AbEntry/Udf/$TYPEID(114)"] = int(reg)
            data["/AbEntry/Udf/$TYPEID(263)"] = 0
        except: pass

    # Multi-value table UDFs
    what_keys = _multi_keys(WHAT_MAP, what)
    if what_keys: data["/AbEntry/Udf/$TYPEID(111)"] = what_keys
    who_keys = _multi_keys(WHO_MAP, who)
    if who_keys: data["/AbEntry/Udf/$TYPEID(112)"] = who_keys
    how_keys = _multi_keys(HOW_MAP, how)
    if how_keys: data["/AbEntry/Udf/$TYPEID(113)"] = how_keys
    rk = _lookup(REGION_MAP, region)
    if rk: data["/AbEntry/Udf/$TYPEID(109)"] = rk
    lk = _lookup(LOCAL_AUTH_MAP, la)
    if lk: data["/AbEntry/Udf/$TYPEID(108)"] = lk
    # Policy is multi-select, same as What/Who/How — a charity commonly has several
    policy = c.get("policy","") or fin.get("policy","")
    policy_keys = _multi_keys(POLICY_MAP, policy)
    if policy_keys: data["/AbEntry/Udf/$TYPEID(261)"] = policy_keys
    # Country (area of operation outside England/Wales, where applicable)
    country = str(c.get("country","") or "").strip()
    if country:
        # A charity can operate in several countries; take the first that maps —
        # Country appears to be single-select in Maximizer's UDF schema.
        for one in country.split(","):
            ck = _lookup(COUNTRY_MAP, one.strip())
            if ck:
                data["/AbEntry/Udf/$TYPEID(107)"] = ck
                break
    # Gift Aid (Yes/No)
    ga = str(c.get("gift_aid","") or "").strip()
    if ga:
        gk = _lookup(GIFT_AID_MAP, ga)
        if gk: data["/AbEntry/Udf/$TYPEID(243)"] = gk
    # Linked Charity: "1"=No (main charity, suffix=0), "2"=Yes (linked, suffix>0)
    linked_value = "2" if int(c.get("charity_suffix", 0) or 0) > 0 else "1"
    data["/AbEntry/Udf/$TYPEID(264)"] = linked_value

    # Caller (TYPEID 378) - string field, who is calling from dashboard
    caller = str(c.get("caller","") or "").strip()
    if caller:
        data["/AbEntry/Udf/$TYPEID(378)"] = caller[:50]

    # Caller Status (TYPEID 379) - currently Yes/No, will be text after admin change
    # Map dashboard status to value. If status is set, send as string
    status = str(c.get("status","") or "").strip()
    if status:
        data["/AbEntry/Udf/$TYPEID(379)"] = status[:50]

    return data

def build_charity_base(c):
    """Alias for full data build."""
    return build_charity_data_full(c)

def _mx_find_key_by_creation_date(company_name, created_after_iso):
    """Find recently created Individual entry by lastName=reg_number."""
    import requests as req
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    name_lower = company_name.lower()
    match_parts = [name_lower[:15], name_lower[:10], name_lower[:8]]

    bodies = [
        # ONLY working pattern: empty searchQuery, sorted by recent
        {"abEntry": {"criteria": {"searchQuery": {}, "top": 100},
                     "scope": {"fields": {"key":1,"companyName":1,"type":1}},
                     "orderBy": {"fields": [{"lastModifyDate": "DESC"}]}}},
    ]

    for i, body in enumerate(bodies):
        try:
            r = req.post(f"{MX_BASE}/AbEntryRead", headers=hdrs, json=body, timeout=12)
            d = r.json()
            if d.get("Code") != 0:
                print(f"  Strategy {i+1}: Code={d.get('Code')} Msg={str(d.get('Msg',''))[:60]}")
                continue
            items = d.get("abEntry",{}).get("Data",[])
            print(f"  Strategy {i+1}: {len(items)} items returned")
            for item in items:
                cn = item.get("companyName","").lower()
                t  = item.get("type","")
                # Log first 5 items to see what's there
                if items.index(item) < 5:
                    print(f"    [{t}] '{cn[:35]}'")
                for mp in match_parts:
                    if mp and mp in cn:
                        print(f"  ✓ MATCH strategy {i+1}: '{item.get('companyName')}'")
                        return item.get("key","")
        except Exception as e:
            print(f"  Strategy {i+1} error: {e}")
    return ""

def build_charity_udfs(c, key):
    """Build list of individual UDF update dicts — each sent separately."""
    updates = []

    def upd(typeid, val):
        if val:
            updates.append({"Key": key,
                            f"/AbEntry/Udf/$TYPEID({typeid})": str(val)})

    # Pull what/who/how from financials if not directly on c
    fin = c.get("financials") or {}
    what = c.get("what","") or fin.get("what","")
    who  = c.get("who","")  or fin.get("who","")
    how  = c.get("how","")  or fin.get("how","")

    # Organisation Number = TYPEID(114), Suffix = TYPEID(263)
    reg = str(c.get("reg_number","")).strip()
    if reg:
        try:
            upd(114, int(reg))
            upd(263, 0)
        except: pass

    # Multi-value: pass full array to table UDFs
    what_keys = _multi_keys(WHAT_MAP, what)
    if what_keys: updates.append({"Key": key, "/AbEntry/Udf/$TYPEID(111)": what_keys})

    who_keys = _multi_keys(WHO_MAP, who)
    if who_keys: updates.append({"Key": key, "/AbEntry/Udf/$TYPEID(112)": who_keys})

    how_keys = _multi_keys(HOW_MAP, how)
    if how_keys: updates.append({"Key": key, "/AbEntry/Udf/$TYPEID(113)": how_keys})

    region = str(c.get("geo_area","") or c.get("region","") or "throughout england").strip()
    rk = _lookup(REGION_MAP, region)
    if rk: upd(109, rk)

    la = str(c.get("local_authority","") or c.get("town","") or "").strip()
    lk = _lookup(LOCAL_AUTH_MAP, la)
    if lk: upd(108, lk)

    # Policy is multi-select, same as What/Who/How — a charity commonly has several
    policy = c.get("policy","") or fin.get("policy","")
    policy_keys = _multi_keys(POLICY_MAP, policy)
    if policy_keys: updates.append({"Key": key, "/AbEntry/Udf/$TYPEID(261)": policy_keys})

    # Country (area of operation outside England/Wales, where applicable)
    country = str(c.get("country","") or "").strip()
    if country:
        for one in country.split(","):
            ck = _lookup(COUNTRY_MAP, one.strip())
            if ck:
                upd(107, ck)
                break

    # Gift Aid (Yes/No)
    ga = str(c.get("gift_aid","") or "").strip()
    if ga:
        gk = _lookup(GIFT_AID_MAP, ga)
        if gk: upd(243, gk)

    # Linked Charity: "1"=No, "2"=Yes based on suffix
    linked_v = "2" if int(c.get("charity_suffix", 0) or 0) > 0 else "1"
    upd(264, linked_v)

    # Caller and Caller Status
    caller = str(c.get("caller","") or "").strip()
    if caller: upd(378, caller[:50])
    status = str(c.get("status","") or "").strip()
    if status: upd(379, status[:50])

    return updates

def mx_apply_udfs(key, c):
    """Apply each UDF update separately using {Value: v} wrapper format."""
    results = []
    for upd_data in build_charity_udfs(c, key):
        try:
            # Wrap UDF values in {"Value": v} per UpdateCompanyUdfs format
            wrapped = {"Key": upd_data["Key"]}
            for k, v in upd_data.items():
                if k != "Key":
                    wrapped[k] = {"Value": v}
            r = mx_write_update(wrapped)
            field = [k for k in upd_data if k.startswith("/AbEntry")][0]
            ok = r.get("Code") == 0
            result = {"field":field,"val":upd_data[field],"Code":r.get("Code"),"ok":ok}
            if not ok:
                result["Msg"] = str(r.get("Msg",""))[:150]
            results.append(result)
        except Exception as e:
            results.append({"error":str(e)[:100]})
    return results

def _mx_get_all_keys():
    """Get Address Book entry keys — returns Companies too via address field."""
    try:
        r = mx_call("AbEntryRead", {
            "abEntry": {
                "criteria": {"searchQuery": {}, "top": 2000},
                "scope": {"fields": {"key":1, "companyName":1,
                                     "/AbEntry/Address/Key":1}},
                "orderBy": {"fields": [{"lastModifyDate": "DESC"}]}
            }
        })
        return {item["key"]: item.get("companyName","")
                for item in r.get("abEntry",{}).get("Data",[])}
    except Exception as e:
        print(f"  _mx_get_all_keys: {e}")
        return {}

def mx_create_note(entry_key, note_text, caller_name="", timestamp=None):
    """Create a Note on a Maximizer Address Book entry.
    timestamp: optional ISO string or 'YYYY-MM-DD HH:MM:SS' — uses current UTC if omitted.
    """
    if not entry_key or not note_text: return None
    from datetime import datetime as _dt
    if timestamp:
        now_iso = str(timestamp).replace(" ", "T")[:19]
    else:
        now_iso = _dt.utcnow().strftime("%Y-%m-%dT%H:%M:%S")
    html = f"<p>{note_text.replace(chr(10),'<br/>')}</p>"
    if caller_name:
        html = f"<p><strong>{caller_name}</strong> — {now_iso[:10]}</p>" + html
    body = {
        "Note": {
            "Data": {
                "Key": None,
                "ParentKey": entry_key,
                "DateTime": now_iso,
                "RichText": html,
                "Category": "Dashboard Note"
            }
        },
        "Compatibility": {"AbEntryKey": "2.0"}
    }
    try:
        resp = mx_call("Create", body)
        print(f"  mx_create_note: Code={resp.get('Code')} for {entry_key[:25]}")
        return resp
    except Exception as e:
        print(f"  mx_create_note error: {e}")
        return None

def mx_read_notes(entry_key, top=50):
    """Read all Notes for a given Address Book entry, newest first."""
    if not entry_key: return []
    import requests as req
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    body = {
        "Note": {
            "Criteria": {
                "SearchQuery": {"ParentKey": {"$EQ": entry_key}}
            },
            "Scope": {
                "Fields": {
                    "Key": 1, "ParentKey": 1, "DateTime": 1,
                    "RichText": 1, "Category": 1, "Creator": 1
                }
            },
            "OrderBy": {"Fields": [{"DateTime": "DESC"}], "PageSize": top}
        },
        "Compatibility": {"AbEntryKey": "2.0"}
    }
    try:
        r = req.post(f"{MX_BASE}/Read", headers=hdrs, json=body, timeout=12)
        d = r.json()
        if d.get("Code") != 0:
            print(f"  mx_read_notes: Code={d.get('Code')} Msg={str(d.get('Msg',''))[:80]}")
            return []
        items = d.get("Note",{}).get("Data",[])
        if not isinstance(items, list): items = [items] if items else []
        return items
    except Exception as e:
        print(f"  mx_read_notes error: {e}")
        return []

@app.route("/api/maximizer/test_note")
def mx_test_note():
    """Test note creation directly. Pass ?reg=1202982&text=hello&caller=Mahesh."""
    reg    = str(request.args.get("reg","1202982")).strip()
    text   = str(request.args.get("text","Test note from API")).strip()
    caller = str(request.args.get("caller","TestUser")).strip()
    result = {"reg": reg, "text": text, "caller": caller}

    found = mx_find_by_org_number(reg)
    if not found or not found.get("key"):
        result["error"] = "Charity not found in Maximizer"
        return jsonify(result)

    entry_key = found["key"]
    result["entry_key"] = entry_key[:30]
    result["company_name"] = found.get("companyName","")

    # Try each endpoint and report full response
    from datetime import datetime as _dt
    now_iso = _dt.utcnow().strftime("%Y-%m-%dT%H:%M:%S")
    html = f"<p><strong>{caller}</strong> — {now_iso[:10]}</p><p>{text}</p>"
    body = {
        "Note": {
            "Data": {
                "Key": None,
                "ParentKey": entry_key,
                "DateTime": now_iso,
                "RichText": html,
                "Category": "Dashboard Note"
            }
        },
        "Compatibility": {"AbEntryKey": "2.0"}
    }

    result["attempts"] = {}
    import requests as req
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    for endpoint in ("Create", "NoteCreate", "Note/Create", "NotesCreate"):
        try:
            r = req.post(f"{MX_BASE}/{endpoint}", headers=hdrs, json=body, timeout=12)
            try: resp_data = r.json()
            except: resp_data = r.text[:200]
            result["attempts"][endpoint] = {
                "status": r.status_code,
                "response": resp_data
            }
        except Exception as e:
            result["attempts"][endpoint] = {"error": str(e)[:200]}
    return jsonify(result)

def mx_create_entry(c, caller=""):
    """Create Company entry - uses TYPEID(114) for org number, gets key from response."""
    import time

    # Enrich with full CC data
    c = enrich_charity_from_cc(c)

    # Check for existing entry before creating (prevent duplicates)
    reg = str(c.get("reg_number","")).strip()
    if reg:
        existing = mx_find_by_org_number(reg)
        if existing:
            print(f"  Entry already exists — updating instead of creating")
            r = mx_update_entry(existing.get("key",""), c, caller)
            return existing.get("key",""), r
        print(f"  No existing entry found for reg {reg} — creating new")

    # Create with ALL UDFs in one call (Table types save correctly)
    # TYPEID(114) for org number is also in create call
    data = build_charity_data_full(c)
    print(f"  mx_create: {data.get('CompanyName','?')}")
    result = mx_write_create(data)
    print(f"  Code={result.get('Code')} Msg={str(result.get('Msg',''))[:120]}")
    if result.get("Code") != 0:
        return "", result   # failed — caller will surface the error

    # Get key from response (per CCToMaximizerCRM.exe: resp.AbEntry.Data.Key)
    key = result.get("_extracted_key","") or _extract_key_from_create_resp(result)
    if not key:
        # Fallback: search by TYPEID(114) = reg number
        time.sleep(1)
        found = mx_find_by_org_number(str(c.get("reg_number","")))
        if found: key = found.get("key","")

    if key:
        print(f"  Got key: {key[:25]}")
        # Apply UDFs that couldn't go in create (one at a time)
        mx_apply_udfs(key, c)
    else:
        print(f"  No key found — entry may NOT have been created")
    return key, result

def mx_update_entry(key, c, caller=""):
    """Update existing Company entry with all fields."""
    c = enrich_charity_from_cc(c)
    data = build_charity_data_full(c)
    data["Key"] = key
    data.pop("Type", None)
    try:
        r = mx_write_update(data)
        print(f"  mx_update: Code={r.get('Code')} {str(r.get('Msg',''))[:60]}")
        return r
    except Exception as e:
        print(f"  mx_update error: {e}")
        return {"Code": -1}

def mx_search_by_name(name):
    try:
        result = mx_read(search_query={"companyName":f"%{name[:25]}%"},
                         fields={"key":1,"companyName":1,"type":1}, top=5)
        return result.get("abEntry",{}).get("Data",[])
    except: return []

def _mx_find_company_key(name):
    """Find the key of a Company entry by name — tries multiple strategies."""
    import base64 as b64
    name_part = name[:30].lower()
    # Strategy 1: search with Company type filter
    try:
        r = mx_read(search_query={"companyName": name[:30]},
                    fields={"key":1,"companyName":1,"type":1},
                    top=20, entry_type="Company")
        for item in r.get("abEntry",{}).get("Data",[]):
            if name_part[:12] in item.get("companyName","").lower():
                return item["key"]
    except Exception as e:
        print(f"  _find_co strategy1: {e}")
    # Strategy 2: get all recent and filter
    try:
        r2 = mx_read(search_query={},
                     fields={"key":1,"companyName":1,"type":1}, top=100)
        for item in r2.get("abEntry",{}).get("Data",[]):
            if name_part[:12] in item.get("companyName","").lower():
                return item["key"]
    except Exception as e:
        print(f"  _find_co strategy2: {e}")
    # Strategy 3: Read with addresses field (deprecated but returns Companies)
    try:
        r3 = mx_call("AbEntryRead", {
            "abEntry": {
                "criteria": {"searchQuery": {"companyName": name[:30]}, "top": 10},
                "scope": {"fields": {"key":1,"companyName":1,"type":1,
                                     "/AbEntry/Address/Key":1}}
            }
        })
        for item in r3.get("abEntry",{}).get("Data",[]):
            if name_part[:12] in item.get("companyName","").lower():
                return item["key"]
    except Exception as e:
        print(f"  _find_co strategy3: {e}")
    return ""


def _push_unsynced_calls_to_mx(reg_str, mx_key):
    """Push any unsynced call-log entries to Maximizer as Notes.
    Each call becomes a Note capturing outcome, duration, phone, caller and time.
    """
    try:
        rows = db_query(
            "SELECT id, phone_used, outcome, notes, duration_sec, caller, timestamp "
            "FROM call_log WHERE reg_number=? AND synced_to_maximizer=0 ORDER BY id ASC",
            (reg_str,)
        )
        if not rows:
            return 0
        pushed = 0
        for row_id, phone, outcome, notes, dur, cname, ts in rows:
            try:
                note_text = f"📞 Call: {outcome or 'Logged'}"
                try: dur = int(dur or 0)
                except: dur = 0
                if dur: note_text += f" ({dur//60}m {dur%60}s)"
                if phone: note_text += f"\nPhone: {phone}"
                if cname: note_text += f"\nCalled by: {cname}"
                # (free-text notes are captured separately as a comment Note)
                resp = mx_create_note(mx_key, note_text, cname or "Dashboard", timestamp=ts)
                if resp and resp.get("Code") == 0:
                    db_exec("UPDATE call_log SET synced_to_maximizer=1 WHERE id=?", (row_id,))
                    pushed += 1
            except Exception as e:
                print(f"  Call-note push error id={row_id}: {e}")
        if pushed:
            print(f"  Pushed {pushed} unsynced calls to Maximizer for {reg_str}")
        return pushed
    except Exception as e:
        print(f"  _push_unsynced_calls error: {e}")
        return 0

def _push_unsynced_comments_to_mx(reg_str, mx_key):
    """Push any unsynced dashboard comments to Maximizer as individual Notes.
    Each comment becomes its own Note with the original timestamp.
    """
    try:
        rows = db_query(
            "SELECT id, text, caller, timestamp FROM comment_history "
            "WHERE reg_number=? AND synced_to_maximizer=0 ORDER BY id ASC",
            (reg_str,)
        )
        if not rows:
            return 0
        pushed = 0
        for row_id, text, cname, ts in rows:
            try:
                resp = mx_create_note(mx_key, text, cname or "Dashboard", timestamp=ts)
                if resp and resp.get("Code") == 0:
                    db_exec("UPDATE comment_history SET synced_to_maximizer=1 WHERE id=?", (row_id,))
                    pushed += 1
            except Exception as e:
                print(f"  Note push error id={row_id}: {e}")
        if pushed:
            print(f"  Pushed {pushed} unsynced comments to Maximizer for {reg_str}")
        return pushed
    except Exception as e:
        print(f"  _push_unsynced_comments error: {e}")
        return 0

def do_sync_one(reg, c, caller, page):
    """Sync one charity — fetch full CC data then create/update in Maximizer."""
    # Enrich with full CC API data (what/who/how, address, etc.)
    c = enrich_charity_from_cc(c)

    # ── Merge dashboard contact overrides (user-edited phone/email/website) ──
    reg_str = str(c.get("reg_number","")).strip()
    if reg_str:
        co = _contact_overrides.get(reg_str, {})
        if co.get("phone"):   c["phone"]   = co["phone"]
        if co.get("email"):   c["email"]   = co["email"]
        if co.get("website"): c["website"] = co["website"]

    # Fallback classification from bulk file
    fin = c.get("financials") or {}
    if not c.get("what") and fin.get("what"): c["what"] = fin["what"]
    if not c.get("who")  and fin.get("who"):  c["who"]  = fin["who"]
    if not c.get("how")  and fin.get("how"):  c["how"]  = fin["how"]

    # ── Caller & Caller Status UDFs are driven by the dashboard "Called" state ──
    # The dashboard sends the ACTUAL on-screen called state in each charity
    # (_called / _caller). We use that — NOT the server-side _called_log, which
    # can hold stale entries that no longer match what the user sees.
    # Not called → both left blank in Maximizer.
    c["caller"] = ""
    c["status"] = ""
    if c.get("_called"):
        c["caller"] = c.get("_caller") or caller or ""
        # Caller Status = the Status dropdown value the user selected (e.g. "Interested").
        # Prefer the value sent from the dashboard; fall back to the stored status in
        # Turso (survives page reloads); default to "Contacted" if none set.
        _dash_page = {"old_charities": "old"}.get(page, page)
        server_status = _statuses.get(f"{_dash_page}|{reg_str}", "") if reg_str else ""
        c["status"] = (c.get("_status") or server_status or "Contacted")

    charity_name = title_case(c.get("name","") or "")
    existing = mx_find_by_org_number(reg_str) if reg_str else None
    existing_key = existing.get("key","") if existing else ""
    print(f"  {reg_str}: existing={'yes' if existing_key else 'no'} "
          f"phone={'yes' if c.get('phone') else 'no'} "
          f"caller={c.get('caller','')} status={c.get('status','')}")

    mx_key = ""
    if existing_key:
        print(f"  Updating: {charity_name[:30]}")
        result = mx_update_entry(existing_key, c, caller)
        code = result.get("Code") if isinstance(result, dict) else 0
        if code not in (0, None):
            raise Exception(f"Maximizer UPDATE failed (Code={code}): {str(result.get('Msg',''))[:400]}")
        mx_key = existing_key
        action = "updated"
    else:
        print(f"  Creating: {charity_name[:30]}")
        key, result = mx_create_entry(c, caller)
        code = result.get("Code") if isinstance(result, dict) else 0
        if code not in (0, None):
            raise Exception(f"Maximizer CREATE failed (Code={code}): {str(result.get('Msg',''))[:400]}")
        if not key:
            raise Exception(f"CREATE reported Code={code} but NO entry was saved (no Key returned). Resp: {str(result)[:140]}")
        mx_key = key
        action = "created"

    # ── Push any unsynced dashboard comments → Maximizer Notes ──────────────
    if mx_key and reg_str:
        _push_unsynced_comments_to_mx(reg_str, mx_key)
        _push_unsynced_calls_to_mx(reg_str, mx_key)

    return action, None

# ── API Routes ────────────────────────────────────────────────────────────────

@app.route("/api/maximizer/test")
def mx_test():
    server_ip = "unknown"
    try:
        r = requests.get("https://checkip.amazonaws.com",timeout=4)
        server_ip = r.text.strip()
    except: pass
    try:
        result = mx_read(fields={"key":1,"companyName":1},top=1)
        entries = result.get("abEntry",{}).get("Data",[])
        sample = entries[0].get("companyName","") if entries else ""
        return jsonify({"ok":True,"message":f"Connected! Sample: '{sample}'",
                        "database":MX_DB,"base":MX_BASE})
    except Exception as e:
        msg = str(e)
        hint = f"Render IP ({server_ip}) may not be whitelisted." if ("403" in msg or "whitelist" in msg.lower()) else ""
        return jsonify({"ok":False,"error":msg,"hint":hint,"server_ip":server_ip}), 200

@app.route("/api/maximizer/sync_one", methods=["POST"])
def mx_sync_one_row():
    """Sync a single charity to Maximizer (per-row sync button)."""
    data = request.json or {}
    c = dict(data.get("charity") or {})
    reg = str(c.get("reg_number", "")).strip()
    page = str(data.get("page", "")).strip()
    caller = str(data.get("caller", "")).strip()
    if not reg:
        return jsonify({"ok": False, "error": "Missing reg_number"}), 400
    c["reg_number"] = reg
    try:
        action, _ = do_sync_one(reg, c, caller, page)
        return jsonify({"ok": True, "action": action})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:200]}), 500

@app.route("/api/maximizer/sync",methods=["POST"])
def mx_sync():
    global MX_BASE
    data      = request.json or {}
    charities = data.get("charities",[])
    page      = data.get("page","prospects")
    caller    = data.get("caller","")
    base_url  = data.get("base_url","").strip()
    if base_url: MX_BASE = base_url.rstrip("/")
    sync_key  = f"mx_sync_{page}"
    with _bg_lock:
        if _bg_status.get(sync_key)=="loading":
            return jsonify({"ok":False,"message":"Sync already running"}),409
    def _worker():
        with _bg_lock: _bg_status[sync_key]="loading"
        res={"created":0,"updated":0,"errors":0,"mx_callers_pulled":0,
             "error":"","error_details":[]}
        try:
            for c in charities[:100]:
                reg=c.get("reg_number","")
                if not reg: continue
                try:
                    action,_=do_sync_one(reg,c,caller,page)
                    if action=="created": res["created"]+=1
                    else: res["updated"]+=1
                except Exception as e:
                    import traceback
                    err_msg = f"{reg}: {str(e)[:450]}"
                    print(f"  sync_err: {err_msg}\n{traceback.format_exc()}")
                    res["errors"]+=1
                    res["error_details"].append(err_msg)
        except Exception as e:
            res["error"]=str(e)
        finally:
            cache_set(sync_key,res)
            with _bg_lock: _bg_status[sync_key]="idle"
        print(f"Mx sync done: {res}")
    threading.Thread(target=_worker,daemon=True).start()
    return jsonify({"ok":True,"status":"loading",
                    "message":f"Syncing {len(charities)} charities…"}),202

@app.route("/api/maximizer/sync_status")
def mx_sync_status():
    page=request.args.get("page","prospects")
    sync_key=f"mx_sync_{page}"
    with _bg_lock: status=_bg_status.get(sync_key,"idle")
    result=cache_get(sync_key,max_age=60) or {}
    # Include error details in response for debugging
    return jsonify({"status":status,"result":result,
                    "error_details":result.get("error_details",[])})

@app.route("/api/maximizer/config",methods=["GET","POST"])
def mx_config():
    global MX_BASE
    if request.method=="POST":
        d=request.json or {}
        if d.get("base_url"): MX_BASE=d["base_url"].rstrip("/")
    return jsonify({"ok":True,"base_url":MX_BASE,"database":MX_DB,
                    "user":"MAHESH","token_expires":"2029-05-10"})

@app.route("/api/maximizer/find")
def mx_find():
    reg=request.args.get("reg","")
    name=request.args.get("name","")
    try:
        if reg:
            entry=mx_find_by_org_number(reg)
            if entry: return jsonify({"found":True,"entry":entry})
            if name:
                entries=mx_search_by_name(name[:30])
                return jsonify({"found":bool(entries),"entries":entries,"note":"by name"})
            return jsonify({"found":False,"note":f"No entry for reg {reg}"})
        return jsonify({"error":"Provide ?reg= parameter"}),400
    except Exception as e:
        return jsonify({"error":str(e)}),500

@app.route("/api/maximizer/read_org_number_typeid")
def mx_read_org_number_typeid():
    """Read Juvenis entry UDFs in small batches to find Organisation Number TYPEID."""
    import requests as req
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    results = {}
    juvenis_key = "Q29udGFjdAkyNDAzMjcyNTIyMzc1Nzk5MzU4MDJDCTE="

    # Read in small batches of 10 TYPEIDs to avoid errors
    all_udf_vals = {}
    for batch_start in range(1, 50, 10):
        batch = list(range(batch_start, min(batch_start+10, 50)))
        fields = {"key":1, "companyName":1}
        for i in batch:
            fields[f"/AbEntry/Udf/$TYPEID({i})"] = 1
        try:
            r = req.post(f"{MX_BASE}/AbEntryRead", headers=hdrs, json={
                "abEntry": {
                    "criteria": {"searchQuery": {"key": juvenis_key}, "top": 1},
                    "scope": {"fields": fields}
                }
            }, timeout=10)
            d = r.json()
            if d.get("Code") == 0:
                for item in d.get("abEntry",{}).get("Data",[]):
                    for k,v in item.items():
                        if k.startswith("/AbEntry/Udf") and v and v != [] and v != 0:
                            all_udf_vals[k] = v
        except Exception as e:
            results[f"batch_{batch_start}_err"] = str(e)

    results["non_null_udfs"] = all_udf_vals
    results["found_99999"] = {k:v for k,v in all_udf_vals.items()
                               if "99999" in str(v) or 99999 in (v if isinstance(v,list) else [v])}
    return jsonify(results)

@app.route("/api/maximizer/fix_org_number")
def mx_fix_org_number():
    """Find entry via TYPEID(264) search, then probe+set Organisation Number."""
    import requests as req
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    reg = request.args.get("reg","1202982")
    results = {}

    # Step 1: Find entry - try multiple search strategies
    key = ""
    c = {"reg_number": reg}
    c = enrich_charity_from_cc(c)
    name_hint = title_case(c.get("name","")).lower()[:12]

    search_bodies = [
        # Strategy 1: type=Company filter (worked in probe=1 test!)
        {"abEntry": {"criteria": {"searchQuery": {"type": "Company"}, "top": 50},
                     "scope": {"fields": {"key":1,"companyName":1,"type":1}}}},
        # Strategy 2: TYPEID(264)=2
        {"abEntry": {"criteria": {"searchQuery": {"/AbEntry/Udf/$TYPEID(264)": "2"}, "top": 20},
                     "scope": {"fields": {"key":1,"companyName":1,"type":1}}}},
        # Strategy 3: empty search
        {"abEntry": {"criteria": {"searchQuery": {}, "top": 200},
                     "scope": {"fields": {"key":1,"companyName":1,"type":1}}}},
    ]
    for i, body in enumerate(search_bodies):
        try:
            r = req.post(f"{MX_BASE}/AbEntryRead", headers=hdrs, json=body, timeout=12)
            d = r.json()
            items = d.get("abEntry",{}).get("Data",[])
            results[f"search_{i+1}"] = {"Code": d.get("Code"), "count": len(items),
                                         "first3": [x.get("companyName","") for x in items[:3]]}
            for item in items:
                cn = item.get("companyName","").lower()
                if name_hint[:8] in cn or reg in cn:
                    key = item.get("key","")
                    results["found_strategy"] = i+1
                    results["found_name"] = item.get("companyName")
                    break
            if key: break
        except Exception as e:
            results[f"search_{i+1}_err"] = str(e)

    if not key:
        results["error"] = "Entry not found via any search strategy"
        return jsonify(results)

    results["key"] = key[:30]

    # Step 2: Probe TYPEIDs to find Organisation Number field
    # Try setting the value and check which one accepts it
    found_typeid = None
    probe_results = {}
    # Skip known TYPEIDs and try numeric/alphanumeric ones
    skip = {107,108,109,111,112,113,243,261,264,2}
    for typeid in list(range(1,50)) + list(range(200,270)):
        if typeid in skip: continue
        try:
            r2 = req.post(f"{MX_BASE}/AbEntryUpdate", headers=hdrs,
                json={"AbEntry":{"Data":{"Key":key,
                      f"/AbEntry/Udf/$TYPEID({typeid})": reg}}},
                timeout=5)
            d2 = r2.json()
            if d2.get("Code") == 0:
                probe_results[f"TYPEID({typeid})"] = "✓ WORKS"
                if not found_typeid:
                    found_typeid = typeid
            elif "doesn't support" not in str(d2.get("Msg","")):
                probe_results[f"TYPEID({typeid})"] = f"diff: {str(d2.get('Msg',''))[:60]}"
        except: pass

    results["probe_results"] = probe_results
    results["found_org_typeid"] = found_typeid

    # Step 3: Also try TYPEID(2) as string (it was StringField)
    try:
        r3 = req.post(f"{MX_BASE}/AbEntryUpdate", headers=hdrs,
            json={"AbEntry":{"Data":{"Key":key,
                  "/AbEntry/Udf/$TYPEID(2)": str(reg)}}},
            timeout=5)
        d3 = r3.json()
        results["typeid2_result"] = {"Code": d3.get("Code"),
                                      "Msg": str(d3.get("Msg",""))[:100]}
    except Exception as e:
        results["typeid2_err"] = str(e)

    return jsonify(results)

@app.route("/api/maximizer/probe_org_number_typeid")
def mx_probe_org_number():
    """Find the TYPEID for Organisation Number UDF by probing."""
    import requests as req
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    # Find the existing test entry
    existing = mx_find_by_org_number_by_name("1202982")
    if not existing:
        return jsonify({"error": "No test entry found — run /create_test_charity first"})
    key = existing.get("key","")
    results = {"key": key, "found_at": existing.get("companyName")}
    # Probe TYPEIDs in range likely for numeric/alphanumeric UDFs
    # We know: 107,108,109,111,112,113,243,261,264 are Table/Yes-No
    # Organisation Number (Numeric) and Organisation Number New (Alphanumeric)
    # are likely in a different range. Probe 1-50 and 200-270
    for typeid in list(range(1,50)) + list(range(200,270)):
        if typeid in [107,108,109,111,112,113,243,261,264]:
            continue
        try:
            r = req.post(f"{MX_BASE}/AbEntryUpdate", headers=hdrs,
                json={"AbEntry": {"Data": {"Key": key,
                      f"/AbEntry/Udf/$TYPEID({typeid})": "1202982"}}},
                timeout=5)
            d = r.json()
            if d.get("Code") == 0:
                results[f"TYPEID({typeid})"] = "✓ WORKS — likely Organisation Number!"
            elif "doesn't support" not in str(d.get("Msg","")):
                results[f"TYPEID({typeid})"] = f"Different error: {str(d.get('Msg',''))[:60]}"
        except Exception as e:
            pass  # Skip timeouts
    return jsonify(results)

def mx_find_by_org_number_by_name(reg_no):
    """Find entry by name containing reg number."""
    try:
        result = mx_read(
            search_query={"companyName": f"%{reg_no}%"},
            fields={"key":1,"companyName":1,"type":1}, top=5
        )
        items = result.get("abEntry",{}).get("Data",[])
        for item in items:
            if str(reg_no) in item.get("companyName",""):
                return item
        return None
    except: return None

@app.route("/api/maximizer/create_test_charity")
def mx_create_test_charity():
    """Create or update test entry — checks for duplicates by TYPEID(114)."""
    c = {"reg_number": "1202982",
         "name": "ST GEORGE'S INDIAN ORTHODOX CHURCH, LONDON",
         "caller": "Muhanna",
         "status": "Contacted"}
    c = enrich_charity_from_cc(c)
    result = {"cc_data": {k:v for k,v in c.items() if k not in ("financials",)}}

    try:
        # STEP 1: Check for existing entry by TYPEID(114) BEFORE create
        existing = mx_find_by_org_number("1202982")
        if existing and existing.get("key"):
            existing_key = existing["key"]
            result["action"] = "UPDATE (existing entry found)"
            result["existing_key"] = existing_key[:30]
            result["existing_name"] = existing.get("companyName","")
            # Build data without Type (can't change type on update)
            data = build_charity_data_full(c)
            data.pop("Type", None)
            data["Key"] = existing_key
            result["data_sent_address"] = data.get("Address",{})
            result["data_sent_company"] = data.get("CompanyName","")
            result["udfs_in_create"] = [k for k in data if k.startswith("/AbEntry")]
            resp = mx_call("AbEntryUpdate", {"AbEntry":{"Data":data}})
            result["update_code"] = resp.get("Code")
            result["update_msg"]  = str(resp.get("Msg",""))[:100]
            result["full_create_response"] = resp
            result["SUCCESS"] = resp.get("Code") == 0
            result["note"] = "UPDATED existing entry — no duplicate created"
            result["fields_set"] = list(resp.get("AbEntry",{}).get("Data",{}).keys())
        else:
            # STEP 2: Create new entry (only when no duplicate exists)
            result["action"] = "CREATE (no existing entry)"
            data = build_charity_data_full(c)
            result["type_check"] = data.get("Type","MISSING")
            result["udfs_in_create"] = [k for k in data if k.startswith("/AbEntry")]
            result["data_sent_address"] = data.get("Address",{})
            result["data_sent_company"] = data.get("CompanyName","")
            resp = mx_write_create(data)
            result["create_code"] = resp.get("Code")
            result["create_msg"]  = str(resp.get("Msg",""))[:100]
            result["full_create_response"] = resp
            result["SUCCESS"] = resp.get("Code") == 0
            if resp.get("Code") == 0:
                result["note"] = "CREATED new entry"
            else:
                result["note"] = f"CREATE FAILED: {str(resp.get('Msg',''))[:100]}"
            result["fields_set"] = list(resp.get("AbEntry",{}).get("Data",{}).keys())

        # STEP 3: Verify find works after operation
        import time; time.sleep(1)
        found = mx_find_by_org_number("1202982")
        result["find_after_create"] = found.get("companyName","NOT FOUND") if found else "NOT FOUND"

    except Exception as e:
        result["error"] = str(e)
    return jsonify(result)

@app.route("/api/maximizer/probe_caller")
def mx_probe_caller():
    """Probe specifically near TYPEID(378) and test different value types."""
    import requests as req, time
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    results = {"attempts": {}}

    found = mx_find_by_org_number("1202982")
    if not found or not found.get("key"):
        return jsonify({"error": "No test entry."})
    key = found["key"]
    results["test_key"] = key[:30]

    # Try TYPEIDs near 378 with different value types
    # 378 is Caller (string). Caller Status was created with it - likely 377 or 379
    test_typeids = [370, 371, 372, 373, 374, 375, 376, 377, 379, 380, 381, 382, 383, 384, 385]

    for typeid in test_typeids:
        attempts = {}
        # Try string
        for val_type, val in [("str", "STATUSCHECK"), ("int", 1), ("table", ["1"]),
                               ("yn", "1"), ("yn2", "2")]:
            try:
                r = req.post(f"{MX_BASE}/AbEntryUpdate", headers=hdrs,
                    json={"AbEntry":{"Data":{"Key":key,
                          f"/AbEntry/Udf/$TYPEID({typeid})": val}},
                          "Compatibility":{"AbEntryKey":"2.0"}},
                    timeout=3)
                d = r.json()
                if d.get("Code") == 0:
                    attempts[val_type] = "WORKS"
                else:
                    msg = str(d.get("Msg",""))[:80]
                    if "Too Many" in msg: time.sleep(2)
                    elif "doesn't support" not in msg:
                        attempts[val_type] = f"err: {msg[:50]}"
            except: pass
            time.sleep(0.1)
        if attempts:
            results["attempts"][f"TYPEID({typeid})"] = attempts

    results["note"] = "Check Maximizer Caller Status field. Tell me what value it shows now."
    return jsonify(results)


@app.route("/api/maximizer/update_by_id")
def mx_update_by_id():
    """Apply UDFs to Company entry. Usage: ?id=IDENTIFICATION&reg=REG_NUMBER"""
    import base64 as b64, requests as req
    identification = request.args.get("id","").strip()
    reg = request.args.get("reg","1202982").strip()
    probe_org = request.args.get("probe","0") == "1"
    if not identification or identification in ("PASTE_ID_HERE","YOUR_IDENTIFICATION_HERE"):
        return jsonify({"error":"Paste the actual Identification number from Maximizer System Information"}), 400

    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    c = {"reg_number": reg}
    c = enrich_charity_from_cc(c)
    results = {"identification": identification, "reg": reg, "cc_fetched": bool(c.get("what"))}

    # Find real key via TYPEID(2) search (most reliable)
    found = mx_find_by_org_number(reg)
    if found:
        key = found.get("key","")
        results["key_source"] = "TYPEID(2) search"
    else:
        # Fallback: try all suffix variants with the identification
        key = ""
        for suffix in ["0","1","2","3",""]:
            try_key = b64.b64encode(f"Company	{identification}	{suffix}".encode()).decode()
            try:
                r = __import__('requests').post(
                    f"{MX_BASE}/AbEntryRead", headers=hdrs,
                    json={"abEntry":{"criteria":{"searchQuery":{},"top":1},
                                     "scope":{"fields":{"key":1,"companyName":1}}}},
                    timeout=5
                )
                # Just use suffix 0 as fallback
                key = b64.b64encode(f"Company	{identification}	0".encode()).decode()
                results["key_source"] = f"constructed suffix=0"
            except: pass
            break

    if not key:
        results["error"] = "Could not find entry"
        return jsonify(results)

    results["key"] = key[:30]+"..."

    # Apply each UDF separately
    udf_results = mx_apply_udfs(key, c)
    results["udf_results"] = udf_results

    # Probe for Organisation Number TYPEID if requested
    if probe_org:
        found_typeid = None
        for typeid in list(range(1,50)) + list(range(200,280)):
            if typeid in [107,108,109,111,112,113,243,261,264]: continue
            try:
                r = req.post(f"{MX_BASE}/AbEntryUpdate", headers=hdrs,
                    json={"AbEntry":{"Data":{"Key":key,
                          f"/AbEntry/Udf/$TYPEID({typeid})": reg}}},
                    timeout=5)
                d = r.json()
                if d.get("Code") == 0:
                    results[f"TYPEID_{typeid}"] = f"✓ WORKS for org number!"
                    found_typeid = typeid
                    break
                elif "doesn't support" not in str(d.get("Msg","")):
                    results[f"TYPEID_{typeid}"] = f"different error: {str(d.get('Msg',''))[:40]}"
            except: pass
        results["org_num_typeid"] = found_typeid
    else:
        results["hint"] = "Add &probe=1 to find the Organisation Number TYPEID"

    return jsonify(results)

@app.route("/api/maximizer/fill_latest_company")
def mx_fill_latest_company():
    """Find entry by companyName in top 100 recent, apply all UDFs."""
    import requests as req
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    reg = request.args.get("reg","1202982")
    results = {}

    try:
        r = req.post(f"{MX_BASE}/AbEntryRead", headers=hdrs, json={
            "abEntry": {
                "criteria": {"searchQuery": {}, "top": 100},
                "scope": {"fields": {"key":1,"companyName":1,"type":1}},
                "orderBy": {"fields": [{"lastModifyDate": "DESC"}]}
            }
        }, timeout=12)
        d = r.json()
        items = d.get("abEntry",{}).get("Data",[])
        results["total"] = len(items)
        results["first_5"] = [{"n":x.get("companyName",""),"t":x.get("type","")} for x in items[:5]]

        # Get CC data for matching
        c = {"reg_number": reg}
        c = enrich_charity_from_cc(c)
        name_lc = title_case(c.get("name","")).lower()[:15]

        for item in items:
            cn = item.get("companyName","").lower()
            if name_lc[:10] in cn or reg in cn:
                key = item.get("key","")
                results["found"] = item.get("companyName")
                results["key"] = key[:30]
                results["udf_results"] = mx_apply_udfs(key, c)
                return jsonify(results)

        results["note"] = f"Not found. Looking for '{name_lc[:15]}' in {len(items)} entries"
    except Exception as e:
        results["error"] = str(e)
    return jsonify(results)

@app.route("/api/maximizer/apply_udfs_to_latest")
def mx_apply_to_latest():
    """Try all key variants for the given Identification, apply UDFs to working one."""
    import requests as req, base64 as b64
    hdrs = {"Authorization": f"Bearer {MX_TOKEN}", "Content-Type": "application/json"}
    identification = request.args.get("id","").strip()
    reg = request.args.get("reg","1202982")
    results = {"identification": identification, "reg": reg}

    if not identification:
        return jsonify({"error": "Provide ?id=IDENTIFICATION&reg=REG_NUMBER"}), 400

    c = {"reg_number": reg}
    c = enrich_charity_from_cc(c)

    # Try every possible key variant, log ALL responses
    attempts = {}
    working_key = ""
    for type_str in ["Company", "Contact", "Individual"]:
        for suffix in ["0", "1", "2", "3", ""]:
            raw = f"{type_str}\t{identification}\t{suffix}"
            key = b64.b64encode(raw.encode()).decode()
            try:
                r = req.post(f"{MX_BASE}/AbEntryUpdate", headers=hdrs,
                    json={"AbEntry": {"Data": {"Key": key,
                          "/AbEntry/Udf/$TYPEID(264)": "2"}}},
                    timeout=6)
                d = r.json()
                label = f"{type_str}_{suffix or 'empty'}"
                attempts[label] = {
                    "Code": d.get("Code"),
                    "Msg": str(d.get("Msg",""))[:120]
                }
                if d.get("Code") == 0:
                    working_key = key
                    results["working_format"] = label
                    break
            except Exception as e:
                attempts[f"{type_str}_{suffix or 'empty'}"] = {"error": str(e)[:80]}
        if working_key:
            break

    results["attempts"] = attempts
    if not working_key:
        results["error"] = "No working key — see attempts for exact error messages"
        return jsonify(results)

    results["udf_results"] = mx_apply_udfs(working_key, c)
    return jsonify(results)

# ════════════════════════════════════════════════════════════════════════════════
# RINGCENTRAL WEBPHONE INTEGRATION (Phase 2 — WebRTC in-browser calls)
# ════════════════════════════════════════════════════════════════════════════════
# Flow: backend exchanges long-lived JWT → short-lived access_token → calls SIP
# provisioning endpoint to get sipInfo (one-day SIP credentials). Frontend uses
# sipInfo + the @ringcentral/web-phone SDK to register over WSS and place calls.
# Audio flows via WebRTC peer connection — no RC desktop app needed.

RC_SERVER_URL    = os.environ.get("RC_SERVER_URL", "https://platform.ringcentral.com").rstrip("/")
RC_CLIENT_ID     = os.environ.get("RC_CLIENT_ID", "")
RC_EMBEDDABLE_CLIENT_ID = os.environ.get("RC_EMBEDDABLE_CLIENT_ID", "") or RC_CLIENT_ID
RC_CLIENT_SECRET = os.environ.get("RC_CLIENT_SECRET", "")
RC_JWT           = os.environ.get("RC_JWT", "")
RC_FROM_EXT      = os.environ.get("RC_FROM_EXT", "")
RC_FROM_NUMBER   = os.environ.get("RC_FROM_NUMBER", "")
RC_CALLER_ID     = os.environ.get("RC_CALLER_ID", "")

_rc_token_cache  = {"access_token": "", "expires_at": 0.0}
_rc_token_lock   = threading.Lock()

def _rc_configured():
    return bool(RC_CLIENT_ID and RC_CLIENT_SECRET and RC_JWT)

def _rc_get_access_token():
    """Exchange the JWT credential for an OAuth access_token. Cached for ~50 min."""
    import time, base64 as _b64
    with _rc_token_lock:
        now = time.time()
        if _rc_token_cache["access_token"] and _rc_token_cache["expires_at"] > now + 60:
            return _rc_token_cache["access_token"]
        basic = _b64.b64encode(f"{RC_CLIENT_ID}:{RC_CLIENT_SECRET}".encode()).decode()
        r = requests.post(
            f"{RC_SERVER_URL}/restapi/oauth/token",
            headers={"Authorization": f"Basic {basic}",
                     "Content-Type": "application/x-www-form-urlencoded",
                     "Accept": "application/json"},
            data={"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                  "assertion": RC_JWT},
            timeout=30,
        )
        r.raise_for_status()
        d = r.json()
        _rc_token_cache["access_token"] = d.get("access_token", "")
        # Cache for up to 50 min (RC tokens last 3600s; refresh well before expiry)
        _rc_token_cache["expires_at"] = now + min(int(d.get("expires_in", 3600)) - 120, 3000)
        return _rc_token_cache["access_token"]

def _rc_provision_sip():
    """Provision a SIP device → returns sipInfo dict the WebPhone SDK consumes."""
    tok = _rc_get_access_token()
    r = requests.post(
        f"{RC_SERVER_URL}/restapi/v1.0/client-info/sip-provision",
        headers={"Authorization": f"Bearer {tok}",
                 "Content-Type": "application/json",
                 "Accept": "application/json"},
        json={"sipInfo": [{"transport": "WSS"}]},
        timeout=30,
    )
    r.raise_for_status()
    return r.json()

@app.route("/api/rc/status")
def api_rc_status():
    """Diagnostic — returns config + auth status, never secrets."""
    if not _rc_configured():
        missing = [k for k,v in {"RC_CLIENT_ID":RC_CLIENT_ID,
                                  "RC_CLIENT_SECRET":RC_CLIENT_SECRET,
                                  "RC_JWT":RC_JWT}.items() if not v]
        return jsonify({"configured": False, "missing_env_vars": missing})
    try:
        tok = _rc_get_access_token()
        return jsonify({
            "configured": True,
            "auth_ok": bool(tok),
            "server": RC_SERVER_URL,
            "from_ext": RC_FROM_EXT,
            "from_number": RC_FROM_NUMBER,
            "caller_id": RC_CALLER_ID,
        })
    except requests.HTTPError as e:
        body = ""
        try: body = e.response.text[:300]
        except: pass
        return jsonify({"configured": True, "auth_ok": False,
                        "error": f"HTTP {e.response.status_code}", "detail": body}), 200
    except Exception as e:
        return jsonify({"configured": True, "auth_ok": False, "error": str(e)[:300]}), 200

@app.route("/api/rc/sip")
def api_rc_sip():
    """Return sipInfo so the browser's WebPhone SDK can register over WSS."""
    if not _rc_configured():
        return jsonify({"ok": False, "error": "RingCentral not configured on the server"}), 400
    # Minimal identity guard — caller must have identified themselves in the dashboard.
    caller = (request.args.get("caller","") or "").strip()
    if not caller:
        return jsonify({"ok": False,
                        "error": "Select your name in the 'Calling as:' dropdown first."}), 400
    try:
        d = _rc_provision_sip()
        sip_info = (d.get("sipInfo") or [{}])[0]
        return jsonify({
            "ok": True,
            "sipInfo": sip_info,
            "device_id": (d.get("device") or {}).get("id"),
            "caller_id": RC_CALLER_ID,
            "from_number": RC_FROM_NUMBER,
            "from_ext": RC_FROM_EXT,
        })
    except requests.HTTPError as e:
        body = ""
        try: body = e.response.text[:400]
        except: pass
        return jsonify({"ok": False,
                        "error": f"RC API error: HTTP {e.response.status_code}",
                        "detail": body}), 500
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:400]}), 500


@app.route("/api/rc/ringout", methods=["POST"])
def api_rc_ringout():
    """Place a call via RingOut REST API — bypasses WebRTC entirely.
    Flow: RC rings Muhanna's phone first → she picks up → RC dials prospect."""
    if not _rc_configured():
        return jsonify({"ok": False, "error": "RingCentral not configured on server"}), 400
    data   = request.json or {}
    to_num = str(data.get("to","")).strip()
    caller = str(data.get("caller","")).strip()
    from_override = str(data.get("from","")).strip()
    from_num = from_override or RC_FROM_NUMBER
    if not to_num: return jsonify({"ok": False, "error": "Missing destination number"}), 400
    if not caller: return jsonify({"ok": False, "error": "Select 'Calling as:' first"}), 400
    if not from_num:
        return jsonify({"ok": False, "error": "No 'from' number — set RC_FROM_NUMBER or pass one"}), 400

    try:
        tok = _rc_get_access_token()
        payload = {
            "from": {"phoneNumber": from_num},
            "to":   {"phoneNumber": to_num},
            "callerId": {"phoneNumber": RC_CALLER_ID or RC_FROM_NUMBER},
            "playPrompt": False,
        }
        r = requests.post(
            f"{RC_SERVER_URL}/restapi/v1.0/account/~/extension/~/ring-out",
            headers={"Authorization": f"Bearer {tok}",
                     "Content-Type": "application/json",
                     "Accept": "application/json"},
            json=payload,
            timeout=30,
        )
        if r.status_code >= 400:
            body = ""
            try: body = r.text[:600]
            except: pass
            return jsonify({"ok": False,
                            "error": f"RC RingOut error HTTP {r.status_code}",
                            "detail": body}), 500
        d = r.json()
        return jsonify({
            "ok": True,
            "call_id": d.get("id"),
            "status":  (d.get("status") or {}).get("callStatus"),
            "to":      to_num,
            "from":    from_num,
            "caller_id_shown": RC_CALLER_ID or from_num,
            "uri":     d.get("uri"),
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:400]}), 500


@app.route("/api/rc/ringout/<call_id>")
def api_rc_ringout_status(call_id):
    """Poll RingOut call status — useful for showing live status in the UI."""
    if not _rc_configured():
        return jsonify({"ok": False, "error": "Not configured"}), 400
    try:
        tok = _rc_get_access_token()
        r = requests.get(
            f"{RC_SERVER_URL}/restapi/v1.0/account/~/extension/~/ring-out/{call_id}",
            headers={"Authorization": f"Bearer {tok}", "Accept": "application/json"},
            timeout=15,
        )
        if r.status_code >= 400:
            return jsonify({"ok": False, "error": f"HTTP {r.status_code}", "detail": r.text[:300]}), 500
        d = r.json()
        st = d.get("status")
        if not isinstance(st, dict): st = {}
        def _leg(v):
            # callerStatus / calleeStatus can be a plain string OR an object
            if isinstance(v, dict):
                return v.get("status") or v.get("reason") or v.get("description")
            return v  # already a string (e.g. "Success", "InProgress", "NoAnswer")
        return jsonify({
            "ok": True,
            "status":       st.get("callStatus"),
            "callerStatus": _leg(st.get("callerStatus")),
            "calleeStatus": _leg(st.get("calleeStatus")),
            "raw":          st,
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:300]}), 500


def _rc_fetch_call_duration(to_number, max_wait=12):
    """Fetch the actual call duration (seconds) from RC call log for the most recent
    call to to_number. Polls up to max_wait seconds for the record to appear."""
    import time as _time
    if not _rc_configured() or not to_number:
        return None, "RC not configured or no number"
    norm = lambda s: "".join(ch for ch in str(s or "") if ch.isdigit())[-9:]
    want = norm(to_number)
    if not want:
        return None, "invalid number"
    deadline = _time.time() + max_wait
    while _time.time() < deadline:
        try:
            tok = _rc_get_access_token()
            from datetime import datetime as _dt, timedelta as _td
            date_from = (_dt.utcnow() - _td(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            r = requests.get(
                f"{RC_SERVER_URL}/restapi/v1.0/account/~/extension/~/call-log",
                headers={"Authorization": f"Bearer {tok}", "Accept": "application/json"},
                params={"type": "Voice", "direction": "Outbound",
                        "dateFrom": date_from, "perPage": 10, "view": "Detailed"},
                timeout=15)
            if r.status_code >= 400:
                return None, f"call-log HTTP {r.status_code}"
            records = r.json().get("records", []) or []
            for rec in records:
                to_ph = (rec.get("to") or {}).get("phoneNumber") or ""
                if norm(to_ph) == want:
                    dur = rec.get("duration")
                    if dur is not None and int(dur) > 0:
                        return int(dur), ""
                    # Record exists but duration is 0 — call may still be finishing
            _time.sleep(2)
        except Exception as e:
            return None, str(e)[:100]
    return None, "RC call log not ready after wait"

def _rc_find_recording(session_id, to_number):
    """Find a recorded call matching our RingOut session / prospect number.
    Returns (content_uri, rec_id, err)."""
    tok = _rc_get_access_token()
    from datetime import datetime as _dt, timedelta as _td
    date_from = (_dt.utcnow() - _td(hours=3)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    r = requests.get(
        f"{RC_SERVER_URL}/restapi/v1.0/account/~/extension/~/call-log",
        headers={"Authorization": f"Bearer {tok}", "Accept": "application/json"},
        params={"type": "Voice", "withRecording": "true", "dateFrom": date_from,
                "perPage": 100, "view": "Detailed"},
        timeout=30)
    if r.status_code >= 400:
        return None, None, f"call-log HTTP {r.status_code}: {r.text[:200]}"
    records = r.json().get("records", []) or []
    norm = lambda s: "".join(ch for ch in str(s or "") if ch.isdigit())[-9:]
    want = norm(to_number)
    best = None
    for rec in records:
        if not rec.get("recording"):
            continue
        sid = rec.get("telephonySessionId") or rec.get("sessionId") or ""
        if session_id and sid and (session_id == sid or session_id.lstrip("s-") == str(sid).lstrip("s-")):
            best = rec; break
        to = rec.get("to", {}) or {}
        if want and norm(to.get("phoneNumber")) == want:
            best = rec; break   # records are newest-first
    if not best:
        return None, None, "no recording available yet"
    recd = best.get("recording", {}) or {}
    return (recd.get("contentUri") or recd.get("uri")), recd.get("id"), ""

def _rc_download_recording(content_uri):
    tok = _rc_get_access_token()
    url = content_uri if str(content_uri).startswith("http") else f"{RC_SERVER_URL}{content_uri}"
    r = requests.get(url, headers={"Authorization": f"Bearer {tok}"}, timeout=90)
    r.raise_for_status()
    return r.content

def _openai_transcribe(audio_bytes, filename="call.mp3"):
    if not OPENAI_API_KEY:
        raise Exception("OPENAI_API_KEY not set")
    r = requests.post(
        "https://api.openai.com/v1/audio/transcriptions",
        headers={"Authorization": f"Bearer {OPENAI_API_KEY}"},
        files={"file": (filename, audio_bytes, "audio/mpeg")},
        data={"model": "whisper-1"},
        timeout=180)
    if r.status_code >= 400:
        raise Exception(f"Whisper HTTP {r.status_code}: {r.text[:200]}")
    return (r.json().get("text") or "").strip()

def _save_transcript(reg, page, caller, transcript):
    """Save a transcript to dashboard comments + Maximizer Note."""
    ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    text = "📝 Call transcript:\n" + transcript
    synced = 0
    try:
        found = mx_find_by_org_number(reg)
        if found and found.get("key"):
            resp = mx_create_note(found["key"], text, caller, timestamp=ts)
            if resp and resp.get("Code") == 0:
                synced = 1
    except Exception as e:
        print(f"  transcript→mx error: {e}")
    db_exec("INSERT INTO comment_history(reg_number,page,text,caller,timestamp,synced_to_maximizer) VALUES(?,?,?,?,?,?)",
            (reg, page, text, caller, ts, synced))
    print(f"  transcript saved for {reg} (mx_synced={synced})")

def _transcribe_call_async(call_id, reg, to_number, caller, page):
    """Background worker: wait for the recording to be ready, transcribe, save."""
    import time
    for attempt in range(8):           # ~ up to 7 minutes (recordings process after the call)
        time.sleep(45 if attempt else 20)
        try:
            uri, rec_id, err = _rc_find_recording(call_id, to_number)
            if not uri:
                print(f"  transcript wait {reg}: {err} (attempt {attempt+1})")
                continue
            audio = _rc_download_recording(uri)
            transcript = _openai_transcribe(audio)
            if transcript:
                _save_transcript(reg, page, caller, transcript)
            else:
                print(f"  transcript empty for {reg}")
            return
        except Exception as e:
            print(f"  transcribe attempt {attempt+1} error for {reg}: {e}")
    print(f"  transcript gave up for {reg} (no recording after retries)")

@app.route("/api/rc/transcribe", methods=["POST"])
def api_rc_transcribe():
    """Kick off (or retry) transcription for a completed RingOut call."""
    if not _rc_configured():
        return jsonify({"ok": False, "error": "RingCentral not configured"}), 400
    if not OPENAI_API_KEY:
        return jsonify({"ok": False, "error": "OPENAI_API_KEY not set"}), 400
    data = request.json or {}
    call_id = str(data.get("call_id", "")).strip()
    reg     = str(data.get("reg", "")).strip()
    to_num  = str(data.get("to", "")).strip()
    caller  = str(data.get("caller", "")).strip() or "Unknown"
    page    = str(data.get("page", "")).strip()
    if not reg:
        return jsonify({"ok": False, "error": "Missing reg"}), 400
    t = threading.Thread(target=_transcribe_call_async,
                         args=(call_id, reg, to_num, caller, page), daemon=True)
    t.start()
    return jsonify({"ok": True, "status": "started"})
RC_TEST_PAGE_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>9M · RingCentral WebPhone Test</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
  *{box-sizing:border-box}
  body{font-family:-apple-system,Segoe UI,Inter,sans-serif;background:#f3f5f8;color:#303654;margin:0;padding:30px;line-height:1.5}
  .wrap{max-width:760px;margin:0 auto;background:#fff;border-radius:14px;padding:32px;box-shadow:0 4px 20px rgba(30,58,95,.10)}
  h1{margin:0 0 4px;font-size:24px}
  .sub{color:#7b8896;font-size:13px;margin-bottom:24px}
  .status-row{display:flex;align-items:center;gap:10px;margin-bottom:18px;padding:12px 16px;background:#f7f9fc;border-radius:8px;border-left:4px solid #ccc;font-size:14px}
  .status-row.ok{border-color:#2d7a3a;background:#eef9f1}
  .status-row.err{border-color:#c0392b;background:#fdecec}
  .status-row.busy{border-color:#e8b339;background:#fef8e8}
  .pill{font-size:11px;font-weight:700;padding:2px 8px;border-radius:99px;background:#e0e7ee;color:#303654;text-transform:uppercase;letter-spacing:.04em}
  .ok .pill{background:#2d7a3a;color:#fff}
  .err .pill{background:#c0392b;color:#fff}
  .busy .pill{background:#e8b339;color:#fff}
  .row{display:flex;gap:10px;margin-bottom:14px}
  input[type=tel]{flex:1;padding:12px 14px;border:1.5px solid #cfd6df;border-radius:8px;font-size:15px;font-family:inherit;color:#303654}
  input[type=tel]:focus{outline:none;border-color:#303654;box-shadow:0 0 0 3px rgba(232,179,57,.2)}
  button{padding:12px 22px;border:none;border-radius:8px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;transition:all .12s}
  .btn-call{background:#303654;color:#fff}
  .btn-call:hover:not(:disabled){background:#152a44;transform:translateY(-1px);box-shadow:0 4px 10px rgba(30,58,95,.25)}
  .btn-hang{background:#c0392b;color:#fff}
  .btn-hang:hover:not(:disabled){background:#a02f23}
  button:disabled{opacity:.35;cursor:not-allowed;transform:none;box-shadow:none}
  .timer{font-family:'JetBrains Mono',Consolas,monospace;font-size:32px;text-align:center;color:#303654;font-weight:700;margin:20px 0;letter-spacing:.04em}
  .log{margin-top:24px;background:#0f1729;color:#a8c5e2;border-radius:8px;padding:14px 18px;height:260px;overflow-y:auto;font-family:'JetBrains Mono',Consolas,monospace;font-size:12px;line-height:1.7}
  .log .l-info{color:#a8c5e2}
  .log .l-warn{color:#e8b339}
  .log .l-err{color:#ff8a80}
  .log .l-ok{color:#69d68b}
  .log .l-evt{color:#7fb3ff}
  .log .ts{color:#5a7090;margin-right:8px}
  .footer-note{margin-top:18px;padding:10px 14px;background:#fef8e8;border:1px solid #f0d68a;border-radius:6px;font-size:12px;color:#8a6d1f}
</style>
</head>
<body>
<div class="wrap">
  <h1>📞 RingCentral WebPhone — Connection Test</h1>
  <div class="sub">Proves WebRTC + SIP works end-to-end before integration into the main dashboard.</div>

  <div id="status" class="status-row"><span class="pill" id="pill">Loading</span><span id="status-text">Initialising…</span></div>

  <div class="row" style="margin-bottom:8px">
    <label for="cidSelect" style="display:flex;align-items:center;font-size:12px;color:#7b8896;font-weight:600;padding-right:10px">Outbound caller ID:</label>
    <select id="cidSelect" style="flex:1;padding:10px;border:1.5px solid #cfd6df;border-radius:8px;font-size:13px;font-family:inherit;color:#303654">
      <option value="default">[Default — let RingCentral pick]</option>
      <option value="freephone">+44 800 208 4749 (company freephone)</option>
      <option value="direct">+44 121 818 4992 (her direct line)</option>
    </select>
  </div>
  <div class="row" style="margin-bottom:8px">
    <button id="micBtn" onclick="checkMic()" style="background:#7b8896;color:#fff;flex:1">🎤 Check microphone permission</button>
    <button id="inspectBtn" onclick="inspectWP()" style="background:#7b8896;color:#fff;flex:1">🔍 Inspect WebPhone state</button>
  </div>
  <div class="row">
    <input id="dest" type="tel" placeholder="Number to dial — e.g. +447700900123" value="">
    <button id="callBtn" class="btn-call" disabled onclick="placeCall()">📞 Call</button>
    <button id="hangBtn" class="btn-hang" disabled onclick="hangUp()">✕ Hang Up</button>
  </div>

  <div class="timer" id="timer">00:00</div>

  <div class="log" id="log"></div>

  <div class="footer-note">
    <strong>Tip:</strong> First time you click Call, the browser will ask for microphone permission — click Allow.
    Try calling your own mobile first to verify audio works both ways.
  </div>
</div>

<audio id="remoteAudio" autoplay></audio>

<script>
// ── Robust SDK loader — tries multiple CDN paths, logs what works ───────────
function loadSDK(){
  return new Promise((resolve, reject) => {
    if(typeof WebPhone !== 'undefined'){ log('WebPhone already present','l-ok'); return resolve(); }
    const urls = [
      'https://cdn.jsdelivr.net/npm/ringcentral-web-phone/dist/index.iife.js',
      'https://unpkg.com/ringcentral-web-phone/dist/index.iife.js',
      'https://cdn.jsdelivr.net/npm/ringcentral-web-phone@latest/dist/index.iife.js',
      'https://cdn.jsdelivr.net/npm/ringcentral-web-phone/dist/index.umd.js',
      'https://cdn.jsdelivr.net/npm/ringcentral-web-phone/dist/esm/index.umd.js'
    ];
    let i = 0;
    function tryNext(){
      if(i >= urls.length){ reject(new Error('all CDN URLs exhausted')); return; }
      const url = urls[i++];
      log('Trying: '+url,'l-info');
      const tag = document.createElement('script');
      tag.src = url;
      tag.onload = () => {
        // Locate the class — could be at any of several globals depending on bundle format
        const candidates = [
          window.WebPhone,
          window.RingCentralWebPhone,
          window.ringcentralWebPhone,
          (window['ringcentral-web-phone'] && window['ringcentral-web-phone'].default),
          (window.WebPhone && window.WebPhone.default),
          (window.WebPhone && window.WebPhone.WebPhone)
        ].filter(Boolean);
        if(candidates.length){
          window.WebPhone = candidates[0];
          log('SDK loaded · class found at global · '+url,'l-ok');
          resolve();
        }else{
          log('Script loaded but no WebPhone class found in window globals','l-warn');
          tryNext();
        }
      };
      tag.onerror = () => { log('Network failure for: '+url,'l-warn'); tryNext(); };
      document.head.appendChild(tag);
    }
    tryNext();
  });
}

let webPhone = null, callSession = null, callerName = '', timerInterval = null, callStart = 0;

function $(id){return document.getElementById(id);}
function ts(){return new Date().toTimeString().slice(0,8);}
function log(msg, cls){
  const line = document.createElement('div');
  line.innerHTML = `<span class="ts">${ts()}</span><span class="${cls||'l-info'}">${msg}</span>`;
  $('log').appendChild(line);
  $('log').scrollTop = $('log').scrollHeight;
}
function setStatus(txt, cls){
  $('status').className = 'status-row ' + (cls||'');
  $('pill').textContent = cls==='ok'?'Ready':cls==='busy'?'Busy':cls==='err'?'Error':'Loading';
  $('status-text').textContent = txt;
}
function tick(){
  if(!callStart) return;
  const s = Math.floor((Date.now()-callStart)/1000);
  $('timer').textContent = String(Math.floor(s/60)).padStart(2,'0')+':'+String(s%60).padStart(2,'0');
}
function startTimer(){callStart = Date.now(); timerInterval = setInterval(tick, 500);}
function stopTimer(){clearInterval(timerInterval); timerInterval=null; callStart=0; $('timer').textContent='00:00';}

async function init(){
  // 1) Read caller name from URL (?caller=Muhanna) or prompt
  const params = new URLSearchParams(window.location.search);
  callerName = (params.get('caller')||'').trim();
  if(!callerName) callerName = prompt('Your name (matches the "Calling as:" dropdown in the dashboard):','Muhanna') || '';
  if(!callerName){
    setStatus('No caller name — refresh and provide one.','err');
    log('Aborted: no caller name provided','l-err'); return;
  }
  log(`Caller identified as: ${callerName}`,'l-info');

  // 2) Verify server config
  setStatus('Checking server configuration…','busy');
  log('Fetching /api/rc/status …','l-info');
  try{
    const s = await fetch('/api/rc/status').then(r=>r.json());
    if(!s.configured){
      setStatus('Server missing RC env vars: '+(s.missing_env_vars||[]).join(', '),'err');
      log('Server not configured: '+JSON.stringify(s),'l-err'); return;
    }
    if(!s.auth_ok){
      setStatus('Server can\\'t authenticate to RingCentral.','err');
      log('Auth failure: '+(s.error||'unknown')+' — '+(s.detail||''),'l-err'); return;
    }
    log(`Server auth OK · from_ext=${s.from_ext} · caller_id=${s.caller_id}`,'l-ok');
  }catch(e){
    setStatus('Failed to reach /api/rc/status','err');
    log('Network error: '+e.message,'l-err'); return;
  }

  // 3) Fetch sipInfo
  setStatus('Provisioning SIP credentials…','busy');
  log('Fetching sipInfo from /api/rc/sip …','l-info');
  let sipResp;
  try{
    sipResp = await fetch('/api/rc/sip?caller='+encodeURIComponent(callerName)).then(r=>r.json());
  }catch(e){
    setStatus('Failed to fetch sipInfo','err'); log('Network: '+e.message,'l-err'); return;
  }
  if(!sipResp.ok){
    setStatus('SIP provisioning failed','err');
    log('Provisioning error: '+(sipResp.error||'')+' '+(sipResp.detail||''),'l-err'); return;
  }
  log('sipInfo received: domain='+(sipResp.sipInfo.domain||'?')+', transport='+(sipResp.sipInfo.transport||'?'),'l-ok');

  // 4) Load the WebPhone SDK from a CDN (try several known-good URLs)
  setStatus('Loading WebPhone SDK from CDN…','busy');
  try{
    await loadSDK();
  }catch(e){
    setStatus('Could not load WebPhone SDK from any CDN','err');
    log('All CDN sources failed: '+e.message,'l-err'); return;
  }

  setStatus('Registering with RingCentral SIP server…','busy');
  log('Initialising WebPhone instance …','l-info');

  // ── PATCH: inject STUN + TURN servers so WebRTC media can traverse NAT ───────
  // The v2 SDK only configures STUN, doesn't pick up RC's TURN credentials from
  // p-rc-ice-servers header. We wrap RTCPeerConnection so every PC the SDK creates
  // gets a full ICE config with public-TURN fallback (openrelay.metered.ca, free).
  (function(){
    const OriginalPC = window.RTCPeerConnection;
    if(!OriginalPC){ log('Browser has no RTCPeerConnection — cannot proceed','l-err'); return; }
    if(OriginalPC._9mPatched){ log('RTCPeerConnection already patched (skipping)','l-info'); return; }
    const InjectedServers = [
      {urls: 'stun:stun.l.google.com:19302'},
      {urls: 'stun:stun.cloudflare.com:3478'},
      {urls: ['turn:openrelay.metered.ca:80'],            username: 'openrelayproject', credential: 'openrelayproject'},
      {urls: ['turn:openrelay.metered.ca:443'],           username: 'openrelayproject', credential: 'openrelayproject'},
      {urls: ['turn:openrelay.metered.ca:443?transport=tcp'], username: 'openrelayproject', credential: 'openrelayproject'}
    ];
    function PatchedPC(config){
      config = config || {};
      const existing = Array.isArray(config.iceServers) ? config.iceServers : [];
      // Merge existing (SDK-provided) with our injected servers
      config.iceServers = existing.concat(InjectedServers);
      config.iceTransportPolicy = 'all';
      log('PC created · '+config.iceServers.length+' ICE servers · policy=all','l-info');
      return new OriginalPC(config);
    }
    PatchedPC.prototype = OriginalPC.prototype;
    Object.setPrototypeOf(PatchedPC, OriginalPC);
    PatchedPC._9mPatched = true;
    window.RTCPeerConnection = PatchedPC;
    log('RTCPeerConnection monkey-patched · TURN relay injected','l-ok');
  })();

  try{
    webPhone = new WebPhone({ sipInfo: sipResp.sipInfo });
    await webPhone.start();
    log('WebPhone registered successfully','l-ok');

    // Monkey-patch webPhone.emit to surface ALL events fired on the parent
    try{
      const _origEmit = webPhone.emit.bind(webPhone);
      webPhone.emit = function(ev, ...args){
        log('[webPhone] event: '+ev+(args.length?' · '+_briefArg(args[0]):''),'l-evt');
        return _origEmit(ev, ...args);
      };
      log('webPhone.emit hooked — all parent events will be logged','l-info');
    }catch(e){ log('Could not hook webPhone.emit: '+e.message,'l-warn'); }

    // Also listen for outboundCall (RC docs say this fires before await resolves)
    try{
      webPhone.on('outboundCall', (cs) => log('[webPhone] outboundCall fired · session keys: '+Object.keys(cs||{}).slice(0,12).join(','), 'l-ok'));
    }catch(e){}

    // Monkey-patch sipClient.emit (one level below webPhone) — this is where raw SIP signaling events live
    try{
      if(webPhone.sipClient && webPhone.sipClient.emit){
        const _origSip = webPhone.sipClient.emit.bind(webPhone.sipClient);
        webPhone.sipClient.emit = function(ev){
          const args = Array.prototype.slice.call(arguments, 1);
          log('[sipClient] '+ev+(args.length?' · '+_briefArg(args[0]):''),'l-evt');
          return _origSip.apply(webPhone.sipClient, arguments);
        };
        log('sipClient.emit hooked — raw SIP events will be logged','l-info');
        if(webPhone.sipClient.eventNames) log('sipClient event names registered: '+webPhone.sipClient.eventNames().join(',')||'(none)','l-info');
      }else{
        log('webPhone has no sipClient.emit to hook','l-warn');
      }
    }catch(e){ log('Could not hook sipClient: '+e.message,'l-warn'); }
    setStatus('Ready to make calls — enter a number above','ok');
    $('callBtn').disabled = false;
  }catch(e){
    setStatus('SIP registration failed','err');
    log('WebPhone error: '+(e.message||e),'l-err'); return;
  }

  // Save caller_id for outbound calls
  window._callerId = sipResp.caller_id || sipResp.from_number || '';
  log('Outbound caller_id will be: '+window._callerId,'l-info');
}

function _sipBriefLine(msg){
  // Extract first useful line of a SIP message for logging
  try{
    const txt = (typeof msg === 'string') ? msg : (msg && msg.toString ? msg.toString() : JSON.stringify(msg));
    const lines = txt.split(/\\r?\\n/).filter(Boolean);
    for(const ln of lines){
      if(/^SIP\/2\.0\s+\d{3}/.test(ln) || /^(INVITE|ACK|BYE|CANCEL|REGISTER|SUBSCRIBE|NOTIFY|OPTIONS|REFER|UPDATE|INFO)\s/.test(ln)) return ln.substring(0,160);
    }
    return (lines[0]||txt).substring(0,160);
  }catch(_){ return '?'; }
}

async function placeCall(){
  const dest = $('dest').value.trim();
  if(!dest){alert('Enter a phone number first'); return;}
  if(!webPhone){alert('WebPhone not ready'); return;}

  // Pre-flight: confirm mic permission BEFORE attempting call (silent mic = silent failure)
  log('Pre-flight: requesting microphone access…','l-info');
  try{
    const ms = await navigator.mediaDevices.getUserMedia({audio:true, video:false});
    log('Mic stream OK · tracks='+ms.getAudioTracks().length+' · device='+(ms.getAudioTracks()[0]||{}).label,'l-ok');
    ms.getTracks().forEach(t=>t.stop()); // release immediately; SDK will request again
  }catch(e){
    log('MIC ERROR: '+e.name+' — '+e.message,'l-err');
    setStatus('Microphone unavailable','err');
    return;
  }

  const cidChoice = $('cidSelect').value;
  let callerId = '';
  if(cidChoice === 'freephone') callerId = '+448002084749';
  else if(cidChoice === 'direct') callerId = '+441218184992';

  setStatus('Calling '+dest+' …','busy');
  log('Placing call to '+dest+' · callerId='+(callerId||'[default]'),'l-evt');
  $('callBtn').disabled = true;

  try{
    callSession = await webPhone.call(dest, callerId);
    log('webPhone.call() returned · session.id='+(callSession.callId||'?'),'l-info');
    log('Session keys: '+Object.keys(callSession).slice(0,20).join(','),'l-info');

    // Monkey-patch session.emit so we see EVERY event the session fires
    try{
      const _origEmit = callSession.emit.bind(callSession);
      callSession.emit = function(ev, ...args){
        log('[session] event: '+ev+(args.length?' · '+_briefArg(args[0]):''),'l-evt');
        return _origEmit(ev, ...args);
      };
      log('session.emit hooked — all events will be logged','l-info');
    }catch(e){ log('Could not hook session.emit: '+e.message,'l-warn'); }

    // Monitor the WebRTC peer connection — if ICE fails, calls die silently like this
    try{
      const pc = callSession.rtcPeerConnection;
      if(pc){
        log('RTC initial · conn='+pc.connectionState+' ice='+pc.iceConnectionState+' gather='+pc.iceGatheringState+' sig='+pc.signalingState,'l-info');
        pc.addEventListener('connectionstatechange', function(){ log('RTC connection → '+pc.connectionState, pc.connectionState==='failed'?'l-err':'l-evt'); });
        pc.addEventListener('iceconnectionstatechange', function(){ log('RTC ICE → '+pc.iceConnectionState, pc.iceConnectionState==='failed'?'l-err':'l-evt'); });
        pc.addEventListener('icegatheringstatechange', function(){ log('RTC gather → '+pc.iceGatheringState,'l-evt'); });
        pc.addEventListener('signalingstatechange', function(){ log('RTC signaling → '+pc.signalingState,'l-evt'); });
        let cands=0;
        pc.addEventListener('icecandidate', function(e){
          if(e.candidate){ cands++;
            const c = e.candidate.candidate || '';
            // Log only first few full candidates; then summarize
            if(cands<=4) log('ICE candidate #'+cands+': '+c.substring(0,140),'l-evt');
            else if(cands===5) log('ICE candidate #5+ (further candidates suppressed in log)','l-evt');
          }else log('ICE gathering DONE — total '+cands+' candidates','l-ok');
        });
        pc.addEventListener('icecandidateerror', function(e){
          log('ICE candidate ERROR: url='+(e.url||'?')+' code='+(e.errorCode||'?')+' text='+(e.errorText||'?'),'l-err');
        });

        // Log the configured ICE servers (TURN/STUN) — if empty, that's the bug
        try{
          const cfg = pc.getConfiguration();
          const servers = cfg.iceServers||[];
          log('RTCPeerConnection has '+servers.length+' ICE servers configured','l-info');
          servers.forEach(function(srv, idx){
            const urls = Array.isArray(srv.urls)?srv.urls:[srv.urls];
            urls.forEach(function(u){ log('  ICE server #'+idx+': '+u,'l-info'); });
          });
          if(servers.length===0) log('WARNING: No ICE servers — WebRTC cannot traverse NAT','l-err');
        }catch(e){ log('Could not read RTC config: '+e.message,'l-warn'); }

        // Examine the local SDP — count ICE candidates by type (host/srflx/relay)
        setTimeout(function(){
          try{
            const sdp = pc.localDescription && pc.localDescription.sdp;
            if(sdp){
              const lines = sdp.split(String.fromCharCode(10));
              const candLines = lines.filter(function(l){return l.indexOf('a=candidate:')===0;});
              log('Local SDP has '+candLines.length+' ICE candidates','l-info');
              const counts = {host:0, srflx:0, prflx:0, relay:0, other:0};
              candLines.forEach(function(l){
                const m = l.match(/typ\s+(\w+)/);
                if(m) counts[m[1]] = (counts[m[1]]||0) + 1; else counts.other++;
              });
              log('  Candidate types: host='+counts.host+'  srflx='+counts.srflx+'  prflx='+counts.prflx+'  relay='+counts.relay+'  other='+counts.other,'l-info');
              if(counts.relay===0 && counts.srflx===0) log('  → No public-reachable candidates (only local host). Media WILL fail through NAT.','l-err');
            }
          }catch(e){ log('Local SDP inspect failed: '+e.message,'l-warn'); }
        }, 500);

        // Poll RTP stats every 5s for 30s — detect whether any audio is flowing
        let statsPolls = 0;
        const statsInterval = setInterval(function(){
          statsPolls++;
          if(statsPolls > 6 || (callSession && callSession.state === 'disposed')){ clearInterval(statsInterval); return; }
          try{
            pc.getStats().then(function(report){
              let sent = 0, recv = 0, selectedPair = null;
              report.forEach(function(s){
                if(s.type==='outbound-rtp' && s.kind==='audio') sent = s.packetsSent || 0;
                if(s.type==='inbound-rtp'  && s.kind==='audio') recv = s.packetsReceived || 0;
                if(s.type==='candidate-pair' && s.nominated && s.state==='succeeded') selectedPair = s;
              });
              const pairInfo = selectedPair ? (' · pair=succeeded') : ' · NO SUCCEEDED CANDIDATE PAIR';
              log('Stats T+'+(statsPolls*5)+'s · RTP sent='+sent+' recv='+recv+pairInfo, sent>0&&recv>0?'l-ok':'l-warn');
            });
          }catch(_){}
        }, 5000);
      }else{
        log('No rtcPeerConnection on session — WebRTC not engaged','l-warn');
      }
    }catch(e){ log('RTC hook error: '+e.message,'l-err'); }

    // Print the outgoing SIP INVITE (the message the SDK built for this call)
    try{
      if(callSession.sipMessage){
        let txt = '';
        try{ txt = String(callSession.sipMessage); }catch(_){}
        if(txt){
          log('Outgoing SIP INVITE — first 14 lines:','l-info');
          const NL = String.fromCharCode(10);
          txt.split(NL).slice(0,14).forEach(function(ln){
            log('  ' + ln.substring(0, 200), 'l-info');
          });
        }else log('sipMessage present but could not stringify','l-warn');
      }else log('No sipMessage on session — INVITE may not have been constructed','l-warn');
    }catch(e){ log('SIP dump error: '+e.message,'l-warn'); }

    // Normal listeners (in case hook missed anything)
    ['answered','ringing','disposed','inboundMessage','outboundMessage','accepted','rejected','failed','progress','bye','canceled','terminated'].forEach(ev=>{
      try{ callSession.on(ev, (p) => log('  → on('+ev+') fired'+(p?' · '+_briefArg(p):''),'l-ok')); }catch(_){}
    });

    callSession.on('disposed', () => {
      setStatus('Ready to make calls','ok');
      $('callBtn').disabled = false; $('hangBtn').disabled = true;
      // keep callSession reference for inspection
      stopTimer();
    });
    callSession.on('answered', () => {
      setStatus('In call with '+dest,'ok');
      $('hangBtn').disabled = false;
      startTimer();
    });
  }catch(e){
    log('webPhone.call() threw: '+(e.message||e),'l-err');
    setStatus('Call failed — see log','err');
    $('callBtn').disabled = false; $('hangBtn').disabled = true;
  }
}

function _briefArg(a){
  try{
    if(a==null) return 'null';
    if(typeof a==='string') return a.length>180 ? a.substring(0,180)+'…' : a;
    if(typeof a==='object'){
      const keys = Object.keys(a).slice(0,8);
      // If it looks like a SIP message
      if(a.toString && a.toString.toString().indexOf('[native code]')<0){
        const t = String(a);
        if(t.startsWith('SIP') || /^[A-Z]+\s.*SIP/.test(t)) return t.split(/\\r?\\n/)[0].substring(0,160);
      }
      return '{' + keys.join(',') + '}';
    }
    return String(a).substring(0,180);
  }catch(_){ return '?'; }
}

async function checkMic(){
  log('Manual mic check…','l-info');
  try{
    const ms = await navigator.mediaDevices.getUserMedia({audio:true});
    const t = ms.getAudioTracks()[0];
    log('Mic OK · device="'+(t&&t.label)+'" · enabled='+(t&&t.enabled),'l-ok');
    ms.getTracks().forEach(t=>t.stop());
  }catch(e){
    log('Mic FAIL · '+e.name+' · '+e.message,'l-err');
  }
}

function inspectWP(){
  if(!webPhone){log('webPhone not initialised','l-warn'); return;}
  try{
    log('webPhone keys: '+Object.keys(webPhone).slice(0,30).join(','),'l-info');
    if(webPhone.eventNames) log('webPhone event names: '+webPhone.eventNames().join(','),'l-info');
    if(webPhone.userAgent) log('userAgent state: '+(webPhone.userAgent.state||'?'),'l-info');
  }catch(e){ log('inspect error: '+e.message,'l-err'); }
  if(callSession){
    log('callSession keys: '+Object.keys(callSession).slice(0,30).join(','),'l-info');
    if(callSession.state !== undefined) log('callSession.state: '+callSession.state,'l-info');
    if(callSession.status !== undefined) log('callSession.status: '+callSession.status,'l-info');
  }
}

async function hangUp(){
  if(!callSession) return;
  log('Hanging up…','l-evt');
  try{ await callSession.dispose(); }catch(e){ log('Hangup error: '+e.message,'l-err'); }
}

window.addEventListener('load', init);
</script>
</body>
</html>
"""

@app.route("/rc-test")
def rc_test_page():
    """Standalone test page — verifies WebRTC + SIP end-to-end before main integration."""
    from flask import render_template_string
    return render_template_string(RC_TEST_PAGE_HTML)


# ── RingOut (PSTN-only) test page — no WebRTC, works through any firewall ─────
RC_RINGOUT_PAGE_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>9M · RingCentral RingOut Test</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
  *{box-sizing:border-box}
  body{font-family:-apple-system,Segoe UI,Inter,sans-serif;background:#f3f5f8;color:#303654;margin:0;padding:30px;line-height:1.5}
  .wrap{max-width:680px;margin:0 auto;background:#fff;border-radius:14px;padding:32px;box-shadow:0 4px 20px rgba(30,58,95,.10)}
  h1{margin:0 0 4px;font-size:24px}
  .sub{color:#7b8896;font-size:13px;margin-bottom:20px}
  .info{background:#eef9f1;border:1px solid #9fd1ad;border-radius:8px;padding:12px 14px;margin-bottom:18px;font-size:13px;line-height:1.55}
  .info strong{color:#1d7a3a}
  .row{display:flex;gap:10px;margin-bottom:14px;align-items:center}
  label{font-size:12px;font-weight:700;color:#7b8896;text-transform:uppercase;letter-spacing:.04em;min-width:130px}
  input[type=tel]{flex:1;padding:12px 14px;border:1.5px solid #cfd6df;border-radius:8px;font-size:15px;font-family:inherit;color:#303654}
  input[type=tel]:focus{outline:none;border-color:#303654;box-shadow:0 0 0 3px rgba(232,179,57,.2)}
  button{padding:14px 28px;border:none;border-radius:8px;font-size:15px;font-weight:700;cursor:pointer;font-family:inherit;transition:all .15s}
  .btn-call{background:#303654;color:#fff;width:100%;font-size:16px;padding:16px}
  .btn-call:hover:not(:disabled){background:#152a44;box-shadow:0 4px 12px rgba(30,58,95,.30)}
  button:disabled{opacity:.4;cursor:not-allowed}
  .status{margin:18px 0;padding:14px 18px;border-radius:8px;border-left:4px solid #ccc;font-size:14px;background:#f7f9fc}
  .status.ok{border-color:#1d7a3a;background:#eef9f1}
  .status.err{border-color:#c0392b;background:#fdecec}
  .status.busy{border-color:#e8b339;background:#fef8e8}
  .pill{display:inline-block;font-size:10px;font-weight:800;padding:2px 8px;border-radius:99px;background:#e0e7ee;color:#303654;text-transform:uppercase;letter-spacing:.04em;margin-right:8px}
  .ok .pill{background:#1d7a3a;color:#fff}
  .err .pill{background:#c0392b;color:#fff}
  .busy .pill{background:#e8b339;color:#fff}
  .log{margin-top:18px;background:#0f1729;color:#a8c5e2;border-radius:8px;padding:14px;height:280px;overflow-y:auto;font-family:'JetBrains Mono',Consolas,monospace;font-size:12px;line-height:1.7}
  .log .l-ok{color:#69d68b}
  .log .l-warn{color:#e8b339}
  .log .l-err{color:#ff8a80}
  .log .l-evt{color:#7fb3ff}
  .log .ts{color:#5a7090;margin-right:8px}
  .meta{font-size:11px;color:#7b8896;margin-top:10px}
</style>
</head>
<body>
<div class="wrap">
  <h1>📞 RingCentral RingOut — PSTN Test</h1>
  <div class="sub">Bypasses WebRTC entirely. Your phone rings first, then RC dials the prospect.</div>

  <div class="info">
    <strong>How this works:</strong> Click Call → RingCentral platform rings your phone (whichever device is registered to <code>RC_FROM_NUMBER</code>) → you pick up → RC dials the prospect → you're connected. Audio flows through RC's network, not your browser. Works through any firewall.
  </div>

  <div class="row">
    <label for="caller">Calling as</label>
    <input id="caller" type="text" value="Muhanna" style="flex:1">
  </div>
  <div class="row">
    <label for="fromNum">Ring my phone</label>
    <input id="fromNum" type="tel" placeholder="Your MOBILE, e.g. +48xxxxxxxxx (NOT a RingCentral number)">
  </div>
  <div class="row">
    <label for="dest">Then dial</label>
    <input id="dest" type="tel" placeholder="+447920116516 (the prospect)">
  </div>
  <button class="btn-call" id="callBtn" onclick="ringOut()">📞 Place RingOut call</button>

  <div class="status" id="status"><span class="pill" id="pill">Ready</span><span id="status-text">Enter a number and click Call</span></div>

  <div class="log" id="log"></div>

  <div class="meta">Server endpoint: <code>POST /api/rc/ringout</code> · Poll: <code>GET /api/rc/ringout/{id}</code></div>
</div>

<script>
function $(id){return document.getElementById(id);}
function ts(){return new Date().toTimeString().slice(0,8);}
function log(msg, cls){
  const line = document.createElement('div');
  line.innerHTML = '<span class="ts">'+ts()+'</span><span class="'+(cls||'')+'">'+msg+'</span>';
  $('log').appendChild(line); $('log').scrollTop = $('log').scrollHeight;
}
function setStatus(txt, cls){
  $('status').className = 'status ' + (cls||'');
  $('pill').textContent = cls==='ok'?'Connected':cls==='busy'?'Calling':cls==='err'?'Error':'Ready';
  $('status-text').textContent = txt;
}

async function ringOut(){
  const dest = $('dest').value.trim();
  const caller = $('caller').value.trim();
  const fromNum = $('fromNum').value.trim();
  if(!dest){alert('Enter the prospect number to dial'); return;}
  if(!fromNum){alert('Enter YOUR phone number (the one that should ring first)'); return;}
  if(!caller){alert('Enter your name first'); return;}

  $('callBtn').disabled = true;
  setStatus('Sending request to RingCentral platform…','busy');
  log('POST /api/rc/ringout from='+fromNum+' to='+dest+' caller='+caller, 'l-evt');

  try{
    const r = await fetch('/api/rc/ringout', {
      method: 'POST',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify({to: dest, from: fromNum, caller: caller})
    });
    const d = await r.json();
    if(!d.ok){
      log('Request failed: '+(d.error||'')+' '+(d.detail||''),'l-err');
      setStatus('RingCentral rejected the call','err');
      $('callBtn').disabled = false;
      return;
    }
    log('Call created · id='+d.call_id+' · status='+d.status, 'l-ok');
    log('  · Your phone ('+d.from+') will ring first', 'l-ok');
    log('  · Once you answer, RC will dial '+d.to, 'l-ok');
    log('  · Prospect sees caller ID: '+d.caller_id_shown, 'l-ok');
    setStatus('Calling your phone now — pick up to connect','busy');

    // Poll status every 4 seconds for up to 2 minutes
    let polls = 0, last = '';
    const interval = setInterval(async function(){
      polls++;
      if(polls > 30){
        log('Status polling timed out after 2 minutes','l-warn');
        setStatus('Polling stopped (call may still be active)','err');
        clearInterval(interval); $('callBtn').disabled = false; return;
      }
      try{
        const s = await fetch('/api/rc/ringout/'+d.call_id).then(r=>r.json());
        if(s.ok){
          // Build a rich status line
          let line = 'Status: '+(s.status||'?');
          if(s.callerStatus) line += '  ·  your-phone='+s.callerStatus;
          if(s.calleeStatus) line += '  ·  prospect='+s.calleeStatus;
          if(line !== last){
            last = line;
            const cls = s.status==='Success' ? 'l-ok' : s.status==='InProgress' ? 'l-evt' : 'l-err';
            log(line, cls);
            if(s.status==='Success'){
              setStatus('Connected — talk!','ok');
            } else if(s.status && s.status !== 'InProgress'){
              // Terminal state of any kind — re-enable button
              setStatus('Call ended: '+s.status,'err');
              if(s.raw){
                try{ log('Raw status: '+JSON.stringify(s.raw).substring(0,400),'l-warn'); }catch(_){}
              }
              $('callBtn').disabled = false;
              clearInterval(interval);
            }
          }
        }else{
          log('Poll error: '+(s.error||'?'),'l-err');
        }
      }catch(e){ log('Poll error: '+e.message,'l-warn'); }
    }, 4000);
  }catch(e){
    log('Network error: '+e.message,'l-err');
    setStatus('Could not reach server','err');
    $('callBtn').disabled = false;
  }
}

// On load, populate caller from query string if present
window.addEventListener('load', function(){
  const params = new URLSearchParams(window.location.search);
  const c = params.get('caller');
  if(c) $('caller').value = c;
  log('Page ready · click Call to test','l-ok');
});
</script>
</body>
</html>
"""

@app.route("/rc-ringout")
def rc_ringout_page():
    """RingOut test page — works through any firewall, no browser audio."""
    from flask import render_template_string
    return render_template_string(RC_RINGOUT_PAGE_HTML)
