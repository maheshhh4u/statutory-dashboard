#!/usr/bin/env python3
"""
Send ONE test email using the SMTP settings in the server's env file - proves Brevo works
before anything else. Run on the server:
  sudo venv/bin/python ops/test_smtp.py you@example.com
Reads SMTP_HOST / SMTP_PORT / SMTP_USER / SMTP_PASS / SMTP_FROM / SMTP_FROM_NAME. Never prints the key.
"""
import sys, smtplib, os
from email.mime.text import MIMEText
from email.utils import formataddr
ENV = "/etc/9mountains/statutory-dashboard.env"
env = {}
for l in open(ENV, encoding="utf-8"):
    l = l.strip()
    if l and not l.startswith("#") and "=" in l:
        k, v = l.split("=", 1); env[k.strip()] = v.strip().strip("\"'")
need = [k for k in ("SMTP_HOST", "SMTP_USER", "SMTP_PASS", "SMTP_FROM") if not env.get(k)]
if need: sys.exit("Missing in env file: " + ", ".join(need))
if len(sys.argv) < 2: sys.exit("Usage: test_smtp.py recipient@example.com")
to = sys.argv[1]
port = int(env.get("SMTP_PORT") or 587)
msg = MIMEText("This is a test email from the 9 Mountains Prospect Generator server (Brevo SMTP).", "plain", "utf-8")
msg["From"] = formataddr((env.get("SMTP_FROM_NAME", "9 Mountains"), env["SMTP_FROM"]))
msg["To"] = to; msg["Subject"] = "9 Mountains - SMTP test"
try:
    srv = smtplib.SMTP_SSL(env["SMTP_HOST"], port, timeout=30) if port == 465 else smtplib.SMTP(env["SMTP_HOST"], port, timeout=30)
    if port != 465: srv.ehlo(); srv.starttls(); srv.ehlo()
    srv.login(env["SMTP_USER"], env["SMTP_PASS"])
    srv.sendmail(env["SMTP_FROM"], [to], msg.as_string()); srv.quit()
    print("SENT OK to", to)
except Exception as e:
    print("FAILED:", type(e).__name__, str(e)[:250]); sys.exit(1)
