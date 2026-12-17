import json, os, re, subprocess

AUTH = re.compile(r"authentication failure|incorrect password|failed password|failed login|invalid user|authentication failed", re.I)
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "events.log")

p = subprocess.Popen(["journalctl", "-f", "-n", "0", "-o", "json", "--no-pager"],
                     stdout=subprocess.PIPE, text=True, errors="replace")
with open(OUT, "a", buffering=1) as out:
    for line in p.stdout:
        try:
            e = json.loads(line)
        except ValueError:
            continue
        msg = e.get("MESSAGE") or ""
        if isinstance(msg, list):
            msg = bytes(msg).decode("utf-8", "replace")
        tag = e.get("SYSLOG_IDENTIFIER", "")
        try:
            prio = int(e.get("PRIORITY", 6))
        except (TypeError, ValueError):
            prio = 6
        if tag == "bash-cmd" or prio <= 4 or AUTH.search(msg):
            ts = int(e["__REALTIME_TIMESTAMP"]) * 1000
            out.write(json.dumps({"ts": str(ts), "tag": tag, "prio": prio, "msg": msg[:500]}) + "\n")
