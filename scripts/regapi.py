"""Tiny regulations.gov v4 client. The key is read from $REGULATIONS_GOV_API_KEY. It is sent as the X-Api-Key header and is never printed or stored."""
from __future__ import annotations
import json, os, time, urllib.parse, urllib.request, urllib.error

_last = 0.0
def _pace():
    """If $REG_MAX_PER_HOUR is set, space requests evenly so the hourly rate stays under it."""
    global _last
    n = float(os.environ.get("REG_MAX_PER_HOUR", 0) or 0)
    if n:
        wait = _last + 3600.0 / n - time.time()
        if wait > 0: time.sleep(wait)
        _last = time.time()

API = "https://api.regulations.gov/v4"
_calls = 0


def load_key() -> str:
    k = os.environ.get("REGULATIONS_GOV_API_KEY")
    if k:
        return k
    raise SystemExit("REGULATIONS_GOV_API_KEY is not set")


def calls() -> int:
    return _calls


def get(path: str, params: dict, key: str | None = None, retries: int = 6) -> tuple[dict, dict]:
    """GET with back-off on 429/5xx. Returns (json, headers). Counts every request in calls()."""
    global _calls
    key = key or load_key()
    url = f"{API}/{path}?" + urllib.parse.urlencode(params)
    for attempt in range(retries):
        _calls += 1
        _pace()
        req = urllib.request.Request(url, headers={"X-Api-Key": key, "User-Agent": "reg-comments-mirror"})
        try:
            with urllib.request.urlopen(req, timeout=90) as r:
                hdr = {k.lower(): v for k, v in r.headers.items()}
                rem = hdr.get("x-ratelimit-remaining")
                if rem is not None and int(rem) < 20:       # near the hourly cap: slow down
                    time.sleep(30)
                return json.load(r), hdr
        except urllib.error.HTTPError as e:
            if e.code in (405, 429, 500, 502, 503, 504):   # 405 came back once from the API gateway mid-run: treat as transient
                wait = int(e.headers.get("Retry-After", 0) or 0) or min(600, 20 * 2 ** attempt)
                print(f"HTTP {e.code}; waiting {wait}s", flush=True)
                time.sleep(wait)
                continue
            raise
    raise RuntimeError("regulations.gov API: out of retries")
