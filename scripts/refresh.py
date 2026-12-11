"""Weekly refresh: download the mirror from HF, re-pull the trailing days from the regulations.gov API, refresh
dockets/documents, check, and upload ONE commit. Exits non-zero (loudly) if anything is off.

    python3 scripts/refresh.py --repo <user>/<dataset> [--trail-days 14] [--max-age-days 3] [--no-upload]

Needs env: HF_TOKEN (read+write on the dataset repo) and REGULATIONS_GOV_API_KEY. Neither is printed or written.
Failures: the per-day API totalElements check inside update_from_api.py (RuntimeError), a newest posted_date older than
--max-age-days, row-count shrinkage, duplicate comment_ids.
"""
import argparse, os, shutil, subprocess, sys, tempfile
from datetime import date, datetime
from zoneinfo import ZoneInfo
import duckdb
from huggingface_hub import hf_hub_download

HERE = os.path.dirname(os.path.abspath(__file__))
ap = argparse.ArgumentParser()
ap.add_argument("--repo", required=True)
ap.add_argument("--trail-days", type=int, default=14)
ap.add_argument("--max-age-days", type=int, default=3)
ap.add_argument("--no-upload", action="store_true")
ap.add_argument("--workdir")
a = ap.parse_args()
if not os.environ.get("HF_TOKEN") and not a.no_upload:
    sys.exit("HF_TOKEN is not set")
work = a.workdir or tempfile.mkdtemp(prefix="mirror_")
os.makedirs(work, exist_ok=True)
for n in ("comments", "dockets", "documents"):
    shutil.copyfile(hf_hub_download(a.repo, f"{n}.parquet", repo_type="dataset"), f"{work}/{n}.parquet")
con = duckdb.connect()
before = con.sql(f"select count(*) from '{work}/comments.parquet'").fetchone()[0]
subprocess.run([sys.executable, "-I", f"{HERE}/update_from_api.py", "--mirror", work, "--trail-days", str(a.trail_days)], check=True)
rows, uniq, newest, junk, nulls = con.sql(f"""select count(*), count(distinct comment_id), max(substr(posted_date,1,10)),
    sum((substr(posted_date,1,4) < '1990')::int), sum((agency_code is null or docket_id is null)::int) from '{work}/comments.parquet'""").fetchone()
today = datetime.now(ZoneInfo("America/New_York")).date()
age = (today - date.fromisoformat(newest)).days
print(f"rows {before} -> {rows}; distinct {uniq}; newest posted day {newest} ({age} days old); pre-1990 {junk}; null agency/docket {nulls}")
problems = []
if age > a.max_age_days: problems.append(f"newest posted_date {newest} is {age} days old (limit {a.max_age_days})")
if uniq != rows: problems.append(f"{rows - uniq} duplicate comment_ids")
if rows < before: problems.append(f"row count fell from {before} to {rows}")
if problems:
    sys.exit("REFRESH FAILED, nothing uploaded: " + "; ".join(problems))
if not a.no_upload:
    subprocess.run([sys.executable, "-I", f"{HERE}/publish_hf.py", "--mirror", work, "--repo", a.repo, "--message", f"Refresh: data through {newest}"], check=True)
