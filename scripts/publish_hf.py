"""Upload the mirror's three parquet files to ONE private HF dataset repo in ONE commit, then read them back over HTTP.

    python3 scripts/publish_hf.py --mirror data/slice --repo <user>/<dataset>

Uses the cached `hf auth login` (or $HF_TOKEN); the token is never printed. The repo is created private. Read-back
compares row counts of the local files with DuckDB reads of the resolve URLs (private repo: the token is passed to DuckDB
as an HTTP bearer secret, held in memory only).
"""
import argparse, os, time
import duckdb
from huggingface_hub import HfApi, CommitOperationAdd, get_token

ap = argparse.ArgumentParser()
ap.add_argument("--mirror", required=True)
ap.add_argument("--repo", required=True)
ap.add_argument("--message", default="Update mirror")
a = ap.parse_args()
api = HfApi()
api.create_repo(a.repo, repo_type="dataset", private=True, exist_ok=True)
ops = [CommitOperationAdd(path_in_repo=f"{n}.parquet", path_or_fileobj=f"{a.mirror}/{n}.parquet") for n in ("comments", "dockets", "documents", "not_in_api") if os.path.exists(f"{a.mirror}/{n}.parquet")]
prev = api.dataset_info(a.repo).sha
print("previous commit (for rollback):", prev)
for i in range(5):
    try:
        info = api.create_commit(a.repo, ops, repo_type="dataset", commit_message=a.message); break
    except Exception as e:
        if "429" in str(e): time.sleep(30 * 2 ** i); continue
        raise
print("commit", info.commit_url)
os.makedirs("out", exist_ok=True)
open("out/commits.log", "a").write(f"{a.message} | previous {prev} | new {info.oid}\n")
con = duckdb.connect(); con.sql("INSTALL httpfs; LOAD httpfs")
con.sql(f"CREATE SECRET hf (TYPE http, BEARER_TOKEN '{get_token()}')")
ok = True
for n in [x for x in ("comments", "dockets", "documents", "not_in_api") if os.path.exists(f"{a.mirror}/{x}.parquet")]:
    url = f"https://huggingface.co/datasets/{a.repo}/resolve/main/{n}.parquet"
    remote = con.sql(f"select count(*) from read_parquet('{url}')").fetchone()[0]
    local = con.sql(f"select count(*) from read_parquet('{a.mirror}/{n}.parquet')").fetchone()[0]
    ok &= remote == local
    print(n, "local", local, "remote", remote, "MATCH" if remote == local else "MISMATCH")
print("ALL MATCH" if ok else "MISMATCH")
