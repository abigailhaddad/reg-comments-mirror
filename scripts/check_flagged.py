"""One-off, read-only: for one docket, take the mirror rows that the held tranche's API list pulls did NOT return and that were not
detail-checked ("unsampled"), and ask regulations.gov for each one's detail record. Reads state/pending.tar.gz from the HF dataset;
writes nothing to the dataset or the repo; prints counts and one line per row (comment id, mirror date, API status/date).

    python3 scripts/check_flagged.py --repo <user>/<dataset> --docket DOI-2017-0002 [--list-only]

Needs HF_TOKEN (optional for a public dataset) and REGULATIONS_GOV_API_KEY (not with --list-only). Respects $REG_MAX_PER_HOUR.
"""
import argparse, collections, glob, json, os, sys, tarfile, tempfile, urllib.error
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
ap = argparse.ArgumentParser(); ap.add_argument("--repo", required=True); ap.add_argument("--docket", required=True)
ap.add_argument("--tarball", help="local pending.tar.gz instead of downloading"); ap.add_argument("--list-only", action="store_true")
a = ap.parse_args()
if a.tarball: tb = a.tarball
else:
    from huggingface_hub import hf_hub_download
    tb = hf_hub_download(a.repo, "state/pending.tar.gz", repo_type="dataset")
d = tempfile.mkdtemp()
with tarfile.open(tb) as t: t.extractall(d, filter="data")
todo, checked = {}, 0
for f in sorted(glob.glob(f"{d}/**/*.json", recursive=True)):
    r = json.load(open(f))
    seen = {c[0] for c in r.get("flagged_check", [])}          # rows already detail-checked when the tranche was pulled
    for i, pd_, dk in r.get("flagged", []):
        if dk != a.docket: continue
        if i in seen: checked += 1; continue
        todo[i] = (pd_, r.get("month"), r.get("agency"))
print(f"docket {a.docket}: {len(todo)} flagged rows never detail-checked ({checked} were checked when pulled)", flush=True)
by = collections.Counter((m, ag) for _, m, ag in todo.values()); print("by agency-month:", dict(by))
if a.list_only: sys.exit(0)
import regapi
res = collections.Counter(); lines = []
for n, (i, (pd_, m, ag)) in enumerate(sorted(todo.items()), 1):
    try:
        j, _ = regapi.get(f"comments/{i}", {})
        api_d = (j.get("data", {}).get("attributes", {}) or {}).get("postedDate") or ""
        k = "exists_date_matches" if api_d[:10] == (pd_ or "")[:10] else "exists_date_differs"
        lines.append((i, m, (pd_ or "")[:10], 200, api_d[:10]))
    except urllib.error.HTTPError as e:
        k = f"http_{e.code}"; lines.append((i, m, (pd_ or "")[:10], e.code, ""))
    res[k] += 1
    if n % 25 == 0: print(f"  {n}/{len(todo)} {dict(res)}", flush=True)
print("RESULT", json.dumps(dict(res)), "of", len(todo))
for l in lines: print("ROW", *l)
