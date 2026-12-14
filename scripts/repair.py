"""One resumable run of the history repair (built for ephemeral CI runners; state lives in the HF dataset repo under state/).

    python3 scripts/repair.py --repo <user>/<dataset> [--run-minutes 320] [--no-upload]

Needs env HF_TOKEN and REGULATIONS_GOV_API_KEY (values are never printed). Each run:
  1. downloads the mirror and state/ (progress.json, api_cache.jsonl, pending.tar.gz) from the HF repo
  2. works through the differing agency-months, newest tranche (two calendar years) first, biggest difference first,
     pulling API id lists (paced at REG_MAX_PER_HOUR, default 850) until the time budget is used
  3. when a whole tranche has been pulled: applies it, validates it against fresh API totals, and uploads ONE checkpoint commit
     (data + state). A tranche that fails validation is NOT uploaded; it is recorded as held in state/progress.json.
  4. at the end uploads the state (one commit) so the next run continues, and writes GITHUB_OUTPUT: remaining=true|false
Exit codes: 0 ok (including nothing left to do); 1 no progress was made while work remains, a validation held a tranche, or an error.
"""
import argparse, calendar, glob, io, json, os, re, shutil, subprocess, sys, tarfile, time, urllib.error
from datetime import date, timedelta
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
ap = argparse.ArgumentParser()
ap.add_argument("--repo", required=True); ap.add_argument("--run-minutes", type=float, default=320)
ap.add_argument("--reserve-minutes", type=float, default=40, help="kept free at the end for apply, validate and upload")
ap.add_argument("--workdir"); ap.add_argument("--no-upload", action="store_true"); ap.add_argument("--only-months", nargs="*")
ap.add_argument("--tranche-years", type=int, default=2); ap.add_argument("--min-gap", type=int, default=25, help="agency-months where the mirror is SHORT of the API by fewer comments than this are left alone (and expected by the validation)"); ap.add_argument("--detail-sample", type=int, default=20)
a = ap.parse_args()
T0 = time.time()
os.environ.setdefault("REG_MAX_PER_HOUR", "850")
W = a.workdir or os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "repair"); os.makedirs(f"{W}/state/pending", exist_ok=True)
os.environ["GAP_CACHE"] = f"{W}/state/api_cache.jsonl"
import duckdb, pyarrow as pa, pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download, CommitOperationAdd, CommitOperationDelete
import gap_common as g, update_from_api as u
from checkpoint_rules import checkpoint_tag, should_checkpoint
regapi = g.regapi
hf = HfApi()
def say(*x): print(time.strftime("%H:%M:%S"), *x, flush=True)

def fetch(path, required=False):
    try: shutil.copyfile(hf_hub_download(a.repo, path, repo_type="dataset"), f"{W}/{path}"); return True
    except Exception as e:
        if required: raise
        return False
os.makedirs(f"{W}/state", exist_ok=True)
have_state = fetch("state/progress.json")
progress = json.load(open(f"{W}/state/progress.json")) if have_state else {"done": [], "tranches_done": [], "held": {}, "runs": 0}
fetch("state/api_cache.jsonl")
g._mem.clear()
if os.path.exists(g.CACHE):
    for line in open(g.CACHE):
        k, v = json.loads(line); g._mem[k] = v
if fetch("state/pending.tar.gz"):
    with tarfile.open(f"{W}/state/pending.tar.gz") as t: t.extractall(f"{W}/state/pending", filter="data")
for n in ("comments", "dockets", "documents"): fetch(f"{n}.parquet", required=True)
fetch("not_in_api.parquet")
progress["runs"] += 1
done = set(progress["done"])
pend_dir = f"{W}/state/pending"
def key(ym, ag): return f"{ag}_{ym}"
pending_keys = lambda: {os.path.basename(f)[:-5] for f in glob.glob(f"{pend_dir}/*.json")}

con = duckdb.connect()
M = f"{W}/comments.parquet"
con.sql(f"create table m as select comment_id id, docket_id, agency_code ag, posted_date pd, substr(posted_date,1,10) d from '{M}'")
known = {r[0] for r in con.sql("select distinct docket_id from m where docket_id is not null").fetchall()}
known |= {r[0] for r in con.sql(f"select docket_id from '{W}/dockets.parquet' where docket_id is not null").fetchall()}
cur_month = date.today().strftime("%Y-%m")
mine = {(r[0], r[1]): r[2] for r in con.sql("select substr(pd,1,7), ag, count(*) from m where substr(pd,1,4)>='1990' group by 1,2").fetchall()}
months = sorted({k[0] for k in mine})
for ym in months:                                    # month totals (also give the API's per-agency split); cached in state
    if ym >= cur_month: continue
    y, mm = int(ym[:4]), int(ym[5:])
    g.cached_meta("comments", {"filter[postedDate][ge]": f"{ym}-01", "filter[postedDate][le]": f"{ym}-{calendar.monthrange(y, mm)[1]:02d}"})
api = {}
for k, v in g._mem.items():
    if "agencyId" in k or "docketId" in k: continue
    p = json.loads(k.split("?", 1)[1]); lo = p.get("filter[postedDate][ge]", "")
    if lo.endswith("-01") and p.get("filter[postedDate][le]", "")[:7] == lo[:7]:
        for ag, n in v["agencies"].items(): api[(lo[:7], ag)] = n
maxy = max(int(m[:4]) for m in months)
tr_of = lambda ym: (maxy - int(ym[:4])) // a.tranche_years
cases = [(k, abs(mine.get(k, 0) - api.get(k, 0))) for k in set(mine) | set(api)
         if mine.get(k, 0) != api.get(k, 0) and k[0] < cur_month and (not a.only_months or k[0] in a.only_months)]
# short-side gaps under --min-gap are left alone (3% of the missing comments cost a third of the calls); the validation is told
# to expect them. Gaps where the mirror has extra rows are always repaired (the flagged records live there).
skipped = {f"{ym}|{ag}": mine.get((ym, ag), 0) - api.get((ym, ag), 0) for (ym, ag), d in cases
           if api.get((ym, ag), 0) > mine.get((ym, ag), 0) and d < a.min_gap}
cases = [c for c in cases if f"{c[0][0]}|{c[0][1]}" not in skipped]
json.dump(skipped, open(f"{W}/state/skipped.json", "w"))
say(f"{len(skipped)} short agency-months under {a.min_gap} comments left alone ({-sum(skipped.values())} comments)")
cases.sort(key=lambda c: (tr_of(c[0][0]), -c[1]))
shortfall = lambda t: sum(d for k, d in cases if tr_of(k[0]) == t)
tranches = sorted({tr_of(c[0][0]) for c in cases}, key=lambda t: (-shortfall(t), t))   # the tranche with the most missing comments first
say(f"run {progress['runs']}: {len(cases)} differing agency-months, {len(done)} done, {len(pending_keys())} pulled-not-applied, tranches {tranches}")

ID = re.compile(r"^(.+)-\d+$")
def resolve_dockets(ids):
    out, unknown = {}, {}
    for i in ids:
        mt = ID.match(i); p = mt.group(1) if mt else None
        if p in known: out[i] = p
        else: unknown.setdefault(p, []).append(i)
    def one(i):
        try: d, _ = regapi.get(f"comments/{i}", {}); return d["data"]["attributes"]["docketId"]
        except urllib.error.HTTPError: return None
    for p, lst in unknown.items():
        first = one(lst[0])
        if p is not None and first == p:
            for i in lst: out[i] = p
            known.add(p)
        else:
            out[lst[0]] = first
            for i in lst[1:]: out[i] = one(i)
    return out

def pull(ym, ag):
    y, mm = int(ym[:4]), int(ym[5:]); lo, hi = f"{ym}-01", f"{ym}-{calendar.monthrange(y, mm)[1]:02d}"
    wlo = (date.fromisoformat(lo) - timedelta(days=1)).isoformat()   # Eastern-date filter vs midnight-UTC stamps: start a day early
    rows = u.collect({"filter[postedDate][ge]": wlo, "filter[postedDate][le]": hi, "filter[agencyId]": ag})
    uniq = {r["id"]: r["attributes"] for r in rows}
    con.register("apit", pa.table({"id": list(uniq), "apd": [v["postedDate"] for v in uniq.values()], "aag": [v.get("agencyId") for v in uniq.values()]}))
    added = con.sql("select a.id, a.apd, a.aag from apit a left join m on m.id=a.id where m.id is null").fetchall()
    datediff = con.sql("select a.id, m.pd, a.apd from apit a join m on m.id=a.id where substr(m.pd,1,10) <> substr(a.apd,1,10)").fetchall()
    agdiff = con.sql("select a.id, m.ag, a.aag from apit a join m on m.id=a.id where m.ag is distinct from a.aag").fetchall()
    flagged = con.sql("select m.id, m.pd, m.docket_id from m where m.ag=? and m.d between ? and ? and m.id not in (select id from apit)", params=[ag, lo, hi]).fetchall()
    con.unregister("apit")
    dk = resolve_dockets([r[0] for r in added])
    import random
    chk = []
    for cid, pd_, dkt in random.Random(1).sample(flagged, min(a.detail_sample, len(flagged))):
        try:
            d, _ = regapi.get(f"comments/{cid}", {}); at = d["data"]["attributes"]; chk.append([cid, pd_, at["postedDate"], at["docketId"], at.get("agencyId")])
        except urllib.error.HTTPError as e: chk.append([cid, pd_, f"HTTP {e.code}", None, None])
    return {"month": ym, "agency": ag, "api_total_meta": api.get((ym, ag)), "api_ids": len(uniq), "mirror_before": mine.get((ym, ag), 0),
            "added": [[i, dk[i], aag, apd] for i, apd, aag in added], "datediff": datediff, "agdiff": agdiff, "flagged": flagged, "flagged_check": chk}

def save_state_files():
    json.dump(progress, open(f"{W}/state/progress.json", "w"), indent=1)
    if os.path.exists(f"{W}/state/pending.tar.gz"): os.remove(f"{W}/state/pending.tar.gz")
    with tarfile.open(f"{W}/state/pending.tar.gz", "w:gz") as t:
        for f in sorted(glob.glob(f"{pend_dir}/*.json")): t.add(f, arcname=os.path.basename(f))

def upload(ops, message):
    if a.no_upload: say("(no-upload) would commit:", message, [o.path_in_repo for o in ops]); return None
    for i in range(6):
        try: return hf.create_commit(a.repo, ops, repo_type="dataset", commit_message=message).oid
        except Exception as e:
            if "429" in str(e) or "50" in str(e)[:200]: time.sleep(30 * 2 ** i); continue
            raise
    raise RuntimeError("upload failed after retries")

def state_ops():
    save_state_files()
    ops = [CommitOperationAdd(f"state/{n}", f"{W}/state/{n}") for n in ("progress.json", "api_cache.jsonl", "pending.tar.gz") if os.path.exists(f"{W}/state/{n}")]
    for f in glob.glob(f"{W}/state/reports/*"): ops.append(CommitOperationAdd(f"state/reports/{os.path.basename(f)}", f))
    return ops

def checkpoint(t):
    """apply + validate tranche t; upload one commit if it validates"""
    keys_t = [key(ym, ag) for (ym, ag), _ in cases if tr_of(ym) == t]
    yrs = sorted({int(ym[:4]) for (ym, ag), _ in cases if tr_of(ym) == t})
    tag = checkpoint_tag(t, yrs, progress["tranches_done"], progress["runs"])
    nxt = f"{W}/next"; shutil.rmtree(nxt, ignore_errors=True)
    os.makedirs(f"{W}/state/reports", exist_ok=True)
    py = [sys.executable, "-I"]
    subprocess.run(py + [f"{HERE}/gap_apply.py", "--mirror", W, "--out", nxt, "--from-year", str(yrs[0]), "--to-year", str(yrs[-1]), "--tag", tag,
                         "--pull-dir", pend_dir, "--changes-out", f"{W}/state/reports/changes_{tag}.csv"], check=True)
    vcmd = py + [f"{HERE}/gap_validate.py", "--skipped", f"{W}/state/skipped.json", "--mirror", nxt, "--from-year", str(yrs[0]), "--to-year", str(yrs[-1]), "--tag", tag, "--out-dir", f"{W}/state/reports"]
    if a.only_months: vcmd += ["--months"] + a.only_months
    subprocess.run(vcmd, check=True)
    v = json.load(open(f"{W}/state/reports/gap_validate_{tag}.json"))
    if v["unexplained"]:
        progress["held"][tag] = {"unexplained": v["unexplained"], "run": progress["runs"]}
        say(f"TRANCHE {tag} FAILED VALIDATION ({v['unexplained']} unexplained differences): not uploaded; see state/reports/gap_validate_{tag}.csv")
        # The CSV only exists on this runner, so put the rows themselves in the log.
        import csv as _csv
        for r in _csv.DictReader(open(f"{W}/state/reports/gap_validate_{tag}.csv")):
            if r["reason"] == "UNEXPLAINED": say(f"  UNEXPLAINED {r['level']} {r['id']}: mirror(minus flagged) {r['mirror_minus_flagged']} vs API {r['api']}, diff {r['diff']}, boundary-day rows {r['boundary_day_rows']}")
        return False
    applied = set(json.load(open(f"{nxt}/applied_files.json")))
    for f in applied: os.remove(f)
    progress["done"] = sorted(set(progress["done"]) | set(keys_t)); progress["tranches_done"].append(tag); progress["held"].pop(tag, None)
    ops = [CommitOperationAdd(f"{n}.parquet", f"{nxt}/{n}.parquet") for n in ("comments", "dockets", "documents", "not_in_api") if os.path.exists(f"{nxt}/{n}.parquet")] + state_ops()
    prev = hf.dataset_info(a.repo).sha
    oid = upload(ops, f"History repair checkpoint {tag}")
    say(f"checkpoint {tag} uploaded: new commit {oid}; previous commit (rollback) {prev}")
    progress.setdefault("commits", []).append({"tag": tag, "new": oid, "previous": prev})
    if not a.no_upload:
        upload(state_ops(), f"State after {tag}")
    for n in ("comments", "dockets", "documents", "not_in_api"):
        if os.path.exists(f"{nxt}/{n}.parquet"): shutil.copy(f"{nxt}/{n}.parquet", f"{W}/{n}.parquet")
    con.sql("drop table m"); con.sql(f"create table m as select comment_id id, docket_id, agency_code ag, posted_date pd, substr(posted_date,1,10) d from '{W}/comments.parquet'")
    shutil.rmtree(nxt, ignore_errors=True)
    return True

completed_this_run = 0
pull_deadline = T0 + (a.run_minutes - a.reserve_minutes) * 60
checkpoints = 0
pull_failed = False
for t in tranches:
    if f"t{t}" in progress.get("skip", []): continue
    tcases = [(k, d) for k, d in cases if tr_of(k[0]) == t]
    for (ym, ag), diff in tcases:
        kk = key(ym, ag)
        if kk in done or kk in pending_keys(): continue
        est = (max(mine.get((ym, ag), 0), api.get((ym, ag), 0)) / 250 * 1.3 + 25) * 3600 / float(os.environ["REG_MAX_PER_HOUR"])
        if time.time() + est > pull_deadline: continue          # does not fit in this run; a later run starts with a full budget
        try:
            res = pull(ym, ag)
        except Exception as e:   # one failed pull must not lose the run's other pulls: stop pulling, still upload the state
            say(f"PULL FAILED for {ym} {ag}: {type(e).__name__}: {e}; keeping the {completed_this_run} pulled so far")
            pull_failed = True
            break
        json.dump(res, open(f"{pend_dir}/{kk}.json", "w")); completed_this_run += 1
        if completed_this_run % 5 == 0: say(f"{completed_this_run} agency-months pulled this run; {regapi.calls()} API calls; last {ym} {ag} added {len(res['added'])} flagged {len(res['flagged'])}")
    if pull_failed:
        break
    if all(key(*k) in done or key(*k) in pending_keys() for k, _ in tcases):
        if any(h.startswith(f"tranche{t}_") for h in progress["held"]):
            say(f"tranche {t} is held after a failed validation; not re-checked until reviewed (remove it from held in state/progress.json to retry)")
        elif should_checkpoint(t, progress["tranches_done"], [key(*k) for k, _ in tcases], done, pending_keys()):
            if time.time() + 35 * 60 < T0 + a.run_minutes * 60 + 300:
                if checkpoint(t): checkpoints += 1
            else:
                say(f"tranche {t} fully pulled; checkpoint deferred to the next run (not enough time left in this run)")
    else:
        break                                               # budget exhausted inside this tranche; newer tranches first

remaining = any(key(*k) not in done for k, _ in cases)
progress["last_run"] = {"calls": regapi.calls(), "agency_months_pulled": completed_this_run, "checkpoints": checkpoints, "minutes": round((time.time() - T0) / 60)}
if not a.no_upload:
    upload(state_ops(), f"State: {completed_this_run} agency-months pulled, run {progress['runs']}")
else:
    save_state_files()
say("summary", progress["last_run"], "remaining" if remaining else "queue empty", "held:", list(progress["held"]))
if os.environ.get("GITHUB_OUTPUT"):
    with open(os.environ["GITHUB_OUTPUT"], "a") as fh: fh.write(f"remaining={'true' if remaining else 'false'}\n")
if pull_failed and completed_this_run == 0:
    sys.exit("a pull failed before any progress this run")
if remaining and completed_this_run == 0 and checkpoints == 0:
    sys.exit("NO PROGRESS this run while work remains")
if progress["held"]:
    sys.exit(f"tranches held after failed validation: {list(progress['held'])}")
