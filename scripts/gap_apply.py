"""Apply a tranche of pulled agency-months to the current mirror, writing a NEXT copy (nothing is uploaded here).

    python3 -I scripts/gap_apply.py --mirror data/full --out data/next --from-year 2025 --to-year 2026 --tag t1

 - rows the API has and the mirror lacks are ADDED (docket from the id when that prefix is a known docket, else from the record)
 - rows in both with a different record postedDate / agencyId take the API record's values
 - mirror rows in the window the API did not return are NOT deleted: they go to not_in_api.parquet (accumulated across tranches)
   with api_detail_status = what a detail-record request returned for the sampled ones (api_record_404 = the record no longer
   exists at regulations.gov) or "unsampled; case sample a/b" for the rest of that agency-month
 - out/gap_changes_<tag>.csv: docket, month, rows_added, rows_date_fixed, rows_agency_fixed, rows_flagged, reason
 - cache/applied_<tag>.json lists the pull files applied (so a later tranche never re-applies them)
"""
import argparse, csv, glob, json, os, shutil
from collections import defaultdict, Counter
import duckdb, pyarrow as pa, pyarrow.parquet as pq

ap = argparse.ArgumentParser(); ap.add_argument("--mirror", required=True); ap.add_argument("--out", required=True)
ap.add_argument("--from-year", type=int, default=0); ap.add_argument("--to-year", type=int, default=9999); ap.add_argument("--tag", required=True)
ap.add_argument("--pull-dir", default="cache/pull"); ap.add_argument("--changes-out", default=None)
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
applied_before = set()
added, fixed, agfix, flagged, used = {}, {}, {}, [], []
unresolved = 0
for f in sorted(glob.glob(f"{a.pull_dir}/*.json")):
    if f in applied_before: continue
    r = json.load(open(f))
    if not (a.from_year <= int(r["month"][:4]) <= a.to_year): continue
    used.append(f)
    for i, dk, ag, pd_ in r["added"]:
        if dk is None: unresolved += 1; continue
        added[i] = (i, dk, ag, pd_)
    for i, old, new in r["datediff"]: fixed[i] = new
    for i, old, new in r.get("agdiff", []): agfix[i] = new
    ev = {c[0]: c for c in r["flagged_check"]}
    n404 = sum(1 for c in r["flagged_check"] if c[2].startswith("HTTP"))
    for i, pd_, dk in r["flagged"]:
        c = ev.get(i)
        status = (f"unsampled; case sample {n404}/{len(ev)} returned 404" if c is None else ("api_record_404" if c[2].startswith("HTTP")
                  else ("record_exists_date_matches_mirror" if c[2][:10] == pd_[:10] else "record_exists_date_differs:" + c[2])))
        flagged.append((i, dk, r["agency"], r["month"], pd_, status))
for f in glob.glob(f"{a.mirror}/*.parquet"):
    if not f.endswith("comments.parquet"): shutil.copy(f, a.out)
con = duckdb.connect()
tb = lambda d: pa.table({k: [v[j] for v in d] for j, k in enumerate(["comment_id", "docket_id", "agency_code", "posted_date"])}) if d else pa.table({k: pa.array([], pa.string()) for k in ["comment_id", "docket_id", "agency_code", "posted_date"]})
con.register("add_t", tb(list(added.values())))
con.register("fix_t", pa.table({"comment_id": pa.array(list(fixed), pa.string()), "np": pa.array(list(fixed.values()), pa.string())}))
con.register("ag_t", pa.table({"comment_id": pa.array(list(agfix), pa.string()), "na": pa.array(list(agfix.values()), pa.string())}))
# the mirror may have changed since the pull (weekly refresh): add only ids still absent, flag only ids still present
cur = f"{a.mirror}/comments.parquet"
present = {r[0] for r in con.sql(f"select comment_id from '{cur}' where comment_id in (select unnest(?))", params=[[x for x in added]]).fetchall()} if added else set()
for i in present: added.pop(i, None)
if flagged:
    keep = {r[0] for r in con.sql(f"select comment_id from '{cur}' where comment_id in (select unnest(?))", params=[[x[0] for x in flagged]]).fetchall()}
    flagged = [x for x in flagged if x[0] in keep]
con.register("add_t", tb(list(added.values())))
fx = con.sql(f"select c.comment_id, c.docket_id from '{a.mirror}/comments.parquet' c join fix_t using(comment_id)").fetchall()
ax = con.sql(f"select c.comment_id, c.docket_id, f.na from '{a.mirror}/comments.parquet' c join ag_t f using(comment_id)").fetchall()
con.sql(f"""copy (select * from (
   select c.comment_id, c.docket_id, coalesce(g.na, c.agency_code) agency_code, coalesce(f.np, c.posted_date) posted_date from '{a.mirror}/comments.parquet' c
     left join fix_t f using(comment_id) left join ag_t g using(comment_id)
   union all select * from add_t) order by substr(posted_date,1,10), comment_id)
   to '{a.out}/comments.parquet' (format parquet, compression zstd, row_group_size 500000)""")
cols = ["comment_id", "docket_id", "agency_code", "month", "posted_date", "api_detail_status"]
new_flag = pa.table({k: pa.array([x[j] for x in flagged], pa.string()) for j, k in enumerate(cols)})
old = f"{a.mirror}/not_in_api.parquet"
allflag = pa.concat_tables([pq.read_table(old), new_flag]) if os.path.exists(old) else new_flag
pq.write_table(allflag, f"{a.out}/not_in_api.parquet", compression="zstd")
chg = defaultdict(lambda: [0, 0, 0, 0, set()])
for i, dk, ag, pd_ in added.values(): c = chg[(dk, pd_[:7])]; c[0] += 1; c[4].add("API has it, mirror lacked it")
for i, dk in fx: c = chg[(dk, fixed[i][:7])]; c[1] += 1; c[4].add("record postedDate differs from mirror; API value used")
for i, dk, na in ax: c = chg[(dk, "agency")]; c[2] += 1; c[4].add("record agencyId differs from mirror; API value used")
for i, dk, ag, mo, pd_, st in flagged: c = chg[(dk, mo)]; c[3] += 1; c[4].add("mirror row not returned by API list: " + st.split(";")[0].split(":")[0])
with open(a.changes_out or f"out/gap_changes_{a.tag}.csv", "w", newline="") as fh:
    w = csv.writer(fh); w.writerow(["docket_id", "month", "rows_added", "rows_date_fixed", "rows_agency_fixed", "rows_flagged", "reason"])
    for (dk, mo), (n1, n2, n3, n4, why) in sorted(chg.items(), key=lambda kv: -sum(kv[1][:4])): w.writerow([dk, mo, n1, n2, n3, n4, "; ".join(sorted(why))])
json.dump(used, open(f"{a.out}/applied_files.json", "w"))
print(f"[{a.tag}] agency-months applied {len(used)}; added {len(added)}; unresolved-docket not added {unresolved}; date fixed {len(fx)}; agency fixed {len(ax)}; flagged {len(flagged)}")
print("flagged by evidence", Counter(x[5].split(";")[0].split(":")[0] for x in flagged))
