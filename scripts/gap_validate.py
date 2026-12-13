"""Validate a tranche before upload (second, independent check, using fresh API counts).

    python3 -I scripts/gap_validate.py --mirror data/next --from-year 2025 --to-year 2026 --tag t1

 A. Month totals for every month in the range: API postedDate-filter total vs the mirror's (rows dated in the month, minus rows
    listed in not_in_api.parquet with status api_record_404, or unsampled where more than half of the agency-month's sample returned 404). Boundary slack (rows dated the 1st of
    the next month, which an Eastern-date filter can count in this month) is reported next to each difference.
 B. Per-docket counts over the range for 40 dockets used in the last validation plus 40 new random ones active in the range.
Every difference that is not explained is listed in out/gap_validate_<tag>.csv with a reason column. Writes the summary JSON.
"""
import argparse, calendar, csv, json, os, random, sys
from datetime import date, timedelta
import duckdb
sys.path.insert(0, os.path.dirname(__file__)); import regapi
ap = argparse.ArgumentParser(); ap.add_argument("--mirror", required=True); ap.add_argument("--from-year", type=int, required=True)
ap.add_argument("--to-year", type=int, required=True); ap.add_argument("--tag", required=True); ap.add_argument("--new-sample", type=int, default=40); ap.add_argument("--months", nargs="*"); ap.add_argument("--skipped", help="JSON {\"YYYY-MM|AGENCY\": mirror - api} of short agency-months deliberately not repaired"); ap.add_argument("--out-dir", default="out")
a = ap.parse_args()
skipped = json.load(open(a.skipped)) if a.skipped and os.path.exists(a.skipped) else {}
con = duckdb.connect(); M = f"{a.mirror}/comments.parquet"; F = f"{a.mirror}/not_in_api.parquet"
con.sql(f"create view c as select comment_id, docket_id, agency_code, substr(posted_date,1,10) d from '{M}'")
con.sql(f"create view fl as select comment_id, docket_id, month, api_detail_status st from '{F}'") if os.path.exists(F) else con.sql("create view fl as select ''::varchar comment_id, ''::varchar docket_id, ''::varchar month, ''::varchar st where false")
# Rows the mirror holds that the API list did not return are subtracted from the mirror's count when they are believed gone:
# a detail request returned 404 (api_record_404), or the row was not detail-checked ("unsampled; case sample a/b returned 404",
# a of b sampled rows from its agency-month returned 404) AND most of that sample returned 404. A sample with no or few 404s
# means the unchecked rows probably exist (tranche4_2017-2018: 128 unsampled "0/20" rows of DOI-2017-0002 were all found at
# regulations.gov with the mirror's date), so they stay counted.
bad = r"(st = 'api_record_404' or (st like 'unsampled%' and try_cast(regexp_extract(st, 'sample (\d+)/(\d+)', 1) as int) * 2 > try_cast(regexp_extract(st, 'sample (\d+)/(\d+)', 2) as int)))"
# The month still open (today's) is compared only up to the newest date the mirror holds: the mirror is refreshed weekly, so
# whatever was posted since is legitimately absent (2026-12: 31,529 comments posted 10 Dec or later made the tranche fail with
# "UNEXPLAINED"). Applied only while the mirror is recent (<= MAX_LAG_DAYS old), so a missed refresh still shows up as UNEXPLAINED
# instead of being clamped away. Closed months are never clamped.
MAX_LAG_DAYS = 10
_mx = con.sql("select max(d) from c").fetchone()[0]
CAP = _mx if _mx and date.fromisoformat(_mx) >= date.today() - timedelta(days=MAX_LAG_DAYS) else None
def cap_hi(hi):  # clamp a range end to the mirror's newest date, only when the range reaches today
    return CAP if CAP and hi >= date.today().isoformat() and CAP < hi else hi
lo_all, hi_all = f"{a.from_year}-01-01", f"{a.to_year}-12-31"
if a.months:
    ms = sorted(a.months); lo_all = ms[0] + "-01"; hi_all = ms[-1] + "-" + str(calendar.monthrange(int(ms[-1][:4]), int(ms[-1][5:]))[1]).zfill(2)
rows = []
def api_total(extra, lo, hi):
    d, _ = regapi.get("comments", {**extra, "filter[postedDate][ge]": lo, "filter[postedDate][le]": hi, "page[size]": 5}); return d["meta"]["totalElements"]
res = {"tag": a.tag, "years": [a.from_year, a.to_year], "months": [], "dockets": {}}
for y in range(a.from_year, a.to_year + 1):
    for m in range(1, 13):
        lo, hi = f"{y}-{m:02d}-01", f"{y}-{m:02d}-{calendar.monthrange(y, m)[1]:02d}"
        if lo > date.today().isoformat(): break
        if a.months and lo[:7] not in a.months: continue
        hi = cap_hi(hi)
        if hi < lo: continue   # open month with nothing in the mirror yet
        mine = con.sql(f"select count(*) from c where d between '{lo}' and '{hi}'").fetchone()[0]
        flg = con.sql(f"select count(*) from c join fl using(comment_id) where c.d between '{lo}' and '{hi}' and {bad}").fetchone()[0]
        nxt = (date.fromisoformat(hi) + timedelta(days=1)).isoformat()
        slack = con.sql(f"select count(*) from c where d in ('{lo}', '{nxt}')").fetchone()[0]
        t = api_total({}, lo, hi)
        diff = (mine - flg) - t
        res["months"].append({"month": lo[:7], "mirror": mine, "flagged_not_in_api": flg, "mirror_minus_flagged": mine - flg, "api": t, "diff": diff, "boundary_day_rows": slack, "compared_through": hi})
        left = sum(v for k, v in skipped.items() if k.startswith(lo[:7] + "|"))   # negative: short agency-months left alone
        if diff: rows.append({"level": "month", "id": lo[:7], "mirror_minus_flagged": mine - flg, "api": t, "diff": diff, "boundary_day_rows": slack,
                               "reason": "within boundary-day rows (Eastern-date filter vs record stamp)" if abs(diff) <= slack else
                                         "expected: short agency-months left alone (--min-gap)" if abs(diff - left) <= slack else "UNEXPLAINED"})
hi_all = cap_hi(hi_all)
old = [l.strip() for l in open(os.path.join(os.path.dirname(__file__), "..", "config", "sample_dockets.txt")) if l.strip()]
active = [r[0] for r in con.sql(f"select docket_id, count(*) n from c where d between '{lo_all}' and '{hi_all}' and docket_id is not null group by 1 having count(*)>=5").fetchall()]
rnd = random.Random(int(a.from_year) * 31 + 7)
new = rnd.sample([d for d in active if d not in set(old)], min(a.new_sample, len(active)))
oldin = [d for d in old if con.sql("select count(*) from c where docket_id=? and d between ? and ?", params=[d, lo_all, hi_all]).fetchone()[0]]
for d in oldin + new:
    mine = con.sql("select count(*) from c where docket_id=? and d between ? and ?", params=[d, lo_all, hi_all]).fetchone()[0]
    flg = con.sql(f"select count(*) from c join fl using(comment_id) where c.docket_id=? and c.d between ? and ? and {bad}", params=[d, lo_all, hi_all]).fetchone()[0]
    slack = con.sql("select count(*) from c where docket_id=? and d in (?, ?)", params=[d, lo_all, (date.fromisoformat(hi_all) + timedelta(days=1)).isoformat()]).fetchone()[0]
    t = api_total({"filter[docketId]": d}, lo_all, hi_all)
    diff = (mine - flg) - t
    res["dockets"][d] = {"group": "old40" if d in oldin else "new", "mirror": mine, "flagged": flg, "api": t, "diff": diff}
    ag = con.sql("select any_value(agency_code) from c where docket_id=?", params=[d]).fetchone()[0]
    left = sum(v for k, v in skipped.items() if k.endswith("|" + str(ag)) and lo_all[:7] <= k[:7] <= hi_all[:7])   # this agency's skipped gaps in range: the docket's share is somewhere in [left, 0]
    if diff: rows.append({"level": "docket", "id": d, "mirror_minus_flagged": mine - flg, "api": t, "diff": diff, "boundary_day_rows": slack,
                           "reason": "within boundary-day rows" if abs(diff) <= slack else
                                     "expected: its agency has short months left alone (--min-gap)" if left - slack <= diff <= slack else "UNEXPLAINED"})
with open(f"{a.out_dir}/gap_validate_{a.tag}.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=["level", "id", "mirror_minus_flagged", "api", "diff", "boundary_day_rows", "reason"]); w.writeheader(); w.writerows(rows)
res["mirror_newest_date"] = _mx; res["open_month_compared_through"] = CAP
res["old_dockets_in_range"] = len(oldin); res["new_dockets"] = len(new)
res["months_with_diff"] = sum(1 for m in res["months"] if m["diff"]); res["dockets_with_diff"] = sum(1 for v in res["dockets"].values() if v["diff"])
res["unexplained"] = sum(1 for r in rows if r["reason"] == "UNEXPLAINED"); res["api_calls"] = regapi.calls()
json.dump(res, open(f"{a.out_dir}/gap_validate_{a.tag}.json", "w"), indent=1)
print(json.dumps({k: v for k, v in res.items() if k not in ("months", "dockets")}, indent=1))
