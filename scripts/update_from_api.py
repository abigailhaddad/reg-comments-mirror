"""Incremental update: re-pull the trailing days (and everything after the mirror's last date) from regulations.gov v4
and merge into the mirror's comments.parquet. The API replaces whatever the mirror held for those days, so comments the
agency posted late are picked up on the next run.

    python3 scripts/update_from_api.py --mirror data/slice --since 2026-11-30 [--until 2026-12-09] [--no-dockets]

--since defaults to (latest posted day in mirror) - --trail-days + 1. Every day is checked: the number of ids collected
must equal the API's own totalElements for that day, otherwise the script stops (no silent truncation).
The list endpoint has no docketId, so docket_id is the comment id minus its trailing -<number>; this is verified against the
API's detail record by validate.py, and ids that don't fit the pattern get a detail call.
"""
import argparse, os, re, sys, time
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import duckdb, pyarrow as pa, pyarrow.parquet as pq
sys.path.insert(0, os.path.dirname(__file__))
import regapi

ET = ZoneInfo("America/New_York")
PAGE, MAXPAGES = 250, 20
ID_RE = re.compile(r"^(.+)-\d+$")


def pages(params: dict) -> tuple[list[dict], int]:
    out, p, total = [], 1, None
    while p <= MAXPAGES:
        d, _ = regapi.get("comments", {**params, "page[size]": PAGE, "page[number]": p})
        total = d["meta"]["totalElements"]
        if total > PAGE * MAXPAGES and p == 1:      # too big for one query: the caller will split it, don't page through it
            return d["data"], total
        out += d["data"]
        if not d["meta"]["hasNextPage"]:
            break
        p += 1
    return out, total


def fmt(dt: datetime) -> str:
    return dt.astimezone(ET).strftime("%Y-%m-%d %H:%M:%S")


def collect(base: dict, lo: datetime | None = None, hi: datetime | None = None) -> list[dict]:
    """All comments matching `base`, bisecting on lastModifiedDate when over the 5,000-per-query cap."""
    params = dict(base)
    if lo:
        params["filter[lastModifiedDate][ge]"], params["filter[lastModifiedDate][le]"] = fmt(lo), fmt(hi)
    rows, total = pages({**params, "sort": "lastModifiedDate,documentId"})
    if total <= PAGE * MAXPAGES:
        return rows
    if lo is None:      # find the time span of this set: first and last by lastModifiedDate
        first = datetime.fromisoformat(rows[0]["attributes"]["lastModifiedDate"].replace("Z", "+00:00"))
        d, _ = regapi.get("comments", {**base, "sort": "-lastModifiedDate,documentId", "page[size]": 5})
        last = datetime.fromisoformat(d["data"][0]["attributes"]["lastModifiedDate"].replace("Z", "+00:00"))
        lo, hi = first - timedelta(seconds=1), last + timedelta(seconds=1)
    if (hi - lo).total_seconds() < 2:
        raise RuntimeError(f"cannot split further: {total} comments share one second ({base})")
    mid = lo + (hi - lo) / 2
    left = collect(base, lo, mid)
    right = collect(base, mid, hi)          # windows overlap on purpose: the API filters to whole seconds, ids are de-duplicated
    return list({r["id"]: r for r in left + right}.values())


def day_comments(day: date) -> list[dict]:
    base = {"filter[postedDate][ge]": day.isoformat(), "filter[postedDate][le]": day.isoformat()}
    d, _ = regapi.get("comments", {**base, "page[size]": 5})
    total, aggs = d["meta"]["totalElements"], d["meta"]["aggregations"]["agencyId"]
    if total == 0:
        return []
    if total <= PAGE * MAXPAGES:
        rows, _ = pages({**base, "sort": "lastModifiedDate,documentId"})
    else:                                   # split by agency (the API reports the agency list for the day)
        rows = []
        for a in aggs:
            rows += collect({**base, "filter[agencyId]": a["value"]})
    ids = {r["id"] for r in rows}
    if len(ids) != total:
        raise RuntimeError(f"{day}: collected {len(ids)} unique ids but the API reports {total}")
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mirror", required=True)
    ap.add_argument("--since")
    ap.add_argument("--until", help="last day to pull (default: yesterday, Eastern)")
    ap.add_argument("--trail-days", type=int, default=21)
    ap.add_argument("--no-dockets", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    f = f"{a.mirror}/comments.parquet"
    con = duckdb.connect()
    last = con.sql(f"select max(substr(posted_date,1,10)) from '{f}' where substr(posted_date,1,10) <= '{date.today()}'").fetchone()[0]
    since = date.fromisoformat(a.since) if a.since else date.fromisoformat(last) - timedelta(days=a.trail_days - 1)
    until = date.fromisoformat(a.until) if a.until else datetime.now(ET).date() - timedelta(days=1)
    print(f"mirror last posted day {last}; pulling {since}..{until} from the API", flush=True)
    known_dk = {r[0] for r in con.sql(f"select distinct docket_id from '{f}' where docket_id is not null").fetchall()}
    known_dk |= {r[0] for r in con.sql(f"select docket_id from '{a.mirror}/dockets.parquet' where docket_id is not null").fetchall()}
    prefix_ok = set()
    new, per_day = [], {}
    t0 = time.time()
    for i in range((until - since).days + 1):
        day = since + timedelta(days=i)
        rows = day_comments(day)
        per_day[day.isoformat()] = len(rows)
        for r in rows:
            at, cid = r["attributes"], r["id"]
            m = ID_RE.match(cid)
            pre = m.group(1) if m else None
            if pre in known_dk:
                dk = pre
            elif pre is not None and pre in prefix_ok:
                dk = pre
            else:                            # prefix is not a known docket: ask the API which docket the record belongs to
                dd, _ = regapi.get(f"comments/{cid}", {})
                dk = dd["data"]["attributes"]["docketId"]
                if dk == pre: prefix_ok.add(pre)
            new.append((cid, dk, at.get("agencyId"), at["postedDate"]))
        print(f"  {day}: {len(rows)}  (API calls so far {regapi.calls()}, {time.time()-t0:.0f}s)", flush=True)
    if a.dry_run:
        return
    tbl = pa.Table.from_pylist([dict(zip(("comment_id", "docket_id", "agency_code", "posted_date"), r)) for r in new],
                               schema=pa.schema([(c, pa.string()) for c in ("comment_id", "docket_id", "agency_code", "posted_date")]))
    pq.write_table(tbl, f"{a.mirror}/_new.parquet", compression="zstd")
    lo = since.isoformat()
    con.sql(f"""COPY (SELECT * FROM (
          SELECT * FROM read_parquet('{f}') WHERE substr(posted_date,1,10) < '{lo}'
          UNION ALL SELECT * FROM read_parquet('{a.mirror}/_new.parquet'))
        ORDER BY substr(posted_date,1,10), comment_id)
        TO '{a.mirror}/_merged.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)""")
    os.replace(f"{a.mirror}/_merged.parquet", f)
    os.remove(f"{a.mirror}/_new.parquet")
    print(f"merged: {len(new)} API rows replace days {lo}.. ; API calls {regapi.calls()}")
    if not a.no_dockets:
        import update_dockets
        update_dockets.run(a.mirror)

if __name__ == "__main__":
    main()
