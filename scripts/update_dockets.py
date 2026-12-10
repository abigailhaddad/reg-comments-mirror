"""Top up dockets.parquet and documents.parquet from the API.

 - dockets that have comments in the mirror but no row in dockets.parquet: add the docket (title, docket_type, abstract)
 - those dockets, plus every docket with >= MIN comments posted in the last 14 mirror days: re-read documents so
   comment_end_date is current (documents rows for the docket are replaced).
Other dockets' documents are left as they were (a changed comment_end_date there is not picked up until it is busy).
"""
import os, sys
import duckdb, pyarrow as pa, pyarrow.parquet as pq
sys.path.insert(0, os.path.dirname(__file__))
import regapi

MIN = 200
S = lambda cols: pa.schema([(c, pa.string()) for c in cols])


def run(mirror: str, max_dockets: int = 300):
    con = duckdb.connect()
    c, dk, dc = f"{mirror}/comments.parquet", f"{mirror}/dockets.parquet", f"{mirror}/documents.parquet"
    last = con.sql(f"select max(substr(posted_date,1,10)) from '{c}'").fetchone()[0]
    missing = [r[0] for r in con.sql(f"""select distinct docket_id from '{c}' where docket_id not in (select docket_id from '{dk}')
        and substr(posted_date,1,10) >= cast(cast('{last}' as date) - 60 as varchar)""").fetchall()]
    busy = [r[0] for r in con.sql(f"""select docket_id from '{c}' where substr(posted_date,1,10) > cast(cast('{last}' as date) - 14 as varchar)
        group by 1 having count(*) >= {MIN}""").fetchall()]
    todo = sorted(set(missing) | set(busy))[:max_dockets]
    print(f"dockets: {len(missing)} missing, {len(busy)} busy; fetching {len(todo)}", flush=True)
    new_dk, new_doc = [], []
    for d in todo:
        if d in missing:
            try:
                r, _ = regapi.get(f"dockets/{d}", {})
                a = r["data"]["attributes"]
                new_dk.append({"docket_id": d, "title": a.get("title"), "docket_type": a.get("docketType"), "abstract": a.get("dkAbstract")})
            except Exception as e:      # recorded, not skipped silently
                print(f"  docket {d}: {e}")
        p = 1
        while True:
            r, _ = regapi.get("documents", {"filter[docketId]": d, "page[size]": 250, "page[number]": p})
            new_doc += [{"docket_id": d, "comment_end_date": x["attributes"].get("commentEndDate")} for x in r["data"]]
            if not r["meta"]["hasNextPage"]:
                if r["meta"]["totalElements"] > 5000:
                    print(f"  WARNING {d}: {r['meta']['totalElements']} documents, API returns at most 5000; list truncated")
                break
            p += 1
    if new_dk:
        pq.write_table(pa.Table.from_pylist(new_dk, schema=S(["docket_id", "title", "docket_type", "abstract"])), f"{mirror}/_nd.parquet")
        con.sql(f"COPY (select * from '{dk}' union all select * from '{mirror}/_nd.parquet' order by docket_id) TO '{mirror}/_d.parquet' (FORMAT parquet, COMPRESSION zstd)")
        os.replace(f"{mirror}/_d.parquet", dk); os.remove(f"{mirror}/_nd.parquet")
    if todo:
        pq.write_table(pa.Table.from_pylist(new_doc, schema=S(["docket_id", "comment_end_date"])), f"{mirror}/_ndoc.parquet")
        ids = ",".join("'" + d.replace("'", "''") + "'" for d in todo)
        con.sql(f"COPY (select * from '{dc}' where docket_id is null or docket_id not in ({ids}) union all select * from '{mirror}/_ndoc.parquet' order by docket_id) TO '{mirror}/_dc.parquet' (FORMAT parquet, COMPRESSION zstd)")
        os.replace(f"{mirror}/_dc.parquet", dc); os.remove(f"{mirror}/_ndoc.parquet")
    print(f"added {len(new_dk)} dockets, refreshed documents for {len(todo)} dockets; API calls so far {regapi.calls()}")
