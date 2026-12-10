"""Shared helpers for the history-gap fix: a call cache (so a stopped run resumes without repeating API calls)."""
import json, os, sys, hashlib
sys.path.insert(0, os.path.dirname(__file__))
import regapi
CACHE = os.environ.get("GAP_CACHE", "cache/api_cache.jsonl")
_mem = {}
if os.path.exists(CACHE):
    for line in open(CACHE):
        k, v = json.loads(line); _mem[k] = v

def cached_meta(path, params):
    """Returns the meta block (totalElements, aggregations) of a list call with page[size]=5; cached on disk."""
    k = path + "?" + json.dumps(params, sort_keys=True)
    if k not in _mem:
        d, _ = regapi.get(path, {**params, "page[size]": 5})
        _mem[k] = {"total": d["meta"]["totalElements"], "agencies": {x["value"]: x["docCount"] for x in d["meta"].get("aggregations", {}).get("agencyId", [])}}
        with open(CACHE, "a") as fh: fh.write(json.dumps([k, _mem[k]]) + "\n")
    return _mem[k]
