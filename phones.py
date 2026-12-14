"""Restore or check migrated people's phone numbers against the Salesforce plan.

Written after a connected Marketplace app blanked thousands of migrated phone numbers. Default: report people
whose Pipedrive phone is empty although Salesforce had one, and which app last changed it. --restore: write the
Salesforce numbers back, only where Pipedrive's phone is still empty (never overwrites a user's edit).
"""
import json, sqlite3, sys
from collections import Counter
from dotenv import load_dotenv
load_dotenv(".env")
from load import PD

pd = PD(0, False)
plan = {p["sf_id"]: p for p in map(json.loads, open("data/plan/persons.jsonl"))}
sf = {int(p): s for s, p in sqlite3.connect("state/state.sqlite").execute("select sf_id, pd_id from map where kind='person'")}

def all_persons():
    out, start = [], 0
    while True:
        import requests, os
        r = requests.get(f"{pd.base}/persons", params={"api_token": pd.token, "limit": 500, "start": start}, timeout=60).json()
        out += r["data"] or []
        pg = r["additional_data"]["pagination"]
        if not pg.get("more_items_in_collection"): return out
        start = pg["next_start"]

empty = [p["id"] for p in all_persons()
         if p["id"] in sf and (plan.get(sf[p["id"]]) or {}).get("phones")
         and not any((x.get("value") or "").strip() for x in p.get("phone") or [])]
print(f"migrated people with an empty phone that Salesforce had: {len(empty)}", empty[:10])
if "--restore" not in sys.argv:
    who = Counter()
    for pid in empty[:20]:  # sample: which app cleared them
        for c in pd.request("GET", f"persons/{pid}/changelog") or []:
            if c["field_key"] == "phone":
                who[(c.get("change_source_user_agent") or c.get("change_source"), c["time"][:10])] += 1; break
    print("last phone change (sample):", dict(who))
    sys.exit()
for i, pid in enumerate(empty):
    phones = plan[sf[pid]]["phones"]
    pd.request("PUT", f"persons/{pid}", {"phone": [{"value": v, "primary": j == 0, "label": "mobile"} for j, v in enumerate(phones)]})
    if i % 500 == 0: print("restored", i, flush=True)
print("done, calls", pd.calls)
