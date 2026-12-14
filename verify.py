"""Read loaded records back from Pipedrive and compare them with data/plan/.

Writes data/verify_report.md. Uses cheap single-item GETs; --sample limits how many of each
kind are checked (0 = all). Changes nothing.
"""
import json
import random
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path

from load import PD, Loader


def run(root: Path, args):
    args.dry_run, args.max_calls, args.scope, args.limit, args.kinds = False, 0, "all", 0, None
    L = Loader(root, args)
    pd = PD(0, False)
    plan = {k: {json.loads(l)["sf_id"]: json.loads(l) for l in (root / "data" / "plan" / f"{k}.jsonl").open()}
            for k in ("persons", "leads", "deals", "activities")}
    db = sqlite3.connect(root / "state" / "state.sqlite")
    user_email = {v: k for k, v in L.user_id.items()}
    stage_name = {v: k for k, v in L.stage_id.items()}
    country_name = {v: k for k, v in L.country_opt.items()}
    state_name = {v: k for k, v in L.state_opt.items()}

    problems = defaultdict(list)
    checked = Counter()

    def check(kind, sf_id, field, expected, actual):
        if expected in (None, "") and actual in (None, "", []):
            return
        if str(expected) != str(actual):
            problems[(kind, field)].append(f"{sf_id}: expected `{expected}`, got `{actual}`")

    def sample(kind):
        rows = db.execute("SELECT sf_id, pd_id FROM map WHERE kind=?", (kind,)).fetchall()
        if args.sample and len(rows) > args.sample:
            rows = random.sample(rows, args.sample)
        return rows

    for sf_id, pd_id in sample("deal"):
        d, r = pd.request("GET", f"deals/{pd_id}"), plan["deals"][sf_id]
        checked["deals"] += 1
        check("deal", sf_id, "status", r["status"], d.get("status"))
        check("deal", sf_id, "stage", r["stage"], stage_name.get(d.get("stage_id")))
        uid = d["user_id"]["id"] if isinstance(d.get("user_id"), dict) else d.get("user_id")
        check("deal", sf_id, "owner", r["owner"], user_email.get(uid))
        check("deal", sf_id, "created date", (r["add_time"] or "")[:10], (d.get("add_time") or "")[:10])
        if r["status"] == "won":
            check("deal", sf_id, "won date", r["won_time"], (d.get("won_time") or "")[:10])
        if r["status"] == "lost":
            check("deal", sf_id, "lost date", r["lost_time"], (d.get("lost_time") or "")[:10])
            check("deal", sf_id, "lost reason", r.get("lost_reason"), d.get("lost_reason"))
        check("deal", sf_id, "country", r.get("country"), country_name.get(_opt(d.get(L.dk["country"]))))
        check("deal", sf_id, "Salesforce ID", sf_id, d.get(L.dk["sf_id"]))
        check("deal", sf_id, "has person", bool(r.get("person")), bool(d.get("person_id")))

    for sf_id, pd_id in sample("lead"):
        d, r = pd.request("GET", f"leads/{pd_id}"), plan["leads"][sf_id]
        checked["leads"] += 1
        check("lead", sf_id, "archived", r["archived"], d.get("is_archived"))
        check("lead", sf_id, "owner", r["owner"], user_email.get(d.get("owner_id")))
        check("lead", sf_id, "state", r.get("state"), state_name.get(_opt(d.get(L.dk["state"]))))
        check("lead", sf_id, "Salesforce ID", sf_id, d.get(L.dk["sf_id"]))
        check("lead", sf_id, "has person", True, bool(d.get("person_id")))

    for sf_id, pd_id in sample("activity"):
        d, r = pd.request("GET", f"activities/{pd_id}"), plan["activities"][sf_id]
        checked["activities"] += 1
        check("activity", sf_id, "due date", r["due_date"], d.get("due_date"))
        check("activity", sf_id, "done", r["done"], bool(d.get("done")))
        check("activity", sf_id, "type", r["type"], d.get("type"))
        check("activity", sf_id, "owner", r["owner"], user_email.get(d.get("user_id")))
        if r["done"] and r.get("marked_as_done_time"):
            # Informational: Pipedrive may stamp the load date here instead of the original.
            check("activity", sf_id, "done date", r["marked_as_done_time"][:10], (d.get("marked_as_done_time") or "")[:10])

    for sf_id, pd_id in sample("person"):
        d, r = pd.request("GET", f"persons/{pd_id}"), plan["persons"][sf_id]
        checked["persons"] += 1
        check("person", sf_id, "name", r["name"][:255], d.get("name"))
        emails = [e.get("value", "").lower() for e in d.get("email") or [] if e.get("value")]
        check("person", sf_id, "emails", sorted(r["emails"]), sorted(emails))

    totals = dict(db.execute("SELECT kind, COUNT(*) FROM map GROUP BY kind").fetchall())
    lines = ["# Verify report", "", f"Checked: {dict(checked)}  ·  API calls: {pd.calls:,}", "",
             f"Loaded so far: {totals}", ""]
    if not problems:
        lines += ["**No mismatches.** Every checked field matches the plan.", ""]
    for (kind, field), items in sorted(problems.items()):
        lines += [f"## {kind}: {field} ({len(items)} mismatches)", ""] + [f"- {x}" for x in items[:15]] + [""]
    out = root / "data" / "verify_report.md"
    out.write_text("\n".join(lines))
    print("\n".join(lines[:6]))
    for (kind, field), items in sorted(problems.items()):
        print(f"  MISMATCH {kind} {field}: {len(items)}  e.g. {items[0]}")
    print(f"\nFull report: {out.relative_to(root)}")


def _opt(v):
    """Enum custom fields come back as an option id (int or string)."""
    if isinstance(v, dict):
        return v.get("id")
    try:
        return int(v)
    except (TypeError, ValueError):
        return v
