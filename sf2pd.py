#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = ["simple-salesforce>=1.12", "requests>=2.31", "python-dotenv>=1.0", "pyyaml>=6.0"]
# ///
"""sf2pd: migrate sales CRM data from Salesforce to Pipedrive.

Run with uv (installs dependencies automatically):
  uv run sf2pd.py extract       Pull in-scope Salesforce objects, all fields, to data/sf/<Object>.csv (read only)
  uv run sf2pd.py profile       Report counts, fill rates and distinct values to data/profile.md
  uv run sf2pd.py pd-snapshot   Pull Pipedrive config (users, pipelines, stages, fields, labels) to data/pd/ (read only)
  uv run sf2pd.py plan          Transform data/sf/ through mapping.yaml into data/plan/*.jsonl and
                                data/plan_report.md. Writes nothing to Pipedrive.

  uv run sf2pd.py setup [--dry-run]   Create missing custom fields, products and the Unassigned
                                lead label in Pipedrive (adds only; never renames or deletes)

  uv run sf2pd.py load --scope closed|open|all [--limit N] [--max-calls N] [--dry-run]
                                Create records in Pipedrive; resumable, skips what's already loaded
  uv run sf2pd.py rollback --yes  Delete everything load created (used to clear the test batch)
  uv run sf2pd.py verify [--sample N]  Read loaded records back and compare with the plan (read only)
"""
import argparse
import csv
import json
import os
import sys
from collections import Counter
from pathlib import Path

import requests
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
SF_DIR = DATA / "sf"
PD_DIR = DATA / "pd"

# Objects in migration scope. Missing or non-queryable objects are skipped with a warning.
SF_OBJECTS = [
    "User",
    "Lead",
    "Account",
    "Contact",
    "Opportunity",
    "OpportunityContactRole",
    "OpportunityHistory",
    "Task",
    "Event",
    "Note",
]
# Field types the REST query API can't return as flat CSV values.
SKIP_TYPES = {"base64", "address", "location"}

csv.field_size_limit(sys.maxsize)
load_dotenv(ROOT / ".env")


# ---------------------------------------------------------------- Salesforce

def sf_client():
    from simple_salesforce import Salesforce

    if os.environ.get("SF_USE_CLI"):  # browser login via `sf org login web`, for when password + token fails
        import subprocess
        run = lambda *c: json.loads(subprocess.check_output(["sf", "org", *c, "-o", "sf2pd", "--json"]))["result"]
        return Salesforce(session_id=run("auth", "show-access-token", "-p")["accessToken"],
                          instance_url=run("display")["instanceUrl"])
    return Salesforce(
        username=os.environ["SF_USERNAME"],
        password=os.environ["SF_PASSWORD"],
        security_token=os.environ.get("SF_SECURITY_TOKEN", ""),
        domain=os.environ.get("SF_DOMAIN", "login"),
    )


def cmd_extract(args):
    sf = sf_client()
    SF_DIR.mkdir(parents=True, exist_ok=True)
    objects = args.objects or SF_OBJECTS
    for obj in objects:
        try:
            desc = getattr(sf, obj).describe()
        except Exception as e:  # object not enabled in this org
            print(f"SKIP {obj}: {e}")
            continue
        (SF_DIR / f"{obj}.describe.json").write_text(json.dumps(desc, indent=1))
        fields = [f["name"] for f in desc["fields"] if f["type"] not in SKIP_TYPES]
        where = " WHERE IsDeleted = false" if any(f["name"] == "IsDeleted" for f in desc["fields"]) else ""
        soql = f"SELECT {', '.join(fields)} FROM {obj}{where}"
        out = SF_DIR / f"{obj}.csv"
        n = 0
        with out.open("w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fields)
            w.writeheader()
            # include_deleted=True uses queryAll, which also returns archived Tasks/Events
            # (Salesforce hides activities older than ~1 year from a normal query).
            for rec in sf.query_all_iter(soql, include_deleted=True):
                rec.pop("attributes", None)
                w.writerow({k: ("" if v is None else v) for k, v in rec.items()})
                n += 1
        print(f"{obj:<24} {n:>7} rows  {len(fields):>4} fields  -> {out.relative_to(ROOT)}")


# ---------------------------------------------------------------- Profile

def _read(obj):
    path = SF_DIR / f"{obj}.csv"
    if not path.exists():
        return None, None
    desc = json.loads((SF_DIR / f"{obj}.describe.json").read_text())
    with path.open(newline="") as fh:
        rows = list(csv.DictReader(fh))
    return rows, desc


def cmd_profile(args):
    users = {}
    urows, _ = _read("User")
    for u in urows or []:
        users[u["Id"]] = f'{u.get("Name", "")} ({"active" if u.get("IsActive") == "True" else "inactive"})'

    lines = ["# Salesforce data profile", ""]
    for obj in SF_OBJECTS:
        rows, desc = _read(obj)
        if rows is None:
            continue
        total = len(rows)
        lines += [f"## {obj}: {total} rows", ""]
        if not total:
            continue

        # Fill rate for every custom field, so we can see what's actually used.
        custom = [f for f in desc["fields"] if f["custom"] and f["type"] not in SKIP_TYPES]
        if custom:
            lines += ["| Custom field | Label | Type | Filled |", "|---|---|---|---|"]
            for f in sorted(custom, key=lambda f: -sum(1 for r in rows if r.get(f["name"]))):
                filled = sum(1 for r in rows if r.get(f["name"]))
                lines.append(f'| {f["name"]} | {f["label"]} | {f["type"]} | {filled} ({filled * 100 // total}%) |')
            lines.append("")

        # Distinct values for picklists, booleans and owners: these drive mapping.yaml.
        for f in desc["fields"]:
            name = f["name"]
            if not (f["type"] in ("picklist", "multipicklist") or name in ("OwnerId", "IsConverted", "IsWon", "IsClosed", "IsPersonAccount")):
                continue
            c = Counter(r.get(name, "") for r in rows)
            if len(c) <= 1 and "" in c:
                continue
            lines += [f'**{f["label"]}** (`{name}`)', ""]
            for val, n in c.most_common(60):
                label = users.get(val, val) if name == "OwnerId" else val
                lines.append(f"- {label or '(blank)'}: {n}")
            lines.append("")

    out = DATA / "profile.md"
    out.write_text("\n".join(lines))
    print(f"Wrote {out.relative_to(ROOT)}")


# ---------------------------------------------------------------- Pipedrive

def pd_get(path, **params):
    token = os.environ["PD_API_TOKEN"]
    base = os.environ.get("PD_BASE_URL", "https://api.pipedrive.com/v1")
    items, start = [], 0
    while True:
        r = requests.get(f"{base}/{path}", params={"api_token": token, "start": start, "limit": 500, **params}, timeout=60)
        r.raise_for_status()
        body = r.json()
        data = body.get("data") or []
        items += data if isinstance(data, list) else [data]
        more = (body.get("additional_data") or {}).get("pagination", {})
        if not more.get("more_items_in_collection"):
            return items
        start = more["next_start"]


def pd_post(path, body):
    token = os.environ["PD_API_TOKEN"]
    base = os.environ.get("PD_BASE_URL", "https://api.pipedrive.com/v1")
    r = requests.post(f"{base}/{path}", params={"api_token": token}, json=body, timeout=60)
    if not r.ok:
        raise SystemExit(f"POST {path} failed: {r.status_code} {r.text[:500]}")
    return r.json().get("data")


def cmd_setup(args):
    """Create the custom fields, products and lead label the migration needs. Adds only what is
    missing (matched by name); never renames or deletes anything."""
    import yaml

    m = yaml.safe_load((ROOT / "mapping.yaml").read_text())
    cf = m["custom_fields"]
    plan_dir = DATA / "plan"
    if not plan_dir.exists():
        raise SystemExit("Run `plan` first: State of Interest options come from the planned records.")
    recs = [json.loads(l) for f in ("leads.jsonl", "deals.jsonl") for l in (plan_dir / f).open()]
    countries = sorted({r["country"] for r in recs if r.get("country")})
    states = sorted({r["state"] for r in recs if r.get("state")})

    deal_names = {f["name"] for f in pd_get("dealFields")}
    person_names = {f["name"] for f in pd_get("personFields")}
    product_names = {p["name"] for p in pd_get("products")}
    lead_label_names = {l["name"] for l in pd_get("leadLabels")}

    wanted_deal = [
        (cf["deal_and_lead"]["country"], "enum", countries),
        (cf["deal_and_lead"]["state"], "enum", states),
        (cf["deal_and_lead"]["territory"], "varchar", None),
        (cf["deal_and_lead"]["sf_owner"], "varchar", None),
        (cf["deal_and_lead"]["sf_id"], "varchar", None),
    ]
    wanted_person = [
        (cf["person"]["license"], "enum", ["Yes", "No"]),
        (cf["person"]["sf_id"], "varchar", None),
    ]
    actions = []
    for endpoint, existing, wanted in (("dealFields", deal_names, wanted_deal), ("personFields", person_names, wanted_person)):
        for name, ftype, options in wanted:
            if name in existing:
                print(f"exists   {endpoint:<13} {name}")
                continue
            body = {"name": name, "field_type": ftype}
            if options:
                body["options"] = [{"label": o} for o in options]
            actions.append((endpoint, body, f"{endpoint:<13} {name} ({ftype}{', ' + str(len(options)) + ' options' if options else ''})"))
    for name, spec in (m["products"].get("catalog") or {}).items():
        if name in product_names:
            print(f"exists   product       {name}")
            continue
        actions.append(("products", {"name": name, "prices": [{"price": spec["price"], "currency": spec["currency"]}]},
                        f"product       {name} ({spec['price']:,} {spec['currency']})"))
    if "Unassigned" not in lead_label_names:
        actions.append(("leadLabels", {"name": "Unassigned", "color": "gray"}, "lead label    Unassigned"))

    if not actions:
        print("Nothing to create.")
    for endpoint, body, desc in actions:
        if args.dry_run:
            print(f"would create  {desc}")
        else:
            pd_post(endpoint, body)
            print(f"created  {desc}")
    if actions and not args.dry_run:
        print("\nRefreshing snapshot...")
        cmd_pd_snapshot(args)


def cmd_pd_snapshot(args):
    PD_DIR.mkdir(parents=True, exist_ok=True)
    for name in ["users", "pipelines", "stages", "dealFields", "personFields", "organizationFields",
                 "activityTypes", "leadLabels", "products"]:
        try:
            data = pd_get(name)
        except requests.HTTPError as e:
            print(f"SKIP {name}: {e}")
            continue
        (PD_DIR / f"{name}.json").write_text(json.dumps(data, indent=1))
        print(f"{name:<20} {len(data):>4} -> {(PD_DIR / f'{name}.json').relative_to(ROOT)}")


# ---------------------------------------------------------------- Plan

def cmd_plan(args):
    import plan

    sys.exit(plan.run(ROOT))


# ---------------------------------------------------------------- Load / rollback

def cmd_load(args):
    import load

    if args.cmd == "rollback" and not args.yes:
        raise SystemExit("rollback deletes every record sf2pd created in Pipedrive. Rerun with --yes to confirm.")
    load.run(ROOT, args)


def cmd_verify(args):
    import verify

    verify.run(ROOT, args)


# ---------------------------------------------------------------- CLI

def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("extract", help="Pull Salesforce objects to data/sf/")
    e.add_argument("objects", nargs="*", help="Limit to these objects (default: all in scope)")
    e.set_defaults(fn=cmd_extract)
    sub.add_parser("profile", help="Write data/profile.md").set_defaults(fn=cmd_profile)
    sub.add_parser("pd-snapshot", help="Pull Pipedrive config to data/pd/").set_defaults(fn=cmd_pd_snapshot)
    sub.add_parser("plan", help="Dry run: write data/plan/ and data/plan_report.md").set_defaults(fn=cmd_plan)
    s = sub.add_parser("setup", help="Create missing custom fields, products and the Unassigned lead label")
    s.add_argument("--dry-run", action="store_true", help="Show what would be created; change nothing")
    s.set_defaults(fn=cmd_setup)
    ld = sub.add_parser("load", help="Load data/plan/ into Pipedrive (resumable)")
    ld.add_argument("--scope", choices=["closed", "open", "all"], required=True,
                    help="closed = archived leads + won/lost deals (history); open = everything else (cutover)")
    ld.add_argument("--limit", type=int, default=0, help="Stop after this many leads/deals/activities/notes (test batch)")
    ld.add_argument("--max-calls", type=int, default=0, help="Stop after this many API calls (protect the daily budget)")
    ld.add_argument("--kinds", help="Comma list to load only some kinds, e.g. leads,deals")
    ld.add_argument("--dry-run", action="store_true", help="Call nothing; print sample payloads and counts")
    ld.set_defaults(fn=cmd_load)
    rb = sub.add_parser("rollback", help="Delete everything `load` created and clear state/")
    rb.add_argument("--yes", action="store_true", help="Required: confirms you want to delete")
    rb.set_defaults(fn=cmd_load, dry_run=False, max_calls=0, scope="all", limit=0, kinds=None)
    vf = sub.add_parser("verify", help="Read loaded records back and compare with the plan (read only)")
    vf.add_argument("--sample", type=int, default=0, help="Check at most this many of each kind (0 = all)")
    vf.set_defaults(fn=cmd_verify)
    args = p.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
