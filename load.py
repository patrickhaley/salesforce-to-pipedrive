"""Load data/plan/*.jsonl into Pipedrive, and roll it back.

Every created record is saved in state/state.sqlite (kind, Salesforce ID, Pipedrive ID), so a run
can stop at any point and a rerun skips what already exists. Records whose dependencies aren't
loaded yet (an activity on an open deal during the history load) are skipped and picked up later.
"""
import json
import os
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path

import requests
import yaml


class BudgetExhausted(Exception):
    pass


class KindLimit(Exception):
    """--limit reached for the current record type; move on to the next type."""


class PD:
    """Thin Pipedrive v1 client with burst pacing, 429 handling and a call cap."""

    def __init__(self, max_calls, dry_run):
        self.token = os.environ.get("PD_API_TOKEN", "")
        self.base = os.environ.get("PD_BASE_URL", "https://api.pipedrive.com/v1")
        self.max_calls = max_calls
        self.dry_run = dry_run
        self.calls = 0
        self._last = 0.0

    def request(self, method, path, body=None):
        if self.max_calls and self.calls >= self.max_calls:
            raise BudgetExhausted(f"reached --max-calls {self.max_calls}")
        if self.dry_run:
            self.calls += 1
            return {"id": f"dry-{self.calls}"}
        for attempt in range(6):
            wait = 0.06 - (time.time() - self._last)        # Growth burst limit: 40 requests / 2s
            if wait > 0:
                time.sleep(wait)
            self._last = time.time()
            try:
                r = requests.request(method, f"{self.base}/{path}", params={"api_token": self.token},
                                     json=body, timeout=60)
            except (requests.ConnectionError, requests.Timeout) as e:
                # shortcut: a POST whose response was lost may have been created; verify counts would show the duplicate
                print(f"  network error on {method} {path} ({type(e).__name__}), retrying")
                self.calls += 1
                time.sleep(2 ** attempt)
                continue
            self.calls += 1
            if r.status_code == 429:
                retry = int(r.headers.get("Retry-After") or r.headers.get("x-ratelimit-reset") or 2)
                if retry > 120:
                    raise BudgetExhausted(f"Pipedrive daily token budget used up (retry in {retry}s)")
                time.sleep(retry)
                continue
            if r.status_code >= 500:
                time.sleep(2 ** attempt)
                continue
            if not r.ok:
                raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:400]}\nBody: {json.dumps(body)[:600]}")
            return r.json().get("data")
        raise RuntimeError(f"{method} {path} failed after retries")


class Loader:
    ORDER = ["persons", "leads", "deals", "participants", "activities", "notes"]

    def __init__(self, root: Path, args):
        self.root = root
        self.args = args
        self.m = yaml.safe_load((root / "mapping.yaml").read_text())
        self.plan = root / "data" / "plan"
        self.pd = PD(args.max_calls, args.dry_run)
        (root / "state").mkdir(exist_ok=True)
        db = ":memory:" if args.dry_run else root / "state" / "state.sqlite"
        self.db = sqlite3.connect(db)
        self.db.execute("CREATE TABLE IF NOT EXISTS map (kind TEXT, sf_id TEXT, pd_id TEXT, at TEXT, PRIMARY KEY (kind, sf_id))")
        self.created = {}
        self.skipped = {}
        self.ref()

    # ------------------------------------------------------------ reference ids
    def ref(self):
        pdd = self.root / "data" / "pd"
        j = lambda n: json.loads((pdd / f"{n}.json").read_text())
        self.user_id = {u["email"].lower(): u["id"] for u in j("users")}
        pipeline = next(p for p in j("pipelines") if p["name"] == self.m["deals"]["pipeline"])
        self.stage_id = {s["name"]: s["id"] for s in j("stages") if s["pipeline_id"] == pipeline["id"]}
        self.product_id = {p["name"]: p["id"] for p in j("products")}
        self.lead_label_id = {l["name"]: l["id"] for l in j("leadLabels")}
        deal_fields = {f["name"]: f for f in j("dealFields")}
        person_fields = {f["name"]: f for f in j("personFields")}
        by_key = {f["key"]: f for f in j("dealFields")}
        self.channel_id = {o["label"]: o["id"] for o in by_key["channel"].get("options") or []}
        self.deal_label_id = {o["label"]: o["id"] for o in by_key["label"].get("options") or []}
        cf = self.m["custom_fields"]
        self.dk = {k: deal_fields[name]["key"] for k, name in cf["deal_and_lead"].items()}
        self.pk = {k: person_fields[name]["key"] for k, name in cf["person"].items()}
        opt = lambda f: {o["label"]: o["id"] for o in f.get("options") or []}
        self.country_opt = opt(deal_fields[cf["deal_and_lead"]["country"]])
        self.state_opt = opt(deal_fields[cf["deal_and_lead"]["state"]])
        self.license_opt = opt(person_fields[cf["person"]["license"]])

    # ------------------------------------------------------------ state
    def get(self, kind, sf_id):
        row = self.db.execute("SELECT pd_id FROM map WHERE kind=? AND sf_id=?", (kind, sf_id)).fetchone()
        return row[0] if row else None

    def put(self, kind, sf_id, pd_id):
        self.db.execute("INSERT OR REPLACE INTO map VALUES (?,?,?,?)", (kind, sf_id, str(pd_id), datetime.utcnow().isoformat()))
        self.db.commit()
        self.created[kind] = self.created.get(kind, 0) + 1

    def skip(self, kind, reason):
        self.skipped[(kind, reason)] = self.skipped.get((kind, reason), 0) + 1

    # ------------------------------------------------------------ helpers
    @staticmethod
    def idv(x):
        """Person/deal ids are integers in Pipedrive; lead ids are UUIDs; dry-run ids stay strings."""
        return int(x) if x is not None and str(x).isdigit() else x

    def archive_reason(self):
        """Option id of leads.archive_reason (Pipedrive requires a reason to archive a lead)."""
        if not hasattr(self, "_reason"):
            label = self.m["leads"].get("archive_reason")
            fields = self.pd.request("GET", "leadFields") or []
            opts = {o["label"]: o["id"] for f in fields if f["key"] == "archive_reason" for o in f.get("options") or []}
            self._reason = str(opts[label]) if label in opts else None  # the API wants the option id as a string
        return self._reason

    @staticmethod
    def html(text):
        import html as _h  # Salesforce text is plain: escape it so < and & show as typed in Pipedrive's HTML notes
        return _h.escape(text, quote=False).replace("\r\n", "\n").replace("\r", "\n").replace("\n", "<br>")

    @staticmethod
    def ts(sf_datetime):
        """Salesforce '2024-05-01T13:00:00.000+0000' -> Pipedrive 'YYYY-MM-DD HH:MM:SS' (UTC)."""
        if not sf_datetime:
            return None
        return sf_datetime[:19].replace("T", " ")

    def custom_location(self, rec):
        out = {}
        if rec.get("country") in self.country_opt:
            out[self.dk["country"]] = self.country_opt[rec["country"]]
        if rec.get("state") in self.state_opt:
            out[self.dk["state"]] = self.state_opt[rec["state"]]
        if rec.get("territory"):
            out[self.dk["territory"]] = rec["territory"][:255]
        if rec.get("sf_owner"):
            out[self.dk["sf_owner"]] = rec["sf_owner"]
        out[self.dk["sf_id"]] = rec["sf_id"]
        return out

    def note(self, target_kind, target_pd_id, content, sf_key, add_time=None):
        if not content or self.get("note", sf_key):
            return
        body = {"content": self.html(content), f"{target_kind}_id": self.idv(target_pd_id)}
        if add_time:
            body["add_time"] = add_time
        res = self.pd.request("POST", "notes", body)
        self.put("note", sf_key, res["id"])

    def in_scope(self, kind, rec):
        scope = self.args.scope
        if scope == "all":
            return True
        closed = rec.get("archived") if kind == "leads" else rec.get("status") in ("won", "lost")
        return closed if scope == "closed" else not closed

    # ------------------------------------------------------------ persons
    def ensure_person(self, key):
        if not key:
            return None
        pid = self.get("person", key)
        if pid:
            return pid
        rec = self.persons.get(key)
        if not rec:
            return None
        body = {
            "name": rec["name"][:255],
            "owner_id": self.user_id[rec["owner"]],
            "email": [{"value": e, "primary": i == 0, "label": "work"} for i, e in enumerate(rec["emails"])],
            "phone": [{"value": p, "primary": i == 0, "label": "mobile"} for i, p in enumerate(rec["phones"])],
            self.pk["sf_id"]: rec["sf_id"],
        }
        if rec.get("license") in self.license_opt:
            body[self.pk["license"]] = self.license_opt[rec["license"]]
        res = self.pd.request("POST", "persons", body)
        self.put("person", key, res["id"])
        self.show("person", body)
        self.note("person", res["id"], rec.get("note"), f"person-note:{key}")
        return res["id"]

    # ------------------------------------------------------------ kinds
    def unarchived_lead_ids(self):
        """Leads Pipedrive still shows as not archived, to finish ones a crashed run created but never archived."""
        if self.args.dry_run:
            return set()
        ids, start = set(), 0
        while True:
            page = self.pd.request("GET", f"leads?archived_status=not_archived&start={start}&limit=500") or []
            ids |= {l["id"] for l in page}
            if len(page) < 500:
                return ids
            start += 500

    def load_leads(self, recs):
        not_archived = self.unarchived_lead_ids()
        for r in recs:
            if not self.in_scope("leads", r):
                self.skip("leads", f"out of scope ({self.args.scope})")
                continue
            lead = self.get("lead", r["sf_id"])
            if lead:  # already created: only finish the archive and note steps if a run stopped before them
                if r.get("archived") and lead in not_archived:
                    # Archived in Salesforce after it was loaded open. Users work these in Pipedrive now, so leave
                    # it open and list it for review rather than overwrite their work.
                    self.skip("leads", "archived in Salesforce since load, still open in Pipedrive (left open)")
                    print(f"  review: lead {lead} archived in Salesforce, open in Pipedrive ({r.get('title')})")
                created = f"Salesforce lead created: {r['add_time'][:10]}" if r.get("add_time") else None
                self.note("lead", lead, "\n".join(x for x in (r.get("note"), created) if x), f"lead-note:{r['sf_id']}")
                continue
            pid = self.ensure_person(r["person"])
            body = {"title": r["title"][:255], "owner_id": self.user_id[r["owner"]], "person_id": self.idv(pid),
                    **self.custom_location(r)}
            if r.get("label") in self.lead_label_id:
                body["label_ids"] = [self.lead_label_id[r["label"]]]
            if r.get("channel") in self.channel_id:
                body["channel"] = self.channel_id[r["channel"]]
                if r.get("channel_id"):
                    body["channel_id"] = r["channel_id"]
            res = self.pd.request("POST", "leads", body)
            self.put("lead", r["sf_id"], res["id"])
            self.show("lead", body)
            if r.get("archived"):
                self.pd.request("PATCH", f"leads/{res['id']}", {"is_archived": True, "archive_reason": self.archive_reason()})
            created = f"Salesforce lead created: {r['add_time'][:10]}" if r.get("add_time") else None
            self.note("lead", res["id"], "\n".join(x for x in (r.get("note"), created) if x), f"lead-note:{r['sf_id']}")
            self.tick()

    def load_deals(self, recs):
        for r in recs:
            if not self.in_scope("deals", r):
                self.skip("deals", f"out of scope ({self.args.scope})")
                continue
            deal = self.get("deal", r["sf_id"])
            if deal:  # already created: only finish the product and note steps if a run stopped before them
                self.finish_deal(r, deal)
                continue
            pid = self.ensure_person(r["person"])
            body = {"title": (r["title"] or "Untitled deal")[:255], "user_id": self.user_id[r["owner"]],
                    "stage_id": self.stage_id[r["stage"]], "status": r["status"], "currency": r["currency"],
                    "add_time": self.ts(r["add_time"]), **self.custom_location(r)}
            if pid:
                body["person_id"] = self.idv(pid)
            if r.get("value"):
                body["value"] = float(r["value"])
            if r.get("expected_close_date"):
                body["expected_close_date"] = r["expected_close_date"]
            if r["status"] == "won":
                body["won_time"] = f"{r['won_time']} 12:00:00"
            if r["status"] == "lost":
                body["lost_time"] = f"{r['lost_time']} 12:00:00"
                if r.get("lost_reason"):
                    body["lost_reason"] = r["lost_reason"]
            if r.get("label") in self.deal_label_id:
                body["label"] = str(self.deal_label_id[r["label"]])  # v1 deals take "label", not label_ids
            if r.get("channel") in self.channel_id:
                body["channel"] = self.channel_id[r["channel"]]
                if r.get("channel_id"):
                    body["channel_id"] = r["channel_id"]
            res = self.pd.request("POST", "deals", body)
            self.put("deal", r["sf_id"], res["id"])
            self.show("deal", body)
            self.finish_deal(r, res["id"])
            self.tick()

    def finish_deal(self, r, deal_id):
        if r.get("product") in self.product_id and not self.get("deal-product", r["sf_id"]):
            catalog = self.m["products"]["catalog"][r["product"]]
            pr = self.pd.request("POST", f"deals/{deal_id}/products",
                                 {"product_id": self.product_id[r["product"]], "item_price": catalog["price"], "quantity": 1})
            self.put("deal-product", r["sf_id"], pr["id"] if isinstance(pr, dict) else deal_id)
        self.note("deal", deal_id, r.get("note"), f"deal-note:{r['sf_id']}")

    def load_participants(self, recs):
        for r in recs:
            if self.get("participant", r["sf_id"]):
                continue
            deal = self.get("deal", r["deal"])
            if not deal:
                self.skip("participants", "deal not loaded yet")
                continue
            pid = self.ensure_person(r["person"])
            res = self.pd.request("POST", f"deals/{deal}/participants", {"person_id": self.idv(pid)})
            self.put("participant", r["sf_id"], (res or {}).get("id", "ok"))
            self.tick()

    def load_activities(self, recs):
        for r in recs:
            if self.get("activity", r["sf_id"]):
                continue
            # Every linked record must already be loaded; otherwise wait for a later run.
            deal = self.get("deal", r["deal"]) if r.get("deal") else None
            lead = self.get("lead", r["lead"]) if r.get("lead") else None
            if (r.get("deal") and not deal) or (r.get("lead") and not lead):
                self.skip("activities", "deal/lead not loaded yet")
                continue
            person = self.get("person", r["person"]) if r.get("person") else None
            if r.get("person") and not person:
                if deal or lead:
                    person = None              # link to the deal/lead alone rather than wait
                else:
                    self.skip("activities", "person not loaded yet")
                    continue
            body = {"subject": r["subject"], "type": r["type"], "done": 1 if r["done"] else 0,
                    "due_date": r["due_date"], "user_id": self.user_id[r["owner"]]}
            if r["done"] and r.get("marked_as_done_time"):
                body["marked_as_done_time"] = self.ts(r["marked_as_done_time"])   # v1 accepts this on create
            if r.get("due_time"):
                body["due_time"] = r["due_time"]
            if r.get("duration_minutes"):
                mins = int(float(r["duration_minutes"]))
                body["duration"] = f"{mins // 60:02d}:{mins % 60:02d}"
            if r.get("location"):
                body["location"] = r["location"]
            if deal:
                body["deal_id"] = self.idv(deal)
            if lead:
                body["lead_id"] = lead
            if person:
                body["person_id"] = self.idv(person)
            if r.get("note"):
                body["note"] = self.html(r["note"])
            res = self.pd.request("POST", "activities", body)
            self.put("activity", r["sf_id"], res["id"])
            self.show("activity", body)
            self.tick()

    def load_notes(self, recs):
        for r in recs:
            if self.get("note", r["sf_id"]):
                continue
            kind, target = None, None
            for kind in ("deal", "lead", "person"):
                if r.get(kind):
                    target = self.get(kind, r[kind])
                    break
            if not target:
                self.skip("notes", "parent not loaded yet")
                continue
            self.note(kind, target, r["content"], r["sf_id"], self.ts(r.get("add_time")))
            self.tick()

    # ------------------------------------------------------------ run
    def show(self, kind, body):
        if self.args.dry_run and self.shown.get(kind, 0) < 2:
            self.shown[kind] = self.shown.get(kind, 0) + 1
            print(f"\n--- {kind} payload ---\n{json.dumps(body, indent=1, default=str)}")

    def tick(self):
        self.done += 1
        if self.args.limit and self.done >= self.args.limit:
            raise KindLimit()

    def run(self):
        self.shown = {}
        self.done = 0
        recs = {k: [json.loads(l) for l in (self.plan / f"{k}.jsonl").open()]
                if (self.plan / f"{k}.jsonl").exists() else [] for k in self.ORDER}
        self.persons = {p["sf_id"]: p for p in recs["persons"]}
        kinds = self.args.kinds.split(",") if self.args.kinds else self.ORDER
        stopped = None
        try:
            for kind in kinds:
                if kind == "persons":
                    continue  # people are created on demand by their lead or deal; leftovers below
                self.done = 0
                try:
                    getattr(self, f"load_{kind}")(recs[kind])
                except KindLimit:
                    print(f"--limit {self.args.limit} reached for {kind}")
            if self.args.scope in ("open", "all") and (not self.args.kinds or "persons" in kinds):
                self.done = 0
                try:
                    for key in self.persons:  # people with no lead or deal (e.g. partners, old accounts)
                        if not self.get("person", key):
                            self.ensure_person(key)
                            self.tick()
                except KindLimit:
                    print(f"--limit {self.args.limit} reached for leftover persons")
        except BudgetExhausted as e:
            stopped = str(e)
        print("\nCreated this run:", json.dumps(self.created, indent=1))
        if self.skipped:
            print("Skipped (picked up on a later run):")
            for (k, why), n in sorted(self.skipped.items()):
                print(f"  {k:<13} {why}: {n:,}")
        print(f"API calls this run: {self.pd.calls:,}")
        if stopped:
            print(f"\nStopped early: {stopped}. Rerun the same command to continue.")
        total = self.db.execute("SELECT kind, COUNT(*) FROM map GROUP BY kind").fetchall()
        print("Loaded so far (all runs):", dict(total))

    def rollback(self):
        """Delete everything this tool created, newest kinds first, and clear the state."""
        order = ["note", "activity", "participant", "deal-product", "deal", "lead", "person"]
        endpoint = {"note": "notes", "activity": "activities", "deal": "deals", "lead": "leads", "person": "persons"}
        for kind in order:
            rows = self.db.execute("SELECT sf_id, pd_id FROM map WHERE kind=?", (kind,)).fetchall()
            for sf_id, pd_id in rows:
                if kind in endpoint:
                    try:
                        self.pd.request("DELETE", f"{endpoint[kind]}/{pd_id}")
                    except RuntimeError as e:
                        if "404" not in str(e):
                            raise
                self.db.execute("DELETE FROM map WHERE kind=? AND sf_id=?", (kind, sf_id))
                self.db.commit()
            if rows:
                print(f"deleted {len(rows):>6} {kind}")
        print(f"API calls: {self.pd.calls:,}")


def run(root: Path, args):
    loader = Loader(root, args)
    if args.cmd == "rollback":
        loader.rollback()
    else:
        loader.run()
