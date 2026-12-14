"""Transform extracted Salesforce data into Pipedrive-shaped records.

Reads data/sf/*.csv, mapping.yaml and data/pd/*.json. Writes data/plan/<kind>.jsonl
(one record per line, each keyed by its Salesforce ID) and data/plan_report.md.
Touches no API. `load` consumes data/plan/ later.
"""
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

import yaml

csv.field_size_limit(sys.maxsize)


class Planner:
    def __init__(self, root: Path):
        self.root = root
        self.sf = root / "data" / "sf"
        self.pd = root / "data" / "pd"
        self.out = root / "data" / "plan"
        self.m = yaml.safe_load((root / "mapping.yaml").read_text())
        self.issues = defaultdict(Counter)   # category -> value -> count
        self.counts = Counter()
        self.records = defaultdict(list)     # kind -> list of dicts

    # ------------------------------------------------------------ helpers
    def rows(self, obj):
        with (self.sf / f"{obj}.csv").open(newline="") as fh:
            return list(csv.DictReader(fh))

    def rt_names(self, obj):
        desc = json.loads((self.sf / f"{obj}.describe.json").read_text())
        return {r["recordTypeId"]: r["name"] for r in desc.get("recordTypeInfos", [])}

    def pdj(self, name):
        return json.loads((self.pd / f"{name}.json").read_text())

    def issue(self, category, value):
        self.issues[category][value or "(blank)"] += 1

    @staticmethod
    def name_of(first, last):
        return " ".join(x for x in (first, last) if x).strip() or "(no name)"

    # ------------------------------------------------------------ reference data
    def load_reference(self):
        m = self.m
        # Pipedrive side
        pd_users = {u["email"].lower(): u for u in self.pdj("users") if u["active_flag"]}
        self.pd_user_emails = set(pd_users)
        self.pd_user_by_name = {u["name"].lower(): u["email"].lower() for u in pd_users.values()}
        self.pd_stages = {s["name"] for s in self.pdj("stages")}
        deal_fields = {f["key"]: f for f in self.pdj("dealFields")}
        self.pd_lost = {o["label"] for o in deal_fields["lost_reason"].get("options") or []}
        self.pd_channels = {o["label"] for o in deal_fields["channel"].get("options") or []}
        self.pd_deal_labels = {o["label"] for o in deal_fields["label"].get("options") or []}
        self.pd_lead_labels = {l["name"] for l in self.pdj("leadLabels")}
        self.pd_products = {p["name"] for p in self.pdj("products")}

        # Salesforce users -> Pipedrive email, or None if departed
        overrides = {k.lower(): v.lower() for k, v in (m["owners"].get("match_overrides") or {}).items()}
        self.sf_users = {}
        for u in self.rows("User"):
            email = (u.get("Email") or "").lower()
            name = (u.get("Name") or "").lower()
            target = overrides.get(name) or (email if email in self.pd_user_emails else None) \
                or self.pd_user_by_name.get(name)
            self.sf_users[u["Id"]] = {"name": u.get("Name", ""), "pd": target}
        self.successors = {k.lower(): v.lower() for k, v in (m["owners"].get("successors") or {}).items()}
        self.default_owner = m["owners"]["default"].lower()

    def owner(self, sf_user_id, is_open):
        """Pipedrive owner email for a Salesforce owner. Current reps keep their records; a departed
        rep's open records go to their successor (else default); their closed records go to default."""
        u = self.sf_users.get(sf_user_id)
        if u and u["pd"]:
            return u["pd"]
        name = (u or {}).get("name", sf_user_id)
        self.issue("Departed owners (records reassigned)", name)
        if is_open:
            return self.successors.get(name.lower(), self.default_owner)
        return self.default_owner

    def sf_owner_name(self, sf_user_id):
        return (self.sf_users.get(sf_user_id) or {}).get("name", "")

    def source(self, value):
        value = value or ""
        if value not in self.m["sources"]:
            self.issue("Unmapped lead sources", value)
            return None
        channel = self.m["sources"][value]
        if channel and channel not in self.pd_channels:
            self.issue("Source channels missing in Pipedrive", channel)
        return channel

    def test_label(self, owner_id, is_open, kind):
        t = self.m.get("test_records") or {}
        if (self.sf_users.get(owner_id) or {}).get("pd") not in (t.get("owners") or []):  # current users only
            return None
        available = self.pd_lead_labels if kind == "lead" else self.pd_deal_labels
        if t["label"] not in available:
            self.issue(f"{kind.title()} label missing in Pipedrive", t["label"])
            return None
        return t["label"]

    def label(self, grade, kind):
        if not grade:
            return None
        lbl = self.m["grade_labels"].get(grade)
        if lbl is None:
            self.issue("Unmapped grades", grade)
            return None
        available = self.pd_lead_labels if kind == "lead" else self.pd_deal_labels
        if lbl not in available:
            # Not blocking: the grade is kept in the record's migration note instead.
            self.issue(f"{kind.title()} grades kept in note (no matching label)", f"{grade} ({lbl})")
            return None
        return lbl

    def territory(self, raw, phones):
        """Clean territory text; split retired combined values by phone area code.
        Returns (territory, original value to keep in the note or None)."""
        raw = (raw or "").strip() or None
        split = (self.m.get("territory_split") or {}).get(raw)
        if not split:
            return raw, None
        for ph in phones:
            digits = "".join(ch for ch in (ph or "") if ch.isdigit())
            if len(digits) == 11 and digits.startswith("1"):
                digits = digits[1:]
            if len(digits) == 10 and digits[:3] in split:
                self.counts[f"territory split by area code: {raw} -> {split[digits[:3]]}"] += 1
                return split[digits[:3]], raw
        self.counts[f"territory split: {raw} -> blank (no matching area code)"] += 1
        return None, raw

    @staticmethod
    def coalesce(*vals):
        for v in vals:
            if v:
                return v
        return None

    def f(self, row, role):
        """Value of a configured Salesforce field (salesforce.fields.<role>); a list means first non-empty wins."""
        names = self.m["salesforce"]["fields"].get(role) or []
        return self.coalesce(*(row.get(n) for n in ([names] if isinstance(names, str) else names)))

    def configured_notes(self, row, kind):
        return [(label, row.get(field)) for label, field in (self.m["salesforce"].get(f"{kind}_note_fields") or {}).items()]

    # ------------------------------------------------------------ build
    def build(self):
        self.load_reference()
        m = self.m
        lead_rt = self.rt_names("Lead")
        acc_rt = self.rt_names("Account")

        leads = self.rows("Lead")
        accounts = [a for a in self.rows("Account") if acc_rt.get(a.get("RecordTypeId")) in m["salesforce"]["account_record_types"]]
        acc_by_id = {a["Id"]: a for a in accounts}
        acc_ids = set(acc_by_id)
        contacts = self.rows("Contact")
        opps = self.rows("Opportunity")
        opp_by_id = {o["Id"]: o for o in opps}

        # Converted lead -> its opportunity / account, for territory, source and license lookups
        lead_by_opp = {l["ConvertedOpportunityId"]: l for l in leads if l.get("ConvertedOpportunityId")}
        lead_by_acc = {l["ConvertedAccountId"]: l for l in leads if l.get("ConvertedAccountId")}

        # ---------------- persons (deduped by email)
        persons = {}          # person key -> record
        alias = {}            # any SF id (account, person contact, contact, lead) -> person key
        by_email = {}

        def add_person(sf_id, name, emails, phones, owner_id, is_open, extra):
            emails = [e.strip().lower() for e in emails if e]
            for e in emails:
                if e in by_email:
                    key = by_email[e]
                    alias[sf_id] = key
                    p = persons[key]
                    p["phones"] = list(dict.fromkeys(p["phones"] + [x for x in phones if x]))
                    for k, v in extra.items():
                        if v and not p.get(k):
                            p[k] = v
                    self.counts["persons merged by email"] += 1
                    return key
            key = sf_id
            persons[key] = {"sf_id": sf_id, "name": name, "emails": list(dict.fromkeys(emails)),
                            "phones": list(dict.fromkeys(x for x in phones if x)),
                            "owner": self.owner(owner_id, is_open), **{k: v for k, v in extra.items() if v}}
            alias[sf_id] = key
            for e in emails:
                by_email[e] = key
            return key

        open_opp_acc = {o["AccountId"] for o in opps if o.get("IsClosed") != "True"}
        for a in accounts:
            src_lead = lead_by_acc.get(a["Id"], {})
            key = add_person(
                a["Id"], self.name_of(a.get("FirstName"), a.get("LastName")) if a.get("IsPersonAccount") == "True" else a.get("Name"),
                [a.get("PersonEmail")], [a.get("Phone"), a.get("PersonMobilePhone")],
                a.get("OwnerId"), a["Id"] in open_opp_acc,
                {"license": self.coalesce(self.f(a, "license"), self.f(src_lead, "license")),
                 "note": a.get("Description")})
            if a.get("PersonContactId"):
                alias[a["PersonContactId"]] = key

        for c in contacts:
            if c.get("IsPersonAccount") == "True" or c.get("AccountId") not in acc_ids:
                continue
            add_person(c["Id"], self.name_of(c.get("FirstName"), c.get("LastName")),
                       [c.get("Email")], [c.get("Phone"), c.get("MobilePhone")],
                       c.get("OwnerId"), c.get("AccountId") in open_opp_acc, {"note": c.get("Description")})

        # Converted leads resolve to the person they converted into (some tasks still point at the lead)
        for l in leads:
            if l.get("IsConverted") == "True":
                key = alias.get(l.get("ConvertedAccountId")) or alias.get(l.get("ConvertedContactId"))
                if key:
                    alias[l["Id"]] = key

        # ---------------- leads
        archived_statuses = set(m["leads"]["archived_statuses"])
        cct_mode = m["leads"]["cold_call_targets"]
        lead_ids = set()
        for l in leads:
            rt = lead_rt.get(l.get("RecordTypeId"), "")
            if l.get("IsConverted") == "True":
                self.counts["leads skipped: converted (come across as person + deal)"] += 1
                continue
            if rt == "Cold Call Target":
                if cct_mode != "persons":
                    self.counts["leads skipped: Cold Call Target"] += 1
                    continue
            elif rt not in m["leads"]["record_types"]:
                self.counts[f"leads skipped: record type {rt or '(none)'}"] += 1
                continue
            cutoff = m["leads"].get("created_before")
            if cutoff and (l.get("CreatedDate") or "") >= cutoff:
                # Leads from after the new lead capture went live are already in Pipedrive.
                self.counts["leads skipped: created after the switch to Pipedrive lead capture"] += 1
                continue
            archived = l.get("Status") in archived_statuses
            is_open = not archived
            pkey = add_person(l["Id"], self.name_of(l.get("FirstName"), l.get("LastName")),
                              [l.get("Email")], [l.get("Phone"), l.get("MobilePhone")],
                              l.get("OwnerId"), is_open,
                              {"license": self.f(l, "license")})
            if rt == "Cold Call Target" and cct_mode == "persons":
                persons[pkey]["label"] = "Cold Call Target"
                self.counts["cold call targets as persons"] += 1
                continue
            country, state = self.f(l, "country"), self.f(l, "state")
            territory, orig_territory = self.territory(self.f(l, "territory"), [l.get("Phone"), l.get("MobilePhone")])
            note = self.note_block([
                ("Salesforce lead status", l.get("Status")),
                ("Original territory", orig_territory),
                *self.configured_notes(l, "lead"),
            ])
            self.records["leads"].append({
                "sf_id": l["Id"], "person": pkey,
                "title": self.name_of(l.get("FirstName"), l.get("LastName")) + (f" - {territory}" if territory else ""),
                "owner": self.owner(l.get("OwnerId"), is_open), "archived": archived,
                "label": self.test_label(l.get("OwnerId"), is_open, "lead") or self.label(self.f(l, "grade"), "lead"),
                "channel": self.source(l.get("LeadSource")), "channel_id": l.get("LeadSource") or None,
                "country": country, "state": state, "territory": territory,
                "sf_owner": self.sf_owner_name(l.get("OwnerId")), "add_time": l.get("CreatedDate"),
                "note": note,
            })
            lead_ids.add(l["Id"])
            self.counts["leads archived" if archived else "leads active"] += 1

        # ---------------- deals
        history = defaultdict(list)
        hpath = self.sf / "OpportunityHistory.csv"
        if hpath.exists():
            for h in self.rows("OpportunityHistory"):
                history[h["OpportunityId"]].append((h.get("CreatedDate", ""), h.get("StageName", "")))
        else:
            self.issue("Missing extracts", "OpportunityHistory (closed deals use fallback stage; rerun extract OpportunityHistory)")

        dm = m["deals"]
        for o in opps:
            stage_name = o.get("StageName")
            if stage_name == dm["won_stage"]:
                status = "won"
            elif stage_name == dm["lost_stage"]:
                status = "lost"
            else:
                status = "open"
            if status == "open":
                stage = dm["stages"].get(stage_name)
                if not stage:
                    self.issue("Unmapped stages", stage_name)
            else:
                prior = [s for _, s in sorted(history.get(o["Id"], [])) if s in dm["stages"]]
                stage = dm["stages"][prior[-1]] if prior else dm["closed_fallback_stage"]
                if not prior:
                    self.counts["closed deals using fallback stage"] += 1
            if stage and stage not in self.pd_stages:
                self.issue("Stages missing in Pipedrive", stage)

            lost_reason, sf_lost = None, self.f(o, "lost_reason")
            if status == "lost" and sf_lost:
                if sf_lost not in dm["lost_reasons"]:
                    self.issue("Unmapped lost reasons", sf_lost)
                else:
                    lost_reason = dm["lost_reasons"][sf_lost]
                    if lost_reason and lost_reason not in self.pd_lost:
                        self.issue("Lost reasons missing in Pipedrive", lost_reason)

            pkey = alias.get(o.get("AccountId")) or alias.get(o.get("ContactId"))
            if not pkey:
                self.issue("Deals with no person (loaded without one)", o.get("AccountId") or "(no account)")
            src_lead = lead_by_opp.get(o["Id"], {})
            acc_row = acc_by_id.get(o.get("AccountId"), {})
            country = self.coalesce(self.f(acc_row, "country"), self.f(src_lead, "country"),
                                    (dm.get("country_by_currency") or {}).get(o.get("CurrencyIsoCode")))
            state = self.coalesce(self.f(acc_row, "state"), self.f(src_lead, "state"))
            territory, orig_territory = self.territory(
                self.f(src_lead, "territory"), (persons.get(pkey) or {}).get("phones", []) + [self.f(o, "opportunity_phone")])
            is_open = status == "open"
            product = None
            attach = m["products"]["attach_to"]
            if attach == "all" or (attach == "open" and is_open):
                product = m["products"]["by_country"].get(country)
                if product and product not in self.pd_products:
                    self.issue("Products missing in Pipedrive", product)
            note = self.note_block([
                ("Salesforce lost reason", sf_lost if status == "lost" and sf_lost and not lost_reason else None),
                ("Salesforce grade", self.f(o, "grade")),
                ("Original territory", orig_territory),
                *self.configured_notes(o, "deal"),
            ])
            close_time = (o.get("CloseDate") or "")[:10] or None
            self.records["deals"].append({
                "sf_id": o["Id"], "person": pkey, "title": o.get("Name"),
                "value": o.get("Amount") or None, "currency": o.get("CurrencyIsoCode"),
                "stage": stage, "status": status,
                "won_time": close_time if status == "won" else None,
                "lost_time": close_time if status == "lost" else None,
                "expected_close_date": close_time, "add_time": o.get("CreatedDate"),
                "lost_reason": lost_reason, "owner": self.owner(o.get("OwnerId"), is_open),
                "label": self.test_label(o.get("OwnerId"), is_open, "deal") or self.label(self.f(o, "grade"), "deal"),
                "channel": self.source(self.coalesce(o.get("LeadSource"), src_lead.get("LeadSource"))),
                "channel_id": self.coalesce(o.get("LeadSource"), src_lead.get("LeadSource")),
                "country": country, "state": state, "territory": territory,
                "sf_owner": self.sf_owner_name(o.get("OwnerId")), "product": product, "note": note,
            })
            self.counts[f"deals {status}"] += 1

        # extra people on deals (business partners)
        for r in self.rows("OpportunityContactRole"):
            pk = alias.get(r.get("ContactId"))
            if pk and r.get("OpportunityId") in opp_by_id and pk != alias.get(opp_by_id[r["OpportunityId"]].get("AccountId")):
                self.records["participants"].append({"sf_id": r["Id"], "deal": r["OpportunityId"], "person": pk})

        # ---------------- activities
        am = m["activities"]
        skip_sub = set(am["skip_subtypes"])
        deal_ids = set(opp_by_id)
        open_status = {"Not Started", "In Progress", "Waiting on someone else", "Deferred"}

        def link(who, what):
            d = {"deal": what if what in deal_ids else None,
                 "lead": who if who in lead_ids else None,
                 "person": alias.get(who) or alias.get(what)}
            return d if any(d.values()) else None

        for t in self.rows("Task"):
            if t.get("TaskSubtype") in skip_sub:
                self.counts["tasks skipped: email"] += 1
                continue
            lk = link(t.get("WhoId"), t.get("WhatId"))
            if not lk:
                self.counts["tasks skipped: not linked to a sales record"] += 1
                continue
            sf_type = t.get("Type") or ""
            kind = "call" if t.get("TaskSubtype") == "Call" or sf_type in am["call_types"] else \
                "meeting" if sf_type in am["meeting_types"] else "task"
            subject = t.get("Subject") or sf_type or "Task"
            if sf_type and sf_type.lower() not in subject.lower():
                subject = f"{sf_type}: {subject}"
            done = t.get("Status") not in open_status
            self.records["activities"].append({
                "sf_id": t["Id"], **lk, "type": kind, "subject": subject[:255],
                "due_date": (t.get("ActivityDate") or t.get("CreatedDate") or "")[:10],
                "done": done, "marked_as_done_time": t.get("CompletedDateTime") or None,
                "owner": self.owner(t.get("OwnerId"), not done), "note": t.get("Description") or None,
                "sf_owner": self.sf_owner_name(t.get("OwnerId")),
            })
            self.counts[f"activities from tasks ({kind})"] += 1

        for e in self.rows("Event"):
            lk = link(e.get("WhoId"), e.get("WhatId"))
            if not lk:
                self.counts["events skipped: not linked to a sales record"] += 1
                continue
            start = e.get("StartDateTime") or ""
            self.records["activities"].append({
                "sf_id": e["Id"], **lk, "type": "meeting", "subject": (e.get("Subject") or "Meeting")[:255],
                "due_date": start[:10], "due_time": start[11:16] or None,
                "duration_minutes": e.get("DurationInMinutes") or None, "done": True,
                "location": e.get("Location") or None,
                "owner": self.owner(e.get("OwnerId"), False), "note": e.get("Description") or None,
                "sf_owner": self.sf_owner_name(e.get("OwnerId")),
            })
            self.counts["activities from events (meeting)"] += 1

        # ---------------- notes
        for n in self.rows("Note"):
            pid = n.get("ParentId")
            target = {"deal": pid} if pid in deal_ids else {"lead": pid} if pid in lead_ids else \
                {"person": alias[pid]} if pid in alias else None
            if not target:
                self.counts["notes skipped: not linked to a sales record"] += 1
                continue
            self.records["notes"].append({"sf_id": n["Id"], **target,
                                          "content": f"{n.get('Title', '')}\n\n{n.get('Body', '')}".strip(),
                                          "add_time": n.get("CreatedDate")})
            self.counts["notes"] += 1

        self.records["persons"] = list(persons.values())
        self.counts["persons"] = len(persons)

    @staticmethod
    def note_block(pairs):
        lines = [f"{k}: {v.strip()}" for k, v in pairs if v and str(v).strip()]
        return ("Migrated from Salesforce\n\n" + "\n".join(lines)) if lines else None

    # ------------------------------------------------------------ output
    def write(self):
        self.out.mkdir(parents=True, exist_ok=True)
        for kind, recs in self.records.items():
            with (self.out / f"{kind}.jsonl").open("w") as fh:
                for r in recs:
                    fh.write(json.dumps(r) + "\n")

        # Rough API cost: ~10 tokens per create; deals with a note/product/label cost extra calls.
        creates = sum(len(v) for v in self.records.values())
        creates += sum(1 for k in ("persons", "leads", "deals") for r in self.records[k] if r.get("note"))
        creates += sum(1 for r in self.records["deals"] if r.get("product"))
        hist = sum(1 for r in self.records["leads"] if r["archived"]) + sum(1 for r in self.records["deals"] if r["status"] != "open")

        lines = ["# Migration plan report", "",
                 "Generated by `sf2pd.py plan`. Nothing has been written to Pipedrive.", "",
                 "## Records to create", "", "| What | Count |", "|---|---|"]
        lines += [f"| {k} | {v:,} |" for k, v in sorted(self.counts.items())]
        lines += ["", f"Estimated API calls: about {creates:,} (roughly {creates * 10:,} tokens at ~10 per call). "
                  f"Closed history (archived leads + closed deals): {hist:,} records plus their activities.", ""]
        blocking = {k: v for k, v in self.issues.items() if "missing" in k.lower() or "unmapped" in k.lower()}
        lines += ["## Must fix before load", ""]
        if not blocking:
            lines += ["Nothing. Every value maps to something that exists in Pipedrive.", ""]
        for cat, c in blocking.items():
            lines += [f"**{cat}**", ""] + [f"- {k}: {v:,}" for k, v in c.most_common()] + [""]
        lines += ["## For information", ""]
        for cat, c in self.issues.items():
            if cat in blocking:
                continue
            lines += [f"**{cat}**", ""] + [f"- {k}: {v:,}" for k, v in c.most_common(40)] + [""]
        (self.root / "data" / "plan_report.md").write_text("\n".join(lines))
        return blocking


def run(root: Path):
    p = Planner(root)
    p.build()
    blocking = p.write()
    print(f"Wrote data/plan/*.jsonl and data/plan_report.md")
    for k, v in sorted(p.counts.items()):
        print(f"  {k:<60} {v:>7,}")
    if blocking:
        print("\nMUST FIX before load:")
        for cat, c in blocking.items():
            print(f"  {cat}: " + ", ".join(f"{k} ({v})" for k, v in c.most_common(10)))
    return 1 if blocking else 0
