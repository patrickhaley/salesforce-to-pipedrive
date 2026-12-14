"""Migrate Salesforce Enhanced Notes (ContentNote) onto the matching Pipedrive deal, lead or person.

The main extract only covers the classic Note object. Enhanced Notes are documents linked to records
through ContentDocumentLink, so they are read live from Salesforce here. Each note goes on one target:
deal > lead > person, so a note linked to an opportunity and its account lands once.
Idempotent: state key "enote:<ContentDocumentId>". Usage: python notes.py [--dry-run]
"""
import csv, re, sqlite3, sys
from collections import Counter
from datetime import datetime

import sf2pd
from load import PD

DRY = "--dry-run" in sys.argv
csv.field_size_limit(sys.maxsize)
rows = lambda obj: list(csv.DictReader(open(f"data/sf/{obj}.csv")))
db = sqlite3.connect("state/state.sqlite")
state = {(k, s): p for k, s, p in db.execute("SELECT kind, sf_id, pd_id FROM map")}
users = {u["Id"]: u["Name"] for u in rows("User")}
leads = {l["Id"]: l for l in rows("Lead")}
opp_acc = {}
for o in rows("Opportunity"):
    opp_acc.setdefault(o.get("AccountId"), o["Id"])


def target(entity):
    """Salesforce record id -> (pipedrive kind, id) or None."""
    if state.get(("deal", entity)): return ("deal", state[("deal", entity)])
    if state.get(("lead", entity)): return ("lead", state[("lead", entity)])
    if state.get(("person", entity)): return ("person", state[("person", entity)])
    l = leads.get(entity)
    if l and l.get("IsConverted") == "True":  # converted leads came across as person + deal
        return target(l.get("ConvertedOpportunityId")) or target(l.get("ConvertedAccountId")) or target(l.get("ConvertedContactId"))
    if entity in opp_acc:  # account merged into another person: use its deal
        return target(opp_acc[entity])


sf = sf2pd.sf_client()
ids = [r["Id"] for obj in ("Opportunity", "Lead", "Account", "Contact") for r in rows(obj)]
links = {}  # ContentDocumentId -> best target
rank = {"deal": 0, "lead": 1, "person": 2}
counts = Counter()
for i in range(0, len(ids), 200):
    q = ",".join(f"'{x}'" for x in ids[i:i + 200])
    for r in sf.query_all(f"SELECT LinkedEntityId, ContentDocumentId FROM ContentDocumentLink WHERE LinkedEntityId IN ({q}) "
                          f"AND ContentDocument.FileType = 'SNOTE'")["records"]:
        t = target(r["LinkedEntityId"])
        if not t:
            counts["link to a record not in Pipedrive (cold call target, test or out of scope)"] += 1
            continue
        cur = links.get(r["ContentDocumentId"])
        if not cur or rank[t[0]] < rank[cur[0]]:
            links[r["ContentDocumentId"]] = t
print(f"notes with a Pipedrive target: {len(links)}  by kind: {Counter(k for k, _ in links.values())}  {dict(counts)}")

pd = PD(0, DRY)
docs = list(links)
done = 0
for i in range(0, len(docs), 200):
    q = ",".join(f"'{x}'" for x in docs[i:i + 200])
    for v in sf.query_all(f"SELECT Id, ContentDocumentId, Title, CreatedDate, CreatedById FROM ContentVersion "
                          f"WHERE IsLatest = true AND ContentDocumentId IN ({q})")["records"]:
        key = f"enote:{v['ContentDocumentId']}"
        if state.get(("note", key)):
            continue
        body = sf.session.get(f"{sf.base_url}sobjects/ContentVersion/{v['Id']}/VersionData", headers=sf.headers).text.strip()
        if not body and not v["Title"]:
            continue
        kind, pd_id = links[v["ContentDocumentId"]]
        created = v["CreatedDate"][:16].replace("T", " ")
        head = f"<b>{v['Title'] or 'Untitled Note'}</b><br><i>Salesforce note by {users.get(v['CreatedById'], 'unknown')}, {created} UTC</i><br><br>"
        content = head + body
        if len(content.encode()) > 95_000:  # Pipedrive caps a note at 100 kB: drop inline styling, then cut with a marker
            content = re.sub(r'\s(style|class)="[^"]*"', "", content)
            content = re.sub(r"</?span[^>]*>", "", content)
            if len(content.encode()) > 95_000:
                content = content.encode()[:94_000].decode(errors="ignore") + "<br><br><i>[Note shortened: the full text is in the Salesforce export]</i>"
                counts["shortened"] += 1
        res = pd.request("POST", "notes", {"content": content, f"{kind}_id": int(pd_id) if str(pd_id).isdigit() else pd_id,
                                          "add_time": v["CreatedDate"][:19].replace("T", " ")})
        if not DRY:
            db.execute("INSERT OR REPLACE INTO map VALUES (?,?,?,?)", ("note", key, str(res["id"]), datetime.utcnow().isoformat()))
            db.commit()
        done += 1
        if done % 250 == 0: print("notes created", done, flush=True)
print(f"created {done} notes, Pipedrive calls {pd.calls}", dict(counts))
