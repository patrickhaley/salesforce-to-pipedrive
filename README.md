# sf2pd

Migrates sales CRM data (leads, accounts, contacts, opportunities, tasks, events and notes) from Salesforce into Pipedrive. It is a resumable, create-only loader with a dry-run plan step, a read-back verifier and a rollback.

## How it works

1. **extract**: every field of the in-scope Salesforce objects goes to `data/sf/*.csv`.
2. **profile**: writes fill rates and distinct picklist values to `data/profile.md`, which you use to fill in `mapping.yaml`.
3. **pd-snapshot**: copies Pipedrive configuration (users, stages, fields, labels, products) to `data/pd/`.
4. **plan**: an offline step that turns the CSVs into Pipedrive-shaped records (`data/plan/*.jsonl`) and writes `data/plan_report.md`, which lists every unmapped or missing value and estimates the API calls.
5. **setup**: creates the custom fields, products and lead label the plan needs. It only adds.
6. **load**: creates the records in Pipedrive. `state/state.sqlite` maps each Salesforce ID to the record created for it, so a run can stop anywhere and a rerun creates only what is missing.
7. **verify**: reads a sample of the loaded records back and compares them with the plan.

People are deduplicated by email across accounts, contacts and leads. Records owned by departed reps are reassigned through `owners.successors` or `owners.default`. Closed deals are placed in the last open stage found in their history. Salesforce values with no Pipedrive field are kept in a "Migrated from Salesforce" note.

## Setup

1. `cp .env.example .env` and fill in the Salesforce and Pipedrive credentials.
2. Install [uv](https://docs.astral.sh/uv/). Dependencies are declared inside `sf2pd.py` and installed on first run.
3. Run `extract` and `profile`, then edit `mapping.yaml` for your org. Every value in it is an example. Salesforce custom field API names go under `salesforce.fields`.

## Commands

| Command | Writes to | Touches Pipedrive? |
|---|---|---|
| `uv run sf2pd.py extract` | `data/sf/*.csv` | No |
| `uv run sf2pd.py profile` | `data/profile.md` | No |
| `uv run sf2pd.py pd-snapshot` | `data/pd/*.json` | Read only |
| `uv run sf2pd.py plan` | `data/plan/`, `data/plan_report.md` | No |
| `uv run sf2pd.py setup [--dry-run]` | | Yes (creates fields, products, label) |
| `uv run sf2pd.py load --scope closed\|open\|all [--limit N] [--max-calls N] [--dry-run]` | `state/state.sqlite` | Yes (creates only) |
| `uv run sf2pd.py verify [--sample N]` | `data/verify_report.md` | Read only |
| `uv run sf2pd.py rollback --yes` | `state/state.sqlite` | Yes (deletes what `load` created) |
| `uv run --with requests --with pyyaml --with python-dotenv --with simple-salesforce python notes.py [--dry-run]` | `state/state.sqlite` | Yes (creates notes) |
| `uv run --with requests --with python-dotenv python phones.py [--restore]` | | Read only, or refills empty phones |

`--scope closed` loads the history (archived leads, won and lost deals) ahead of the switch. `--scope open` loads the live records on switch day.

`data/`, `state/` and `logs/` hold customer personal data and are git-ignored. Never commit them, or `.env`.

## Running a migration safely

- The loader only **creates** records. It never syncs edits to records already in Pipedrive, so don't keep both systems live: freeze Salesforce at the switch and load the open records once.
- Before a load, check new people against Pipedrive by email and pre-link matches in `state` (for example, people a lead-capture integration created). The loader dedupes within Salesforce data but doesn't search Pipedrive.
- Pause Pipedrive automations that fire on "added" (lead routing, adding products) before a load, or they act on every migrated record.
- Count API calls before any bulk job and keep a margin (`plan_report.md` estimates them; `--max-calls` caps a run). If the daily budget runs out, every integration on the account stops until it resets.
- Third-party Marketplace apps act as the user who connected them and can rewrite migrated fields in bulk. `phones.py` finds and refills phone numbers such an app cleared.
- Records deleted after a load stay in `state` on purpose, so reruns don't recreate them.

## Pipedrive API notes (v1)

- The daily budget is token based (roughly tens of thousands of calls on the Growth plan). The burst limit is 40 requests per 2 s, and `persons/search` is limited harder. When the budget runs out, Pipedrive returns 429 with a long `Retry-After`; `load.py` raises `BudgetExhausted` and you rerun later.
- Leads take `label_ids`; deals take `label` (a string option id).
- An archived lead can't be edited: unarchive, change, re-archive (separate calls; the archive date resets).
- Archiving a lead needs `archive_reason`: the option id **as a string** (`leads.archive_reason` in `mapping.yaml`).
- `PUT persons/{id}` returns `ERR_PERSON_DELETED` for deleted people; skip them.
- Notes are capped at 100 kB, and note content is HTML, so escape plain text.
- `persons/{id}/changelog` entries carry `change_source_user_agent`, which identifies the app behind a change.
- Transferring automation ownership deactivates the automations; the new owner must reactivate them.

## Salesforce notes

- If username + password + security token login fails with `INVALID_LOGIN`, log in through the CLI: `sf org login web --alias sf2pd --instance-url https://<your-domain>.my.salesforce.com` and set `SF_USE_CLI=1` in `.env`. The script gets the token with `sf org auth show-access-token -p` (`sf org display` masks it).
- Notes in a record's "Notes" panel are Enhanced Notes (`ContentNote`), not the `Note` object. A plain `ContentNote` query returns only notes the user can see; `notes.py` queries `ContentDocumentLink` by `LinkedEntityId` and reads the body from `ContentVersion/{id}/VersionData`.
- `queryAll` is needed to get Tasks and Events older than about a year.
- Salesforce doesn't record why a lead was disqualified, so archived leads get one default archive reason.
