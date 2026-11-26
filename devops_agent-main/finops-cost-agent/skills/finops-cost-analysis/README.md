# finops-cost-analysis

A read-only AWS cost-analysis skill for the FinOps Cost Agent (AWS DevOps Agent).

## What it does
Turns a Cost Anomaly Detection anomaly or a scheduled daily/weekly/monthly cost review
into a clear, evidence-backed explanation of what spend moved, where (which linked
account and service), why (real usage vs. billing artifact), and what to do next —
across all linked accounts in the management (payer) account. Responds in English.

## Key behaviors
- Decomposes cost by SERVICE -> LINKED_ACCOUNT -> USAGE_TYPE -> RECORD_TYPE.
- Separates real usage change from credits, refunds, RI/SP amortization, tax and discounts.
- Produces a per-linked-account breakdown table.
- Emits a first-line `FINOPS_VERDICT: QUIET|NOTABLE` that controls whether the daily email is sent.
- Strictly read-only — never calls a create/update/delete/tag action.

## Files
- `SKILL.md` — the skill definition (frontmatter + methodology). This is what the agent loads.
- `README.md` — this file.

## Install
Upload this folder as a zip in the Agent Space (Skills -> Add -> Upload), or import the
folder from a connected GitHub repository.
