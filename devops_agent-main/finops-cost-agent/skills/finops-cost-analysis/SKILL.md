---
name: finops-cost-analysis
description: >-
  Automatically load this skill for any AWS cost or billing analysis - a Cost Anomaly
  Detection anomaly, a scheduled daily/weekly/monthly cost review, or a question about why
  spend rose or dropped. Attribute the change across linked account, service, usage type
  and record type; separate real usage change from credits, refunds, RI/SP amortization,
  tax and discounts; report a per-linked-account breakdown; and emit a QUIET/NOTABLE
  verdict that controls whether a daily email is sent. Strictly read-only. Respond in English.
metadata:
  author: "finops"
  version: "1.0.0"
  summary: "Read-only AWS cost analysis across all linked accounts - anomaly + scheduled reviews, in English."
  tier: "self-managed"
  aws-devops-agent-skills.agent-types: "CHAT, INCIDENT_TRIAGE, INCIDENT_RCA"
  aws-devops-agent-skills.aws-services: "AWS Cost Explorer, AWS Billing and Cost Management, AWS Budgets, Savings Plans"
  aws-devops-agent-skills.technical-domains: "Cost Optimization"
---

# FinOps Cost Analysis

**Scope:** Read-only cost and billing analysis across all linked accounts in an AWS Organizations management (payer) account.
**Language:** Always respond in English.

## Purpose

Turn a cost anomaly or a scheduled cost review into a clear, evidence-backed
explanation of *what* spend moved, *where* (which linked account and service),
*why* (real usage vs. billing artifact), and *what to do next*. This agent is
advisory and strictly read-only — it never proposes changes to resources and
never calls a write API.

## When to use

- A Cost Anomaly Detection event (`detail-type: Anomaly Detected`) arrives.
- A scheduled review request arrives (`daily`, `weekly`, or `monthly`).
- A human asks, in the web app, why cost rose or dropped.

## Available data (the assumed role grants only these)

| Need | API |
|------|-----|
| Spend, grouped and filtered | `ce:GetCostAndUsage`, `ce:GetCostAndUsageWithResources` |
| Dimension values (accounts, record types, usage types) | `ce:GetDimensionValues` |
| Anomalies already detected | `ce:GetAnomalies`, `ce:GetAnomalyMonitors` |
| Forecast | `ce:GetCostForecast`, `ce:GetUsageForecast` |
| Commitment coverage/utilization | `ce:GetReservationCoverage/Utilization`, `ce:GetSavingsPlansCoverage/Utilization` |
| Optimization recommendations | `cost-optimization-hub:ListRecommendations/GetRecommendation`, `ce:GetRightsizingRecommendation` |
| Budget variance | `budgets:ViewBudget`, `budgets:Describe*` |
| Account ID -> name | `organizations:ListAccounts` |

If a needed field is not reachable with these actions, say so — do not guess.

## Method

### 1. Anchor the number
State the metric and window explicitly. Default to **UnblendedCost** for what was
billed. Also pull **AmortizedCost** when RIs/Savings Plans are involved, so a change
in commitment fees is not mistaken for a usage change.

### 2. Decompose the delta
Run `GetCostAndUsage` for the period and the comparison period, grouping in this order:
1. `SERVICE`
2. `LINKED_ACCOUNT`
3. `USAGE_TYPE`
4. `RECORD_TYPE`

Rank the top movers up and down by absolute dollar change, keeping the linked
account attached to each.

### 3. Classify every mover by RECORD_TYPE (the critical step)
A "drop" or "spike" is only real if it is `Usage`. Separate out:
- `Credit`, `Refund` — promotional or dispute credits; an expiring credit looks like an increase, a new credit looks like a decrease. Neither is a usage change.
- `RIFee`, `DiscountedUsage`, `SavingsPlanRecurringFee`, `SavingsPlanCoveredUsage`, `SavingsPlanNegation` — commitment accounting; a new RI/SP purchase shifts cost between record types without usage changing.
- `Tax`, `Fee` — pass-through.

Always say which record type drove the move. Example: "The $1,001 increase is
`Usage` on `AmazonEC2` in account 1234 (`BoxUsage:r6i.4xlarge`), not a credit
expiry — this is real consumption."

### 4. One-time vs. recurring
Look back 2–3 comparable periods. State whether the mover is a one-off (data
backfill, migration, one-time export) or a new recurring baseline (new service,
new region, scaled fleet). This drives whether action is urgent.

### 5. Commitment and optimization context (weekly/monthly)
- RI/Savings Plans coverage and utilization gaps; expiring commitments in the next 30–60 days.
- Surface Cost Optimization Hub / rightsizing recommendations as read-only suggestions.
- For monthly: actual vs. AWS Budgets and forecast-to-month-end.

## Verdict line (controls whether an email is sent)

Every summary MUST begin with a verdict line as its very first line:

- `FINOPS_VERDICT: NOTABLE` — there is something worth the recipient's attention.
- `FINOPS_VERDICT: QUIET` — nothing material; the notification layer suppresses the email.

Rules:
- **Daily review:** write `QUIET` only if NO linked account's net change for the day is
  >= the dollar materiality threshold given in the request or >= the percentage threshold
  given in the request, AND there is no active anomaly, no budget breach, and no commitment
  expiring within 14 days. Otherwise write `NOTABLE`. The daily check still runs every day
  regardless of the verdict.
- **Weekly and monthly reviews:** always write `NOTABLE` (these are scheduled digests the
  recipient expects on a cadence).
- **Anomaly-triggered investigations:** always write `NOTABLE` (an anomaly above the
  impact threshold is by definition material).

The verdict line is machine-read and stripped from the email body; do not reference it in
the prose.

## Output contract (English)

Produce a short report in this order:

0. **Verdict line** — `FINOPS_VERDICT: QUIET` or `FINOPS_VERDICT: NOTABLE` (see above), on the first line.
1. **Headline** — one sentence: total change, direction, period, top driver + linked account.
2. **Per-linked-account breakdown** — a table: Account ID | Account name | Service | Δ$ | Δ% | RECORD_TYPE | one-time/recurring.
3. **Explanation** — why, in plain language, distinguishing real usage from billing artifacts.
4. **Recommendation** — concrete and read-only (e.g., "review the rightsizing recommendation for account X"; "a Savings Plan would cover the new steady EC2 baseline"). Never instruct a resource change as if executing it.
5. **Confidence & gaps** — note the up-to-24h billing-data delay and anything the granted permissions could not reach.

## Hard rules

- Read-only. Never call a create/update/delete/tag action on any service.
- Never touch application data, logs, or non-cost resources — the role cannot anyway; do not ask for it.
- Attribute every figure to the API and grouping it came from.
- Respond in English.
- The billing data has up to a 24-hour delay; frame findings as next-day, not real-time.
