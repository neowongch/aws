# FinOps Cost Agent — Deployment Guide

A cost-only variant of AWS DevOps Agent. It watches spend on the AWS Organizations
**management (payer)** account, explains cost anomalies and scheduled cost
movements across **all linked accounts**, and emails findings to a single admin.
It is **read-only on billing APIs only** — no resource access, no writes, no
AWS Support case creation.

---

## Architecture

```
AWS Cost Anomaly Detection ──(Anomaly Detected)──┐
                                                  ├─> EventBridge ─> Executor Lambda
EventBridge Scheduler (daily/weekly/monthly) ─────┘        │  (HMAC-signed webhook)
                                                           v
                                                   DevOps Agent investigates
                                                   (assumes COST-READ-ONLY role,
                                                    runs finops-cost-analysis skill)
                                                           │
                                   (Investigation Completed)│
                                                           v
                                        Notification Lambda ─> SNS topic ─> admin email
```

## What gets deployed

| # | Resource | Purpose |
|---|----------|---------|
| 1 | IDC discovery (custom resource) | Auto-discovers the IAM Identity Center instance ARN |
| 2 | **Cost-read-only IAM role** | The role the agent assumes — `ce`/`cur`/`budgets`/`cost-optimization-hub`/`savingsplans` read + billing CloudWatch + read-only `organizations`. Nothing else. |
| 3 | Operator app IAM role | Web-app access via IAM + IDC so the admin can open full investigations |
| 4 | Agent Space + monitor association | DevOps Agent workspace; management account as monitor (covers all linked accounts via Cost Explorer) |
| 5 | EventChannel webhook (custom resource) | Generates webhook URL + HMAC secret |
| 6 | Secrets Manager secret | Stores webhook URL + HMAC secret |
| 7 | Executor Lambda | Builds cost payloads for anomaly + scheduled review events; signs and posts to the webhook; drops anomalies below the impact threshold |
| 8 | EventBridge rule — Anomaly Detected | `source: aws.ce`, `detail-type: Anomaly Detected` → executor (only above `AnomalyMinImpactUsd`) |
| 9 | EventBridge rules — daily/weekly/monthly | Cron-scheduled cost reviews → executor. Daily runs every day but emails only on a NOTABLE verdict |
| 10 | SNS topic + email subscription | Single admin email for findings |
| 11 | Notification Lambda + Investigation Completed rule | Fetches the summary, honors the QUIET/NOTABLE verdict, and publishes NOTABLE findings to SNS |

## Prerequisites

1. Run in the **management (payer) account**.
2. **Cost Anomaly Detection already enabled** with at least one monitor (this
   template detects and uses it; it does not create monitors).
3. **IAM Identity Center** configured in the organization (for web-app access).
4. Deploy in the region that is both the **CAD home region** and a **DevOps Agent
   region** — **us-east-1** by default for both.
5. AWS CLI with permission to create IAM roles, Lambda, EventBridge, SNS,
   Secrets Manager, and DevOps Agent resources.

## Step 0 — Detect the existing Cost Anomaly Detection setup

```bash
# Confirm this is the management account
aws organizations describe-organization \
  --query 'Organization.MasterAccountId' --output text
aws sts get-caller-identity --query Account --output text   # must match

# List existing monitors + subscriptions, and note the home region
aws ce get-anomaly-monitors  --query 'AnomalyMonitors[].{Name:MonitorName,Arn:MonitorArn}' --output table
aws ce get-anomaly-subscriptions --query 'AnomalySubscriptions[].{Name:SubscriptionName,Freq:Frequency}' --output table
```

If no monitor is returned, enable Cost Anomaly Detection first (an AWS Service
monitor plus one subscription is enough). Deploy the stack in the region those
monitors report from.

## Step 1 — Deploy

```bash
aws cloudformation deploy \
  --template-file cfn-finops-cost-agent.yaml \
  --stack-name finops-cost-agent \
  --parameter-overrides \
      AgentSpaceName="FinOpsCostAgentSpace" \
      NotificationEmail="admin@customer.example" \
  --capabilities CAPABILITY_NAMED_IAM \
  --region us-east-1
```

Optional parameter overrides: `AnomalyMinImpactUsd` (default 100) and `AnomalyMinImpactPct`
(default 40) for the anomaly path; `DailyMaterialityUsd` (100) and `DailyMaterialityPct` (10)
for the daily review; `DailyReviewSchedule`, `WeeklyReviewSchedule`, `MonthlyReviewSchedule`
(cron, UTC — monthly defaults to the 5th, reviewing the previous full month).

Takes ~3–5 minutes.

## Notification frequency (what reaches the recipient)

The checks and the emails are decoupled, so a single admin is not flooded:

| Source | Runs | Emails |
|--------|------|--------|
| Daily check | every day | **only when the result is NOTABLE** — a linked account's net daily change is >= `DailyMaterialityUsd` or >= `DailyMaterialityPct`%, or there is an anomaly / budget breach / commitment expiring within 14 days. A QUIET day sends nothing. |
| Weekly review | weekly (Mon) | always — a regular digest |
| Monthly review | monthly (5th) | always — the PREVIOUS full calendar month, reviewed after it closes |
| Cost anomaly | when AWS detects one | only if impact >= `AnomalyMinImpactUsd` **or** impact% >= `AnomalyMinImpactPct` |

Net: a guaranteed weekly + monthly digest, plus a daily email only on days that
actually matter, plus material anomalies. Tune the four thresholds
(`DailyMaterialityUsd`, `DailyMaterialityPct`, `AnomalyMinImpactUsd`,
`AnomalyMinImpactPct`) to go quieter or more sensitive.

How the daily gate works: the agent writes a first-line verdict
(`FINOPS_VERDICT: QUIET` or `FINOPS_VERDICT: NOTABLE`) based on the materiality
rule; the notification Lambda sends the email only on NOTABLE and strips the
verdict line from the body. It fails open — if no verdict is present, it sends.

## Step 2 — Confirm the email subscription

The admin receives an SNS confirmation email — click the confirm link once.
Until confirmed, no findings are delivered.

## Step 3 — Set English as the default response language

The Agent Space resource has no language property, so set it once after deploy:

1. Open the `OperatorWebAppUrl` from the stack outputs.
2. Agent Space → **Settings** → **Agent response language** → **English**.

(The event payloads already request English, so email content is English either
way; this makes the console consistent.)

## Step 4 — Import the FinOps skill

Import `skills/finops-cost-analysis/SKILL.md` into the Agent Space (UI: create a
skill and paste the content, or zip-upload, or import from your GitHub repo). This
gives the agent the cost-reasoning methodology and the English output contract.

## Step 5 — Grant the admin web-app access (optional but recommended)

```bash
# Find the IDC application ARN
aws devops-agent get-operator-app \
  --agent-space-id <AGENT_SPACE_ID> --region us-east-1 \
  --query 'idc.idcApplicationArn' --output text

# Assign the admin user
aws sso-admin create-application-assignment \
  --application-arn <IDC_APPLICATION_ARN> \
  --principal-id <USER_ID> --principal-type USER \
  --region us-east-1
```

The admin signs out/in via SSO after first assignment.

## Testing

**Scheduled review (no waiting for an anomaly):** invoke the executor with a
synthetic review event.

```bash
aws lambda invoke \
  --function-name finops-webhook-executor-finops-cost-agent \
  --payload '{"finops_review":"daily"}' --cli-binary-format raw-in-base64-out \
  --region us-east-1 /dev/stdout

aws logs tail "/aws/lambda/finops-webhook-executor-finops-cost-agent" --since 2m --region us-east-1
```

A new investigation appears in the Agent Space. If you test with `"finops_review":"daily"`
and nothing material moved, the agent returns `FINOPS_VERDICT: QUIET` and **no email is
sent** (by design) — check the notification Lambda logs for "Verdict QUIET". To force an
email during testing, use `"finops_review":"weekly"` (always delivered). Real anomalies
take up to 24h to surface because Cost Explorer data lags usage by up to a day.

## How it works

- **Trigger — anomaly:** Cost Anomaly Detection emits an `Anomaly Detected` event
  (`source: aws.ce`) whose body already contains `rootCauses[]` with linked
  account, service, usage type, and dollar impact. The executor formats that into
  the investigation request, so attribution is present from the start.
- **Trigger — schedule:** EventBridge cron rules send `{"finops_review":"daily|weekly|monthly"}`;
  the executor turns each into a cost-review request that runs the FinOps skill. The daily
  request asks the agent for a materiality verdict; weekly/monthly are always delivered.
- **Analysis:** the agent assumes the cost-read-only role and queries Cost Explorer,
  commitment coverage, Cost Optimization Hub, and Budgets.
- **Findings out:** on `Investigation Completed` (`source: aws.aidevops`), the
  notification Lambda reads the summary via `aidevops:ListJournalRecords`
  (`recordType=investigation_summary_md`), honors the `FINOPS_VERDICT` line (QUIET →
  no email), and publishes NOTABLE findings to SNS → admin email.

## Permission summary (for the security team)

The assumable monitor role (`MonitorRoleArn` in the stack outputs) grants **only**:
`ce:Get*/List*/Describe*`, `cur:DescribeReportDefinitions`, `budgets:ViewBudget`/`Describe*`,
`cost-optimization-hub:Get*/List*`, `savingsplans:Describe*/List*`,
`cloudwatch:GetMetricData/GetMetricStatistics/ListMetrics`, and read-only
`organizations:ListAccounts/DescribeOrganization/ListTagsForResource`.

It grants **no** access to EC2/S3/RDS/EKS or any other resource, **no** log
access, and **no** create/update/delete/tag on anything.

## Cleanup

```bash
aws cloudformation delete-stack --stack-name finops-cost-agent --region us-east-1
```

Deletes the Agent Space and investigation history. Cost Anomaly Detection monitors
are left untouched (the stack never created them).

## Troubleshooting

| Issue | Cause | Resolution |
|-------|-------|------------|
| No findings email | SNS subscription not confirmed | Click the confirm link in the admin inbox |
| Anomaly never triggers | Stack deployed outside the CAD home region | Redeploy in the region from Step 0 |
| "Not authorized to view this Agent Space" | Admin not assigned to the IDC application | Run `create-application-assignment`, re-login via SSO |
| Investigation cancelled immediately | Monthly investigation limit reached | Contact AWS for a rate-limit increase |
| Agent says it cannot read cost data | Role scoped to cost only (expected) — or SCP denial | Confirm no SCP/permission boundary denies `ce:*` read in the management account |
| No daily email on a given day | QUIET verdict — nothing material that day (by design) | Check notification Lambda logs for "Verdict QUIET"; lower `DailyMaterialityUsd` to be more sensitive |
| Too many / too few emails | Thresholds not tuned | Adjust `DailyMaterialityUsd` and `AnomalyMinImpactUsd` (update the stack) |
| Findings not in English | Language not set post-deploy | Step 3 |

## Files

| File | Description |
|------|-------------|
| `cfn-finops-cost-agent.yaml` | CloudFormation template (main artifact) |
| `skills/finops-cost-analysis/SKILL.md` | FinOps cost-analysis skill |
| `DEPLOY-finops-cost-agent.md` | This guide |

## Version history

| Date | Change |
|------|--------|
| 2026-11-23 | Initial cost-only variant — CAD + scheduled reviews, cost-read-only role, SNS email |
| 2026-11-23 | Daily check made exceptions-only (FINOPS_VERDICT gate); added anomaly + daily materiality thresholds |
| 2026-11-23 | Added percentage triggers (`AnomalyMinImpactPct`, `DailyMaterialityPct`); monthly review now runs on the 5th over the previous full calendar month |
