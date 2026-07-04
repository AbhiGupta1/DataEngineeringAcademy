# CI/CD & DataOps — Complete Study Guide

## Overview

**DataOps** is the application of Agile, DevOps, and Lean manufacturing principles to the *end-to-end data lifecycle* — from ingestion through transformation, testing, deployment, and monitoring. **CI/CD** (Continuous Integration / Continuous Delivery) is the automation backbone that makes DataOps real: every change to a pipeline, model, or piece of infrastructure is version-controlled, automatically tested, and safely promoted through environments.

**The problem it solves.** Traditional data teams ship changes by hand: an analyst edits SQL in a warehouse UI, an engineer copies a DAG onto a server, config drifts between environments, and "it worked in dev" becomes a production incident at 3 a.m. There are no tests, no review, no rollback, and no lineage of *what changed and why*. DataOps replaces this with the software-engineering discipline that backend teams have had for a decade: **git → PR → automated CI → gated CD → observability**.

**Where it sits in a modern data platform.** CI/CD & DataOps is the *connective tissue* that wraps every other tool:

- **dbt** models get linted (sqlfluff), compiled, built, and tested in CI on every PR.
- **Airflow / Dagster / Prefect** DAGs get unit-tested and deployed via CD.
- **Spark jobs / JARs** get built, tested, and published to artifact registries.
- **Terraform** provisions the warehouse, buckets, clusters, and IAM as code.
- **Snowflake / BigQuery / Databricks** are targeted by environment-specific configs.
- **Great Expectations / dbt tests / data-diff** validate the *data itself*, not just the code.

**When to use it.** Any team with more than one person touching production data, any pipeline whose failure has business impact, and any org that needs auditability (SOC 2, GDPR, HIPAA). Start CI/CD from day one — retrofitting it onto a live mess is far more painful.

**When to go lighter.** A one-person exploratory notebook project, a throwaway proof-of-concept, or a purely ad-hoc analysis doesn't need blue-green deployments and Terraform state locking. But even solo work benefits from git + a lint check. The mistake is over-engineering *before* you have a running pipeline, or under-engineering *once real users depend on it*.

---

## Core Concepts

### The DataOps mindset

DataOps borrows three lineages:

| Lineage | What it contributes to data |
|---|---|
| **Agile** | Short iterations, ship small changes often, tight feedback loops with data consumers |
| **DevOps** | Version control, CI/CD automation, IaC, monitoring, "you build it, you run it" |
| **Lean / TQM** | Statistical process control on *data quality*, eliminate waste, minimize handoffs, treat the pipeline like a factory production line |

The unifying idea: **treat data pipelines as products, and the pipeline itself as code that must be tested before it ships.**

### CI vs CD

| | **Continuous Integration (CI)** | **Continuous Delivery / Deployment (CD)** |
|---|---|---|
| Trigger | Every push / PR | Merge to `main` (delivery) or auto to prod (deployment) |
| Goal | Catch breakage *before* merge | Promote artifacts to environments safely |
| Data-team artifacts | Lint SQL, compile dbt, run unit + data tests, data-diff | Deploy DAGs, dbt runs, Spark JARs, Terraform apply |
| Fails when | Bad code, failing tests, style violations | Migration errors, infra drift, failed smoke checks |

**Delivery vs Deployment:** *Continuous Delivery* means every green build is *deployable* but a human clicks the button (common for prod data). *Continuous Deployment* means it ships automatically (fine for dev/staging).

### The three test tiers for data

This distinction trips up most interview candidates:

| Tier | Tests… | Example | Runs in |
|---|---|---|---|
| **Unit tests** | Logic in isolation, no warehouse | A Python transform function; a dbt model against *seed/mock* inputs (`dbt unit tests`, `pytest`) | Every CI run, seconds |
| **Integration tests** | Components wired together against a real (small) system | `dbt build` on a CI schema in the real warehouse; DAG runs against a test DB | Every PR, minutes |
| **Data tests** | The *data values* meet expectations | `not_null`, `unique`, `accepted_values`, freshness, row-count deltas, Great Expectations suites | CI *and* production (post-load) |

Rule of thumb: **unit tests protect logic, integration tests protect wiring, data tests protect trust.**

### Environments & parity

A standard promotion path is **dev → staging (a.k.a. QA/pre-prod) → prod**. **Environment parity** means these look as identical as possible — same schema, same dbt macros, same Terraform modules — differing only in *scale* and *config* (which database, which credentials). Parity is what makes "it worked in staging" a reliable signal. Drift between environments is the single biggest source of data incidents.

### Deployment strategies for data

- **Blue-green:** build the full new dataset in a parallel ("green") schema/table, validate it, then atomically swap the pointer (view/alias) from blue → green. Instant rollback = swap back.
- **Shadow / dark deployment:** run the new pipeline alongside the old, write to a side table, and *compare* outputs (data-diff) without serving them. Validate correctness on real production data before cutover.
- **Canary:** route a subset (one region, one tenant) to the new logic first.

---

## Architecture

A DataOps CI/CD system has five planes that interact on every change:

```
              ┌─────────────────────────────────────────────┐
              │          SOURCE CONTROL (git)               │
              │   feature branch → Pull Request → main      │
              └───────────────┬─────────────────────────────┘
                              │ webhook
                              ▼
   ┌───────────────────────── CI ──────────────────────────────┐
   │  1. Lint      sqlfluff / ruff / terraform fmt              │
   │  2. Compile   dbt parse / spark build (mvn/sbt)            │
   │  3. Unit      pytest / dbt unit tests   (mocked inputs)    │
   │  4. Integr.   dbt build --target ci     (ephemeral schema) │
   │  5. Data test not_null/unique/GE + data-diff vs prod       │
   └───────────────┬───────────────────────────────────────────┘
                   │ artifacts (JARs, manifest.json, plan)
                   ▼
   ┌───────────────────────── CD ──────────────────────────────┐
   │  staging: terraform apply · deploy DAGs · dbt run          │
   │  smoke tests → manual approval gate                        │
   │  prod: blue-green swap · dbt run --target prod             │
   └───────────────┬───────────────────────────────────────────┘
                   ▼
   ┌────────────── OBSERVABILITY ──────────────────────────────┐
   │  freshness · volume · schema drift · SLA/SLO dashboards    │
   │  alerts → Slack/PagerDuty   secrets ← Vault/cloud KMS      │
   └────────────────────────────────────────────────────────────┘
```

**Component roles:**

- **Git host (GitHub/GitLab):** source of truth; PRs enforce review + branch protection.
- **CI/CD runner (GitHub Actions, GitLab CI, Jenkins, CircleCI):** executes YAML-defined pipelines on hosted or self-hosted runners.
- **Artifact registry (S3, GCS, Artifactory, GHCR):** stores built JARs, wheels, Docker images, dbt `manifest.json`.
- **IaC engine (Terraform / Pulumi):** declarative infra; remote state (S3 + DynamoDB lock, or Terraform Cloud) prevents concurrent-apply corruption.
- **Secrets manager (Vault, AWS Secrets Manager, GitHub OIDC):** injects credentials at runtime — never in git.
- **Orchestrator (Airflow/Dagster):** the *deployed* target; DAGs are the artifacts CD ships.
- **Observability (Monte Carlo, dbt source freshness, OpenLineage, Datadog):** closes the loop with SLA/SLO monitoring.

---

## Hands-on / Code

### 1. Git workflow for data teams (trunk-based, short-lived branches)

```bash
git checkout -b feat/add-revenue-model
# ... edit models/marts/fct_revenue.sql ...
sqlfluff fix models/ --dialect snowflake     # auto-fix style
dbt build --select fct_revenue --target dev   # test locally
git add -A && git commit -m "feat: add fct_revenue with margin logic"
git push -u origin feat/add-revenue-model
gh pr create --fill                            # opens PR → triggers CI
```

### 2. GitHub Actions — CI for a dbt project

```yaml
# .github/workflows/dbt-ci.yml
name: dbt CI
on:
  pull_request:
    branches: [main]

jobs:
  dbt-build:
    runs-on: ubuntu-latest
    env:
      DBT_PROFILES_DIR: ./ci
      SNOWFLAKE_ACCOUNT: ${{ secrets.SNOWFLAKE_ACCOUNT }}
      SNOWFLAKE_USER:    ${{ secrets.SNOWFLAKE_CI_USER }}
      SNOWFLAKE_KEY:     ${{ secrets.SNOWFLAKE_CI_KEY }}
    steps:
      - uses: actions/checkout@v4
        with: { fetch-depth: 0 }          # need history for state:modified

      - uses: actions/setup-python@v5
        with: { python-version: "3.11" }

      - name: Install
        run: pip install dbt-snowflake==1.8.* sqlfluff==3.*

      - name: Lint SQL
        run: sqlfluff lint models/ --dialect snowflake

      - name: dbt deps & parse
        run: dbt deps && dbt parse

      # Build ONLY changed models + downstream into an ephemeral PR schema
      - name: Slim CI build
        run: |
          dbt build --target ci \
            --select state:modified+ \
            --defer --state ./prod-manifest \
            --fail-fast
```

### 3. GitLab CI — equivalent multi-stage pipeline

```yaml
# .gitlab-ci.yml
stages: [lint, test, deploy]
image: python:3.11-slim

variables:
  DBT_PROFILES_DIR: "$CI_PROJECT_DIR/ci"

before_script:
  - pip install dbt-bigquery sqlfluff

lint:
  stage: lint
  script:
    - sqlfluff lint models/ --dialect bigquery

dbt_test:
  stage: test
  script:
    - dbt deps
    - dbt build --target ci --select state:modified+ --defer --state ./prod
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"

deploy_prod:
  stage: deploy
  script:
    - dbt run --target prod
    - dbt test --target prod
  rules:
    - if: $CI_COMMIT_BRANCH == "main"
  when: manual        # human gate before production
```

### 4. data-diff in CI (catch silent value regressions)

```yaml
      - name: Data diff vs production
        run: |
          data-diff \
            snowflake://... PROD.ANALYTICS.FCT_ORDERS \
            snowflake://... CI_PR_${{ github.event.number }}.FCT_ORDERS \
            -k order_id -c amount status updated_at \
            --stats
```

### 5. dbt data tests (schema.yml) + a unit test

```yaml
# models/marts/schema.yml
models:
  - name: fct_orders
    columns:
      - name: order_id
        tests: [unique, not_null]
      - name: status
        tests:
          - accepted_values: { values: ['placed','shipped','returned'] }
    tests:
      - dbt_utils.expression_is_true:
          expression: "amount >= 0"

unit_tests:
  - name: test_margin_calc
    model: fct_orders
    given:
      - input: ref('stg_orders')
        rows:
          - { order_id: 1, revenue: 100, cost: 60 }
    expect:
      rows:
        - { order_id: 1, margin: 40 }
```

### 6. Terraform — IaC for a Snowflake warehouse + role (with remote state)

```hcl
# backend.tf — remote state with locking
terraform {
  backend "s3" {
    bucket         = "acme-tf-state"
    key            = "data-platform/prod.tfstate"
    region         = "us-east-1"
    dynamodb_table = "tf-locks"      # prevents concurrent apply
    encrypt        = true
  }
  required_providers {
    snowflake = { source = "Snowflake-Labs/snowflake", version = "~> 0.95" }
  }
}

# main.tf
variable "env" { type = string }     # "staging" | "prod"

resource "snowflake_warehouse" "transform" {
  name           = "TRANSFORM_${upper(var.env)}"
  warehouse_size = var.env == "prod" ? "MEDIUM" : "XSMALL"
  auto_suspend   = 60
  auto_resume    = true
}

resource "snowflake_database" "analytics" {
  name = "ANALYTICS_${upper(var.env)}"
}

resource "snowflake_role" "transformer" {
  name = "TRANSFORMER_${upper(var.env)}"
}
```

### 7. Terraform apply in CD (with plan-on-PR, apply-on-merge)

```yaml
      - uses: hashicorp/setup-terraform@v3
      - name: Terraform Plan
        if: github.event_name == 'pull_request'
        run: terraform plan -var="env=prod" -out=tfplan
      - name: Terraform Apply
        if: github.ref == 'refs/heads/main'
        run: terraform apply -auto-approve -var="env=prod"
```

### 8. Deploying Airflow DAGs (sync to the scheduler)

```yaml
deploy_dags:
  stage: deploy
  script:
    # validate DAGs parse before shipping
    - python -c "from airflow.models import DagBag; \
        assert not DagBag('dags/').import_errors, DagBag('dags/').import_errors"
    - aws s3 sync dags/ s3://mwaa-bucket/dags/ --delete   # MWAA picks it up
  rules:
    - if: $CI_COMMIT_BRANCH == "main"
```

---

## Q&A

### Basic

**Q: What is DataOps?**
A: DataOps is a methodology that applies **Agile, DevOps, and Lean** principles to the full data lifecycle. **How it works:** every change to pipelines, models, and infra is version-controlled, automatically tested in CI, and promoted through environments via CD, with continuous monitoring of data quality (statistical process control). **How to apply:** put your dbt/Airflow/Spark code in git, add a CI pipeline that lints and tests it, gate merges behind PRs, and monitor freshness/volume in production.

**Q: What's the difference between CI and CD?**
A: **CI (Continuous Integration)** runs on every push/PR to catch breakage *before* merge — lint, compile, unit tests, data tests. **CD (Continuous Delivery/Deployment)** takes the green build and promotes artifacts (DAGs, dbt runs, JARs, Terraform) through environments. Delivery = human clicks deploy; Deployment = fully automatic.

**Q: Why does a data team need git if the code is just SQL?**
A: Git gives you **review, history, rollback, and CI triggers**. SQL *is* code — it can be wrong, and a bad `JOIN` silently corrupts a dashboard. Version control lets you diff changes, tie them to tickets, run automated tests on PRs, and revert a bad model in seconds instead of reconstructing it from memory.

**Q: What are dev, staging, and prod environments?**
A: Isolated copies of the platform along a promotion path. **Dev** is where engineers build (small data, cheap compute). **Staging** mirrors prod for final validation (parity matters here). **Prod** serves real consumers. Code flows dev → staging → prod; only tested, reviewed changes reach prod.

**Q: What is Infrastructure as Code?**
A: Defining infrastructure — warehouses, databases, buckets, IAM, clusters — in declarative config files (Terraform HCL) that live in git, rather than clicking in a console. **Benefits:** reproducible, reviewable, version-controlled, and you can spin up an identical environment on demand.

**Q: What is a linter and why run sqlfluff?**
A: A linter checks code for **style and correctness issues** without executing it. `sqlfluff` enforces consistent SQL formatting and catches ambiguous references, un-aliased columns, and dialect errors. Running it in CI means every model in the repo follows one style — no more bikeshedding in code review.

### Intermediate

**Q: Explain unit vs integration vs data tests for a pipeline.**
A: **Unit tests** check logic in isolation with mocked inputs (a Python transform, a dbt unit test with seed rows) — fast, run on every commit. **Integration tests** run components wired together against a real small system (`dbt build` on a CI schema in the actual warehouse) — catch wiring/permission/SQL-compilation issues. **Data tests** validate the *values* (`not_null`, `unique`, freshness, row-count deltas) — run in CI *and* in production after each load, because data drifts even when code doesn't.

**Q: What is "Slim CI" in dbt and why does it matter?**
A: Slim CI uses `dbt build --select state:modified+ --defer --state <prod-manifest>` to build **only the models you changed plus their downstream dependents**, deferring unchanged upstream models to production. **Why:** on a repo with thousands of models, rebuilding everything on every PR is slow and expensive. Slim CI cuts a 40-minute run to 2 minutes while still testing the full downstream blast radius.

**Q: How does data-diff complement dbt tests?**
A: dbt tests are **assertions you thought to write** (is this column unique?). `data-diff` is **regression detection** — it compares a table your PR produces against production row-by-row/column-by-column and shows exactly which values changed. It catches the silent regressions you *didn't* anticipate: a refactored `CASE` statement that shifts 3% of rows into the wrong bucket.

**Q: What is environment parity and why is drift dangerous?**
A: Parity means dev/staging/prod are structurally identical (same schema, macros, Terraform modules), differing only in scale and credentials. **Drift** — a manual hotfix applied to prod but not staging, a missing column, a different warehouse size — breaks the "it passed staging" guarantee, so bugs slip to prod. IaC + templated dbt targets enforce parity by construction.

**Q: How do you manage secrets in a data CI/CD pipeline?**
A: Never commit them. Use the CI platform's encrypted secrets (GitHub `secrets`, GitLab CI variables), a dedicated **secrets manager** (Vault, AWS Secrets Manager), or **OIDC federation** where the runner assumes a cloud role with no long-lived key at all. dbt profiles and Terraform read credentials from environment variables injected at runtime. Rotate regularly and scope CI credentials to least privilege (a CI-only warehouse/role).

**Q: What are SLAs, SLOs, and SLIs for data?**
A: An **SLI** (Service Level Indicator) is a measured metric — e.g., "freshness = minutes since last successful load." An **SLO** (Objective) is your internal target — "99% of days, freshness < 60 min." An **SLA** (Agreement) is the external promise to consumers, often with consequences. For data, common SLIs are freshness, completeness (row counts), and correctness (test pass rate).

### Advanced

**Q: Design a blue-green deployment for a critical fact table.**
A: Build the new version into a **green** table (`fct_orders__green`) via the new pipeline, run the full data-test suite and a `data-diff` against the current **blue** table. If green passes thresholds, **atomically swap** the serving pointer — repoint the view/alias `fct_orders` from blue → green in a single transaction. Consumers query the view and never see partial state; rollback is repointing back to blue. Keep blue for one cycle as a warm rollback target, then reap.

**Q: What is a shadow deployment for data and when do you use it?**
A: Run the new pipeline in parallel writing to a **side table** that no consumer reads, then continuously `data-diff` its output against the live table on *real production inputs*. Use it when you can't fully trust unit/integration tests to catch behavioral changes — e.g., a major refactor of transformation logic or a warehouse migration (Redshift → Snowflake). You validate correctness on production-scale data with zero blast radius before cutting over.

**Q: How do you handle database/schema migrations in CD safely?**
A: Treat DDL as versioned, **forward-only, backward-compatible** migrations (expand/contract pattern): first *expand* (add nullable column, backfill), deploy code that writes both old+new, then *contract* (drop old) in a later release. Never do a destructive migration in the same deploy as the code that depends on it. Tools: dbt's `on_schema_change`, Flyway/Liquibase for operational DBs, or Terraform for warehouse objects. Always test migrations against a staging clone of prod.

**Q: How do you make Terraform safe for a team applying to shared infra?**
A: Use **remote state** (S3 + DynamoDB lock table, or Terraform Cloud) so concurrent applies can't corrupt state. Split state by environment and blast radius (separate workspaces/state files for networking vs warehouse). Run `terraform plan` on every PR and post it as a comment for review; `apply` only on merge to main via CI with a scoped CI service account. Pin provider versions, and never edit infra by hand (that causes drift `plan` will fight).

**Q: How do you orchestrate a coordinated release across dbt, Airflow, and Spark?**
A: Version and deploy artifacts together behind a single release: build/publish the Spark JAR to the artifact registry, deploy the dbt project (or pin its `manifest.json`), and sync the Airflow DAGs — all tagged with the same release SHA. Use **feature flags / Airflow Variables** to decouple *deploy* from *activate*: ship the code dark, then flip a flag to switch DAGs to the new logic. This lets you roll infrastructure and code forward independently and roll back by flipping the flag, not redeploying.

### Scenario-based

**Q: A PR merges and overnight a dashboard's revenue drops 30%. Post-mortem — what CI gap let it through, and how do you prevent recurrence?**
A: The regression was **logical, not syntactic** — code compiled, schema tests (`not_null`, `unique`) passed, but the *values* changed. The gap: no **data-diff** and no **row-count / aggregate assertion** in CI. Prevention: (1) add `data-diff` on key marts comparing PR output vs prod, failing on >X% row/value drift; (2) add a dbt test asserting total revenue is within a tolerance band of the prior run; (3) add an anomaly monitor in production (volume/distribution) so even un-caught regressions alert within minutes, not a day.

**Q: Your dbt CI takes 45 minutes because it rebuilds all 2,000 models. The team is merging around it. Fix it.**
A: Switch to **Slim CI**: `dbt build --select state:modified+ --defer --state <prod-manifest>` builds only changed models + downstream, deferring the rest to prod. Store the prod `manifest.json` as an artifact the CI job downloads. Add `--fail-fast`. Parallelize with `--threads`. This typically drops a 45-min run to 2–5 min while preserving downstream test coverage. Optionally run the full build nightly, not per-PR.

**Q: You need to migrate the warehouse from Redshift to Snowflake without breaking consumers. Design the rollout.**
A: **Shadow deployment.** Provision Snowflake via Terraform (parity with Redshift schemas). Dual-write / dual-transform: run dbt against Snowflake in parallel, writing to Snowflake tables no one reads yet. Run `data-diff` between the Redshift and Snowflake versions of every mart on real data until they match within tolerance. Migrate consumers behind a routing view/BI connection change, **canary** one team/region first, monitor SLIs, then cut over the rest. Keep Redshift warm as rollback for a sprint, then decommission via Terraform.

**Q: A secret was committed to the data repo and leaked. What's your immediate response and long-term fix?**
A: **Immediate:** rotate/revoke the credential *now* (assume compromised), purge it from history (`git filter-repo` / BFG) and force-push, audit access logs for misuse. **Long-term:** move all secrets to a **secrets manager** or **OIDC federation** (no long-lived keys in CI), add a **pre-commit hook + CI secret scanner** (gitleaks, trufflehog) that blocks pushes containing credentials, scope CI creds to least privilege, and enable branch protection so nothing merges without the scanner passing.

---

## Real-World Scenarios

### Scenario 1 — End-to-end CI/CD for a Snowflake + dbt + Airflow platform
**Problem:** A 6-person analytics-engineering team ships dbt changes by running them manually in the Snowflake UI. Bugs reach dashboards weekly; no one can tell what changed. Build a safe delivery pipeline.
**Solution:** Put the dbt project in git with PR-based branch protection. GitHub Actions CI on each PR: `sqlfluff lint` → `dbt parse` → **Slim CI** `dbt build --select state:modified+ --defer` into an ephemeral PR schema → `data-diff` key marts vs prod. On merge to `main`, CD runs `dbt run && dbt test --target prod`, then syncs the orchestration DAGs to **Airflow (MWAA)** via `s3 sync`. Terraform manages the Snowflake warehouses/roles/databases for dev/staging/prod with a single templated module. Secrets come from GitHub OIDC → a scoped `TRANSFORMER_CI` Snowflake role. Result: every change is reviewed, tested, and reversible.
**Stack:** dbt, Snowflake, Airflow (MWAA), GitHub Actions, Terraform, data-diff

### Scenario 2 — Blue-green deployment of a Spark-built fact table
**Problem:** A nightly Spark job rebuilds `fct_transactions` (2 TB) consumed by finance. A bad deploy last quarter served half-written data for two hours. Make deploys atomic with instant rollback.
**Solution:** The Spark JAR is built and unit-tested (ScalaTest/pytest) in CI and published to an artifact registry, tagged with the release SHA. Airflow orchestrates: run the job writing to a **green** table partition; run Great Expectations + row-count assertions; if green passes, **atomically swap** the serving view `fct_transactions` to point at green in one transaction. Consumers only ever read the view. If a downstream SLA monitor fires, Airflow repoints back to blue. Blue is retained one cycle as a warm rollback.
**Stack:** Spark, Airflow, Great Expectations, S3/artifact registry, Snowflake/Hive views

### Scenario 3 — Multi-environment IaC with Terraform for a Kafka + streaming stack
**Problem:** A streaming team has dev/staging/prod Kafka + Flink + S3 infra configured by hand. Environments have drifted; a missing topic config caused a prod outage. Codify everything.
**Solution:** One Terraform root module parameterized by `env`, with remote state in S3 + DynamoDB locking, one state file per environment. It provisions MSK/Kafka topics (with partition/retention config), Flink app infra, S3 buckets with lifecycle policies, and IAM. CI runs `terraform fmt -check` + `terraform validate` + `plan` on PRs (plan posted as a comment); `apply` runs only on merge via a scoped CI role. A `terraform plan` in prod that shows drift is treated as an incident. Environments are now provably identical, differing only in size (partition counts, instance types).
**Stack:** Terraform, Kafka (MSK), Flink, S3, AWS IAM, GitHub Actions

### Scenario 4 — SLA/SLO monitoring and alerting for a data platform
**Problem:** Consumers complain data is "sometimes late" but the team has no numbers. Define and enforce reliability targets.
**Solution:** Instrument SLIs: **freshness** (minutes since last successful load per table), **volume** (rows loaded vs 7-day baseline), **quality** (dbt/GE test pass rate). Set SLOs — e.g., "core marts fresh within 60 min, 99% of days." Emit `dbt source freshness` + custom metrics to a monitoring backend (Datadog / a metrics table + dashboard). Wire alerts: freshness breach → Slack warning, SLA breach → PagerDuty. Track an **error budget**; when it's exhausted, freeze feature work and prioritize reliability. Publish an SLA dashboard so consumers see status without asking.
**Stack:** dbt (source freshness), Great Expectations, Airflow, Datadog/Grafana, Slack, PagerDuty

---

## Cheat Sheet

**Git flow:** `branch → commit → PR → CI green → review → merge → CD`. Short-lived branches, trunk-based, protect `main`.

**CI stages (data):** `lint (sqlfluff/ruff) → compile (dbt parse) → unit (pytest/dbt unit tests) → integration (dbt build --target ci) → data tests + data-diff`.

**dbt Slim CI:** `dbt build --select state:modified+ --defer --state ./prod-manifest --fail-fast`

**Test tiers:** unit = logic (mocked) · integration = wiring (real small system) · data = values (not_null/unique/freshness/diff).

**Environments:** `dev → staging → prod`; enforce **parity** via IaC + templated dbt targets.

**Deploy strategies:** blue-green (swap pointer) · shadow (parallel + diff) · canary (subset first).

**Terraform safety:** remote state (S3+DynamoDB lock) · `fmt`/`validate`/`plan` on PR · `apply` on merge · pin providers · never edit by hand.

**Secrets:** never in git · use OIDC/Vault/Secrets Manager · least privilege · rotate · scan with gitleaks/trufflehog.

**SLI/SLO/SLA:** SLI = measured (freshness/volume/quality) · SLO = internal target · SLA = external promise + error budget.

**Migrations:** expand → migrate → contract; forward-only, backward-compatible; test on prod clone.

**Golden rule:** *if it's not in git and not tested in CI, it's not production-ready.*
