window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "cicd",
    level: "beginner",
    title: "Why SQL-only work still needs git + PRs",
    problem: "A 4-person analytics team edits transformation SQL directly in the Snowflake worksheet UI. Last week someone changed a JOIN in the revenue model; a dashboard silently dropped 12% and nobody could say what changed or when. The lead insists 'it's just SQL, git is overkill.' What do you set up and why?",
    solution: "SQL <b>is</b> code that can be silently wrong, so it belongs in version control. Put the models in a git repo, enable <b>branch protection on main</b>, and require every change to go through a PR that runs CI (<code>dbt parse</code> + <code>dbt build</code> + tests) before merge. This buys you four things you lack today: <b>review</b> (a second pair of eyes on the JOIN), <b>history/blame</b> (who changed what, tied to a ticket), <b>rollback</b> (revert a bad commit in seconds), and <b>automated tests</b> on every change. The gotcha: don't let anyone keep hand-editing prod in the UI — that reintroduces drift the git flow is meant to eliminate.",
    stack: ["git", "GitHub", "dbt"]
  },
  {
    topic: "cicd",
    level: "beginner",
    title: "Classify the three test tiers",
    problem: "Your CI pipeline has three checks and a teammate calls them all 'tests' interchangeably: (a) a dbt <code>unit test</code> that feeds 5 seed rows into a model and asserts the output, (b) a <code>dbt build</code> against a small CI schema in Snowflake, (c) a <code>not_null</code> + <code>unique</code> test on <code>order_id</code> in production. Name each tier and say what each one protects.",
    solution: "These map to the three classic data-test tiers. (a) is a <b>unit test</b> — logic in isolation with mocked/seed inputs, no real warehouse dependency; it protects your <i>transformation logic</i> and runs in seconds on every commit. (b) is an <b>integration test</b> — real components wired together against a small live system; it catches <i>wiring</i> failures like a broken ref, a missing grant, or a compilation error, and runs per PR. (c) is a <b>data test</b> — it validates the <i>values</i> meet expectations and is the only tier that must run <b>both in CI and in production</b> after every load, because data can violate constraints even when code is correct. Mantra: unit protects logic, integration protects wiring, data tests protect trust.",
    stack: ["dbt", "Snowflake"]
  },
  {
    topic: "cicd",
    level: "beginner",
    title: "Continuous Delivery vs Continuous Deployment for a prod mart",
    problem: "Your CI is green on every merge. For the <b>dev</b> environment you want changes to land automatically, but finance's <b>prod</b> revenue marts are business-critical and legally reported. Your manager asks whether to enable fully automatic promotion to prod too. What's your recommendation and the precise distinction?",
    solution: "Use <b>Continuous Deployment</b> (fully automatic, no human gate) for dev, and <b>Continuous Delivery</b> (every green build is deployable, but a human clicks the button) for prod. Both start from the same green artifact; the only difference is whether a person approves the final promotion. For critical financial marts, a human gate is the right call: it lets you time the release, confirm the data-diff report, and hold during close/freeze periods — the cost of a bad prod number is far higher than the minor friction of a manual approval. The gotcha: 'manual approval' must still deploy the <i>exact tested artifact</i>, never a hand-edit, or you've broken the chain of trust.",
    stack: ["GitHub Actions", "dbt"]
  },
  {
    topic: "cicd",
    level: "beginner",
    title: "Never commit a warehouse credential",
    problem: "An engineer hard-codes the Snowflake password into <code>profiles.yml</code> and pushes it so 'CI can connect.' The PR is open. What's wrong, and what's the correct way for CI to authenticate?",
    solution: "A secret in git is compromised the moment it's pushed — history is forever and repos get cloned/forked, so rotating later isn't enough. Correct approach: <code>profiles.yml</code> reads credentials from <b>environment variables</b> (<code>password: \"{{ env_var('SNOWFLAKE_PASSWORD') }}\"</code>), and CI injects them from the platform's <b>encrypted secrets</b> (GitHub Actions secrets) at runtime — or better, uses <b>OIDC federation</b> so the runner assumes a scoped role with no long-lived key at all. Scope the CI credential to a least-privilege CI-only role/warehouse. Add a secret scanner (gitleaks) as a pre-commit hook and CI gate so this PR is blocked automatically next time.",
    stack: ["dbt", "Snowflake", "GitHub Actions"]
  },
  {
    topic: "cicd",
    level: "beginner",
    title: "Lint SQL in CI before you execute it",
    problem: "Code review threads keep devolving into arguments about SQL formatting (leading vs trailing commas, uppercase keywords, alias style), and a dialect-specific function once slipped through and failed only at run time in prod. How do you end both problems cheaply?",
    solution: "Add <b>sqlfluff</b> as a CI step (<code>sqlfluff lint models/ --dialect snowflake</code>) with a checked-in config so the whole repo shares one style. Linting is <b>static</b> — it runs without touching the warehouse in seconds, so it's a cheap early gate. It ends bikeshedding (the linter is the style authority, not reviewers) and catches ambiguous column references and dialect errors <i>before</i> they cost a failed prod run. Optionally auto-fix with <code>sqlfluff fix</code> as a pre-commit hook so formatting is never a review comment again. Gotcha: introduce it with a lenient ruleset and tighten over time, or a huge existing repo will show thousands of violations on day one.",
    stack: ["sqlfluff", "dbt", "GitHub Actions"]
  },
  {
    topic: "cicd",
    level: "beginner",
    title: "Why environment parity makes 'it passed staging' trustworthy",
    problem: "A change passed all tests in staging but broke immediately in prod: a macro used a warehouse size and a grant that only existed in prod, and a source table had a different schema. The team asks why staging 'lied.' What's the underlying principle and the fix?",
    solution: "The principle is <b>environment parity</b>: dev/staging/prod must be <i>structurally identical</i> — same schema, same macros, same IaC modules, same object grants — differing only in <b>scale and config</b> (which database, which creds, warehouse size). Staging 'lied' because it had drifted from prod, so passing there guaranteed nothing. The fix is to enforce parity by construction: one <b>templated dbt target</b> and one <b>Terraform module parameterized by env</b> provision all three environments from the same code, so the only differences are variables. Drift — like a manual prod-only grant — is the single biggest source of data incidents; it must be codified, never applied by hand.",
    stack: ["dbt", "Terraform", "Snowflake"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "cicd",
    level: "intermediate",
    title: "Cut a 45-minute dbt CI down with Slim CI",
    problem: "Your dbt project has 2,000 models. CI rebuilds all of them on every PR and takes 45 minutes, so engineers merge around it or ignore red builds. You must make CI fast without losing test coverage on affected models. What do you change, and what's the one artifact you must manage carefully?",
    solution: "Switch to <b>Slim CI</b>: <code>dbt build --select state:modified+ --defer --state ./prod-manifest --fail-fast</code>. <code>state:modified+</code> builds only the changed models <b>plus everything downstream</b> (the real blast radius), and <code>--defer</code> points unchanged upstream refs at the existing prod tables instead of rebuilding them. This turns 45 minutes into 2–5 minutes while preserving full downstream test coverage. The load-bearing artifact is the <b>prod <code>manifest.json</code></b>: you must publish it from the production run and download it in CI so <code>--state</code> can compute the diff — a stale manifest silently mis-scopes the build. Keep a <b>full nightly build</b> so nothing rots outside the changed set.",
    stack: ["dbt", "GitHub Actions", "Snowflake"]
  },
  {
    topic: "cicd",
    level: "intermediate",
    title: "data-diff to catch a silent value regression in a PR",
    problem: "A PR refactors a messy <code>CASE</code> statement that buckets customers into tiers. It compiles, and all schema tests (not_null, unique, accepted_values) pass green. But you suspect the refactor shifts some rows into the wrong tier. Schema tests can't see this. What do you add to CI, and how do you make it a hard gate?",
    solution: "Add <b>data-diff</b> to CI to compare the PR's table against production row-by-row and column-by-column: <code>data-diff snow://.../PROD.DIM_CUSTOMER snow://.../CI_PR.DIM_CUSTOMER -k customer_id -c tier --stats</code>. dbt tests are <b>assertions you thought to write</b>; data-diff is <b>regression detection</b> for the changes you didn't anticipate — it will report exactly how many <code>customer_id</code>s changed <code>tier</code> and which. Make it a gate by <b>failing the job when drift on key columns exceeds a threshold</b> (e.g. &gt;0.5% of rows) unless the PR author explicitly acknowledges it in the description. The gotcha: run the diff against the PR's Slim-CI-built table on a representative sample or full key set, not an empty ephemeral schema.",
    stack: ["data-diff", "dbt", "Snowflake", "GitHub Actions"]
  },
  {
    topic: "cicd",
    level: "intermediate",
    title: "Deploy Airflow DAGs without wedging the scheduler",
    problem: "Your CD job copies the <code>dags/</code> folder to MWAA on every merge. Last week a DAG with a top-level import error was shipped and the whole scheduler started throwing import errors, delaying every pipeline. How do you make DAG deploys safe?",
    solution: "Add a <b>DagBag import-error gate</b> before syncing: <code>python -c \"from airflow.models import DagBag; b=DagBag('dags/'); assert not b.import_errors, b.import_errors\"</code>. A DAG that fails to import can poison the scheduler, so you must <b>never ship one that doesn't parse</b>. Only after the check passes do you sync: <code>aws s3 sync dags/ s3://mwaa-bucket/dags/ --delete</code> for MWAA, or a git-sync sidecar on Kubernetes. Two extra safeguards: keep <b>top-level DAG code cheap</b> (no DB calls at parse time, which slows every scheduler heartbeat), and pin the DAGs to the same <b>release SHA</b> as the dbt/Spark artifacts they orchestrate so a deploy is coherent.",
    stack: ["Airflow (MWAA)", "GitHub Actions", "S3", "Kubernetes"]
  },
  {
    topic: "cicd",
    level: "intermediate",
    title: "Terraform plan-on-PR, apply-on-merge for shared infra",
    problem: "Two engineers ran <code>terraform apply</code> from their laptops against the same shared prod state within a minute of each other and corrupted the state file, taking down provisioning for a day. They also had full admin keys locally. Redesign how infra changes ship.",
    solution: "Move state to a <b>remote backend with locking</b> — S3 + a DynamoDB lock table (or Terraform Cloud) — so a second apply <b>blocks</b> instead of corrupting state. Take apply off laptops entirely: CI runs <code>terraform fmt -check</code> + <code>validate</code> + <code>plan</code> on every PR and <b>posts the plan as a comment</b> for review; <code>apply</code> runs <b>only on merge</b> via a scoped CI service account, not personal admin keys. Split state by environment and blast radius so a prod apply can't touch dev. Pin provider versions and forbid hand edits — any drift the next <code>plan</code> surfaces should be treated as an incident, not silently overwritten.",
    stack: ["Terraform", "S3", "DynamoDB", "GitHub Actions", "AWS IAM"]
  },
  {
    topic: "cicd",
    level: "intermediate",
    title: "End-to-end CI/CD for Snowflake + dbt + Airflow",
    problem: "A 6-person analytics-engineering team ships dbt changes by running them manually in the Snowflake UI. Bugs reach dashboards weekly and nobody can tell what changed. Design a safe delivery pipeline from scratch.",
    solution: "Put the dbt project in git with <b>PR-based branch protection</b>. GitHub Actions CI per PR: <code>sqlfluff lint</code> → <code>dbt parse</code> → <b>Slim CI</b> (<code>dbt build --select state:modified+ --defer</code>) into an ephemeral PR schema → <b>data-diff</b> key marts vs prod. On merge to main, CD runs <code>dbt run &amp;&amp; dbt test --target prod</code>, then syncs orchestration DAGs to Airflow (MWAA) via <code>s3 sync</code>. Terraform manages Snowflake warehouses/roles/DBs for dev/staging/prod from one templated module. Secrets come from <b>GitHub OIDC → a scoped TRANSFORMER_CI role</b> with no long-lived key. Every change is now reviewed, tested, and reversible — the manual-UI failure mode is designed out.",
    stack: ["dbt", "Snowflake", "Airflow (MWAA)", "GitHub Actions", "Terraform", "data-diff"]
  },
  {
    topic: "cicd",
    level: "intermediate",
    title: "SLA/SLO monitoring for a data platform",
    problem: "Consumers complain data is 'sometimes late,' but the team has no numbers to reason about it and no idea when to page someone. Define and enforce reliability targets that both sides trust.",
    solution: "Start by instrumenting <b>SLIs</b> (measured metrics): <b>freshness</b> (minutes since last successful load per table), <b>completeness</b> (rows vs a 7-day baseline), <b>correctness</b> (dbt/GE test pass rate). Set <b>SLOs</b> as internal targets — 'core marts fresh &lt;60 min, 99% of days.' Emit <code>dbt source freshness</code> + custom metrics to a backend (Datadog / a metrics table + Grafana). Wire alerts by severity: a freshness breach → <b>Slack</b> warning, an <b>SLA</b> breach (the external promise) → <b>PagerDuty</b>. Track an <b>error budget</b>; when it's spent, freeze feature work and fix reliability. Publish an SLA dashboard so consumers self-serve status instead of asking.",
    stack: ["dbt", "Great Expectations", "Airflow", "Datadog/Grafana", "Slack", "PagerDuty"]
  },
  {
    topic: "cicd",
    level: "intermediate",
    title: "Decouple deploy from activate with feature flags",
    problem: "A big rewrite of the attribution logic is ready. If you deploy it and it's wrong, rolling back means a full redeploy under pressure at 2am. You want deploying the code and turning it on to be separate, reversible actions. How?",
    solution: "Ship the new logic <b>dark</b>, then activate it with a flip of a <b>feature flag / Airflow Variable</b>. Write the model or DAG to branch on the flag (<code>{% if var('use_new_attribution') %}...{% else %}...{% endif %}</code> or an Airflow <code>Variable.get</code>). Deploy the code with the flag <b>off</b> — it's inert in prod. When ready, flip the flag to activate; if the new logic misbehaves, <b>roll back by flipping the flag back</b>, not by redeploying. This makes activation an instant, low-risk toggle instead of a stressful release, and it lets you canary the flag to one tenant first. Gotcha: keep both code paths tested until you delete the old one, and remove dead flags promptly to avoid config sprawl.",
    stack: ["dbt", "Airflow", "GitHub Actions"]
  },
  {
    topic: "cicd",
    level: "intermediate",
    title: "Build, test, and publish a Spark JAR in CI",
    problem: "A Spark job's logic lives in a JAR that engineers build on their laptops and upload to the cluster by hand, so 'what's actually running in prod' is unknowable and untested. Bring it under CI/CD.",
    solution: "Treat the JAR as a versioned, tested artifact. CI on every PR: <code>sbt test</code> / <code>pytest</code> runs <b>unit tests</b> on the transform logic (no cluster needed — pure functions on small DataFrames), then <code>sbt assembly</code> / <code>poetry build</code> compiles it. On merge, CD <b>publishes the JAR/wheel to an artifact registry tagged with the release SHA</b>, and the Airflow DAG (or spark-submit step) references that exact immutable version — never a laptop build. This gives you reproducibility (prod runs a known artifact), a rollback path (deploy the previous tagged version), and real test coverage. The gotcha: keep integration tests that need a real Spark session small and separate so unit tests stay fast and run on every commit.",
    stack: ["Spark", "GitHub Actions", "Artifact registry", "Airflow"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "cicd",
    level: "advanced",
    title: "Blue-green deploy of a 2 TB Spark-built fact table",
    problem: "A nightly Spark job rebuilds <code>fct_transactions</code> (2 TB) consumed by finance. Last quarter a bad deploy served half-written data for two hours during the rebuild window, and finance closed the books on wrong numbers. Make deploys atomic with instant rollback — consumers must never see partial state.",
    solution: "Use <b>blue-green</b>. The Spark JAR is unit-tested and published to a registry tagged with the release SHA. Airflow orchestrates: run the job writing to a fresh <b>green</b> table (not overwriting the live one); run <b>Great Expectations + row-count/aggregate assertions + data-diff</b> against the current <b>blue</b> table. Only if green passes thresholds do you <b>atomically swap the serving view</b> <code>fct_transactions</code> from blue → green in a single transaction. Consumers query the view and therefore never observe a partial rebuild — the failure mode from last quarter is structurally impossible. If a downstream SLA monitor fires post-swap, Airflow <b>repoints the view back to blue</b>. Retain blue for one cycle as a warm rollback, then reap. Cost tradeoff: you briefly store two copies (~4 TB) — worth it for a book-closing table.",
    stack: ["Spark", "Airflow", "Great Expectations", "data-diff", "Artifact registry", "Snowflake views"]
  },
  {
    topic: "cicd",
    level: "advanced",
    title: "Shadow deployment for a Redshift → Snowflake migration",
    problem: "You must migrate the whole warehouse from Redshift to Snowflake without breaking hundreds of downstream consumers. Unit and integration tests can't be trusted to prove the Snowflake outputs match Redshift's at scale (SQL dialect differences, NULL/casting/timezone edge cases). How do you roll it out with near-zero risk?",
    solution: "Use a <b>shadow deployment</b>. Provision Snowflake via Terraform with <b>schema parity</b> to Redshift. <b>Dual-run</b> the transforms: run dbt against Snowflake in parallel, writing every mart to a side table <b>nobody reads</b>. Continuously <b>data-diff</b> each Snowflake mart against its live Redshift counterpart on <b>real production inputs</b> until they match within tolerance — this validates behavior at prod scale with <b>zero blast radius</b>, catching exactly the dialect/casting edge cases tests miss. Then migrate consumers behind a <b>routing view / BI connection change</b>, <b>canary one team first</b>, watch their SLIs, and cut over the rest in waves. Keep Redshift warm as rollback for a sprint, then decommission it via Terraform. The gotcha: diff on <i>identical inputs</i> — snapshot the sources or run both off the same landed raw data, or you'll chase phantom diffs caused by timing, not logic.",
    stack: ["dbt", "Snowflake", "Redshift", "data-diff", "Terraform", "Airflow"]
  },
  {
    topic: "cicd",
    level: "advanced",
    title: "Safe schema migrations in CD with expand/contract",
    problem: "You need to rename a column and change a type on a heavily-consumed table. A naive migration would drop the old column in the same deploy as the code that stops using it — but consumers and in-flight pipelines still reference the old shape, and a mistake means a destructive, un-rollbackable change on prod data. Design a safe rollout.",
    solution: "Never couple a destructive DDL change to the code that depends on it. Use <b>expand/contract</b> (forward-only, backward-compatible): <b>Expand</b> — add the new nullable column and backfill it, leaving the old one intact. <b>Migrate</b> — deploy code that writes and reads <b>both</b> old and new (dual-write), so every consumer works whether they've cut over or not. <b>Contract</b> — in a <i>later</i> release, once all consumers use the new column, drop the old one. Each step is independently deployable and reversible, and no single deploy breaks a consumer. Test the migration against a <b>staging clone of prod</b> for scale/lock behavior. Tools: dbt <code>on_schema_change</code>, Flyway/Liquibase for versioned DDL, Terraform for warehouse objects. The gotcha: enforce that no PR drops a column still referenced anywhere — grep the repo or use column-level lineage as a gate.",
    stack: ["dbt", "Flyway/Liquibase", "Snowflake", "Terraform"]
  },
  {
    topic: "cicd",
    level: "advanced",
    title: "Debug a 30% revenue drop that CI let through",
    problem: "A PR merges Friday; overnight the exec revenue dashboard drops 30%. The PR compiled cleanly, all schema tests (not_null, unique, accepted_values) were green, and the deploy succeeded. Nobody noticed for a day. Root-cause the CI gap and design prevention so this class of bug can't slip through silently again.",
    solution: "The regression was <b>logical, not syntactic</b>: the code compiled and every <i>existence/uniqueness</i> assertion held, but the <i>values</i> changed — exactly the blind spot of schema tests. The CI gap is that nothing compared <b>aggregate values against a baseline</b>. Three-layer prevention: (1) <b>data-diff</b> on key marts vs prod in CI, failing the build on &gt;X% drift in row count or a key measure like total revenue; (2) a <b>dbt test asserting total revenue is within tolerance of the prior run</b> (a relationship/recency test on the metric), so an aggregate shift is a red build, not a surprise; (3) a <b>production anomaly monitor</b> on the mart so any regression that still slips through alerts in minutes, not a day. The deeper lesson: schema tests protect structure, data-diff + aggregate assertions protect meaning — you need both, and you need a prod safety net because CI never catches everything.",
    stack: ["dbt", "data-diff", "GitHub Actions", "Monte Carlo/anomaly monitor"]
  },
  {
    topic: "cicd",
    level: "advanced",
    title: "Codify hand-built, drifted Kafka + Flink infra across 3 envs",
    problem: "A streaming team has dev/staging/prod Kafka (MSK) + Flink + S3 configured by hand over two years. A prod topic was created with the wrong retention and partition count that staging never had; when traffic spiked, the topic filled and consumers lagged into an outage. Codify everything so this can't recur.",
    solution: "Replace click-ops with <b>one Terraform root module parameterized by <code>env</code></b>, with <b>remote state in S3 + DynamoDB locking</b> and <b>one state file per environment</b>. It provisions MSK/Kafka topics (partition/retention config as code), Flink app infra, S3 buckets with lifecycle policies, and IAM. CI runs <code>fmt -check</code> + <code>validate</code> + <code>plan</code> on every PR (plan posted as a comment); <code>apply</code> runs <b>only on merge via a scoped role</b>. Environments become <b>provably identical</b>, differing only in scale variables (partition counts, instance types, retention). Critically, a <code>plan</code> that shows <b>prod drift</b> is treated as an <b>incident</b> — it means someone hand-edited prod again, which is the exact root cause of the outage. The gotcha: importing existing live resources into state without downtime requires <code>terraform import</code> + a careful first plan, or you'll propose destroying running infra.",
    stack: ["Terraform", "Kafka (MSK)", "Flink", "S3", "AWS IAM", "GitHub Actions"]
  },
  {
    topic: "cicd",
    level: "advanced",
    title: "Coordinated multi-artifact release across dbt + Airflow + Spark",
    problem: "A single feature spans three artifacts: a new Spark JAR, changed dbt models that read its output, and updated Airflow DAGs that orchestrate both. Deploy them independently and there's a window where the DAG calls a JAR method that doesn't exist yet, or dbt reads a column Spark hasn't written. Design a coherent, reversible release.",
    solution: "Version and deploy all three artifacts <b>behind one release SHA</b> so 'what's in prod' is a single coordinate: publish the Spark JAR to the registry tagged with the SHA, deploy the dbt project (pin its <code>manifest.json</code>), and sync the Airflow DAGs — all carrying the same tag. To eliminate the ordering window, <b>decouple deploy from activate with a feature flag / Airflow Variable</b>: ship all three <b>dark</b> (new code present but the old path still runs), verify each artifact is loaded and healthy, then <b>flip one flag</b> to switch the whole flow to the new logic atomically. Roll back by <b>flipping the flag, not redeploying</b> three things under pressure. Combine with expand/contract on any schema change so the dark period is backward-compatible. The gotcha: the flag must be read <i>consistently</i> across all three layers (same source of truth) or you'll get a half-switched, inconsistent pipeline.",
    stack: ["dbt", "Airflow", "Spark", "Artifact registry", "GitHub Actions"]
  }
);
