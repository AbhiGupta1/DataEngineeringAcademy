window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "containers",
    level: "beginner",
    title: "Local end-to-end streaming dev environment",
    problem: "Engineers must develop a Kafka → Spark Structured Streaming → Postgres pipeline on their laptops with <b>no cloud access</b>, and you want the local setup to behave like production. How do you wire the services together so they find each other, and what persists across restarts?",
    solution: "Use <b>docker-compose</b> to declare Kafka (KRaft, no Zookeeper), Spark, Postgres, and Airflow as services on one <b>user-defined bridge network</b>. Containers resolve each other <b>by service name</b> as DNS — Spark connects to <code>kafka:9092</code> and <code>postgres:5432</code>, never <code>localhost</code>. Use a <b>named volume</b> for Postgres/Kafka data (survives <code>docker compose down</code>) and a <b>bind mount</b> for code so edits live-reload. The same images later deploy unchanged to Kubernetes — only the orchestration layer changes, giving real dev/prod parity.",
    stack: ["docker-compose", "Kafka", "Spark", "Postgres"]
  },
  {
    topic: "containers",
    level: "beginner",
    title: "Why the app can't reach Postgres on localhost",
    problem: "A dev's Airflow container fails with <code>connection refused</code> when its DAG connects to <code>localhost:5432</code>, even though the Postgres container is clearly running in the same compose stack. What's wrong and what's the fix?",
    solution: "Inside a container, <code>localhost</code> means <i>that container's own</i> network namespace — not the host and not a sibling container. Postgres lives in a different container, so <code>localhost:5432</code> hits nothing. On a compose <b>user-defined network</b>, containers reach each other by <b>service name</b>: connect to <code>postgres:5432</code>. <code>localhost</code> only works for a client and server that share one pod/container. Publishing a port (<code>5432:5432</code>) is for reaching the DB from the <i>host machine</i>, not from a sibling container.",
    stack: ["docker-compose", "Postgres"]
  },
  {
    topic: "containers",
    level: "beginner",
    title: "Docker layer order slows every build",
    problem: "A data image takes 4 minutes to rebuild on <i>every</i> code change because <code>pip install</code> of 40 packages reruns each time. The Dockerfile does <code>COPY . .</code> then <code>RUN pip install -r requirements.txt</code>. Why is the cache useless, and how do you fix it?",
    solution: "<code>COPY . .</code> copies the source <i>before</i> installing deps, so any code edit changes that layer and <b>invalidates every layer below it</b> — including the expensive pip install. Order instructions <b>least- to most-frequently-changed</b>: copy <code>requirements.txt</code> alone, run <code>pip install</code>, <i>then</i> copy source last. Now a code edit reuses the cached dependency layer and rebuilds in seconds. Add a <code>.dockerignore</code> so unrelated files (<code>.git</code>, data, <code>__pycache__</code>) don't bust the cache either.",
    stack: ["Docker"]
  },
  {
    topic: "containers",
    level: "beginner",
    title: "Nightly job silently changed behavior overnight",
    problem: "A production Spark job was deployed against image <code>myjob:latest</code>. Nothing was redeployed, but this morning's run behaves differently and output changed. No code was touched. What's the likely cause and the fix?",
    solution: "The <code>latest</code> tag is <b>mutable</b> — someone pushed a new build to that same tag, so the next pod pull silently picked up a different image. Tags break reproducibility. Deploy by <b>immutable digest</b> (<code>myjob@sha256:…</code>): a digest is content-addressed and can never point to a different image. Keep human-readable semantic tags (<code>1.4.2</code>) for people, but pin the actual deployment to a digest so a run is always byte-identical to what you tested.",
    stack: ["Docker", "Spark"]
  },
  {
    topic: "containers",
    level: "beginner",
    title: "Spark executor pod dies with exit code 137",
    problem: "A Spark-on-K8s executor pod keeps getting killed. <code>kubectl describe pod</code> shows <code>Reason: OOMKilled</code> and exit code <b>137</b>, yet the Spark UI shows heap usage well under <code>spark.executor.memory</code>. Why is it dying and how do you stop it?",
    solution: "Exit 137 = the kernel <b>OOM-killed</b> the container for exceeding its <b>pod memory limit</b>. The JVM heap (<code>spark.executor.memory</code>) is only part of the footprint — <b>off-heap</b> buffers, <b>PySpark Python workers</b>, and <code>spark.executor.memoryOverhead</code> all count against the container limit but not the heap gauge. The kernel kills the container before the JVM notices pressure. Fix: raise <code>spark.executor.memoryOverhead</code> (default is often too low for PySpark/Pandas UDFs) and the pod memory <b>limit</b> to match, or reduce cores per executor so each task needs less overhead.",
    stack: ["Spark-on-K8s", "Kubernetes"]
  },
  {
    topic: "containers",
    level: "beginner",
    title: "requests vs limits for a batch pod",
    problem: "A data team sets a Spark driver pod with <code>requests: {cpu: 2, memory: 4Gi}</code> and no limits. Sometimes the node gets overcommitted and pods elsewhere are evicted; sometimes the driver is throttled. Explain requests vs limits and what to set here.",
    solution: "<b>Requests</b> are what the scheduler <i>reserves</i> to place the pod — the guaranteed floor. <b>Limits</b> are the hard ceiling: over the <b>CPU</b> limit the container is <b>throttled</b>; over the <b>memory</b> limit it's <b>OOM-killed</b>. With no limits, the pod is <i>Burstable</i> and can consume a whole node, starving neighbors. For a predictable batch driver, set memory <code>request == limit</code> (Guaranteed QoS, no eviction surprises) and a realistic CPU request; a CPU limit is optional but caps noisy-neighbor bursts. Too-high requests waste capacity; too-low risks eviction — tune from observed usage.",
    stack: ["Kubernetes", "Spark"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "containers",
    level: "intermediate",
    title: "Reproducible nightly Spark aggregation on K8s via Airflow",
    problem: "A finance team's nightly Spark job produces <b>different numbers depending on which worker ran it</b>, traced to mismatched connector JAR versions across nodes. The output must be auditable and bit-reproducible. How do you architect the build and orchestration?",
    solution: "Bake a single <b>multi-stage image</b> pinning Spark 3.5, the exact JDBC/Iceberg JARs, and Python deps; push to ECR and reference by <b>digest</b>. Airflow (KubernetesExecutor) launches the job via a <code>KubernetesPodOperator</code> or the Spark Operator's <code>SparkApplication</code> CRD; the driver spins <b>ephemeral executor pods</b> from that same digest. Because every executor runs the identical image, results are bit-identical. Write to an Iceberg table partitioned by <code>logical_date</code> so an accidental re-run does an idempotent overwrite rather than duplicating rows.",
    stack: ["Docker", "Kubernetes", "Spark-on-K8s", "Airflow", "Iceberg/S3"]
  },
  {
    topic: "containers",
    level: "intermediate",
    title: "Containerized dbt + Snowflake in CI/CD",
    problem: "dbt runs are inconsistent: contributors have different dbt-core and dbt-snowflake adapter versions locally, and CI green doesn't guarantee prod behavior. You want one artifact that runs identically for a dev, in CI, and in production. What's the design?",
    solution: "Build a slim <code>dbt:1.8</code> image with the Snowflake adapter <b>pinned</b> and no build tools (multi-stage). CI runs <code>dbt build</code> <i>inside that image</i> with the profile's secrets injected from the CI secret store; production invokes the <b>same image</b> via an Airflow <code>KubernetesPodOperator</code>, pulling Snowflake creds from a K8s Secret (ideally via the external-secrets/CSI driver, not committed). CI and prod now execute byte-identical dbt — zero version drift — and Helm manages the surrounding platform.",
    stack: ["Docker", "dbt", "Snowflake", "Airflow", "Helm"]
  },
  {
    topic: "containers",
    level: "intermediate",
    title: "KubernetesExecutor vs CeleryExecutor for a mixed workload",
    problem: "An Airflow deployment runs thousands of tiny sensor/branch tasks per hour <i>plus</i> a few heavy hourly Spark/dbt jobs that each need a different image and 8 GB RAM. A single CeleryExecutor worker pool can't satisfy both cheaply. What executor strategy do you choose and why?",
    solution: "Don't force one model. <b>CeleryExecutor</b> keeps a warm worker pool — great for the flood of tiny tasks where <b>pod-startup latency</b> (5–20s) would dominate. But route the heavy jobs to <code>KubernetesPodOperator</code> tasks that launch a <b>dedicated pod per task</b> with its own image and resource requests, then scale to zero. Alternatively run the whole thing on <b>KubernetesExecutor</b> for per-task isolation and accept startup latency on the small tasks. The tradeoff is <b>idle cost + shared env</b> (Celery) vs <b>isolation + latency</b> (Kubernetes); a hybrid gets the best of both.",
    stack: ["Airflow", "Kubernetes"]
  },
  {
    topic: "containers",
    level: "intermediate",
    title: "StatefulSet for a self-hosted Kafka cluster",
    problem: "You're running Kafka in-cluster for a dev/staging environment. Using a <b>Deployment</b> of 3 replicas, brokers keep losing their logs on reschedule and clients see broker-id churn. Why is a Deployment wrong here, and what fixes it?",
    solution: "A <b>Deployment</b> treats pods as <i>interchangeable</i>: random names, shared/ephemeral storage, no ordering. Kafka brokers each own <b>identity and their own log directory</b> — rescheduling under a Deployment gives a new name and empty disk, so partitions and offsets vanish. Use a <b>StatefulSet</b>: it gives stable network identity (<code>kafka-0</code>, <code>kafka-1</code>) and, via <code>volumeClaimTemplates</code>, <b>one PVC per pod</b> that reattaches on reschedule. Pair with a <b>headless Service</b> so each broker is addressable. Now <code>kafka-0</code> always comes back as itself with its own data — exactly what stateful services need.",
    stack: ["Kubernetes", "Kafka"]
  },
  {
    topic: "containers",
    level: "intermediate",
    title: "Slimming a bloated Spark image for 200 executors",
    problem: "Your Spark app image is 3.2 GB (built <code>FROM python:3.11</code> with build-essential, git, and a full conda). Every job pulls it onto up to 200 executor pods and startup is slow and flaky. Keep functionality identical but shrink it. What do you change?",
    solution: "Use a <b>multi-stage build</b>: a heavy <i>builder</i> stage compiles wheels (<code>pip wheel</code>), and a clean <code>-slim</code>/distroless <i>runtime</i> stage does <code>COPY --from=builder</code> of only the wheels + app — leaving compilers, git, and caches behind. Pin versions, add a <code>.dockerignore</code>, install with <code>--no-cache-dir</code>, and run as a <b>non-root</b> user. This typically cuts 5–10× (fewer CVEs, faster pulls onto every pod). Reference the result by <b>digest</b>. Trade-off: distroless has no shell, so debug with an <b>ephemeral debug container</b> rather than <code>kubectl exec sh</code>.",
    stack: ["Docker", "Spark-on-K8s", "Kubernetes"]
  },
  {
    topic: "containers",
    level: "intermediate",
    title: "Injecting Snowflake/Kafka secrets into pods safely",
    problem: "A KubernetesPodOperator dbt task and a Spark job both need Snowflake and Kafka SASL credentials. A teammate committed them as plaintext in a ConfigMap and hard-coded another in the image. Auditors flagged it. How should secrets actually be delivered?",
    solution: "Never bake secrets into images (they're baked into layers, pullable by anyone) and never use a <b>ConfigMap</b> (plaintext, meant for non-sensitive config). Use a <b>Secret</b>, but know it's only <b>base64-encoded</b> in etcd, not encrypted — so enable <b>etcd encryption-at-rest</b> and lock down RBAC. Better: keep the source of truth in <b>Vault / a cloud secrets manager</b> and sync via the <b>External Secrets Operator</b> or mount via the <b>Secrets Store CSI driver</b>, so pods get creds at runtime and rotation is centralized. Inject into pods as env vars or mounted files, scoped by namespace.",
    stack: ["Kubernetes", "dbt", "Snowflake", "Kafka"]
  },
  {
    topic: "containers",
    level: "intermediate",
    title: "CronJob that occasionally double-runs and corrupts output",
    problem: "A nightly Kubernetes <b>CronJob</b> that loads data into a warehouse table sometimes fires a second run while the first is still going (a slow night), and the two runs corrupt each other's output. How do you make it safe?",
    solution: "Set <code>concurrencyPolicy: Forbid</code> so a new run is <b>skipped</b> while the previous is active (or <code>Replace</code> if you'd rather kill the old one). Cap retries with <code>backoffLimit</code> and bound runtime with <code>activeDeadlineSeconds</code> so a hung job can't wedge the schedule. Most importantly, make the job <b>idempotent</b>: write to a partition keyed by run date and <b>overwrite atomically</b> (or MERGE), so even an accidental double-run is harmless. Concurrency control prevents the overlap; idempotency makes correctness independent of it.",
    stack: ["Kubernetes", "Airflow"]
  },
  {
    topic: "containers",
    level: "intermediate",
    title: "Spark Operator (SparkApplication CRD) vs raw spark-submit",
    problem: "Your platform team wants Spark jobs deployed via GitOps (declarative YAML in a repo, reconciled by Argo CD) with consistent defaults, retries, and monitoring. Today everyone runs imperative <code>spark-submit</code> from a bastion. What do you adopt and what do you gain?",
    solution: "Adopt the <b>Spark Operator</b>: install its controller, then express each job as a <code>SparkApplication</code> <b>CRD</b> (image, driver/executor resources, deps, restart policy) and <code>kubectl apply</code> it. This is the <b>Operator pattern</b> — a CRD plus a reconciling controller that encodes ops knowledge — so it fits GitOps: Argo CD syncs the YAML, the operator drives the driver/executor lifecycle, exposes status/metrics, and restarts on failure per <code>restartPolicy</code>. Versus <code>spark-submit</code> you trade imperative launch for <b>declarative, auditable, self-healing</b> jobs. spark-submit is still fine for ad-hoc/interactive runs.",
    stack: ["Kubernetes", "Spark-on-K8s", "Airflow"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "containers",
    level: "advanced",
    title: "Autoscaling a stream processor on consumer lag, not CPU",
    problem: "A Flink consumer can't keep up during traffic spikes (lag climbs into the millions) but wastes money running flat-out at 3 a.m. An HPA on CPU barely moves because the job is I/O-bound, not CPU-bound. Design correct autoscaling.",
    solution: "CPU is a poor proxy for a streaming backlog. Run the job under the <b>Flink Operator</b> (<code>FlinkDeployment</code>) so upgrades and rescales are <b>checkpoint/savepoint-safe</b>. Drive scaling with <b>KEDA</b> reading <b>Kafka consumer-group lag</b>: scale pods from a low floor up to a ceiling as lag grows, and back down as it drains. Pair with the <b>cluster-autoscaler</b> so nodes follow pods. Watch <b>partition count as the parallelism ceiling</b> (more consumers than partitions idle) and add a stabilization window so you don't thrash on bursty lag. You now add capacity exactly when the backlog grows, not on a lagging CPU signal.",
    stack: ["Kubernetes", "Flink Operator", "Kafka", "KEDA"]
  },
  {
    topic: "containers",
    level: "advanced",
    title: "Image pulls slow and flaky across 200 executor pods",
    problem: "A large Spark job scales to 200 executors, but pods sit in <code>ImagePullBackOff</code> / pull for minutes because a 3 GB image is fetched 200 times from a cross-region Docker Hub, occasionally hitting rate limits. Job startup dominates runtime. What's your fix set?",
    solution: "Attack it on three fronts. <b>Shrink</b>: multi-stage/distroless build to 5–10× smaller, pin by <b>digest</b>. <b>Localize</b>: host a <b>regional</b> registry next to the cluster (in-region ECR/Artifact Registry) to kill egress latency and Docker Hub rate limits, and set <code>imagePullPolicy: IfNotPresent</code> so warm nodes skip re-pulling. <b>Stream</b>: for unavoidably large images use <b>lazy pulling / image streaming</b> (SOCI on ECR, eStargz) so a pod can start before the whole image lands. Optionally pre-warm nodes with a DaemonSet. This turns a per-pod minutes-long pull into seconds.",
    stack: ["Docker", "Spark-on-K8s", "Kubernetes"]
  },
  {
    topic: "containers",
    level: "advanced",
    title: "Spark executors OOM-killed at scale despite tuned heap",
    problem: "A PySpark job with heavy Pandas UDFs runs fine on 10% of data but at full scale executors are OOM-killed (137) intermittently — more often on skewed keys. Heap is tuned and <code>spark.executor.memory</code> looks safe. Diagnose to root cause and fix.",
    solution: "The pod memory <b>limit</b> caps <i>total</i> container memory: JVM heap + off-heap + <b>Python worker RSS</b> (Pandas UDFs materialize partitions in Python outside the JVM) + <code>memoryOverhead</code>. <b>Data skew</b> makes a few tasks hold huge partitions, so those Python processes spike RSS and blow the limit — hence intermittent, key-dependent kills. Fixes: raise <code>spark.executor.memoryOverhead</code> / <code>pyspark.memory</code> and the pod limit; <b>reduce cores per executor</b> so fewer concurrent Python workers share the pod; and <b>address the skew</b> (salting, AQE skew-join, repartition) so no single partition is monstrous. Treat OOMKilled as a <i>whole-pod</i> budget problem, not a heap problem.",
    stack: ["Spark-on-K8s", "Kubernetes"]
  },
  {
    topic: "containers",
    level: "advanced",
    title: "Ephemeral executor pods lose shuffle data on scale-down",
    problem: "Under dynamic allocation on Kubernetes, Spark scales executors down mid-job and later throws <code>FetchFailedException</code>, forcing expensive stage recomputes. Removing an executor deleted the shuffle files it hosted. How do you keep aggressive autoscaling without losing shuffle data?",
    solution: "Classic Spark keeps shuffle files on the executor's local disk, so decommissioning an executor <b>destroys data still needed downstream</b> — fetch failures and recompute cascades. Options: enable <b>shuffle-file migration on decommission</b> (Spark moves blocks off a doomed executor before it dies) and <b>graceful decommission</b>; or offload shuffle to durable storage / a remote shuffle service so executor lifetime is decoupled from shuffle data. Also size <code>emptyDir</code>/local volumes for shuffle and prefer <b>fewer, larger executors</b> so scale-down evicts less. The root cause is coupling ephemeral compute to non-ephemeral intermediate data on K8s — break that coupling.",
    stack: ["Spark-on-K8s", "Kubernetes"]
  },
  {
    topic: "containers",
    level: "advanced",
    title: "Multi-tenant cluster: one team starves everyone",
    problem: "Airflow, Spark, and a Kafka platform share one Kubernetes cluster. A buggy Spark job requested 200 pods with no limits and starved Airflow schedulers; a runaway consumer filled a node's memory and evicted neighbors. Design isolation so one tenant can't take down others.",
    solution: "Enforce isolation in layers. Give each tenant a <b>Namespace</b> with a <b>ResourceQuota</b> (cap total CPU/mem/pod count) and a <b>LimitRange</b> (default + max per pod, and require requests) so no job can request the cluster. Use <b>priority classes</b> so control-plane/critical pods (Airflow scheduler, Kafka brokers) outrank batch and won't be evicted first. Isolate hardware with <b>node pools + taints/tolerations</b> (batch Spark on spot nodes, brokers on stable on-demand nodes with anti-affinity). Add <b>NetworkPolicies</b> for blast-radius, and set Guaranteed QoS on stateful pods. Quotas bound demand; priority + node isolation protect the critical path.",
    stack: ["Kubernetes", "Spark", "Airflow", "Kafka"]
  },
  {
    topic: "containers",
    level: "advanced",
    title: "Rolling out a new image without corrupting a StatefulSet DB",
    problem: "You must upgrade the image of a StatefulSet running a self-hosted stateful service (Postgres for Airflow metadata, plus a Kafka cluster) across a minor version. A naive rolling update risks quorum loss and half-migrated schemas. How do you upgrade safely?",
    solution: "Deployments do rolling updates blindly; a StatefulSet updates pods <b>one at a time in reverse ordinal order</b> — use that. For <b>Kafka</b>, upgrade broker-by-broker with <code>partition: N</code> in the update strategy (or <b>OnDelete</b>) so you gate each pod, waiting for <b>under-replicated partitions to return to 0</b> and quorum to be healthy before the next — respecting <code>podManagementPolicy</code> and PodDisruptionBudgets. For <b>Postgres</b>, run schema migrations as an idempotent, <b>backwards-compatible</b> pre-step (expand/contract pattern) so old and new pods coexist mid-roll; back up first and pin by digest for instant rollback. Never delete PVCs — <code>volumeClaimTemplates</code> reattach each pod's own volume. The theme: gate progress on <b>service-health signals</b>, not just pod-Ready.",
    stack: ["Kubernetes", "Kafka", "Airflow", "Postgres"]
  }
);
