# Docker & Kubernetes for Data Engineering — Complete Study Guide

## Overview

**Containers** package an application together with its runtime, libraries, and OS-level dependencies into a single immutable artifact (an **image**) that runs identically on a laptop, a CI runner, and a production cluster. **Docker** is the dominant tool for building and running containers; **Kubernetes (K8s)** is the dominant platform for scheduling and operating them at scale.

For data engineering they solve one core problem: **reproducibility**. A Spark job, an Airflow DAG, or a dbt run depends on a specific Python/JVM version, connector JARs, driver versions, and system libraries. "Works on my machine" is fatal in a pipeline that must produce byte-identical results every night. A container pins all of it. Containers also give you **isolation** (two jobs needing conflicting `pandas` versions coexist), **elastic scale** (Kubernetes spins pods up/down per job), and **portability** (the same image runs on EMR-on-EKS, GKE, or on-prem).

Where it sits in a modern platform: containers are the **packaging + execution substrate** beneath everything else. Spark-on-Kubernetes, Airflow's `KubernetesExecutor`, the Flink/Spark Operators, dbt containers in CI, and streaming apps all run *as* containers, scheduled *by* Kubernetes.

**When to use:** any workload you want reproducible, isolated, elastically scaled, or portable across clouds — batch jobs, streaming apps, orchestrators, model serving.
**When to avoid / be careful:** a single tiny cron script on one box (a VM + venv may be simpler); ultra-low-latency workloads sensitive to the (small) container/network overhead; and stateful databases where a managed service is usually better than self-hosting a StatefulSet.

## Core Concepts

### Containers vs Virtual Machines

| Aspect | Virtual Machine | Container |
|---|---|---|
| Isolation unit | Full guest OS on a hypervisor | Process + namespaces/cgroups on the host kernel |
| Kernel | Its own | **Shared** with host |
| Size | GBs | MBs–hundreds of MB |
| Startup | Seconds–minutes | Milliseconds–seconds |
| Density | Tens per host | Hundreds+ per host |
| Isolation strength | Stronger (hardware-level) | Weaker (kernel-level) |
| Best for | Strong multi-tenant isolation, running a different OS | Fast, dense, reproducible app packaging |

A container is *not* a lightweight VM — it is a **normal Linux process** whose view of the filesystem, network, PIDs, and users is constrained by kernel **namespaces**, and whose CPU/memory is capped by **cgroups**.

### Images, layers & caching

An **image** is a stack of read-only **layers**, each produced by one instruction in the Dockerfile. At runtime a thin writable layer is added on top (copy-on-write). Layers are content-addressed and **cached**: if an instruction and its inputs are unchanged, Docker reuses the cached layer. The golden rule: **order instructions from least-frequently-changed to most-frequently-changed** so a code edit doesn't bust your dependency-install layer.

### Registries

A **registry** stores and distributes images (Docker Hub, AWS ECR, GCP Artifact Registry, Azure ACR, GitHub GHCR, Harbor). Images are referenced as `registry/repository:tag@digest`. Always deploy by **immutable digest** (`@sha256:...`) in production — tags like `latest` are mutable and destroy reproducibility.

### Kubernetes object model (the mental map)

| Object | What it is |
|---|---|
| **Pod** | Smallest deployable unit — one or more co-located containers sharing network + volumes |
| **ReplicaSet** | Keeps N identical pods running |
| **Deployment** | Declarative manager of ReplicaSets; rolling updates & rollbacks (stateless apps) |
| **StatefulSet** | Like a Deployment but with stable identity + stable storage (Kafka, Zookeeper, DBs) |
| **Service** | Stable virtual IP/DNS load-balancing to a set of pods |
| **ConfigMap / Secret** | Non-secret / secret config injected as env vars or files |
| **Namespace** | Virtual cluster for isolation, quotas, RBAC |
| **Job / CronJob** | Run-to-completion / scheduled batch work |
| **PVC / PV / StorageClass** | Request / provision / template durable storage |
| **HPA** | Horizontal Pod Autoscaler — scales replicas on metrics |

## Architecture

```
                        ┌──────────────────── Control Plane ────────────────────┐
   kubectl / CI ──────► │  API Server  ◄─►  etcd (cluster state, source of truth)│
   (apply YAML)         │      │                                                 │
                        │  Scheduler  ── picks a node for each new Pod           │
                        │  Controller Manager ── reconciles desired vs actual    │
                        └──────────┬────────────────────────────────────────────┘
                                   │ (desired state)
        ┌──────────────────────────┼──────────────────────────┐
        ▼                          ▼                           ▼
   ┌─ Worker Node ─┐        ┌─ Worker Node ─┐          ┌─ Worker Node ─┐
   │ kubelet       │        │ kubelet       │          │ kubelet       │
   │ container rt  │        │ container rt  │          │ container rt  │  (containerd)
   │ kube-proxy    │        │ kube-proxy    │          │ kube-proxy    │
   │ ┌───────────┐ │        │ ┌───────────┐ │          │ ┌───────────┐ │
   │ │ Pod: driver│ │       │ │ Pod: exec1 │ │         │ │ Pod: exec2 │ │
   │ └───────────┘ │        │ └───────────┘ │          │ └───────────┘ │
   └───────────────┘        └───────────────┘          └───────────────┘
         Spark driver requests executors ► API server ► scheduler ► executor pods
```

The **control plane** is the brain: the **API server** is the single front door, **etcd** is the durable state store, the **scheduler** binds pods to nodes, and **controllers** continuously reconcile actual state toward declared state. On each **worker node**, the **kubelet** starts containers via the **container runtime** (containerd), and **kube-proxy** wires up Service networking. You declare *desired state* in YAML; Kubernetes' control loops make reality match it.

## Hands-on / Code

### A slim, multi-stage Dockerfile for a Python data job

```dockerfile
# ---- builder: compile deps into a wheelhouse ----
FROM python:3.11-slim AS builder
WORKDIR /app
RUN pip install --no-cache-dir uv
COPY requirements.txt .
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

# ---- runtime: copy only what we need ----
FROM python:3.11-slim AS runtime
# system libs some data libs need (e.g. libgomp for lightgbm)
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
# non-root user — never run data jobs as root
RUN useradd --create-home --uid 10001 appuser
WORKDIR /app
COPY --from=builder /wheels /wheels
COPY requirements.txt .
RUN pip install --no-cache-dir --no-index --find-links=/wheels -r requirements.txt \
    && rm -rf /wheels
# copy code LAST so edits don't bust the dependency layer
COPY --chown=appuser:appuser src/ ./src/
USER appuser
ENTRYPOINT ["python", "-m", "src.job"]
```

```bash
# build, tag, push
docker build -t myjob:1.4.2 .
docker tag  myjob:1.4.2 123456789.dkr.ecr.us-east-1.amazonaws.com/myjob:1.4.2
aws ecr get-login-password | docker login --username AWS --password-stdin 123456789.dkr.ecr.us-east-1.amazonaws.com
docker push 123456789.dkr.ecr.us-east-1.amazonaws.com/myjob:1.4.2

# inspect layers & sizes
docker history myjob:1.4.2
dive myjob:1.4.2        # interactive layer explorer
```

### Local stack with docker-compose (Spark + Kafka + Airflow + Postgres)

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    volumes: [pgdata:/var/lib/postgresql/data]
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "airflow"]
      interval: 5s
      retries: 5

  kafka:                                  # KRaft mode — no Zookeeper
    image: bitnami/kafka:3.7
    environment:
      KAFKA_CFG_NODE_ID: "1"
      KAFKA_CFG_PROCESS_ROLES: "broker,controller"
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: "1@kafka:9093"
      KAFKA_CFG_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093"
      KAFKA_CFG_ADVERTISED_LISTENERS: "PLAINTEXT://kafka:9092"
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
    ports: ["9092:9092"]

  spark:
    image: bitnami/spark:3.5
    environment:
      SPARK_MODE: master
    ports: ["7077:7077", "8080:8080"]

  airflow:
    image: apache/airflow:2.9.3
    depends_on:
      postgres: { condition: service_healthy }
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    volumes:
      - ./dags:/opt/airflow/dags
    ports: ["8081:8080"]
    command: bash -c "airflow db migrate && airflow standalone"

volumes:
  pgdata:                                 # named volume survives `down`
```

```bash
docker compose up -d
docker compose ps
docker compose logs -f airflow
docker compose down            # keep volumes
docker compose down -v         # also delete named volumes (data loss!)
```

### Volumes & networking (the two things that trip people up)

```bash
# BIND MOUNT: host path -> container (great for dev; code live-reloads)
docker run -v "$(pwd)/dags:/opt/airflow/dags" apache/airflow:2.9.3
# NAMED VOLUME: Docker-managed, survives container removal (use for state/data)
docker volume create pgdata
docker run -v pgdata:/var/lib/postgresql/data postgres:16
# tmpfs: in-memory, never persisted (secrets, scratch)
docker run --tmpfs /scratch busybox
```
Compose puts every service on one **user-defined bridge network** where containers reach each other **by service name** (`postgres`, `kafka`) as DNS — that's why the Airflow connection string above uses `@postgres`, not `localhost`.

### Kubernetes objects

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: api, namespace: data }
spec:
  replicas: 3
  selector: { matchLabels: { app: api } }
  template:
    metadata: { labels: { app: api } }
    spec:
      containers:
        - name: api
          image: 123.dkr.ecr.us-east-1.amazonaws.com/api@sha256:abc123   # pin by digest
          envFrom:
            - configMapRef: { name: api-config }
            - secretRef:    { name: api-secrets }
          resources:
            requests: { cpu: "500m", memory: "1Gi" }   # scheduler reserves this
            limits:   { cpu: "2",    memory: "2Gi" }    # throttle/OOM-kill above this
          readinessProbe:
            httpGet: { path: /health, port: 8080 }
---
apiVersion: v1
kind: Service
metadata: { name: api, namespace: data }
spec:
  selector: { app: api }
  ports: [{ port: 80, targetPort: 8080 }]
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: { name: api, namespace: data }
spec:
  scaleTargetRef: { apiVersion: apps/v1, kind: Deployment, name: api }
  minReplicas: 3
  maxReplicas: 20
  metrics:
    - type: Resource
      resource: { name: cpu, target: { type: Utilization, averageUtilization: 70 } }
```

### CronJob (a nightly batch pipeline)

```yaml
apiVersion: batch/v1
kind: CronJob
metadata: { name: nightly-etl, namespace: data }
spec:
  schedule: "0 2 * * *"
  concurrencyPolicy: Forbid        # don't overlap runs
  jobTemplate:
    spec:
      backoffLimit: 3              # retries before the Job fails
      activeDeadlineSeconds: 3600
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: etl
              image: myjob:1.4.2
              args: ["--date", "$(date -d yesterday +%F)"]
```

### Spark-on-Kubernetes (spark-submit)

```bash
spark-submit \
  --master k8s://https://<api-server>:443 \
  --deploy-mode cluster \
  --name daily-agg \
  --conf spark.executor.instances=10 \
  --conf spark.kubernetes.namespace=data \
  --conf spark.kubernetes.container.image=myrepo/spark:3.5-app \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.kubernetes.executor.request.cores=2 \
  --conf spark.executor.memory=6g \
  local:///opt/app/daily_agg.py
```
The driver runs as a pod; it calls the API server to create **executor pods** on demand and deletes them when the job ends — no standing cluster.

### Airflow KubernetesPodOperator

```python
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

run_dbt = KubernetesPodOperator(
    task_id="dbt_run",
    namespace="data",
    image="myrepo/dbt:1.8",
    cmds=["dbt"], arguments=["run", "--select", "marts"],
    container_resources=k8s.V1ResourceRequirements(
        requests={"cpu": "500m", "memory": "1Gi"},
        limits={"cpu": "2", "memory": "2Gi"},
    ),
    get_logs=True,
    is_delete_operator_pod=True,   # clean up after success
)
```

### Helm — deploy a chart

```bash
helm repo add bitnami https://charts.bitnami.com/bitnami
helm install kafka bitnami/kafka -n data --create-namespace \
     -f values-prod.yaml --version 30.0.0
helm upgrade kafka bitnami/kafka -n data -f values-prod.yaml
helm rollback kafka 1 -n data          # roll back to revision 1
helm template kafka bitnami/kafka -f values-prod.yaml   # render YAML, no install
```

## Q&A

### Basic

**Q: What is a container?**
A container is a lightweight, isolated process that bundles an application with all its dependencies and runs on a **shared host kernel**, isolated via Linux **namespaces** (filesystem, network, PID, users) and resource-limited via **cgroups**. It is portable and reproducible: the same image runs identically anywhere the container runtime exists.

**Q: How do containers differ from VMs?**
A VM virtualizes hardware and runs a **full guest OS** on a hypervisor — strong isolation but GBs in size and seconds-plus to boot. A container shares the host kernel and virtualizes only the OS *view* — MBs, millisecond startup, far higher density, but weaker isolation. Data engineers pick containers for reproducible, fast, dense packaging.

**Q: What is a Docker image vs a container?**
An **image** is the immutable, layered template (blueprint). A **container** is a running (or stopped) instance of that image with a thin writable layer on top. One image → many containers.

**Q: What is a Dockerfile?**
A text file of instructions (`FROM`, `RUN`, `COPY`, `ENV`, `ENTRYPOINT`, ...) that Docker executes top-to-bottom to build an image. Each instruction produces a cacheable layer.

**Q: What is a registry?**
A server that stores and distributes images (ECR, GHCR, Artifact Registry, Docker Hub, Harbor). You `push` built images and nodes `pull` them by `repo:tag@digest`.

**Q: What is a Pod in Kubernetes?**
The smallest deployable unit: one or more tightly-coupled containers that share a network namespace (same IP/localhost) and can share volumes. You rarely create pods directly — a controller (Deployment/Job/StatefulSet) manages them.

**Q: What's the difference between a Deployment and a StatefulSet?**
A **Deployment** manages interchangeable, stateless pods (any replica is equivalent) with rolling updates. A **StatefulSet** gives each pod a **stable identity** (`kafka-0`, `kafka-1`), ordered startup/shutdown, and stable per-pod storage — required for Kafka, Zookeeper, and databases.

### Intermediate

**Q: How does Docker layer caching work and how do you exploit it?**
Each Dockerfile instruction is a content-addressed layer. On rebuild, Docker reuses a cached layer if the instruction and its inputs are unchanged; the first change invalidates that layer **and all below it**. So you copy `requirements.txt` and install deps *before* copying source code — editing code then reuses the expensive dependency layer.

**Q: What is a multi-stage build and why does it matter for data images?**
Multiple `FROM` stages in one Dockerfile. A heavy **builder** stage compiles wheels/JARs/binaries; the final **runtime** stage `COPY --from=builder` copies only the artifacts, leaving compilers and build caches behind. Result: images that are dramatically smaller (fewer CVEs, faster pulls) — critical when Kubernetes pulls the image onto every executor pod.

**Q: requests vs limits — what actually happens?**
**Requests** are what the scheduler *reserves* to place a pod (guaranteed floor). **Limits** are the hard ceiling: exceed the **CPU** limit and you're **throttled**; exceed the **memory** limit and the container is **OOM-killed**. Setting requests too high wastes cluster capacity; too low risks noisy-neighbor eviction.

**Q: How does a Service route traffic to pods?**
A Service has a stable virtual IP + DNS name and a **label selector**. An endpoints controller tracks which pods match the selector; `kube-proxy` programs each node so traffic to the Service IP is load-balanced across the current healthy pod IPs — pods can churn without clients changing anything.

**Q: ConfigMap vs Secret?**
Both inject config as env vars or mounted files. A **ConfigMap** holds non-sensitive data in plaintext. A **Secret** holds sensitive data base64-encoded (encoding, *not* encryption by default) — enable encryption-at-rest in etcd and, better, back it with an external store (Vault, cloud secrets managers via CSI driver).

**Q: What are namespaces used for?**
Virtual clusters inside one physical cluster: scope names, apply **ResourceQuotas/LimitRanges**, and enforce **RBAC** and NetworkPolicies. Teams/environments (dev/stage/prod, or `airflow`/`spark`/`kafka`) get isolation without separate clusters.

**Q: How does the HPA decide to scale?**
The HorizontalPodAutoscaler reads a metric (CPU/memory or custom, e.g. Kafka consumer lag via KEDA) and computes `desiredReplicas = ceil(current × currentMetric / targetMetric)`, clamped to `min/max`. It periodically adjusts the replica count of the target Deployment/StatefulSet.

### Advanced

**Q: How does Spark-on-Kubernetes work under the hood?**
`spark-submit --master k8s://...` in cluster mode launches a **driver pod**. The driver acts as a Spark scheduler that talks to the K8s API server to request **executor pods**, each running the same image. Executors register back with the driver, run tasks, and are deleted when the app finishes (or dynamically scaled via `spark.dynamicAllocation` + a shuffle-tracking/PVC-reuse setup). No standing Spark cluster — resources are ephemeral per job. On AWS this is the basis of **EMR-on-EKS**.

**Q: KubernetesExecutor vs CeleryExecutor for Airflow?**
**CeleryExecutor** keeps a standing pool of workers pulling tasks from a broker (Redis/RabbitMQ): fast task startup but idle cost and shared, fixed worker environments. **KubernetesExecutor** launches **one pod per task instance**: perfect isolation, per-task images/resources, scale-to-zero — at the cost of pod-startup latency. Many teams use Celery for high-frequency small tasks and `KubernetesPodOperator` for heavy/isolated ones.

**Q: What is the Kubernetes Operator pattern, and what do the Spark/Flink Operators add?**
An **Operator** = a **Custom Resource Definition (CRD)** + a **controller** that reconciles it, encoding domain operational knowledge. The **Spark Operator** lets you declare a `SparkApplication` CRD (`kubectl apply` a YAML) instead of running `spark-submit` imperatively — the controller creates the driver/executors and reports status. The **Flink Operator** manages `FlinkDeployment` CRDs: it handles job upgrades, **savepoint/checkpoint** lifecycle, and HA/failover for long-running streaming jobs — declarative, GitOps-friendly stream ops.

**Q: How do StatefulSets provide stable storage, and what's a PVC?**
A **PersistentVolumeClaim (PVC)** is a request for storage; a **StorageClass** dynamically provisions a matching **PersistentVolume** (EBS/PD/etc.). A StatefulSet's `volumeClaimTemplates` mint one PVC **per pod** with a stable name (`data-kafka-0`); if `kafka-0` is rescheduled it reattaches **its own** volume — essential for brokers and databases that own their data.

**Q: What is a slim/distroless data-job image and why bother?**
Start from `-slim` or **distroless** bases (no shell/package manager), install only runtime deps (multi-stage to drop build tools), pin versions, run as **non-root**, and `.dockerignore` junk. Benefits: smaller attack surface and CVE count, faster pulls onto every executor pod (matters at scale), and lower registry/egress cost. Trade-off: harder to `exec` in and debug (no shell) — use ephemeral debug containers.

### Scenario-based

**Q: Your Spark executors on K8s keep getting OOM-killed but Spark says memory is fine. Why?**
Spark's JVM heap (`spark.executor.memory`) is only part of the pod's footprint — off-heap, PySpark/Python workers, and `memoryOverhead` also count against the **container memory limit**. If heap + overhead + Python exceeds the pod limit, the kernel OOM-kills the container (exit 137) before the JVM notices. Fix: raise `spark.executor.memoryOverhead` (and pod memory limit), or lower per-executor cores so fewer tasks share the RAM.

**Q: A nightly CronJob sometimes runs twice, corrupting output. How do you prevent it?**
Set `concurrencyPolicy: Forbid` so a new run is skipped if the previous one is still active, cap retries with `backoffLimit`, bound runtime with `activeDeadlineSeconds`, and make the job **idempotent** (write to a partition keyed by the run date and overwrite atomically) so an accidental re-run is harmless rather than additive.

**Q: Nightly image pulls are slow and flaky across 200 executor pods. What do you do?**
The image is too big and pulled 200×. Slim it with a multi-stage/distroless build (often 5–10× smaller), pin by digest, host it in a **regional registry** close to the cluster (ECR in-region), and rely on the node's image cache + `imagePullPolicy: IfNotPresent`. For very large images use image streaming/lazy pulling (SOCI on ECR) so pods start before the full image is local.

## Real-World Scenarios

### 1) Reproducible nightly Spark aggregation on Kubernetes, orchestrated by Airflow
**Problem:** A finance team's nightly Spark job produces different numbers depending on which worker ran it (mismatched connector JAR versions).
**Solution:** Bake a single **multi-stage image** pinning Spark 3.5, the exact JDBC/Iceberg JARs, and Python deps; push to ECR by digest. Airflow (running with `KubernetesExecutor`) uses a `KubernetesPodOperator` (or the Spark Operator's `SparkApplication` CRD) to launch the driver, which spins ephemeral executor pods. Every run uses the identical digest → bit-identical results. Output lands in an Iceberg table on S3, partitioned by `logical_date` for idempotent overwrites.
**Stack:** Docker, Kubernetes, Spark-on-K8s, Airflow, Iceberg/S3

### 2) Local end-to-end streaming dev environment
**Problem:** Engineers need to develop a Kafka→Spark Structured Streaming→Postgres pipeline without cloud access.
**Solution:** A `docker-compose.yml` brings up Kafka (KRaft), Spark, Postgres, and Airflow on one user-defined bridge network; services address each other by name. Named volumes persist Postgres/Kafka data across restarts; a bind mount live-reloads DAGs and Spark code. Once green locally, the same images deploy to the K8s cluster — dev/prod parity.
**Stack:** docker-compose, Kafka, Spark Structured Streaming, Postgres, Airflow

### 3) Autoscaling stream processor driven by consumer lag
**Problem:** A Flink/Spark consumer can't keep up during traffic spikes but wastes money at night.
**Solution:** Run the streaming app on Kubernetes. For Flink, use the **Flink Operator** (`FlinkDeployment` CRD) to manage the job with checkpoint/savepoint-safe upgrades. Drive scaling with **KEDA**, which reads **Kafka consumer-group lag** as the metric and scales pods (and via cluster-autoscaler, nodes) from a low floor up to a ceiling — scaling on the *right* signal (lag), not CPU.
**Stack:** Kubernetes, Flink Operator (or Spark), Kafka, KEDA, cluster-autoscaler

### 4) dbt + Snowflake transform step in a containerized CI/CD pipeline
**Problem:** dbt runs are inconsistent because contributors have different dbt/adapter versions locally.
**Solution:** Build a slim `dbt:1.8` image with the Snowflake adapter pinned. CI runs `dbt build` in that container (secrets injected from the CI secret store / a K8s Secret via CSI). The **same image** is invoked in production by an Airflow `KubernetesPodOperator`, so CI and prod execute byte-identical dbt. Helm manages the surrounding platform services.
**Stack:** Docker, dbt, Snowflake, Airflow (KubernetesPodOperator), Helm

## Cheat Sheet

```bash
# ---- Docker ----
docker build -t app:1.0 .            # build image from ./Dockerfile
docker run --rm -it app:1.0 bash     # run interactively, auto-remove
docker ps -a                         # list containers (incl. stopped)
docker logs -f <ctr>                 # follow logs
docker exec -it <ctr> sh             # shell into a running container
docker images / docker history app:1.0   # list images / show layers
docker system prune -af --volumes    # reclaim disk (careful!)
docker tag app:1.0 REG/app:1.0 && docker push REG/app:1.0

# ---- docker compose ----
docker compose up -d                 # start stack detached
docker compose ps / logs -f <svc>    # status / logs
docker compose down [-v]             # stop [+ delete named volumes]

# ---- Dockerfile best practices ----
# multi-stage build; -slim/distroless base; pin versions; run as non-root
# copy deps before code; add .dockerignore; use COPY not ADD

# ---- kubectl ----
kubectl apply -f k8s/                 # declarative create/update
kubectl get pods -n data -w           # watch pods
kubectl describe pod <p> -n data      # events & scheduling reasons
kubectl logs -f <pod> [-c <ctr>]      # stream logs
kubectl exec -it <pod> -n data -- sh  # shell into a pod
kubectl rollout status/undo deploy/<d>   # watch / roll back a Deployment
kubectl top pods -n data              # live CPU/mem usage
kubectl get events -n data --sort-by=.lastTimestamp

# ---- Helm ----
helm install/upgrade <rel> <chart> -n <ns> -f values.yaml
helm rollback <rel> <rev> -n <ns>
helm template <rel> <chart> -f values.yaml   # render without installing

# ---- Kubernetes object cheat ----
# Pod < ReplicaSet < Deployment (stateless)   |  StatefulSet (stable id+storage)
# Job (run-to-completion)  |  CronJob (scheduled)
# Service (stable DNS/LB)  |  ConfigMap/Secret (config)  |  Namespace (isolation)
# requests=reserve, limits=cap  |  CPU over limit=throttle, mem over limit=OOM-kill
# Spark-on-K8s: driver pod -> creates ephemeral executor pods
# Airflow: KubernetesExecutor (pod per task) / KubernetesPodOperator (pod per op)
# Operators: Spark(SparkApplication) / Flink(FlinkDeployment) CRD + controller
```
