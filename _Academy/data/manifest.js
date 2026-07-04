/* ─────────────────────────────────────────────────────────────────────────
   TOPIC MANIFEST — the ONLY file you edit to add/remove a topic.

   To add a topic:
     1. Create  data/<id>.js   (copy data/_TEMPLATE.js and fill it in)
     2. Add the "<id>" string to the list below.
     3. Reload index.html.  Done — no HTML editing needed.

   Order here = teaching order in the sidebar and on the home grid.
   ───────────────────────────────────────────────────────────────────────── */
window.TOPIC_FILES = [
  // ── Foundations: on-prem Hadoop ecosystem ──
  "hadoop",
  "mapreduce",
  "hive",
  "sqoop",
  "hbase",
  "kafka",
  "spark",
  "airflow",
  // ── Languages & modeling ──
  "sql",
  "python",
  "datamodeling",
  // ── Lakehouse table formats ──
  "deltalake",
  "iceberg",
  // ── Cloud warehouses & query engines ──
  "snowflake",
  "databricks",
  "trino",
  // ── Transformation ──
  "dbt",
  // ── Ingestion & streaming ──
  "cdc",
  "flink",
  "nifi",
  // ── Modern orchestration ──
  "dagster",
  // ── Quality & platform / DataOps ──
  "dataquality",
  "containers",
  "cicd",
  "cloud"
];
