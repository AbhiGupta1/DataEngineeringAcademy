window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  // ---------------- BEGINNER (6) ----------------
  {
    topic: "hbase",
    level: "beginner",
    title: "Choosing a row key for a user profile store",
    problem: "You're storing user profiles for a mobile app: reads are always <code>get profile by userId</code>, never range scans. userIds are sequential auto-increment integers from the legacy MySQL system. You create the table with a single region and start bulk-inserting. Writes pile onto one RegionServer while the others sit idle. What row key do you choose and why?",
    solution: "Sequential integer userIds are a <b>monotonically increasing key</b>, so every insert lands in the last region → one hot RegionServer. Since you only ever do point lookups (no range scans), you can freely destroy key ordering. <ul><li><b>Hash the userId</b> (e.g. <code>md5(userId)</code> or a reversed/padded form) so writes and reads scatter uniformly across regions.</li><li><b>Pre-split</b> the table into N regions on hash-prefix boundaries so the fan-out works from row one.</li></ul>You lose range-scan ability, but you never needed it — this is the ideal case for hashing. Keep the key fixed-width for clean region boundaries.",
    stack: ["HBase"]
  },
  {
    topic: "hbase",
    level: "beginner",
    title: "How many column families?",
    problem: "A colleague designs an HBase table for an e-commerce catalog with <b>one column family per attribute</b>: <code>name</code>, <code>price</code>, <code>desc</code>, <code>images</code>, <code>reviews</code>, <code>inventory</code>… 15 families total. Reviews and images are large and rarely read; name/price are tiny and read constantly. Why is this a problem and how should it be structured?",
    solution: "HBase flushes and compacts <b>per column family per region</b>. Many CFs means many MemStores competing for heap, and a flush of one CF forces adjacent CFs to flush too (they share region-level flush triggers) — so the tiny hot family gets flushed uselessly whenever the big cold one fills. Keep CFs to <b>~≤3</b>. Group by <b>access pattern and size</b>: put frequently-read small fields (name, price, inventory) in one CF <code>d</code>, and rarely-read bulky blobs (images, reviews) in a separate CF <code>blob</code>. That way scans of hot data never drag cold HFiles into the BlockCache.",
    stack: ["HBase"]
  },
  {
    topic: "hbase",
    level: "beginner",
    title: "Deletes didn't free disk",
    problem: "An operator deletes 40 million expired session rows to reclaim space. The <code>get</code>/<code>scan</code> results confirm the rows are gone, but <code>hadoop fs -du</code> on the table directory shows disk usage <b>unchanged</b> hours later. Is something broken?",
    solution: "Nothing is broken — this is HBase working as designed. HFiles are <b>immutable</b>, so a <code>delete</code> only writes a <b>tombstone</b> marker. The row disappears from reads immediately because the tombstone masks it, but the original cells and the tombstones both still occupy disk. Space is reclaimed <b>only at the next major compaction</b>, which rewrites each CF's HFiles into one and physically drops tombstoned and expired cells. Trigger <code>major_compact 'sessions'</code> in a low-traffic window (it's I/O heavy), or let the scheduled major compaction run. If this is routine, prefer a CF <b>TTL</b> so cells expire automatically.",
    stack: ["HBase"]
  },
  {
    topic: "hbase",
    level: "beginner",
    title: "Fast lookup store from a nightly RDBMS export",
    problem: "A nightly batch produces a 200M-row customer dimension in MySQL. The app needs single-key profile lookups (<code>get customer by id</code>) in a few milliseconds, and analysts occasionally join it in Hive. You have Sqoop available. How do you land this in HBase?",
    solution: "Use <b>Sqoop to import directly into HBase</b>: <code>sqoop import --hbase-table customers --column-family info --hbase-row-key cust_id</code>. Sqoop maps each source row to a Put keyed by <code>cust_id</code>. The app then serves millisecond point reads with <code>get 'customers', custId</code>. For the analytics side, define a <b>Hive external table</b> over the same HBase table via <code>HBaseStorageHandler</code> so analysts can join customers to events without copying data. Gotcha: if <code>cust_id</code> is sequential, salt or hash it first to avoid hotspotting the import.",
    stack: ["Sqoop", "HBase", "Hive"]
  },
  {
    topic: "hbase",
    level: "beginner",
    title: "Where a write actually lands",
    problem: "During a demo the power is cut to a RegionServer moments after a client's <code>put</code> returned success, before any flush. On restart, the just-written cell is still readable. A teammate insists the data 'must have been in memory and lost.' Explain what guaranteed its survival.",
    solution: "A successful <code>put</code> is only acked after the edit is written to <b>two</b> places: the <b>WAL (HLog)</b> on HDFS and the in-memory <b>MemStore</b>. The MemStore copy was indeed lost when power was cut — but the WAL entry is durable on HDFS (replicated). On restart, the RegionServer performs <b>WAL replay</b>, re-applying the un-flushed edits into a fresh MemStore, so the cell reappears. This is why HBase is as durable as HDFS. If someone had disabled the WAL for speed, the write truly would have been lost.",
    stack: ["HBase", "HDFS"]
  },
  {
    topic: "hbase",
    level: "beginner",
    title: "Bounding a scan correctly",
    problem: "Row keys are <code>YYYYMMDD#event</code>. You want <b>all of March 2026</b> in one scan. A dev writes <code>scan 't', {STARTROW=>'20260301', STOPROW=>'20260331'}</code> and complains the last day is missing. What's wrong and what's the fix?",
    solution: "In HBase scans <b>STARTROW is inclusive but STOPROW is exclusive</b>. <code>STOPROW=>'20260331'</code> stops <i>before</i> the first key that sorts at or after <code>20260331</code>, dropping March 31 (and note keys are <code>20260331#event</code>, which sort after the bare <code>20260331</code> anyway). Set the stop key to the start of the next day: <code>STOPROW=>'20260401'</code> (or append a high byte like <code>'20260331~'</code>). Because keys are lexicographic strings, zero-padded fixed-width date components are essential — otherwise <code>'202632'</code> would sort before <code>'20260301'</code>.",
    stack: ["HBase"]
  },

  // ---------------- INTERMEDIATE (8) ----------------
  {
    topic: "hbase",
    level: "intermediate",
    title: "Real-time serving layer: Spark → HBase → API",
    problem: "A recommendation service must return 'top items for user X' in under 20 ms over 2 billion users, refreshed hourly by a batch job. Writing 2B rows hourly through the normal put path saturates the WAL and MemStores and causes compaction storms. How do you build the refresh and the serving path?",
    solution: "Split the write and read concerns. A <b>Spark</b> job computes recommendations hourly and writes them as <b>HFiles</b> directly to HDFS (using <code>HFileOutputFormat</code>), then <code>LoadIncrementalHFiles</code> <b>bulk-loads</b> them into the table — this bypasses WAL and MemStore, so no compaction storm and no WAL pressure. Key the table by <code>salt(userId)#userId</code>, CF <code>r:items</code>, and <b>pre-split</b> on salt buckets so the load fans across RegionServers. The API does one <code>get 'recs', key</code> for millisecond latency. Gotcha: bulk load skips the WAL, so if you need cross-cluster replication you must handle it separately.",
    stack: ["Spark", "HBase", "HDFS"]
  },
  {
    topic: "hbase",
    level: "intermediate",
    title: "Clickstream ingestion: Kafka → HBase, dual query paths",
    problem: "500k web events/sec from Kafka must be stored durably, queried by <b>session</b> (fast point/range reads) AND aggregated for reporting (GROUP BY, ORDER BY). Sessions are UUIDs; event timestamps within a session are increasing. Design the key and the query paths.",
    solution: "A <b>Spark Streaming</b> (or Kafka Connect) consumer writes each event with row key <code>sessionId#ts</code>. UUID session prefixes are already high-entropy so writes spread naturally — no salting needed, and events for one session stay contiguous for a fast range scan. CF <code>e:*</code>; the WAL gives durability. Serve session lookups from HBase directly. For reporting, expose the table to <b>Hive</b> via <code>HBaseStorageHandler</code> (batch GROUP BY over MapReduce/Tez) or use <b>Phoenix</b> SQL with a secondary index for lower-latency aggregates — neither copies the data. Watch consumer lag: if HBase back-pressures, Kafka retention must exceed the recovery window.",
    stack: ["Kafka", "Spark Streaming", "HBase", "Hive", "Phoenix"]
  },
  {
    topic: "hbase",
    level: "intermediate",
    title: "Time-series metrics: contiguous scans without a hot region",
    problem: "Store server metrics (<code>metricId, tags, ts → value</code>). Two conflicting needs: recent-window scans per metric must be fast (so a metric's rows should be contiguous), but ingestion is timestamp-ordered and would hotspot the newest region. Reconcile them.",
    solution: "Use a composite key <code>salt(metricId)#metricId#reverse(baseHourTs)</code> and make rows <b>wide</b>: one row per metric-per-hour, with column qualifiers as per-second offsets inside the hour. The <code>salt(metricId)</code> prefix (a small hash bucket, e.g. 0–15) spreads writes across pre-split regions, killing the timestamp hotspot, while all rows for a given metric still cluster together for scannable range reads within their bucket. Reversing the hour timestamp keeps newest-first ordering if that helps recent-window reads. Old data expires via a CF <b>TTL</b> and is purged at major compaction. This is essentially the OpenTSDB schema.",
    stack: ["HBase", "Spark", "OpenTSDB", "Grafana"]
  },
  {
    topic: "hbase",
    level: "intermediate",
    title: "Salting: how many buckets, and the read cost",
    problem: "You'll salt an IoT write key with <code>bucket = hash(deviceId) % N</code>. A teammate proposes <code>N = 256</code> to be safe. The cluster has 6 RegionServers, and a common query is 'all readings for device D in the last hour.' What N do you pick and what does salting cost you at read time?",
    solution: "Match <b>N to the number of RegionServers (or a small multiple)</b>, not an arbitrary large number. With 6 servers, <code>N ≈ 6–12</code> spreads writes evenly; <code>N = 256</code> just fragments each device's data into 256 buckets for no extra write benefit. The <b>read cost</b> is the catch: to fetch one device's readings you must scan the key range in <b>every</b> bucket it could hash to — but since a given <code>deviceId</code> hashes to <b>one fixed bucket</b>, a point/range query for device D only needs that single bucket if you salt by <code>hash(deviceId)</code> (deterministic). If you'd salted by a random bucket per write, you'd need N parallel scans merged. So: salt deterministically on a field present in the query, and keep N small.",
    stack: ["HBase"]
  },
  {
    topic: "hbase",
    level: "intermediate",
    title: "Phoenix secondary index vs full-table scan",
    problem: "An HBase table <code>orders</code> is keyed by <code>orderId</code>. Product managers now want 'all orders for customerId = C in the last 30 days,' but <code>customerId</code> isn't in the row key. Today this runs as a full <code>scan</code> with a filter — 40 seconds over 300M rows. What do you do?",
    solution: "A <code>ValueFilter</code>/<code>SingleColumnValueFilter</code> scan still reads <b>every row</b> — the filter runs server-side but there's no index, hence the 40s. Put <b>Apache Phoenix</b> on the table and create a <b>secondary index</b> on <code>customerId</code> (a covered index including the columns you return avoids the second lookup):<br><code>CREATE INDEX idx_cust ON orders(customerId) INCLUDE(amount, ts);</code><br>Phoenix maintains the index as a separate HBase table keyed by <code>customerId#...</code>, turning the query into a fast range scan. Tradeoffs: the index doubles write amplification and storage, and needs its own compaction. If reads dwarf writes, worth it; if write-heavy, consider a <b>local</b> index or denormalizing <code>customerId</code> into the primary key instead.",
    stack: ["HBase", "Phoenix"]
  },
  {
    topic: "hbase",
    level: "intermediate",
    title: "Hive over HBase vs Hive over HDFS for the same data",
    problem: "The same event data must serve millisecond point lookups by key AND nightly heavy aggregations (multi-way joins, window functions) across the full dataset. A junior engineer wants to run <b>all</b> the analytics through a Hive-mapped HBase table. Where does that break down?",
    solution: "A Hive-over-HBase table (<code>HBaseStorageHandler</code>) is great for keeping <b>one copy</b> of data that HBase serves fast and Hive can occasionally scan — but a full-table Hive scan reads through the HBase RegionServer/HFile stack, competing with your online reads and lacking columnar/predicate-pushdown efficiency. For <b>heavy</b> analytics, run those over an <b>ORC/Parquet copy on HDFS</b> (materialized nightly via Spark), leaving HBase to serve online lookups undisturbed. Rule of thumb: <b>Hive-on-HBase for light, occasional batch on live data; separate columnar store for the analytical workhorse.</b> Isolate the workloads so a big query can't starve the serving path.",
    stack: ["HBase", "Hive", "Spark"]
  },
  {
    topic: "hbase",
    level: "intermediate",
    title: "Pre-splitting a new hot table",
    problem: "You're launching a table that will take 300k writes/sec from day one, with a salted 8-bucket key <code>b#entityId</code> where <code>b</code> is 2 hex digits (00–07). You create it with the default single region. Even with salting, the first hour is painfully slow with constant splits. Why, and what's the fix?",
    solution: "A brand-new table starts as <b>one region</b> owned by one RegionServer. Salting spreads keys <i>within</i> the keyspace, but until the region grows past <code>hbase.hregion.max.filesize</code> and <b>auto-splits</b>, all 8 buckets still land on that single region/server — and those runtime splits are expensive and block writes. <b>Pre-split</b> at create time on the salt boundaries so the fan-out is immediate:<br><code>create 't', 'cf', {SPLITS => ['01','02','03','04','05','06','07']}</code><br>Now 8 regions distribute across servers from the first write. Match split count to bucket count (and roughly to RegionServer count) so no bucket shares a region. This turns cold-start hotspotting off entirely.",
    stack: ["HBase"]
  },
  {
    topic: "hbase",
    level: "intermediate",
    title: "Exactly-once-ish upserts from a Kafka stream",
    problem: "A Spark Structured Streaming job consumes account-balance updates from Kafka and writes them to HBase. On a task retry after a failure, the same Kafka batch is reprocessed and the same updates are re-applied. The team worries about double-counting. How do you make the sink safe?",
    solution: "The trick is that HBase <code>Put</code>s are <b>idempotent by (rowkey, column, timestamp)</b> — writing the same cell value twice is a no-op, unlike an <code>Increment</code> which is <b>not</b> idempotent and <i>would</i> double-count on replay. So: (1) model balances as <b>absolute values</b> you overwrite with a <code>Put</code>, not deltas via <code>Increment</code>; the latest wins and replays are harmless. (2) If you must use deltas, dedupe upstream by keying on the Kafka <code>(partition, offset)</code> or an event id, and use <b>checkAndPut</b> to apply a delta only if a marker cell for that offset isn't already present. (3) Set an explicit cell timestamp = event time so out-of-order replays don't resurrect stale values. Design for idempotency rather than chasing true exactly-once.",
    stack: ["Kafka", "Spark Streaming", "HBase"]
  },

  // ---------------- ADVANCED (6) ----------------
  {
    topic: "hbase",
    level: "advanced",
    title: "Debugging: p99 read latency spikes every few hours",
    problem: "A serving table meets its 15 ms p50 read SLA, but p99 latency spikes to 800 ms in bursts every 2–3 hours, correlated with elevated disk I/O and a brief write stall. GC logs look fine. RegionServer counts and cache hit rates are normal between spikes. Root-cause it.",
    solution: "The signature — periodic disk I/O storms plus a write stall — points to <b>major compactions</b>. Each CF accumulates HFiles from MemStore flushes; when a scheduled/size-triggered major compaction rewrites all HFiles of a region into one, it saturates disk and can trigger <b>write back-pressure / blocking</b> if flushes queue up behind it, spiking read p99 as the BlockCache churns. Fixes: <ul><li><b>Disable automatic major compactions</b> (<code>hbase.hregion.majorcompaction=0</code>) and run them manually in off-peak windows, region-by-region to spread the load.</li><li>Tune the store-file count / compaction throughput throttling (<code>hbase.hstore.compaction.throughput</code>) so it doesn't monopolize disk.</li><li>Consider <b>Date-Tiered</b> or <b>Stripe</b> compaction for time-series so old data isn't rewritten.</li></ul>Verify by correlating spike timestamps with the compaction log.",
    stack: ["HBase", "HDFS"]
  },
  {
    topic: "hbase",
    level: "advanced",
    title: "Hot region despite a salted key",
    problem: "Your key is <code>salt(userId)#userId</code> with 16 buckets across 20 RegionServers, yet one RegionServer runs at 90% CPU while the rest idle at 20%. Writes are spread, but this one server is buried in <b>reads</b>. The metrics team confirms one celebrity user's activity dominates traffic. What's happening and how do you fix a single-key hotspot?",
    solution: "Salting fixes <b>key-distribution</b> skew, not <b>access</b> skew. One extremely popular row (celebrity user, viral product) lives on exactly one region/server, and no amount of salting helps because all reads for that one key must hit that one region — HBase has no per-row replication. Fixes: <ul><li><b>Application-side caching</b> (Redis/Memcached or a local cache) in front of HBase for the hot keys — absorbs the read fan-out.</li><li><b>Read replicas</b> (region replicas, <code>REGION_REPLICATION</code>) to serve stale-tolerant reads from secondary copies across servers.</li><li><b>Explicitly fan the hot key</b>: shard the celebrity's data across K synthetic keys <code>userId#0..K</code> and read/merge, trading consistency simplicity for spread.</li></ul>Diagnose with per-region request metrics to confirm it's one key, not one range.",
    stack: ["HBase", "Redis"]
  },
  {
    topic: "hbase",
    level: "advanced",
    title: "Wide rows vs tall rows for time-series",
    problem: "A sensor platform can model readings as <b>tall</b> (one row per reading: <code>sensor#ts</code>) or <b>wide</b> (one row per sensor-per-hour, each second a column qualifier). Ingest is 100k readings/sec; queries are 'last 10 minutes for sensor S' and 'value at exact ts.' A 'row too big' region-split concern was raised. Which model, and what are the failure modes?",
    solution: "Both work; the tradeoff is granularity vs region mechanics. <b>Wide rows</b> (OpenTSDB-style) give excellent scan efficiency for time-window queries — one <code>get</code> returns a whole hour — and fewer row keys means smaller indexes. <b>But</b> a row is the <b>atomic unit that cannot be split across regions</b>: an unbounded wide row (e.g. one row per sensor forever) grows without limit, causing a giant un-splittable region and huge single-cell reads. Bound the width by <b>time bucket</b> (per-hour rows) so each row stays modest. <b>Tall rows</b> split cleanly and suit exact-ts point reads but multiply key overhead and scan RPCs. Verdict: <b>bounded wide rows per sensor-per-hour</b> — best scan performance while keeping rows splittable. Never let a single row family exceed a few MB or you break compaction and cache behavior.",
    stack: ["HBase", "OpenTSDB"]
  },
  {
    topic: "hbase",
    level: "advanced",
    title: "The Kafka → HBase → Hive lambda seam and consistency",
    problem: "Architecture: Kafka → Spark Streaming writes to HBase (serving) → nightly Spark job snapshots HBase into Hive/Parquet (analytics). Finance reports off Hive don't reconcile with the live HBase totals — off by a fraction of a percent, varying nightly. No job errors. Where's the leak?",
    solution: "Several consistency seams can each cause sub-percent drift; hunt them in order: <ul><li><b>Snapshot-vs-stream race:</b> the nightly job scans HBase while writes are still flowing, so it captures a non-atomic point-in-time. Use an <b>HBase snapshot</b> (<code>snapshot 't'</code>) taken at a fixed instant and read the snapshot via <code>TableSnapshotInputFormat</code> — consistent and off the serving path.</li><li><b>Late/out-of-order events:</b> events for day D arriving after the D snapshot land in D+1's report — a watermark/reconciliation problem, not a bug. Reconcile by event time, not ingest time.</li><li><b>Tombstones/TTL:</b> cells expired or deleted between snapshot and read, or a major compaction dropped versions the analytics assumed present.</li></ul>The usual culprit is the non-atomic scan; snapshots fix it. Add a daily row-count/checksum reconciliation to catch drift early.",
    stack: ["Kafka", "Spark", "HBase", "Hive"]
  },
  {
    topic: "hbase",
    level: "advanced",
    title: "MemStore flush storms and the small-file problem",
    problem: "A write-heavy table with 5 column families shows constant tiny HFile creation, ballooning HFile counts per region (hundreds), rising read latency (more files to merge per read), and frequent minor compactions that never catch up. Ingest is bursty. Diagnose and fix.",
    solution: "Flushes are <b>per-region</b>, and having <b>5 CFs</b> is the core problem: when any one CF's MemStore hits its threshold — or the region-level memory pressure trips — <b>all 5 CFs flush together</b>, each producing a small HFile even for CFs that barely changed. That's the small-file explosion, and each read must reconcile hundreds of HFiles → latency climbs. Fixes: <ul><li><b>Collapse column families</b> to 1–2 grouped by access pattern; this is the biggest lever.</li><li>Raise <code>hbase.hregion.memstore.flush.size</code> and give more heap to MemStore (<code>hbase.regionserver.global.memstore.size</code>) so flushes are larger and rarer.</li><li>Raise the <b>store-file blocking</b> threshold cautiously and tune compaction to keep up; consider <b>bulk load</b> for the bursty batches to sidestep MemStore entirely.</li></ul>Root cause is almost always too many CFs plus undersized MemStore.",
    stack: ["HBase", "HDFS"]
  },
  {
    topic: "hbase",
    level: "advanced",
    title: "Increment counters that don't add up under contention",
    problem: "A real-time analytics pipeline uses HBase <code>Increment</code> to count events per campaign, fed by 12 Spark Streaming executors. Under load, counts are occasionally <b>lower</b> than the true event count, and read latency on the counter rows is high. The rows are keyed by <code>campaignId</code>. What's wrong and how do you redesign?",
    solution: "Two issues. First, all executors incrementing the same few <code>campaignId</code> rows create a <b>single-row write hotspot with lock contention</b> — HBase serializes row-level increments, so throughput collapses and latency spikes on those rows. Second, <code>Increment</code> is <b>not idempotent</b>; on a Spark <b>task retry</b> the same batch's increments re-apply, but if the pipeline drops a partially-failed batch you can also <i>undercount</i> — replays and partial failures make counters unreliable. Redesign: <ul><li><b>Fan the counter</b> across K sub-rows <code>campaignId#0..K</code>, increment a random one, and sum on read — spreads contention.</li><li>Or <b>pre-aggregate in the stream</b> (reduceByKey per micro-batch) and write far fewer, larger increments.</li><li>For correctness under retries, count via <b>idempotent Puts</b> of per-(campaign,window,offset) cells and sum, rather than mutable increments.</li></ul>Increments are convenient but a contention and correctness trap at scale.",
    stack: ["HBase", "Spark Streaming", "Kafka"]
  }
);
