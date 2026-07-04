window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "hbase",
  name: "Apache HBase",
  icon: "🗄️",
  color: "#C1282D",
  tagline: "Distributed wide-column NoSQL on HDFS — random real-time reads/writes over billions of rows.",
  sections: [
    {
      title: "What HBase Is",
      body: "<b>Apache HBase</b> is an open-source, distributed, <b>column-oriented (wide-column) NoSQL</b> database modeled on <b>Google Bigtable</b>, written in Java, running <b>on top of HDFS</b>. It gives Hadoop what plain HDFS/MapReduce cannot: <b>random, real-time read/write</b> access by row key over billions of rows.<br><br>Use it when you have <b>hundreds of millions to billions of rows</b> and need key-based lookups + range scans. Skip it for small data, heavy joins/transactions, or when you need rich SQL out of the box."
    },
    {
      title: "Data Model",
      body: "HBase is a sparse, sorted, multi-dimensional map. A cell is addressed by: <code>(rowKey, columnFamily, qualifier, timestamp) -> value</code>.<ul><li><b>Namespace</b> — logical DB grouping tables.</li><li><b>Row Key</b> — unique primary key; rows sorted lexicographically; co-locates a row's cells. No secondary/foreign keys.</li><li><b>Column Family</b> — group of columns stored together (own files); declared at create time; at least one required.</li><li><b>Qualifier</b> — dynamic column name inside a family (<code>cf:name</code>).</li><li><b>Cell/Version</b> — value + timestamp; keeps N versions. Values are raw <b>byte arrays</b> (typeless).</li></ul>"
    },
    {
      title: "Architecture",
      body: "<ul><li><b>ZooKeeper</b> — coordination: RegionServer liveness, active-master election, location of <code>hbase:meta</code>. HBase can't run without it.</li><li><b>HMaster</b> — DDL, region assignment, load balancing, failover. Off the read/write hot path.</li><li><b>RegionServer</b> — serves all reads/writes; hosts MemStore, BlockCache, WAL. Runs on DataNodes.</li><li><b>Region</b> — contiguous sorted range of a table's rows; unit of distribution; auto-splits when large.</li><li><b>META</b> — catalog mapping region → RegionServer; clients cache it to route directly.</li></ul>"
    },
    {
      title: "Storage Internals",
      body: "<ul><li><b>MemStore</b> — in-memory write buffer, <b>one per column family</b>; flushed to a new immutable HFile when full (<code>hbase.hregion.memstore.flush.size</code>).</li><li><b>HFile</b> — immutable on-disk file on HDFS; belongs to one CF; a CF has many HFiles; laid out as blocks + index.</li><li><b>WAL (HLog)</b> — write-ahead log on HDFS; edits appended before ack → replayed to recover a lost MemStore.</li><li><b>BlockCache</b> — per-CF LRU read cache of HFile blocks (default block 64 KB).</li></ul>"
    },
    {
      title: "Read & Write Paths",
      body: "<b>Write:</b> client <code>put</code> → append to <b>WAL</b> → write to <b>MemStore</b> → ack only after both succeed → MemStore flush creates a new HFile.<br><br><b>Read:</b> reconcile from three places in order — <b>MemStore</b> (unflushed edits) → <b>BlockCache</b> (recent blocks) → <b>HFiles</b> on disk (a row can span many HFiles, all merged). Deleted values are masked by tombstones until major compaction."
    },
    {
      title: "Compaction & Deletes",
      body: "HFiles are immutable, so edits/deletes accumulate as new files & tombstones.<ul><li><b>Minor compaction</b> — folds several small HFiles into a bigger one. Light, frequent.</li><li><b>Major compaction</b> — merges <b>all</b> HFiles of a CF in a region into <b>one</b>. Heavy, rare, manually triggerable — and the <b>only</b> time tombstones and old versions are physically purged and space reclaimed.</li></ul>A <code>delete</code> just writes a <b>tombstone</b>; the row vanishes from get/scan immediately but frees disk only at major compaction."
    },
    {
      title: "Region Splitting & CAP",
      body: "A table starts as one <b>region</b>; when it exceeds <code>hbase.hregion.max.filesize</code> it <b>auto-splits</b> at the middle key into two daughters, redistributed across RegionServers — horizontal scaling. Pre-split new hot tables to avoid a single hot region.<br><br>On <b>CAP</b>, HBase is <b>CP</b>: strongly consistent (one RegionServer owns each region) and partition-tolerant, sacrificing availability of a region during failover. Cassandra by contrast is <b>AP</b> (eventually consistent, always writable)."
    },
    {
      title: "Row-Key Design & Hotspotting",
      body: "Rows are sorted and served by the region owning that key range, so <b>monotonically increasing keys</b> (timestamps, sequence IDs) send all writes to the last region → one hot RegionServer. Fixes:<ul><li><b>Salting</b> — prefix a hash bucket: <code>(hash%N)+'_'+key</code>.</li><li><b>Hashing</b> — replace key with its hash (loses range scans).</li><li><b>Field swap/promotion</b> — move timestamp to a secondary position in a composite key.</li><li><b>Reversing</b> — reverse the increasing key.</li></ul>Combine with <b>pre-splitting</b> to fan writes across servers."
    },
    {
      title: "Ecosystem Integration",
      body: "<ul><li><b>Hive</b> — <code>HBaseStorageHandler</code> makes an HBase table queryable in Hive for GROUP BY/ORDER BY (batch, MapReduce) while HBase still serves fast key lookups. Data = HFiles in HBase, metadata in Hive.</li><li><b>Phoenix</b> — real SQL layer + secondary indexes over HBase, low-latency (unlike Hive).</li><li><b>MapReduce/Spark</b> — read/write via TableInputFormat/connectors; compute then load.</li><li><b>Sqoop</b> — import RDBMS tables straight into HBase.</li><li><b>Bulk load</b> — generate HFiles then <code>LoadIncrementalHFiles</code> to move them in, bypassing WAL/MemStore for speed.</li></ul>"
    }
  ],
  flashcards: [
    { front: "What is HBase?", back: "Distributed, column-oriented (wide-column) NoSQL database on HDFS, modeled on Google Bigtable; adds random real-time read/write to Hadoop." },
    { front: "Cell coordinates in HBase", back: "(Row Key, Column Family, Column Qualifier, Timestamp/Version) → value (byte[])." },
    { front: "Row Key", back: "Unique primary key of a row; defines lexicographic sort order and co-locates a row's cells on one server. No secondary/foreign keys." },
    { front: "Column Family", back: "A group of columns stored together physically (own HFiles/MemStore/BlockCache). Declared at create time; ≥1 mandatory; keep count ~≤10." },
    { front: "How are values typed?", back: "They aren't — everything is a raw byte array (byte[])." },
    { front: "Where does a write go?", back: "Two places: the WAL (HLog) and the MemStore. Complete only after both succeed." },
    { front: "MemStore", back: "In-memory write buffer, one per column family, flushed to a new immutable HFile when it fills." },
    { front: "HFile", back: "Immutable on-disk storage file on HDFS; belongs to one CF; a CF has many HFiles; never spans CFs." },
    { front: "WAL (HLog)", back: "Write-ahead log on HDFS; edits appended before ack; replayed to recover a MemStore lost in a crash." },
    { front: "BlockCache", back: "Per-CF in-memory LRU cache of HFile blocks (default block 64 KB) to avoid disk reads." },
    { front: "Read path reconciles which 3 places?", back: "MemStore → BlockCache → HFiles (a row may span multiple HFiles, all merged)." },
    { front: "Minor vs major compaction", back: "Minor folds some small HFiles into one bigger; major merges ALL HFiles of a CF/region into one and physically purges tombstones/old versions." },
    { front: "What does DELETE do?", back: "Writes a tombstone marker; value hidden immediately but physically removed only at the next major compaction." },
    { front: "Role of ZooKeeper in HBase", back: "Tracks RegionServer liveness, detects failures/partitions, elects & locates the active HMaster, stores hbase:meta location. HBase can't run without it." },
    { front: "HMaster vs RegionServer", back: "HMaster: DDL, region assignment, balancing, failover (off hot path). RegionServer: serves actual reads/writes for its regions." },
    { front: "What is hbase:meta?", back: "System catalog table mapping region → RegionServer & key ranges; clients read/cache it to route requests directly." },
    { front: "Region splitting", back: "A region auto-splits at its middle key when it exceeds max filesize; daughters spread across RegionServers — horizontal scaling." },
    { front: "HBase on CAP", back: "CP — strongly consistent + partition-tolerant, sacrificing region availability during failover. (Cassandra is AP.)" },
    { front: "Hotspotting & salting", back: "Monotonic keys hit one region; salting prefixes a hash bucket to spread writes across regions/servers." },
    { front: "Bulk loading", back: "Generate HFiles via MR/Spark, then LoadIncrementalHFiles moves them atomically into regions — bypasses WAL/MemStore, very fast." }
  ],
  quiz: [
    { q: "HBase is modeled after which system?", options: ["Amazon Dynamo", "Google Bigtable", "Cassandra", "MongoDB"], answer: 1, explain: "HBase is an open-source implementation of Google's Bigtable, on top of HDFS." },
    { q: "What must every HBase table have at least one of?", options: ["Secondary index", "Column family", "Foreign key", "Partition key"], answer: 1, explain: "A column family is mandatory — it dictates physical storage layout in HDFS." },
    { q: "On a write, HBase persists data to which two places?", options: ["BlockCache + HFile", "MemStore + BlockCache", "WAL + MemStore", "WAL + HFile"], answer: 2, explain: "WAL (durability/replay) and MemStore (in-memory buffer); write completes only after both." },
    { q: "How is data stored in HBase columns?", options: ["Typed columns (INT, VARCHAR)", "JSON documents", "Raw byte arrays", "Protocol Buffers"], answer: 2, explain: "HBase is typeless; all values are byte[]." },
    { q: "During which operation is deleted data physically removed?", options: ["Minor compaction", "MemStore flush", "Major compaction", "Region split"], answer: 2, explain: "HFiles are immutable; tombstones are purged and space reclaimed only during major compaction." },
    { q: "When reading a row, which places are reconciled?", options: ["WAL then HFiles", "MemStore, BlockCache, HFiles", "Only the MemStore", "BlockCache then WAL"], answer: 1, explain: "MemStore → BlockCache → HFiles; a row can span multiple HFiles, all merged." },
    { q: "What does a DELETE command do immediately?", options: ["Erases the cell from disk", "Writes a tombstone marker", "Triggers a major compaction", "Removes the whole row"], answer: 1, explain: "It marks the cell with a tombstone; physical removal waits for major compaction." },
    { q: "Which component elects the active HMaster and tracks RegionServer liveness?", options: ["NameNode", "ZooKeeper", "hbase:meta", "YARN"], answer: 1, explain: "ZooKeeper handles coordination, liveness, master election, and meta location." },
    { q: "There is one MemStore per…", options: ["Table", "Region", "Column family (per region)", "RegionServer"], answer: 2, explain: "Each column family in a region has its own MemStore." },
    { q: "Why are monotonically increasing row keys a problem?", options: ["They exceed HDFS block size", "They cause hotspotting on one RegionServer", "They break the WAL", "They can't be scanned"], answer: 1, explain: "All writes hit the last region → one hot server. Salt/hash/reverse the key to fix." },
    { q: "On the CAP theorem, HBase is positioned as…", options: ["AP", "CA", "CP", "AC"], answer: 2, explain: "Strongly consistent + partition-tolerant; a region is briefly unavailable during failover." },
    { q: "A major compaction produces how many HFiles per CF in a region?", options: ["Zero", "One", "Two", "Same as before"], answer: 1, explain: "It merges ALL HFiles of the CF in that region into a single HFile." },
    { q: "In the shell, which is TRUE about scan ranges?", options: ["STARTROW excluded, STOPROW included", "Both included", "STARTROW included, STOPROW excluded", "Both excluded"], answer: 2, explain: "STARTROW is inclusive; STOPROW is exclusive." },
    { q: "Why keep HBase cells under ~10 MB?", options: ["HDFS blocks are 10 MB", "Large cells bypass MemStore-LAB, can't be L2-cached, and cause GC pressure", "The row key must fit them", "WAL rejects them"], answer: 1, explain: "Big cells force per-access on-heap allocation and heavy GC; store blobs in HDFS with a pointer instead." },
    { q: "Which tool gives HBase real SQL with secondary indexes and low latency?", options: ["Hive", "Apache Phoenix", "Sqoop", "Pig"], answer: 1, explain: "Phoenix is a SQL layer over HBase; Hive SQL runs via MapReduce and isn't low-latency." }
  ],
  qa: [
    { level: "basic", q: "What is Apache HBase and where does it run?", a: "A distributed, column-oriented (wide-column) NoSQL database modeled on Google Bigtable, written in Java, running on top of HDFS. It adds random real-time read/write access to Hadoop." },
    { level: "basic", q: "Does HBase support SQL?", a: "Not natively. SQL-ish access comes via Hive (batch, MapReduce, not low-latency) or Apache Phoenix (a true SQL layer with secondary indexes). HBase itself is a typeless key/column store." },
    { level: "basic", q: "Can you create a table without a column family?", a: "No. At least one column family is mandatory because the CF determines how data is physically stored in HDFS. You can add/alter CFs later." },
    { level: "basic", q: "What is the row key?", a: "The unique identifier of a row (like a primary key). It defines lexicographic sort order, co-locates all of a row's cells on one server, and every operation starts with it. There are no secondary or foreign keys." },
    { level: "basic", q: "What data type stores column values?", a: "Raw byte arrays (byte[]). HBase does not enforce types — e.g. Put p = new Put(Bytes.toBytes(\"John Smith\"))." },
    { level: "basic", q: "Name the five core operational commands / API classes.", a: "Get, Put, Delete, Scan, Increment." },
    { level: "basic", q: "How do you create a table and insert a row in the shell?", a: "Create with families, then put with rowkey and cf:qualifier.", code: { lang: "ruby", src: "create 'students','personal_details','contact_details','marks'\nput 'students','student1','personal_details:name','shubham'\nget 'students','student1'" } },
    { level: "intermediate", q: "Why must you disable a table before dropping it?", a: "Disable flushes the MemStore to HDFS (creating HFiles) and removes the region index from memory. You can only drop a table once its data is safely persisted in HDFS.", code: { lang: "ruby", src: "disable 'students'\ndrop 'students'" } },
    { level: "intermediate", q: "What is the MemStore?", a: "An in-memory write buffer, one per column family, flushed to a NEW immutable HFile when it fills (hbase.hregion.memstore.flush.size). It never edits an existing HFile." },
    { level: "intermediate", q: "What is an HFile and its relationship to column families?", a: "The immutable on-disk storage format on HDFS. An HFile belongs to exactly one column family; a CF can have many HFiles; a single HFile never mixes CFs." },
    { level: "intermediate", q: "What is the BlockCache and what is a 'block'?", a: "A per-CF in-memory LRU cache of frequently read HFile blocks, avoiding disk reads. A block is the smallest indexed unit read from disk in one pass — default 64 KB, configured per CF. Smaller blocks → bigger index → more memory; larger blocks suit sequential scans." },
    { level: "intermediate", q: "How does HBase handle a write failure / crash?", a: "Every RegionServer keeps a WAL (HLog) on HDFS; edits are written there before the write is acked. If a server hosting an unflushed MemStore crashes, the data is recovered by replaying the WAL, making HBase as durable as the underlying filesystem." },
    { level: "intermediate", q: "Minor vs major compaction?", a: "Minor folds several small HFiles into one larger HFile (light, frequent). Major merges ALL HFiles of a CF in a region into a single file (heavy, rare, manually triggerable) and is the only time tombstones and old versions are physically purged." },
    { level: "intermediate", q: "Query a specific family or column with get.", a: "Use the COLUMN option.", code: { lang: "ruby", src: "get 'students','student1',{COLUMN => 'personal_details'}\nget 'students','student1',{COLUMN => 'personal_details:name'}" } },
    { level: "intermediate", q: "How do scan filters work? Give three.", a: "Filters take a logical operator and a comparator (binary:/substring:/regexstring:). ValueFilter matches the value, QualifierFilter the column, FamilyFilter the family.", code: { lang: "ruby", src: "scan 'census',{FILTER => \"ValueFilter(=,'binary:Maria')\"}\nscan 'census',{FILTER => \"QualifierFilter(=,'substring:Name')\"}\nscan 'census',{FILTER => \"FamilyFilter(=,'substring:professional')\"}" } },
    { level: "intermediate", q: "What's the difference between STARTROW and STOPROW in a scan?", a: "STARTROW is inclusive, STOPROW is exclusive — together they bound a row-key range.", code: { lang: "ruby", src: "scan 'census',{COLUMNS=>['personal:name'],STARTROW=>\"2\",STOPROW=>\"3\"}" } },
    { level: "advanced", q: "Which three coordinates locate a cell, and why can't you scan rows in reverse efficiently?", a: "RowKey, Column Family, Column Qualifier (plus timestamp for version). Reverse scans are hard because HFiles store each value as length-then-bytes; reverse navigation would need lengths stored twice or in a side file. A secondary index is the proper solution." },
    { level: "advanced", q: "What is field swap / promotion in row-key design?", a: "Moving a monotonically increasing field (e.g. timestamp) to a secondary position in a composite key, or promoting a column/value into the key, to avoid hotspotting. Trade-off: you can only range-scan on the swapped/promoted field." },
    { level: "advanced", q: "What is Deferred Log Flush?", a: "Normally WAL edits are written immediately. With deferred log flush, WAL edits stay in memory until a flush interval (hbase.regionserver.optionallogflushinterval, default 1000 ms) — aggregated async WAL writes for throughput, at the risk of losing not-yet-flushed edits on a crash. Safer than disabling WAL." },
    { level: "advanced", q: "Why set AutoFlush to false for heavy client writes?", a: "With autoFlush=true each Put is sent one at a time to the RegionServer. Setting it false buffers Puts client-side and ships them when the write buffer fills or on flushCommits()/close(), cutting RPC overhead dramatically.", code: { lang: "java", src: "usersTable.setAutoFlush(false);\n// many puts...\nusersTable.flushCommits();" } },
    { level: "advanced", q: "Why do RegionServers have 'start codes'?", a: "A start code distinguishes a restarted server from its previous incarnation. Without it, a recovered server (same IP:port) couldn't get work until its old lease timed out; the start code lets it resume immediately." },
    { level: "advanced", q: "Where does HBase physically store table data on HDFS?", a: "Under /hbase/data/<namespace>/<table>/<region>/<column-family>/ — one directory per CF — with HFiles inside, plus /hbase/WALs/. Nothing is visible until a MemStore flush occurs.", code: { lang: "bash", src: "hadoop fs -ls /hbase/data/default/census/<REGION_ID>/personal" } },
    { level: "advanced", q: "How does HBase differ from Cassandra on CAP and topology?", a: "HBase is CP (strong consistency, single RegionServer per region, master-based, needs ZooKeeper + HDFS). Cassandra is AP (eventually/tunably consistent, peer-to-peer, always writable). HBase favors read-your-writes correctness; Cassandra favors availability and multi-DC writes." },
    { level: "scenario", q: "IoT events keyed by timestamp are hammering one RegionServer. Fix?", a: "Classic hotspotting from a monotonic key. Salt or hash-prefix the row key (e.g. bucket#deviceId#reverse(ts)), or swap the timestamp to a secondary position, and pre-split the table into N regions so writes fan out across RegionServers." },
    { level: "scenario", q: "Analysts need GROUP BY/ORDER BY but the app needs millisecond key lookups on the same data. How?", a: "Create a Hive-managed HBase table via HBaseStorageHandler. Hive runs the aggregations (MapReduce) while HBase serves fast point reads/updates/deletes on the same physical HFiles.", code: { lang: "sql", src: "CREATE TABLE hbase_table_1(key int, value string)\nSTORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'\nWITH SERDEPROPERTIES (\"hbase.columns.mapping\" = \":key,cf1:val\")\nTBLPROPERTIES (\"hbase.table.name\" = \"xyz\");" } },
    { level: "scenario", q: "You deleted records but disk usage didn't drop. Why, and how to reclaim space?", a: "Deletes only write tombstones and HFiles are immutable, so nothing is freed until the next major compaction. Trigger a major compaction on the region/table (expensive — do it in a low-traffic window)." },
    { level: "scenario", q: "You must load 900M rows from an RDBMS into a fast HBase lookup store nightly. Approach?", a: "Use Sqoop to import directly into HBase (--hbase-table, --column-family, --hbase-row-key), or run a Spark/MR job that writes HFiles then LoadIncrementalHFiles to bulk-load them, bypassing WAL/MemStore for speed. Optionally expose via a Hive external table for joins." }
  ],
  scenarios: [
    {
      title: "Real-time serving layer: Spark → HBase → API",
      problem: "A recommendation service must return 'top items for user X' in under 20 ms over 2 billion users, refreshed hourly.",
      solution: "A Spark job computes recommendations hourly and writes HFiles to HDFS, then LoadIncrementalHFiles bulk-loads them into an HBase table keyed by userId (salted to avoid hotspots), CF rec:items. The API does a single get 'recs', userId for millisecond latency. Bulk load bypasses WAL/MemStore, keeping the hourly refresh cheap.",
      stack: ["Spark", "HBase", "HDFS"]
    },
    {
      title: "Clickstream ingestion: Kafka → HBase, analytics via Hive/Phoenix",
      problem: "500k web events/sec must be stored durably and queried both by session (fast) and in aggregate (reporting).",
      solution: "A Spark Streaming consumer writes each event to HBase with row key reverse(sessionId)#eventTs (reversed to spread writes) and CF e:*. The WAL guarantees durability. Point lookups by session hit HBase directly; a Hive-managed HBase table (or Phoenix SQL with a secondary index) serves GROUP BY/ORDER BY reporting without moving the data.",
      stack: ["Kafka", "Spark Streaming", "HBase", "Hive", "Phoenix"]
    },
    {
      title: "Sqoop → HBase operational lookup store",
      problem: "A nightly RDBMS export of a 900M-row customer table must become a fast key-lookup store, joinable with clickstream in Hive.",
      solution: "Sqoop imports straight into HBase (--hbase-table customers --column-family info --hbase-row-key cust_id). A Hive external table over the HBase table lets analysts join customers with events for churn analysis, while the app does get 'customers', custId for real-time profile lookups.",
      stack: ["Sqoop", "HBase", "Hive"]
    },
    {
      title: "Time-series metrics with hotspot avoidance",
      problem: "Store server metrics (metric, tags, timestamp → value) so recent-window scans per metric are fast without one hot region.",
      solution: "Row key = salt(metricId)#metricId#baseHourTs, one CF t with column qualifiers as per-second offsets within the hour (wide rows). Pre-split by salt bucket to spread writes yet keep each metric's data in a scannable contiguous range. Old data expires via CF TTL and is purged at major compaction.",
      stack: ["HBase", "Spark", "OpenTSDB", "Grafana"]
    }
  ]
});
