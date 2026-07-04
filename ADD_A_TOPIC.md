# ➕ Adding a topic to Big Data Academy

The app is fully data-driven. A topic is just one JS file plus one line in the manifest — no HTML
or app-logic changes.

## The 3-step way

1. **Create the data file** — copy the template and fill it in:
   ```bash
   cd _Academy
   cp data/_TEMPLATE.js data/dbt.js        # use your topic id as the filename
   ```
   Edit `data/dbt.js`: set `id`, `name`, `icon`, `color`, `tagline`, and populate
   `sections`, `flashcards`, `quiz`, `qa`, `scenarios`.

2. **Register it** — add the id to `_Academy/data/manifest.js`:
   ```js
   window.TOPIC_FILES = [
     "hadoop", "mapreduce", "hive", "sqoop", "hbase", "kafka", "spark", "airflow",
     "dbt"        // ← your new topic (position = teaching order)
   ];
   ```

3. **Reload** `index.html`. The sidebar, home grid, search, quizzes and progress all pick it up
   automatically.

## The 1-command way (scaffolder)

```bash
cd _Academy
node tools/new-topic.mjs dbt "dbt" 🧱 "#ff694b"
```
This creates `data/dbt.js` from the template **and** registers it in the manifest. Then just fill in
the content and reload.

## The zero-effort way

Ask Claude: *"Add a Data Engineering topic on **dbt** to the academy."* It will research the topic,
generate a complete `data/dbt.js` (concepts, flashcards, quiz, leveled Q&A, scenarios), a
`dbt/dbt.md` study note, and register it in the manifest — the same pipeline used to build the
original eight.

## Scenarios live in their own file

A topic's **multi-tool scenarios** are kept separate from its concepts, in
`_Academy/data/scenarios/<id>.js`, and are auto-loaded by `loader.js` for every id in the manifest.
Each entry pushes to a global `window.SCENARIOS` array and carries a difficulty **level**:

```js
window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  { topic: "<id>", level: "beginner|intermediate|advanced",
    title: "…", problem: "…", solution: "…", stack: ["Spark","Kafka"] }
);
```

Copy `data/scenarios/_TEMPLATE.js` to start. Target ~20 per topic (≈6 beginner / 8 intermediate /
6 advanced). The app shows a difficulty filter and a collapsible "Show the engineering approach".
If a topic has no scenarios file, the app falls back to any `scenarios` array embedded in the topic
data file.

## Data contract (what each file must contain)

| Field | Type | Notes |
|-------|------|-------|
| `id` | string | lowercase, matches filename |
| `name` / `icon` / `color` / `tagline` | string | shown on cards & headers |
| `sections[]` | `{title, body, code?}` | concept cards; `code = {lang, src}` |
| `flashcards[]` | `{front, back}` | flip drills |
| `quiz[]` | `{q, options[], answer, explain}` | `answer` = 0-based index |
| `qa[]` | `{level, q, a, code?}` | `level` ∈ basic / intermediate / advanced / scenario |
| `scenarios[]` | `{title, problem, solution, stack[]}` | applied, multi-tool |

Validate before shipping: `node --check data/<id>.js`

> Strings accept light HTML: `<b>`, `<code>`, `<ul><li>`, `<br>`. Use `\n` for newlines inside `code.src`.
