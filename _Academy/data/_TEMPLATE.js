/* ─────────────────────────────────────────────────────────────────────────
   TOPIC TEMPLATE.  Copy this file to  data/<id>.js , fill it in, then add
   "<id>" to  data/manifest.js .  Reload index.html — that's the whole process.

   Rules:
   • id must be lowercase and match the filename (e.g. "dbt" -> data/dbt.js).
   • Strings may contain minimal HTML: <b> <code> <ul><li> <br>.
   • Use \n for newlines inside code.src.
   • quiz.answer is the 0-based index of the correct option.
   • qa.level must be one of: basic | intermediate | advanced | scenario.
   • Validate before shipping:  node --check data/<id>.js
   ───────────────────────────────────────────────────────────────────────── */
window.TOPICS = window.TOPICS || [];
window.TOPICS.push({
  id: "example",
  name: "Example Topic",
  icon: "✨",
  color: "#58a6ff",
  tagline: "One-sentence description shown on the home card.",

  sections: [
    {
      title: "First concept",
      body: "Explain the idea. You can use <b>bold</b>, <code>inline code</code>, and lists:<ul><li>point one</li><li>point two</li></ul>",
      code: { lang: "python", src: "df = spark.read.parquet('/data')\ndf.show()" } // optional
    }
    // …add 6–12 concept cards
  ],

  flashcards: [
    { front: "Term or question", back: "Definition or answer." }
    // …12–20 pairs
  ],

  quiz: [
    { q: "A multiple-choice question?", options: ["A", "B", "C", "D"], answer: 1, explain: "Why B is correct." }
    // …10–15 items
  ],

  qa: [
    { level: "basic",        q: "What is X?",              a: "X is …" },
    { level: "intermediate", q: "How does X work?",        a: "…", code: { lang: "sql", src: "SELECT 1" } },
    { level: "advanced",     q: "Tune X for …?",           a: "…" },
    { level: "scenario",     q: "You need to …how?",       a: "…" }
    // …18–30 items across levels
  ],

  scenarios: [
    { title: "Applied problem", problem: "The situation…", solution: "The approach…", stack: ["Spark", "Kafka"] }
    // …2–4 multi-tool scenarios
  ]
});
