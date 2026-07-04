/* ─────────────────────────────────────────────────────────────────────────
   SCENARIOS TEMPLATE.  Copy to  data/scenarios/<id>.js  (same id as the topic).
   loader.js auto-loads data/scenarios/<id>.js for every id in the manifest.

   • topic  must equal the topic id (e.g. "spark").
   • level  must be one of: beginner | intermediate | advanced.
   • problem / solution accept light HTML: <code> <b> <i> <ul><li> <br>.
     Stray < / > (e.g. "latency > 5ms") are safe — the app escapes them.
   • Aim for 20 per topic (≈6 beginner / 8 intermediate / 6 advanced) and make
     the advanced ones force real reasoning (failure modes, tradeoffs, root-cause).
   • Validate:  node --check data/scenarios/<id>.js
   ───────────────────────────────────────────────────────────────────────── */
window.SCENARIOS = window.SCENARIOS || [];
window.SCENARIOS.push(
  {
    topic: "example",
    level: "beginner",
    title: "Short, specific title",
    problem: "The situation + concrete constraints (volume, SLA, cost, cardinality, failure) and a sharp question: what do you do and why?",
    solution: "The expert reasoning: approach, the key tradeoff, WHY over the alternatives, and the gotcha to avoid. You may use <code>, <b>, <ul><li>.",
    stack: ["ToolA", "ToolB"]
  }
  // …19 more
);
