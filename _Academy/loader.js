/* Dynamic topic loader. Reads window.TOPIC_FILES (from data/manifest.js),
   loads each topic's data file (skipping any that are missing), then the
   playbook content, then boots the app — all in guaranteed order over file://. */
(function () {
  var ids = window.TOPIC_FILES || [];
  var queue = ["resources.js"]
    .concat(ids.map(function (id) { return "data/" + id + ".js"; }))
    .concat(ids.map(function (id) { return "data/scenarios/" + id + ".js"; }))
    .concat(["app.js"]);

  (function next(i) {
    if (i >= queue.length) return;
    var s = document.createElement("script");
    s.src = queue[i];
    s.async = false;
    s.onload = function () { next(i + 1); };
    s.onerror = function () {
      console.warn("[loader] skipped missing file:", queue[i]);
      next(i + 1);
    };
    document.body.appendChild(s);
  })(0);
})();
