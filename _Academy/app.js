/* Big Data Academy — client app. Data comes from window.TOPICS (data/*.js). */
(function () {
  "use strict";
  const TOPICS = (window.TOPICS || []).slice();
  // Stable teaching order
  const ORDER = [
    // Foundations (on-prem Hadoop ecosystem)
    "hadoop","mapreduce","hive","sqoop","hbase","kafka","spark","airflow",
    // Languages & modeling
    "sql","python","datamodeling",
    // Lakehouse table formats
    "deltalake","iceberg",
    // Cloud warehouses & platforms
    "snowflake","databricks","trino",
    // Transformation
    "dbt",
    // Ingestion & streaming
    "cdc","flink","nifi",
    // Modern orchestration
    "dagster",
    // Quality & platform / DataOps
    "dataquality","containers","cicd","cloud"
  ];
  TOPICS.sort((a,b)=> (ORDER.indexOf(a.id)+1||99) - (ORDER.indexOf(b.id)+1||99));
  const byId = Object.fromEntries(TOPICS.map(t=>[t.id,t]));

  // Scenarios: prefer the dedicated leveled set in window.SCENARIOS (data/scenarios/<id>.js);
  // fall back to any scenarios embedded in the topic object.
  const SLEVELS = ["beginner","intermediate","advanced"];
  function scenariosFor(id){
    const ext = (window.SCENARIOS||[]).filter(s=>s.topic===id);
    const base = ext.length ? ext : (byId[id]?.scenarios||[]);
    const rank = {beginner:0,intermediate:1,advanced:2};
    return base.map(s=>({...s, level: SLEVELS.includes(s.level)? s.level : "intermediate"}))
               .sort((a,b)=> rank[a.level]-rank[b.level]);
  }

  const $ = (s,r=document)=>r.querySelector(s);
  const el = (h)=>{const d=document.createElement("div");d.innerHTML=h.trim();return d.firstChild;};
  const esc = (s)=> (s==null?"":String(s)).replace(/[&<>]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;"}[c]));
  // Safe rich text: escape everything, then restore only an allowlist of formatting tags.
  // Lets author HTML like <code>/<b>/<ul> render, while stray < / > (e.g. "salary > 100") stay literal.
  const FMT_TAGS = ["code","b","i","strong","em","ul","ol","li","br","p"];
  function fmt(s){
    let x = esc(s);
    FMT_TAGS.forEach(t=>{
      x = x.replace(new RegExp("&lt;"+t+"&gt;","gi"),"<"+t+">")
           .replace(new RegExp("&lt;/"+t+"&gt;","gi"),"</"+t+">")
           .replace(new RegExp("&lt;"+t+"\\s*/&gt;","gi"),"<"+t+"/>");
    });
    return x;
  }
  const main = $("#main");

  /* ---------- progress (localStorage) ---------- */
  const LS="bda_progress_v1";
  const prog = JSON.parse(localStorage.getItem(LS)||"{}");
  const save = ()=>localStorage.setItem(LS,JSON.stringify(prog));
  function tp(id){ return prog[id] || (prog[id]={cards:0,quizBest:0,quizTotal:(byId[id]?.quiz?.length||0)}); }
  function topicPct(id){
    const t=byId[id]; if(!t) return 0;
    const p=tp(id);
    const cards = t.flashcards?.length||0;
    const cScore = cards? (p.cards/cards):0;
    const qScore = p.quizTotal? (p.quizBest/p.quizTotal):0;
    return Math.round(((cScore*0.4)+(qScore*0.6))*100);
  }

  /* ---------- code block helper ---------- */
  function codeBlock(code){
    if(!code||!code.src) return "";
    return `<pre><span class="lang">${esc(code.lang||"")}</span><button class="copy">Copy</button><code>${esc(code.src)}</code></pre>`;
  }
  function wireCopy(root){
    root.querySelectorAll(".copy").forEach(b=>b.onclick=()=>{
      const code=b.parentElement.querySelector("code").textContent;
      navigator.clipboard?.writeText(code);
      b.textContent="Copied!";setTimeout(()=>b.textContent="Copy",1200);
    });
  }

  /* ---------- sidebar ---------- */
  function buildNav(){
    const nav=$("#nav-topics"); nav.innerHTML="";
    TOPICS.forEach(t=>{
      const a=el(`<a data-route="topic:${t.id}"><span class="ic">${t.icon||"📦"}</span> ${esc(t.name)}<span class="pct">${topicPct(t.id)}%</span></a>`);
      nav.appendChild(a);
    });
  }

  /* ---------- HOME ---------- */
  function renderHome(){
    const totQ = TOPICS.reduce((n,t)=>n+(t.qa?.length||0),0);
    const totQuiz = TOPICS.reduce((n,t)=>n+(t.quiz?.length||0),0);
    const totCards = TOPICS.reduce((n,t)=>n+(t.flashcards?.length||0),0);
    const avg = TOPICS.length? Math.round(TOPICS.reduce((n,t)=>n+topicPct(t.id),0)/TOPICS.length):0;
    main.innerHTML=`
      <div class="topbar">
        <button class="menu-btn" id="menu">☰</button>
        <div class="search"><svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="#8b95a5" stroke-width="2"><circle cx="11" cy="11" r="7"/><path d="M21 21l-4-4"/></svg>
          <input id="gsearch" placeholder="Search every concept, Q&A and command… (press /)"></div>
      </div>
      <div class="hero">
        <h1>Master the data engineering stack — on-prem to cloud.</h1>
        <p>${TOPICS.length} interlocking engines — from HDFS storage and Spark compute to Snowflake, dbt, streaming CDC and DataOps — taught with concept cards, flashcards, quizzes, leveled Q&amp;A and multi-tool scenarios. Built from your PDF library and extended with expert modern-DE material.</p>
        <div class="stats">
          <div><b>${TOPICS.length}</b> topics</div>
          <div><b>${totQ}</b> Q&amp;A</div>
          <div><b>${totQuiz}</b> quiz items</div>
          <div><b>${totCards}</b> flashcards</div>
          <div><b>${avg}%</b> your progress</div>
        </div>
      </div>
      <div id="results"></div>
      <div class="grid" id="cards"></div>
    `;
    const cards=$("#cards");
    TOPICS.forEach(t=>{
      const pct=topicPct(t.id);
      const c=el(`<div class="tcard" data-route="topic:${t.id}">
        <span class="accent" style="background:${t.color||'#58a6ff'}"></span>
        <div class="ic">${t.icon||"📦"}</div>
        <h3>${esc(t.name)}</h3>
        <p>${esc(t.tagline||"")}</p>
        <div class="bar"><i style="width:${pct}%"></i></div>
        <div class="meta"><span>${(t.qa?.length||0)} Q&amp;A · ${(t.quiz?.length||0)} quiz</span><span>${pct}%</span></div>
      </div>`);
      cards.appendChild(c);
    });
    $("#menu").onclick=()=>$("#side").classList.toggle("open");
    const gs=$("#gsearch");
    gs.oninput=()=>runSearch(gs.value.trim());
  }

  /* ---------- SEARCH ---------- */
  function runSearch(q){
    const box=$("#results"), cards=$("#cards");
    if(!q){box.innerHTML="";cards.classList.remove("hide");return;}
    cards.classList.add("hide");
    const rx=new RegExp("("+q.replace(/[.*+?^${}()|[\]\\]/g,"\\$&")+")","ig");
    const hit=(s)=>rx.test(s||"");
    const mk=(s)=>esc(s).replace(rx,"<mark>$1</mark>");
    const out=[];
    TOPICS.forEach(t=>{
      (t.sections||[]).forEach(s=>{ if(hit(s.title)||hit(s.body)) out.push({t,k:"Concept · "+t.name,h:s.title,p:s.body,route:`topic:${t.id}:learn`});});
      (t.qa||[]).forEach(x=>{ if(hit(x.q)||hit(x.a)) out.push({t,k:x.level+" Q&A · "+t.name,h:x.q,p:x.a,route:`topic:${t.id}:qa`});});
      (t.flashcards||[]).forEach(f=>{ if(hit(f.front)||hit(f.back)) out.push({t,k:"Flashcard · "+t.name,h:f.front,p:f.back,route:`topic:${t.id}:cards`});});
      scenariosFor(t.id).forEach(s=>{ if(hit(s.title)||hit(s.problem)||hit(s.solution)) out.push({t,k:s.level+" scenario · "+t.name,h:s.title,p:s.problem,route:`topic:${t.id}:scenarios`});});
    });
    if(!out.length){box.innerHTML=`<div class="empty">No matches for “${esc(q)}”.</div>`;return;}
    box.innerHTML=`<p style="color:var(--mut);margin-bottom:12px;font-size:13px">${out.length} result${out.length>1?"s":""}</p>`;
    out.slice(0,60).forEach(r=>{
      const d=el(`<div class="sr" data-route="${r.route}"><div class="k">${esc(r.k)}</div><h4>${mk(r.h)}</h4><p>${mk((r.p||"").replace(/<[^>]+>/g,"").slice(0,160))}…</p></div>`);
      box.appendChild(d);
    });
  }

  /* ---------- TOPIC ---------- */
  function renderTopic(id,tab){
    const t=byId[id]; if(!t){main.innerHTML='<div class="empty">Topic not found.</div>';return;}
    tab=tab||"learn";
    main.innerHTML=`
      <div class="topbar"><button class="menu-btn" id="menu">☰</button>
        <span class="pill">${topicPct(id)}% complete</span>
        <span class="pill">${(t.qa?.length||0)} Q&amp;A · ${(t.flashcards?.length||0)} cards · ${(t.quiz?.length||0)} quiz</span></div>
      <div class="thead"><span class="big">${t.icon||"📦"}</span>
        <div><h1>${esc(t.name)}</h1><p>${esc(t.tagline||"")}</p></div></div>
      <div class="tabs">
        <button data-tab="learn">📖 Learn</button>
        <button data-tab="cards">🃏 Flashcards</button>
        <button data-tab="quiz">✅ Quiz</button>
        <button data-tab="qa">❓ Q&amp;A Bank</button>
        <button data-tab="scenarios">🛠️ Scenarios</button>
      </div>
      <div id="tab"></div>`;
    $("#menu").onclick=()=>$("#side").classList.toggle("open");
    const tabs=main.querySelectorAll(".tabs button");
    tabs.forEach(b=>b.onclick=()=>{location.hash=`topic:${id}:${b.dataset.tab}`;});
    tabs.forEach(b=>b.classList.toggle("active",b.dataset.tab===tab));
    const host=$("#tab");
    ({learn:tLearn,cards:tCards,quiz:tQuiz,qa:tQA,scenarios:tScen}[tab]||tLearn)(t,host);
  }

  function tLearn(t,host){
    host.innerHTML=(t.sections||[]).map(s=>`
      <div class="card"><h3>${esc(s.title)}</h3>
        <div class="body">${fmt(s.body)}</div>${codeBlock(s.code)}</div>`).join("")
      || '<div class="empty">Notes coming soon.</div>';
    wireCopy(host);
  }

  function tCards(t,host){
    const cards=t.flashcards||[];
    if(!cards.length){host.innerHTML='<div class="empty">No flashcards.</div>';return;}
    let i=0,flipped=false;
    host.innerHTML=`<div class="fc-wrap">
      <div class="flip" id="flip"><div class="flip-in">
        <div class="face front" id="front"></div><div class="face back" id="back"></div></div></div>
      <div class="fc-ctrl">
        <button id="prev">‹ Prev</button>
        <span class="fc-count" id="cnt"></span>
        <button id="next">Next ›</button>
      </div>
      <p style="color:var(--mut);font-size:12.5px;margin-top:14px">Click the card to flip. Reveal them all to complete this deck.</p>
    </div>`;
    const seen=new Set();
    const flip=$("#flip");
    function show(){
      flipped=false;flip.classList.remove("flipped");
      $("#front").textContent=cards[i].front;
      $("#back").innerHTML=fmt(cards[i].back);
      $("#cnt").textContent=`${i+1} / ${cards.length}`;
    }
    flip.onclick=()=>{flipped=!flipped;flip.classList.toggle("flipped",flipped);
      if(flipped){seen.add(i);const p=tp(t.id);p.cards=Math.max(p.cards,seen.size);save();buildNav();}};
    $("#next").onclick=()=>{i=(i+1)%cards.length;show();};
    $("#prev").onclick=()=>{i=(i-1+cards.length)%cards.length;show();};
    // seed seen from progress so count doesn't regress visually
    show();
  }

  function tQuiz(t,host){
    const qs=t.quiz||[];
    if(!qs.length){host.innerHTML='<div class="empty">No quiz yet.</div>';return;}
    let i=0,score=0,answered=false;
    function render(){
      if(i>=qs.length){
        const p=tp(t.id);p.quizBest=Math.max(p.quizBest,score);p.quizTotal=qs.length;save();buildNav();
        host.innerHTML=`<div class="card scoreboard">
          <div class="n">${score}/${qs.length}</div>
          <p style="color:var(--mut);margin:8px 0 20px">${score===qs.length?"Perfect run! 🏆":score/qs.length>=.7?"Solid. Review the misses and go again.":"Keep going — revisit the Learn tab, then retry."}</p>
          <button class="btn" id="again">Retake quiz</button></div>`;
        $("#again").onclick=()=>{i=0;score=0;render();};
        return;
      }
      const q=qs[i];answered=false;
      host.innerHTML=`<div class="card">
        <div style="color:var(--mut);font-size:12px;margin-bottom:6px">Question ${i+1} of ${qs.length} · Score ${score}</div>
        <div class="quiz-q">${esc(q.q)}</div>
        <div id="opts">${q.options.map((o,k)=>`<button class="opt" data-k="${k}">${esc(o)}</button>`).join("")}</div>
        <div id="ex"></div>
        <div class="quiz-foot"><span></span><button class="btn ghost hide" id="nextq">Next ›</button></div>
      </div>`;
      host.querySelectorAll(".opt").forEach(b=>b.onclick=()=>{
        if(answered)return;answered=true;
        const k=+b.dataset.k;
        host.querySelectorAll(".opt").forEach((o,ki)=>{
          if(ki===q.answer)o.classList.add("correct");
          else if(ki===k)o.classList.add("wrong");
          else o.classList.add("dim");
          o.style.pointerEvents="none";
        });
        if(k===q.answer)score++;
        $("#ex").innerHTML=`<div class="explain"><b>${k===q.answer?"Correct.":"Not quite."}</b> ${esc(q.explain||"")}</div>`;
        const nb=$("#nextq");nb.classList.remove("hide");
        nb.textContent = i===qs.length-1? "See results ›":"Next ›";
        nb.onclick=()=>{i++;render();};
      });
    }
    render();
  }

  function tQA(t,host){
    const items=t.qa||[];
    const levels=["all","basic","intermediate","advanced","scenario"];
    let cur="all";
    host.innerHTML=`<div class="lvlbar">${levels.map(l=>`<button data-l="${l}" class="${l==='all'?'active':''}">${l==='all'?'All':l[0].toUpperCase()+l.slice(1)} ${l==='all'?'('+items.length+')':'('+items.filter(x=>x.level===l).length+')'}</button>`).join("")}</div><div id="qalist"></div>`;
    function list(){
      const box=$("#qalist");
      const f=cur==="all"?items:items.filter(x=>x.level===cur);
      box.innerHTML=f.map(x=>`<details class="qa"><summary><span class="tag ${x.level}">${x.level}</span><span>${esc(x.q)}</span></summary><div class="ans">${fmt(x.a)}${codeBlock(x.code)}</div></details>`).join("")
        || '<div class="empty">Nothing at this level.</div>';
      wireCopy(box);
    }
    host.querySelectorAll(".lvlbar button").forEach(b=>b.onclick=()=>{
      cur=b.dataset.l;host.querySelectorAll(".lvlbar button").forEach(x=>x.classList.toggle("active",x===b));list();
    });
    list();
  }

  function tScen(t,host){
    const items=scenariosFor(t.id);
    if(!items.length){host.innerHTML='<div class="empty">No scenarios yet.</div>';return;}
    const levels=["all"].concat(SLEVELS);
    let cur="all";
    const cnt=l=>items.filter(x=>x.level===l).length;
    host.innerHTML=`
      <p style="color:var(--mut);font-size:13px;margin-bottom:14px">${items.length} multi-tool scenarios. Read the problem, reason out your own design, <b>then</b> expand the approach to compare. Filter by difficulty:</p>
      <div class="lvlbar">${levels.map(l=>`<button data-l="${l}" class="${l==='all'?'active':''}">${l==='all'?'All ('+items.length+')':l[0].toUpperCase()+l.slice(1)+' ('+cnt(l)+')'}</button>`).join("")}</div>
      <div id="scenlist"></div>`;
    function list(){
      const box=$("#scenlist");
      const f=cur==="all"?items:items.filter(x=>x.level===cur);
      box.innerHTML=f.map(x=>`<div class="scen">
        <h3><span class="tag ${x.level}">${x.level}</span> 🛠️ ${esc(x.title)}</h3>
        <div class="prob"><b>Problem.</b> ${fmt(x.problem)}</div>
        <details class="scensol"><summary>Show the engineering approach</summary><div class="sol">${fmt(x.solution)}</div></details>
        <div class="stack">${(x.stack||[]).map(k=>`<span>${esc(k)}</span>`).join("")}</div></div>`).join("")
        || '<div class="empty">Nothing at this level.</div>';
      wireCopy(box);
    }
    host.querySelectorAll(".lvlbar button").forEach(b=>b.onclick=()=>{
      cur=b.dataset.l;host.querySelectorAll(".lvlbar button").forEach(x=>x.classList.toggle("active",x===b));list();
    });
    list();
  }

  /* ---------- RESOURCES / PLAYBOOK ---------- */
  function renderResources(){
    main.innerHTML=`<div class="topbar"><button class="menu-btn" id="menu">☰</button><span class="pill">Applied Playbook</span></div>
      <div class="thead"><span class="big">🧩</span><div><h1>Applied Playbook</h1><p>How these engines combine into real data platforms — plus battle-tested patterns, anti-patterns and a study path.</p></div></div>
      <div id="tab"></div>`;
    $("#menu").onclick=()=>$("#side").classList.toggle("open");
    $("#tab").innerHTML = RESOURCES_HTML;
    wireCopy($("#tab"));
  }

  /* ---------- router ---------- */
  function route(){
    const h=(location.hash||"#home").slice(1);
    window.scrollTo(0,0);
    $("#side").classList.remove("open");
    document.querySelectorAll(".nav a").forEach(a=>a.classList.toggle("active",a.dataset.route===h||("topic:"+ (h.split(":")[1]) === "topic:"+(a.dataset.route||"").split(":")[1] && a.dataset.route===("topic:"+h.split(":")[1]))));
    if(h==="home"||h===""){renderHome();markActive("home");return;}
    if(h==="resources"){renderResources();markActive("resources");return;}
    if(h==="reset"){ if(confirm("Reset all progress?")){localStorage.removeItem(LS);Object.keys(prog).forEach(k=>delete prog[k]);buildNav();} location.hash="home";return;}
    if(h.startsWith("topic:")){const[,id,tab]=h.split(":");renderTopic(id,tab);markActive("topic:"+id);return;}
    renderHome();
  }
  function markActive(r){
    document.querySelectorAll(".nav a").forEach(a=>a.classList.toggle("active",a.dataset.route===r));
  }

  /* delegate clicks with data-route */
  document.addEventListener("click",e=>{
    const t=e.target.closest("[data-route]");
    if(t){e.preventDefault();location.hash=t.dataset.route;}
  });
  document.addEventListener("keydown",e=>{
    if(e.key==="/"&&document.activeElement.tagName!=="INPUT"){e.preventDefault();const s=$("#gsearch");if(s){s.focus();}else{location.hash="home";setTimeout(()=>$("#gsearch")?.focus(),50);}}
  });
  window.addEventListener("hashchange",route);

  /* boot */
  if(!TOPICS.length){
    main.innerHTML='<div class="empty"><h2>No topic data loaded.</h2><p>The data/*.js files did not populate window.TOPICS.</p></div>';
    return;
  }
  buildNav();
  route();
})();
