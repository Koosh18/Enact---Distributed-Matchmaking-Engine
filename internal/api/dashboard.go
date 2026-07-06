package api

// dashboardHTML is the interactive ops console (DESIGN.md §27 demo). Served at "/".
// No build step — vanilla JS + WebSocket. Colors use the validated data-viz dark palette.
// It lets you drill lobbies -> squads -> players, kill any specific player, and spawn into
// chosen regions/buckets — all live. Its job: make every invariant VISIBLE and pokeable.
const dashboardHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Enact · Matchmaker Console</title>
<style>
  :root{
    --bg:#0d1117; --panel:#161b22; --panel2:#1c2230; --line:#30363d; --line2:#3d4655;
    --fg:#e6edf3; --dim:#8b949e; --faint:#6e7681;
    --ok:#3fb950; --warn:#c98500; --bad:#e66767; --accent:#3987e5; --aqua:#199e70;
    --violet:#9085e9; --orange:#d95926; --magenta:#d55181;
    --r:8px;
  }
  *{box-sizing:border-box}
  html,body{margin:0;height:100%}
  body{background:var(--bg);color:var(--fg);
       font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:13px}
  a{color:var(--accent)}
  header{display:flex;align-items:center;gap:14px;padding:12px 18px;border-bottom:1px solid var(--line);
         position:sticky;top:0;background:linear-gradient(180deg,#0d1117,#0d1117f0);backdrop-filter:blur(6px);z-index:20}
  header h1{font-size:15px;margin:0;letter-spacing:1px}
  header h1 b{color:var(--accent)}
  .live{font-size:12px;color:var(--faint)}
  .live.on{color:var(--ok)}
  .spacer{flex:1}
  .btn{background:#21262d;color:var(--fg);border:1px solid var(--line);border-radius:6px;
       padding:7px 12px;cursor:pointer;font:inherit;font-size:12px;transition:.12s}
  .btn:hover{border-color:var(--accent);background:#262d38}
  .btn.bad{border-color:#5c2b2b;color:var(--bad)} .btn.bad:hover{background:#2b1a1a;border-color:var(--bad)}
  .btn.sm{padding:3px 8px;font-size:11px}
  select,input{background:#0d1117;color:var(--fg);border:1px solid var(--line);border-radius:6px;
       padding:6px 8px;font:inherit;font-size:12px}

  .tiles{display:grid;grid-template-columns:repeat(8,1fr);gap:10px;padding:14px 18px}
  .tile{background:var(--panel);border:1px solid var(--line);border-radius:var(--r);padding:12px 14px}
  .tile .k{color:var(--dim);font-size:10px;text-transform:uppercase;letter-spacing:.6px}
  .tile .v{font-size:24px;margin-top:5px;font-variant-numeric:tabular-nums}
  .tile .v.ok{color:var(--ok)} .tile .v.bad{color:var(--bad)}
  .tile.hero{grid-column:span 1;border-color:#1f3b28}
  .tile.hero.bad{border-color:#5c2b2b}

  .controls{display:flex;gap:8px;align-items:center;flex-wrap:wrap;padding:0 18px 14px}
  .controls .grp{display:flex;gap:6px;align-items:center;background:var(--panel);border:1px solid var(--line);
       border-radius:var(--r);padding:6px 8px}
  .controls .grp label{color:var(--dim);font-size:11px}

  .grid{display:grid;grid-template-columns:1.3fr 1.7fr 1fr;gap:14px;padding:0 18px 24px;align-items:start}
  .card{background:var(--panel);border:1px solid var(--line);border-radius:var(--r);overflow:hidden;display:flex;flex-direction:column;max-height:74vh}
  .card>h2{font-size:11px;color:var(--dim);text-transform:uppercase;letter-spacing:.6px;margin:0;
           padding:11px 14px;border-bottom:1px solid var(--line);display:flex;justify-content:space-between}
  .card>h2 .cnt{color:var(--faint)}
  .scroll{overflow:auto;padding:8px}

  .item{border:1px solid var(--line);border-radius:6px;margin-bottom:8px;background:var(--panel2)}
  .item .hd{display:flex;align-items:center;gap:8px;padding:8px 10px;cursor:pointer}
  .item .hd:hover{background:#232a38}
  .item .hd .id{color:var(--fg);font-size:12px}
  .item .hd .meta{color:var(--dim);font-size:11px}
  .chip{font-size:10px;padding:2px 7px;border-radius:20px;border:1px solid var(--line2);color:var(--dim)}
  .chip.reg{color:var(--accent);border-color:#264a72}
  .chip.t0{color:var(--ok);border-color:#1f3b28} .chip.t1{color:var(--warn);border-color:#4a3a12}
  .chip.t2{color:var(--bad);border-color:#5c2b2b}
  .chip.party{color:var(--violet);border-color:#3a3470} .chip.bots{color:var(--orange);border-color:#4a2a18}
  .bar{height:5px;background:#0d1117;border-radius:3px;flex:1;overflow:hidden;min-width:60px}
  .bar>i{display:block;height:100%;background:var(--accent);transition:width .4s}
  .clock{font-size:11px;color:var(--dim);font-variant-numeric:tabular-nums;min-width:52px}
  .clock.soon{color:var(--warn)} .clock.fire{color:var(--bad)}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.45}}
  .clock.soon,.clock.fire{animation:pulse 1s infinite}
  .kids{padding:0 10px 10px;display:none}
  .item.open .kids{display:block}
  .item.open .caret{transform:rotate(90deg)}
  .caret{color:var(--faint);transition:.15s;display:inline-block}

  .squad{border:1px dashed var(--line2);border-radius:5px;margin:6px 0;padding:6px 8px}
  .squad .shd{display:flex;align-items:center;gap:8px;font-size:11px;color:var(--dim)}
  .players{display:flex;flex-wrap:wrap;gap:5px;margin-top:6px}
  .pl{display:flex;align-items:center;gap:5px;background:#0d1117;border:1px solid var(--line);
      border-radius:20px;padding:2px 4px 2px 9px;font-size:11px}
  .pl .dot{width:6px;height:6px;border-radius:50%;background:var(--ok)}
  .pl .x{cursor:pointer;color:var(--faint);border:none;background:none;font-size:12px;padding:0 4px}
  .pl .x:hover{color:var(--bad)}

  .feed{font-size:11px;line-height:1.7}
  .feed .ev{padding:3px 6px;border-left:2px solid var(--line2);margin-bottom:3px;color:var(--dim)}
  .feed .ev.spawn{border-color:var(--accent)} .feed .ev.kill{border-color:var(--bad);color:var(--bad)}
  .feed .ev.launch{border-color:var(--ok);color:var(--ok)}
  .feed .ev .t{color:var(--faint)}
  .empty{color:var(--faint);padding:14px;text-align:center;font-size:12px}
  .mrow{display:flex;justify-content:space-between;padding:6px 8px;border-bottom:1px solid #21262d;font-size:12px}
  .mrow .g{color:var(--ok)} .mrow .b{color:var(--orange)}
  ::-webkit-scrollbar{width:9px;height:9px}::-webkit-scrollbar-thumb{background:#30363d;border-radius:5px}
</style>
</head>
<body data-palette="#3987e5,#199e70,#c98500,#008300,#9085e9,#e66767,#d55181,#d95926">
<header>
  <h1>ENACT · <b>matchmaker</b> console</h1>
  <span class="live" id="live">connecting…</span>
  <span class="chip reg" id="node" title="this matcher node + the lobby-partitions it owns (§11)">node –</span>
  <span class="spacer"></span>
  <span class="live" id="tick"></span>
</header>

<div class="tiles">
  <div class="tile hero" id="dbTile"><div class="k">double-books</div><div class="v ok" id="db">0</div></div>
  <div class="tile"><div class="k">players waiting</div><div class="v" id="waiting">0</div></div>
  <div class="tile"><div class="k">squads forming</div><div class="v" id="forming">0</div></div>
  <div class="tile"><div class="k">lobbies filling</div><div class="v" id="filling">0</div></div>
  <div class="tile"><div class="k">matches launched</div><div class="v" id="launched">0</div></div>
  <div class="tile"><div class="k">bot backfill</div><div class="v" id="botv">0</div>
    <div class="k" id="botsub" style="margin-top:6px;text-transform:none;letter-spacing:0">no bots</div></div>
  <div class="tile"><div class="k">servers provisioned</div><div class="v" id="prov">0</div>
    <div class="k" style="margin-top:6px;text-transform:none;letter-spacing:0">via Kafka allocator</div></div>
  <div class="tile" id="dlqTile"><div class="k">retried / DLQ</div><div class="v" id="rdlq">0 / 0</div>
    <div class="k" style="margin-top:6px;text-transform:none;letter-spacing:0">retry topic / dead-letter</div></div>
</div>

<div class="controls">
  <div class="grp">
    <label>spawn</label>
    <select id="n"><option>10</option><option selected>100</option><option>500</option><option>1000</option><option>5000</option></select>
    <label>region</label>
    <select id="region"><option value="">random</option><option>us-east</option><option>us-west</option><option>eu-west</option><option>ap-south</option></select>
    <label>bucket</label>
    <select id="bucket"><option value="">random</option><option>bronze</option><option>silver</option><option>gold</option><option>diamond</option></select>
    <button class="btn" onclick="spawn()">+ spawn</button>
  </div>
  <div class="grp">
    <button class="btn bad" onclick="killRandom()">☠ kill random player</button>
  </div>
  <div class="grp">
    <label>kafka fault</label>
    <button class="btn" onclick="fault('transient',3)">inject transient×3</button>
    <button class="btn bad" onclick="fault('poison',2)">inject poison×2</button>
  </div>
  <span class="spacer"></span>
  <span class="live" id="active"></span>
</div>

<div class="feed" id="feed" style="padding:0 18px 12px;max-height:96px;overflow:auto"></div>

<div class="grid">
  <div class="card">
    <h2>Queue · forming squads <span class="cnt" id="qcnt"></span></h2>
    <div class="scroll" id="waitingList"></div>
  </div>
  <div class="card">
    <h2>Lobbies filling <span class="cnt" id="lobcnt"></span></h2>
    <div class="scroll" id="lobbies"></div>
  </div>
  <div class="card">
    <h2>Kafka · match-lifecycle <span class="cnt" id="kcnt"></span></h2>
    <div class="scroll" id="kafka"></div>
  </div>
</div>

<script>
const $=id=>document.getElementById(id);
const open=new Set();        // remember which lobbies/squads are expanded across refreshes
let feed=[];

function esc(s){return (s||'').replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));}
// short shows a DISTINCT, readable slice. Party/bots keep their label. For sim players (whose
// last UUID segment carries the sequence) we show the segment with leading zeros trimmed, so
// player #29 reads as "#29" not "0000...00001d" — distinct AND legible.
function shortId(id){
  if(!id) return id;
  if(id.startsWith('party-')) return 'party·'+id.slice(6,12);
  if(id.startsWith('bots-'))  return 'bots·'+id.slice(5,11);
  if(id.length<=10) return id;
  const tail=id.slice(id.lastIndexOf('-')+1).replace(/^0+/,'')||'0';
  return '#'+tail;
}
function tierChip(t){return t===0?'<span class="chip t0">tier0 · 2m≥75</span>':t===1?'<span class="chip t1">tier1 · 4m≥60</span>':'<span class="chip t2">tier2 · 5m·bots</span>';}
function ev(kind,msg){feed.unshift({kind,msg,t:new Date().toLocaleTimeString()});feed=feed.slice(0,60);renderFeed();}
function renderFeed(){const el=document.getElementById('feed');if(!el)return;
  el.innerHTML=feed.map(f=>'<div class="ev '+f.kind+'"><span class="t">'+f.t+'</span> '+esc(f.msg)+'</div>').join('');}

function squadHTML(sq){
  const kind = sq.is_party?'<span class="chip party">party</span>':sq.is_bots?'<span class="chip bots">bots</span>':'<span class="chip">ad-hoc</span>';
  // A sub-4 squad INSIDE a lobby is a post-disconnect remnant (someone left after it entered
  // full). Flag it so it reads as expected §3.3 under-fill, not a bug.
  const shortChip = (!sq.is_bots && sq.members.length<4) ? '<span class="chip t1" title="lost a member after entering the lobby">−'+(4-sq.members.length)+' left</span>' : '';
  const players = (sq.members||[]).map(p=>
    sq.is_bots
      ? '<span class="pl"><span class="dot" style="background:var(--orange)"></span>'+shortId(p)+'</span>'
      : '<span class="pl"><span class="dot"></span>'+shortId(p)+
        '<button class="x" title="kill '+esc(p)+'" onclick="killPlayer(event,\''+esc(p)+'\')">✕</button></span>'
  ).join('');
  return '<div class="squad"><div class="shd">'+kind+shortChip+
    '<span>'+shortId(sq.squad_id)+'</span><span>·</span><span>'+sq.members.length+'/4</span></div>'+
    '<div class="players">'+players+'</div></div>';
}

function lobbyHTML(l){
  const id='lob:'+l.lobby_id, isOpen=open.has(id);
  const pct=Math.min(100,Math.round(l.players/100*100));
  const kids=(l.squads||[]).map(squadHTML).join('')||'<div class="empty">no squads</div>';
  const need=Math.max(0,(l.floor||0)-l.players);
  return '<div class="item'+(isOpen?' open':'')+'" data-k="'+id+'">'+
    '<div class="hd" onclick="toggle(\''+id+'\')">'+
      '<span class="caret">▶</span>'+
      '<span class="id">'+shortId(l.lobby_id)+'</span>'+
      '<span class="chip reg">'+l.region+'</span><span class="chip">'+l.bucket+'</span>'+
      tierChip(l.tier)+
      '<span class="clock" data-deadline="'+(l.deadline_unix||0)+'" data-tier="'+l.tier+'">⏱ –</span>'+
      '<span class="bar"><i style="width:'+pct+'%"></i></span>'+
      '<span class="meta">'+l.players+'/100 · needs '+need+' more</span>'+
    '</div><div class="kids">'+kids+'</div></div>';
}

// tickClocks runs every 500ms, independent of snapshots, so each lobby's countdown is smooth.
// It computes remaining = deadline - server-now (we approximate server-now with the last
// snapshot's at_unix advanced by wall time since it arrived, to stay clock-synced to server).
let snapAt=0, snapRecv=0;
function serverNow(){ return snapAt>0 ? snapAt + (Date.now()-snapRecv)/1000 : Date.now()/1000; }
function fmt(sec){ if(sec<0)sec=0; const m=Math.floor(sec/60), s=Math.floor(sec%60); return m+':'+String(s).padStart(2,'0'); }
function tickClocks(){
  document.querySelectorAll('.clock').forEach(el=>{
    const dl=+el.dataset.deadline; if(!dl){el.textContent='⏱ –';return;}
    const rem=dl-serverNow();
    el.textContent='⏱ '+fmt(rem);
    el.className='clock'+(rem<=0?' fire':rem<10?' soon':'');
  });
}
setInterval(tickClocks,500);

function waitingHTML(sq){
  const id='sq:'+sq.squad_id, isOpen=open.has(id);
  return '<div class="item'+(isOpen?' open':'')+'" data-k="'+id+'">'+
    '<div class="hd" onclick="toggle(\''+id+'\')">'+
      '<span class="caret">▶</span><span class="id">'+shortId(sq.squad_id)+'</span>'+
      '<span class="chip reg">'+sq.region+'</span><span class="chip">'+sq.bucket+'</span>'+
      (sq.is_party?'<span class="chip party">party</span>':'')+
      '<span class="spacer" style="flex:1"></span><span class="meta">'+sq.members.length+'/4</span>'+
    '</div><div class="kids"><div class="players">'+
      (sq.members||[]).map(p=>'<span class="pl"><span class="dot"></span>'+shortId(p)+
        '<button class="x" onclick="killPlayer(event,\''+esc(p)+'\')">✕</button></span>').join('')+
    '</div></div></div>';
}

function matchHTML(m){
  return '<div class="mrow"><span>'+shortId(m.lobby_id)+' <span class="chip reg">'+m.region+'</span></span>'+
    '<span><span class="g">'+m.players+'p</span>'+(m.bots>0?' <span class="b">+'+m.bots+' bots</span>':'')+'</span></div>';
}

// renderKafka shows the REAL Kafka event log (from the dashboard-eventlog consumer) — proving
// events reaching the UI are the durable, partitioned, replayable log, not client guesses.
function renderKafka(events, provisioned, retried, dlq){
  $('prov').textContent=provisioned;
  $('rdlq').textContent=(retried||0)+' / '+(dlq?dlq.length:0);
  $('dlqTile').className='tile'+((dlq&&dlq.length)?' hero bad':'');
  $('kcnt').textContent=events.length+' recent';
  $('kafka').innerHTML = events.length ? events.map(e =>
    '<div class="mrow"><span><span class="chip t0">'+esc(e.type)+'</span> '+shortId(e.lobby_id)+
      ' <span class="chip reg">'+e.region+'</span></span>'+
    '<span class="mono">p'+e.partition+' @'+e.offset+' · <span class="g">'+e.players+'p</span>'+
      (e.bots>0?' <span class="b">+'+e.bots+'b</span>':'')+'</span></div>'
  ).join('') : '<div class="empty">no events yet — launch a match</div>';
}

let lastLaunched=0;
function render(payload){
  // Payload = { snapshot, provisioned, kafka_events }. Live state from the poll-snapshot,
  // durable event facts from the Kafka consumers (realistic blended CQRS).
  const s = payload.snapshot || payload; // tolerate old shape
  renderKafka(payload.kafka_events||[], payload.provisioned||0, payload.retried||0, payload.dlq||[]);
  const parts=payload.owned_partitions||[];
  $('node').textContent='node '+(payload.node_id||'?')+' · owns '+parts.length+'/12 ['+parts.join(',')+']';
  snapAt=s.at_unix||0; snapRecv=Date.now();  // sync countdowns to the server clock
  tickClocks();
  const db=s.double_books||0;
  $('db').textContent=db; $('db').className='v '+(db===0?'ok':'bad');
  $('dbTile').className='tile hero'+(db===0?'':' bad');
  $('waiting').textContent=s.total_players||0;
  $('forming').textContent=s.squads_forming||0;
  $('filling').textContent=(s.lobbies||[]).length;
  $('launched').textContent=s.matches_launched||0;
  // Bot backfill: show the COUNT of bots as the headline number, with matches-affected and a
  // seat-share % as context — a bare "%" of matches is misleading (100% can mean one lobby).
  const bots=s.total_bots||0, botM=s.bot_matches||0, seats=s.total_match_seats||0;
  $('botv').textContent=bots;
  const seatPct = seats>0 ? (100*bots/seats) : 0;
  $('botsub').textContent = bots===0 ? 'no bots — all human'
    : botM+' of '+(s.matches_launched||0)+' matches · '+seatPct.toFixed(1)+'% of seats';

  if(s.matches_launched>lastLaunched && lastLaunched>0) ev('launch','▲ '+(s.matches_launched-lastLaunched)+' match(es) launched');
  lastLaunched=s.matches_launched;

  const wl=s.waiting_squads||[];
  $('qcnt').textContent=wl.length+' squads'; $('lobcnt').textContent=(s.lobbies||[]).length;
  $('waitingList').innerHTML=wl.length?wl.map(waitingHTML).join(''):'<div class="empty">no forming squads — spawn some players</div>';
  $('lobbies').innerHTML=(s.lobbies||[]).length?s.lobbies.map(lobbyHTML).join(''):'<div class="empty">no lobbies filling</div>';
  $('tick').textContent='updated '+new Date().toLocaleTimeString();
}

function toggle(k){ open.has(k)?open.delete(k):open.add(k);
  const el=document.querySelector('[data-k="'+CSS.escape(k)+'"]'); if(el)el.classList.toggle('open'); }

function connect(){
  const ws=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/ws');
  ws.onopen=()=>{$('live').textContent='● live';$('live').className='live on';};
  ws.onclose=()=>{$('live').textContent='● reconnecting…';$('live').className='live';setTimeout(connect,1200);};
  ws.onmessage=e=>render(JSON.parse(e.data));
}
async function spawn(){
  const n=$('n').value, region=$('region').value, bucket=$('bucket').value;
  const q=new URLSearchParams({n}); if(region)q.set('region',region); if(bucket)q.set('bucket',bucket);
  const r=await(await fetch('/sim/spawn?'+q,{method:'POST'})).json();
  ev('spawn','+ spawned '+r.spawned+' '+(region||'random')+'/'+(bucket||'random')); $('active').textContent=r.active+' sim players active';
}
async function killPlayer(e,id){ e.stopPropagation();
  await fetch('/sim/kill?player='+encodeURIComponent(id),{method:'POST'}); ev('kill','☠ killed player '+shortId(id)); }
async function killRandom(){ const r=await(await fetch('/sim/kill',{method:'POST'})).json(); ev('kill','☠ killed '+shortId(r.killed||'?')); }
async function fault(kind,n){ await fetch('/fault/'+kind+'?n='+n,{method:'POST'}); ev(kind==='poison'?'kill':'spawn','⚡ injected '+kind+'×'+n+' — launch a match to see retry/DLQ'); }
connect();
</script>
</body>
</html>`
