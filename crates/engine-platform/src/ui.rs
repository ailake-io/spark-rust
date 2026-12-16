//! The master web UI: one self-contained page over the JSON APIs.

pub const INDEX_HTML: &str = r##"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Spark Rust</title>
<style>
:root{--bg:#f6f7f9;--panel:#fff;--text:#1d2430;--muted:#667085;--line:#e4e7ec;--accent:#2f6fed;--ok:#12805c;--bad:#c4321f;--warn:#b25e09;--chip:#eef2f7}
@media (prefers-color-scheme:dark){:root{--bg:#101318;--panel:#171b22;--text:#e6e9ef;--muted:#98a2b3;--line:#262c36;--accent:#6c9cff;--ok:#3cc48f;--bad:#ff7a66;--warn:#f0a84a;--chip:#222833}}
*{box-sizing:border-box}body{margin:0;font:14px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--text)}
header{display:flex;align-items:center;gap:24px;padding:14px 28px;background:var(--panel);border-bottom:1px solid var(--line);position:sticky;top:0;z-index:2}
header b{font-size:16px}header nav{display:flex;gap:4px;flex-wrap:wrap}
header nav a{padding:6px 12px;border-radius:8px;color:var(--muted);text-decoration:none;cursor:pointer}
header nav a.on{background:var(--chip);color:var(--text);font-weight:600}
main{padding:24px 28px;max-width:1400px;margin:auto}
h2{font-size:18px;margin:0 0 14px}h3{font-size:15px;margin:18px 0 8px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:14px;margin-bottom:22px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px}
.card .k{color:var(--muted);font-size:12px;text-transform:uppercase;letter-spacing:.04em}.card .v{font-size:26px;font-weight:650;margin-top:4px}
table{width:100%;border-collapse:collapse;background:var(--panel);border:1px solid var(--line);border-radius:12px;overflow:hidden}
th,td{text-align:left;padding:9px 12px;border-bottom:1px solid var(--line);vertical-align:top}th{font-size:12px;color:var(--muted);font-weight:600;background:var(--chip)}
tr:last-child td{border-bottom:0}tr.click{cursor:pointer}tr.click:hover td{background:var(--chip)}
.pill{display:inline-block;padding:2px 9px;border-radius:999px;font-size:12px;font-weight:600;background:var(--chip)}
.pill.ok{color:var(--ok)}.pill.bad{color:var(--bad)}.pill.warn{color:var(--warn)}.pill.run{color:var(--accent)}
button{font:inherit;border:1px solid var(--line);background:var(--panel);color:var(--text);padding:5px 11px;border-radius:8px;cursor:pointer}
button.primary{background:var(--accent);border-color:var(--accent);color:#fff}button:hover{filter:brightness(.97)}
.muted{color:var(--muted)}.row{display:flex;gap:16px;align-items:flex-start}.row>*{flex:1}
.tree{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:8px;max-width:330px;min-width:260px}
.tree div{padding:5px 8px;border-radius:6px;cursor:pointer;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.tree div:hover,.tree div.on{background:var(--chip)}
.empty{padding:28px;text-align:center;color:var(--muted);background:var(--panel);border:1px dashed var(--line);border-radius:12px}
code,pre{font:12px ui-monospace,SFMono-Regular,Menlo,monospace}pre{background:var(--chip);padding:10px;border-radius:8px;overflow:auto;max-height:320px}
input,select{font:inherit;background:var(--panel);color:var(--text);border:1px solid var(--line);border-radius:8px;padding:5px 8px}
.pill a{cursor:pointer;margin-left:4px;color:var(--muted)}.pill a:hover{color:var(--bad)}
textarea{width:100%;min-height:180px;font:12px ui-monospace,monospace;background:var(--panel);color:var(--text);border:1px solid var(--line);border-radius:8px;padding:8px}
.err{color:var(--bad);margin:8px 0}.bar{display:flex;gap:8px;align-items:center;margin-bottom:12px}
</style>
</head>
<body>
<header><b>⚡ Spark Rust</b><nav id="nav"></nav><span class="muted" id="master" style="margin-left:auto"></span></header>
<main id="main"></main>
<script>
const tabs=[["overview","Overview"],["workers","Workers"],["queries","Queries"],["sessions","Sessions"],["jobs","Jobs"],["pipelines","Pipelines"],["ingestion","Ingestion"],["catalog","Unity Catalog"],["access","Access"],["users","Users"],["groups","Groups"],["locations","Locations"]];
let tab=location.hash.slice(1)||"overview", sel={}, timer;
const js=v=>esc(JSON.stringify(String(v??"")));
const esc=s=>String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const t=ms=>ms?new Date(ms).toLocaleString():"—";
const dur=(a,b)=>{if(!a)return"—";const s=Math.max(0,((b||Date.now())-a)/1000);return s<60?s.toFixed(1)+"s":s<3600?Math.floor(s/60)+"m "+Math.floor(s%60)+"s":Math.floor(s/3600)+"h "+Math.floor(s%3600/60)+"m"};
const pill=s=>{s=s||"—";const c=/SUCCESS|COMPLETED|ALIVE|IDLE|SUCCESSFUL/.test(s)?"ok":/FAIL|ERROR|TIMEDOUT|DEAD|CANCEL/.test(s)?"bad":/RUNNING|QUEUED|PENDING/.test(s)?"run":/SKIP|PAUSED|DECOMM/.test(s)?"warn":"";return`<span class="pill ${c}">${esc(s)}</span>`};
async function api(path,opt={}){const h={"content-type":"application/json"};const tok=sessionStorage.token;if(tok)h.authorization="Bearer "+tok;
 const r=await fetch(path,{...opt,headers:h});if(r.status===401){const v=prompt("Access token for this cluster:");if(v){sessionStorage.token=v;return api(path,opt)}throw new Error("unauthorized")}
 if(r.status===404&&!opt.method)return null;const j=await r.json().catch(()=>({}));if(!r.ok)throw new Error(j.message||r.statusText);return j}
function nav(){document.getElementById("nav").innerHTML=tabs.map(([k,v])=>`<a class="${k===tab?"on":""}" onclick='go(${js(k)})'>${v}</a>`).join("")}
function go(k){tab=k;location.hash=k;sel={};NEWTOKEN=null;render()}
const M=()=>document.getElementById("main");
const card=(k,v)=>`<div class="card"><div class="k">${esc(k)}</div><div class="v">${v}</div></div>`;
const tableOf=(cols,rows,click)=>rows.length?`<table><tr>${cols.map(c=>`<th>${esc(c)}</th>`).join("")}</tr>${rows.map((r,i)=>`<tr class="${click?"click":""}" ${click?`onclick="${click}(${i})"`:""}>${r.map(c=>`<td>${c}</td>`).join("")}</tr>`).join("")}</table>`:`<div class="empty">Nothing here yet.</div>`;
async function render(){nav();clearTimeout(timer);try{await views[tab]()}catch(e){M().innerHTML=`<div class="err">${esc(e.message)}</div>`}timer=setTimeout(()=>{if(!document.querySelector("textarea:focus,input:focus,select:focus"))render()},5000)}
const UC="/api/2.1/unity-catalog";let PRIVS=null;
async function privs(){if(!PRIVS)PRIVS=(await api(UC+"/grants")).privileges;return PRIVS}
const chip=(kind,name,who,p)=>`<span class=pill>${esc(p)}<a title="Revoke" onclick='revoke(${js(kind)},${js(name)},${js(who)},${js(p)})'>×</a></span>`;
const opts=l=>l.map(x=>`<option>${esc(x)}</option>`).join("");
async function permsEditor(kind,name){const g=(await api(`${UC}/permissions/${kind}/`+encodeURIComponent(name))).privilege_assignments;
 return`<h3>Permissions</h3>`+tableOf(["Principal","Privileges"],g.map(x=>[esc(x.principal),x.privileges.map(p=>chip(kind,name,x.principal,p)).join(" ")]))+
 `<div class="bar" style="margin-top:8px"><input id="gp" placeholder="user or group"><select id="gv">${opts(await privs())}</select><button class="primary" onclick='grant(${js(kind)},${js(name)},document.getElementById("gp").value)'>Grant</button><span id="gerr" class="err"></span></div>`}
async function patchPerm(kind,name,principal,add,remove){await api(`${UC}/permissions/${kind}/`+encodeURIComponent(name),{method:"PATCH",body:JSON.stringify({changes:[{principal,add,remove}]})})}
async function grant(kind,name,who){who=who.trim();if(!who||!name)return;try{await patchPerm(kind,name,who,[document.getElementById("gv").value],[]);render()}catch(e){document.getElementById("gerr").textContent=e.message}}
async function revoke(kind,name,who,p){try{await patchPerm(kind,name,who,[],[p]);render()}catch(e){M().insertAdjacentHTML("afterbegin",`<div class=err>${esc(e.message)}</div>`)}}
let QL=[],SL=[],WL=[],NEWTOKEN=null;
async function savePolicies(name){const masks={};for(const i of document.querySelectorAll("input.mask"))masks[i.dataset.col]=i.value.trim();try{await api(`${UC}/tables/`+encodeURIComponent(name),{method:"PATCH",body:JSON.stringify({row_filter:document.getElementById("rowf").value.trim(),column_masks:masks})});document.activeElement.blur();render()}catch(e){document.getElementById("perr").textContent=e.message}}
async function createLocation(){const v=id=>document.getElementById(id).value.trim();try{const name=v("eln");await api(UC+"/external-locations",{method:"POST",body:JSON.stringify({name,url:v("elu"),comment:v("elc")||null})});sel={loc:name};document.activeElement.blur();render()}catch(e){document.getElementById("elerr").textContent=e.message}}
async function deleteLocation(name){try{await api(UC+"/external-locations/"+encodeURIComponent(name),{method:"DELETE"});sel={};render()}catch(e){document.getElementById("elerr").textContent=e.message}}
function ownerCard(path,name,owner){return card("Owner",`<input value="${esc(owner)}" style="width:60%" onkeydown='if(event.key==="Enter")setOwner(${js(path)},${js(name)},this)'> <button onclick='setOwner(${js(path)},${js(name)},this.previousElementSibling)'>Set</button><div class="err"></div>`)}
async function setOwner(path,name,input){const err=input.parentElement.querySelector(".err");try{await api(`${UC}/${path}/`+encodeURIComponent(name),{method:"PATCH",body:JSON.stringify({owner:input.value.trim()})});input.blur();render()}catch(e){err.textContent=e.message}}
async function issueToken(name,admin){try{const r=await api(`${UC}/users/`+encodeURIComponent(name)+"/token",{method:"POST",body:JSON.stringify(admin===null?{}:{admin})});NEWTOKEN=r;render()}catch(e){document.getElementById("uerr").textContent=e.message}}
async function createUser(name,profile){try{const r=await api(`${UC}/users/`+encodeURIComponent(name)+"/token",{method:"POST",body:JSON.stringify({})});await api(`${UC}/users/`+encodeURIComponent(name),{method:"PATCH",body:JSON.stringify({profile})});NEWTOKEN=r;document.activeElement.blur();render()}catch(e){document.getElementById("uerr").textContent=e.message}}
async function setProfile(name,profile){try{await api(`${UC}/users/`+encodeURIComponent(name),{method:"PATCH",body:JSON.stringify({profile})});document.activeElement.blur();render()}catch(e){document.getElementById("uerr").textContent=e.message}}
async function deleteUser(name){try{await api(`${UC}/users/`+encodeURIComponent(name),{method:"DELETE"});render()}catch(e){document.getElementById("uerr").textContent=e.message}}
async function groupChange(name,add,remove){try{await api(`${UC}/groups/`+encodeURIComponent(name),{method:"PATCH",body:JSON.stringify({add,remove})});sel={group:name};render()}catch(e){const el=document.getElementById("gerr");if(el)el.textContent=e.message;else alert(e.message)}}
async function deleteGroup(name){try{await api(`${UC}/groups/`+encodeURIComponent(name),{method:"DELETE"});sel={};render()}catch(e){document.getElementById("gerr").textContent=e.message}}
function openWorker(i){sel={worker:WL[i].id};render()}
async function workerLogs(id){let body;try{const r=await fetch(`/api/ui/workers/${encodeURIComponent(id)}/logs`,{headers:sessionStorage.token?{authorization:"Bearer "+sessionStorage.token}:{}});body=await r.text();if(!r.ok)throw new Error(body)}catch(e){body=null;M().innerHTML=`<div class="bar"><button onclick="sel={};render()">← Workers</button></div><div class="err">${esc(e.message)}</div>`;return}
 const lines=body.split("\n").filter(Boolean).reverse();
 M().innerHTML=`<div class="bar"><button onclick="sel={};render()">← Workers</button></div><h2>Logs of <code>${esc(id)}</code></h2><p class="muted">Most recent first; the worker keeps its last 2000 lines (RUST_LOG sets the level).</p>`+(lines.length?`<pre style="overflow:auto;max-height:70vh">${esc(lines.join("\n"))}</pre>`:`<div class="empty">No log lines yet.</div>`)}
function openSession(i){tab="queries";location.hash="queries";sel={session:SL[i].id};render()}
function openQuery(i){sel={query:QL[i].id,session:sel.session};render()}
async function cancelQuery(id){try{await api(`/api/ui/queries/${encodeURIComponent(id)}/cancel`,{method:"POST"});render()}catch(e){M().insertAdjacentHTML("afterbegin",`<div class=err>${esc(e.message)}</div>`)}}
async function queryDetail(id){const q=await api(`/api/ui/queries/${encodeURIComponent(id)}`);const st=q.stages||[];
 const active=q.status==="RUNNING"||q.status==="QUEUED";
 const done=st.reduce((a,s)=>a+s.tasks_done,0),total=st.reduce((a,s)=>a+s.partitions,0);
 const bar=s=>{const p=s.partitions?Math.round(100*s.tasks_done/s.partitions):0;return`<div style="background:#eee;border-radius:4px;width:140px;display:inline-block"><div style="background:#3b82f6;height:8px;border-radius:4px;width:${p}%"></div></div> ${s.tasks_done}/${s.partitions}`};
 M().innerHTML=`<div class="bar"><button onclick="sel={session:sel.session};render()">← Queries</button>${active?`<button onclick='cancelQuery(${js(id)})'>Cancel query</button>`:""}</div>`+
 `<h2>Query <code>${esc(id)}</code></h2><div class="grid">${card("Status",pill(q.status||"UNKNOWN"))}${card("Name",esc(q.name||"—"))}${card("Tasks",done+" / "+total)}${card("Duration",q.start_time?dur(q.start_time,q.end_time):"—")}</div>`+
 `<h3>Stages</h3>`+tableOf(["Stage","State","Progress","Running","Failed","Rows"],st.map(s=>[esc(s.id),pill(s.state),bar(s),esc(s.tasks_running),esc(s.tasks_failed),s.output_rows==null?"—":esc(s.output_rows.toLocaleString())]))+
 st.map(s=>`<h3>Stage ${esc(s.id)} plan</h3>${s.error?`<div class="err">${esc(s.error)}</div>`:""}<pre style="overflow:auto">${esc(s.plan)}</pre>`).join("")}
const views={
async overview(){const o=await api("/api/ui/overview");const c=o.cluster||{};document.getElementById("master").textContent=c.master_url||"";
 const w=o.workers||[];const alive=w.filter(x=>x.status==="ALIVE").length;const cores=w.reduce((a,x)=>a+(x.cores||0),0);
 let h=`<h2>Cluster</h2><div class="grid">${card("Workers alive",alive+" / "+w.length)}${card("Cores",cores)}${card("Running queries",c.running_queries??0)}${card("Uptime",dur(c.started_at))}</div>`;
 const j=o.jobs;if(j)h+=`<h2>Jobs</h2><div class="grid">${card("Jobs",j.count)}${card("Active runs",j.active_runs)}${card("Recent failures",j.failed_runs)}${card("Pipelines",o.pipelines??0)}</div>`+
  (j.upcoming.length?`<h3>Next scheduled runs</h3>`+tableOf(["Job","Next run"],j.upcoming.sort((a,b)=>a.next_run_time-b.next_run_time).slice(0,8).map(u=>[esc(u.name),t(u.next_run_time)])):"");
 if(o.unity_catalog)h+=`<h2>Unity Catalog</h2><div class="grid">${card("Catalogs",o.unity_catalog.catalogs)}${card("Ingestions",o.ingestions??0)}</div>`;
 M().innerHTML=h},
async workers(){if(sel.worker)return workerLogs(sel.worker);const w=await api("/api/ui/workers")||[];WL=w;M().innerHTML=`<h2>Workers</h2>`+tableOf(["Worker","Address","Cores","Status","Last heartbeat"],w.map(x=>[esc(x.id),esc(x.host+":"+x.port),esc(x.cores),pill(x.status),x.last_heartbeat?t(x.last_heartbeat*1000):"—"]),"openWorker")},
async sessions(){const q=await api("/api/ui/queries")||[];const by={};
 const skey=x=>/^connect /.test(x.name||"")?x.name.slice(8):(x.session||"(unknown)");
 for(const x of q){const k=skey(x);const s=by[k]||(by[k]={id:k,n:0,run:0,fail:0,last:0});s.n++;if(x.status==="RUNNING"||x.status==="QUEUED")s.run++;if(x.status==="FAILED")s.fail++;s.last=Math.max(s.last,x.end_time||x.start_time||0)}
 SL=Object.values(by).sort((a,b)=>b.run-a.run||b.last-a.last);
 M().innerHTML=`<h2>Sessions</h2><p class="muted">Spark Connect sessions seen by this master, from their queries.</p>`+tableOf(["Session","Queries","Running","Failed","Last activity"],SL.map(s=>[`<code>${esc(s.id)}</code>`,esc(s.n),s.run?pill("RUNNING")+" "+esc(s.run):"0",esc(s.fail),s.last?t(s.last):"—"]),"openSession")},
async queries(){if(sel.query)return queryDetail(sel.query);let q=await api("/api/ui/queries")||[];if(sel.session)q=q.filter(x=>(/^connect /.test(x.name||"")?x.name.slice(8):(x.session||"(unknown)"))===sel.session);QL=q;M().innerHTML=(sel.session?`<div class="bar"><button onclick="sel={};render()">All queries</button></div><h2>Queries of session <code>${esc(sel.session)}</code></h2>`:`<h2>Queries</h2>`)+tableOf(["Query","Name","Status","Stages","Started","Duration"],q.map(x=>[`<code>${esc(x.id)}</code>`,esc(x.name),pill(x.status),esc(x.completed_stages+" / "+x.stages),t(x.start_time),dur(x.start_time,x.end_time)]),"openQuery")},
async jobs(){const r=await api("/api/2.2/jobs/list");if(!r){M().innerHTML=`<div class="empty">Jobs are not enabled on this master.</div>`;return}
 const jobs=r.jobs;window._jobs=jobs;let h=`<div class="bar"><h2 style="margin:0">Jobs</h2><span style="flex:1"></span><button class="primary" onclick="newJob()">New job</button></div>`;
 h+=tableOf(["Job","Tasks","Schedule","Next run",""],jobs.map(j=>[`<b>${esc(j.settings.name)}</b><div class="muted">#${j.job_id}</div>`,esc(j.settings.tasks.map(x=>x.task_key).join(" → ")),j.settings.schedule?`<code>${esc(j.settings.schedule.quartz_cron_expression)}</code> <span class="muted">${esc(j.settings.schedule.timezone_id)}</span> ${j.settings.schedule.pause_status==="PAUSED"?pill("PAUSED"):""}`:"<span class=muted>manual</span>",t(j.next_run_time),`<button onclick="event.stopPropagation();runNow(${j.job_id})">Run now</button>`]),"pickJob");
 if(sel.job){const runs=(await api("/api/2.2/jobs/runs/list?job_id="+sel.job)).runs;h+=`<h3>Runs of job #${sel.job}</h3>`+tableOf(["Run","Trigger","State","Started","Duration","Tasks",""],runs.slice(0,50).map(x=>[`#${x.run_id}`,esc(x.trigger),pill(x.state.result_state||x.state.life_cycle_state),t(x.start_time),dur(x.start_time,x.end_time),x.tasks.map(k=>`${esc(k.task_key)}${k.attempt_number?` <span class=muted>(retry ${k.attempt_number})</span>`:""} ${pill(k.state.result_state||k.state.life_cycle_state)}${k.state.state_message?`<div class=muted>${esc(k.state.state_message).slice(0,300)}</div>`:""}`).join("<br>"),/RUNNING|QUEUED/.test(x.state.life_cycle_state)?`<button onclick="cancelRun(${x.run_id})">Cancel</button>`:""]))}
 if(sel.newJob)h+=`<h3>New job (Jobs API JSON)</h3><textarea id="jobjson">${esc(JSON.stringify({name:"my job",schedule:{quartz_cron_expression:"0 0 * * * ?",timezone_id:"UTC"},max_concurrent_runs:1,tasks:[{task_key:"load",sql_task:{query:"SELECT 1"},max_retries:2}]},null,2))}</textarea><div class="bar"><button class="primary" onclick="createJob()">Create</button><span id="joberr" class="err"></span></div>`;
 M().innerHTML=h},
async pipelines(){const r=await api("/api/2.0/pipelines/");if(!r){M().innerHTML=`<div class="empty">Pipelines are not enabled on this master.</div>`;return}
 const ps=r.statuses;window._pipes=ps;let h=`<h2>Pipelines</h2>`+tableOf(["Pipeline","Target","Mode","State","Last update",""],ps.map(p=>{const u=p.latest_updates[0];return[`<b>${esc(p.name)}</b><div class="muted"><code>${esc(p.pipeline_id.slice(0,8))}</code></div>`,esc([p.spec.catalog,p.spec.schema].filter(Boolean).join(".")||p.spec.storage),p.spec.continuous?"continuous":"triggered",pill(p.state),u?pill(u.state)+" "+t(u.start_time):"—",`<button onclick="event.stopPropagation();startPipe(${js(p.pipeline_id)},false)">Start</button> <button onclick="event.stopPropagation();startPipe(${js(p.pipeline_id)},true)">Full refresh</button> ${p.state==="RUNNING"?`<button onclick="event.stopPropagation();stopPipe(${js(p.pipeline_id)})">Stop</button>`:""}`]}),"pickPipe");
 if(sel.pipe){const ups=(await api(`/api/2.0/pipelines/${sel.pipe}/updates`)).updates;const u=ups[0];
  if(u){h+=`<h3>Latest update ${pill(u.state)} <span class=muted>${t(u.start_time)} · ${dur(u.start_time,u.end_time)}</span></h3>`+(u.error?`<div class=err>${esc(u.error)}</div>`:"")+
   tableOf(["Dataset","Type","Rows written","Expectations"],u.datasets.map(d=>[esc(d.name)+(d.error?`<div class=err>${esc(d.error)}</div>`:""),esc(d.kind),esc(d.rows_written),d.expectations.map(e=>`${esc(e.name)} <span class=muted>(${esc(e.action)})</span>: ${pill(e.failed?"FAILED "+e.failed:"OK")} <span class=muted>${e.passed} passed</span>`).join("<br>")||"—"]));
   h+=`<h3>Update history</h3>`+tableOf(["Update","State","Started","Duration","Full refresh"],ups.slice(0,20).map(x=>[`<code>${esc(x.update_id.slice(0,8))}</code>`,pill(x.state),t(x.start_time),dur(x.start_time,x.end_time),x.full_refresh?"yes":""]))}
  else h+=`<div class="empty">No updates yet.</div>`}
 M().innerHTML=h},
async ingestion(){const r=await api("/api/2.0/ingestion/");if(!r){M().innerHTML=`<div class="empty">Ingestion is not enabled on this master.</div>`;return}
 M().innerHTML=`<h2>Ingestion</h2>`+tableOf(["Ingestion","Source","Destination","State","Rows","Watermark / files","Last run",""],r.ingestions.map(i=>{const s=i.spec.source,d=i.spec.destination;return[`<b>${esc(i.spec.name)}</b>`,esc(s.type==="files"?`${s.path} (${s.format||"auto"})`:s.query),esc([d.catalog,d.schema,d.table].filter(Boolean).join(".")),pill(i.status.state)+(i.status.last_error?`<div class=err>${esc(i.status.last_error)}</div>`:""),esc(i.status.rows_ingested),esc(i.status.watermark||i.status.files_ingested+" files"),t(i.status.last_run_time),`<button onclick='ing(${js(i.ingestion_id)},"run")'>Run</button> ${i.paused?`<button onclick='ing(${js(i.ingestion_id)},"resume")'>Resume</button>`:`<button onclick='ing(${js(i.ingestion_id)},"pause")'>Pause</button>`}`]}))},
async catalog(){const r=await api("/api/2.1/unity-catalog/catalogs");if(!r){M().innerHTML=`<div class="empty">Unity Catalog is not enabled on this master.</div>`;return}
 let tree="";for(const c of r.catalogs){tree+=`<div class="${sel.cat===c.name&&!sel.sch?"on":""}" onclick='pickCat(${js(c.name)})'>📚 ${esc(c.name)}</div>`;
  if(sel.cat===c.name){const s=(await api("/api/2.1/unity-catalog/schemas?catalog_name="+encodeURIComponent(c.name))).schemas;for(const x of s){tree+=`<div style="padding-left:24px" class="${sel.sch===x.name&&!sel.tbl?"on":""}" onclick='pickSch(${js(x.name)})'>🗂 ${esc(x.name)}</div>`;
   if(sel.sch===x.name){const q=`catalog_name=${encodeURIComponent(c.name)}&schema_name=${encodeURIComponent(x.name)}`;const ts=(await api("/api/2.1/unity-catalog/tables?"+q)).tables;const vs=(await api("/api/2.1/unity-catalog/volumes?"+q)).volumes;
    for(const tb of ts)tree+=`<div style="padding-left:44px" class="${sel.tbl===tb.full_name?"on":""}" onclick='pickTbl(${js(tb.full_name)})'>▦ ${esc(tb.name)}</div>`;
    for(const v of vs)tree+=`<div style="padding-left:44px" class="${sel.tbl===v.full_name?"on":""}" onclick='pickVol(${js(v.full_name)})'>🗄 ${esc(v.name)}</div>`}}}}
 let d=`<div class="empty">Pick a catalog, schema or table.</div>`;
 if(sel.tbl&&sel.kind==="table"){const tb=await api("/api/2.1/unity-catalog/tables/"+encodeURIComponent(sel.tbl));const pe=await permsEditor("table",sel.tbl);const l=(await api("/api/2.1/unity-catalog/lineage/"+encodeURIComponent(sel.tbl))).events;
  d=`<h2>${esc(tb.full_name)}</h2><div class="grid">${card("Type",esc(tb.table_type))}${card("Format",esc(tb.data_source_format))}${ownerCard("tables",tb.full_name,tb.owner)}${card("Updated",`<span style="font-size:14px">${t(tb.updated_at)}</span>`)}</div><div class="muted">Location: <code>${esc(tb.storage_location||"—")}</code></div>`+(tb.comment?`<p>${esc(tb.comment)}</p>`:"")+
  `<h3>Columns</h3>`+tableOf(["#","Name","Type","Nullable","Mask"],tb.columns.map(c=>[c.position,`<b>${esc(c.name)}</b>`,`<code>${esc(c.type_text)}</code>`,c.nullable?"yes":"no",`<input class="mask" data-col="${esc(c.name)}" value="${esc((tb.column_masks||{})[c.name]||"")}" placeholder="no mask" style="width:100%">`]))+
  `<h3>Row filter</h3><div class="bar"><input id="rowf" value="${esc(tb.row_filter||"")}" placeholder="no filter — e.g. region = 'EU' OR is_account_group_member('admins')" style="flex:1"><button class="primary" onclick='savePolicies(${js(tb.full_name)})'>Save filter and masks</button><span id="perr" class="err"></span></div>`+
  `<p class="muted">SQL expressions over the table's columns, applied to every reader authenticated as a user; <code>current_user()</code> and <code>is_account_group_member('group')</code> refer to the reader. A mask replaces the column's value, e.g. <code>CASE WHEN is_account_group_member('hr') THEN ssn ELSE '***' END</code>.</p>`+
  pe+`<h3>Lineage</h3>`+tableOf(["When","Sources","Target","By"],l.slice(-30).reverse().map(e=>[t(e.at),esc(e.sources.join(", ")),esc(e.target),esc(e.by)]))}
 else if(sel.tbl&&sel.kind==="volume"){const v=await api("/api/2.1/unity-catalog/volumes/"+encodeURIComponent(sel.tbl));d=`<h2>${esc(v.full_name)}</h2><div class="grid">${card("Type",esc(v.volume_type))}${ownerCard("volumes",v.full_name,v.owner)}</div><div class="muted">Path: <code>/Volumes/${esc(v.full_name.split(".").join("/"))}</code><br>Location: <code>${esc(v.storage_location)}</code></div>`+await permsEditor("volume",v.full_name)}
 else if(sel.cat){const kind=sel.sch?"schema":"catalog",name=sel.sch?sel.cat+"."+sel.sch:sel.cat;const info=await api(`/api/2.1/unity-catalog/${kind}s/`+encodeURIComponent(name));d=`<h2>${esc(name)}</h2><div class="grid">${ownerCard(kind+"s",name,info.owner)}</div>`+await permsEditor(kind,name)}
 M().innerHTML=`<div class="row"><div class="tree">${tree||'<div class="muted">No catalogs</div>'}</div><div>${d}</div></div>`},
async users(){const r=await api(UC+"/users");if(!r){M().innerHTML=`<div class="empty">Unity Catalog is not enabled on this master.</div>`;return}
 const me=await api(UC+"/users/me").catch(()=>null);
 M().innerHTML=`<h2>Users</h2>`+(me?`<p class="muted">Signed in as <b>${esc(me.name)}</b>${me.admin?" (administrator)":""}${me.groups&&me.groups.length?" · groups: "+me.groups.map(esc).join(", "):""}</p>`:"")+
 (NEWTOKEN?`<div class="card" style="margin-bottom:12px"><div class="k">Personal access token for ${esc(NEWTOKEN.name)} — copy it now, it is not shown again</div><div class="v"><code>${esc(NEWTOKEN.token)}</code></div></div>`:"")+
 tableOf(["User","Profile","Created",""],r.users.map(u=>[`👤 ${esc(u.name)}`,`<select onchange='setProfile(${js(u.name)},this.value)'>${["admin","writer","reader","custom"].map(p=>`<option ${u.profile===p?"selected":""}>${p}</option>`).join("")}</select>`,u.created_at?t(u.created_at):"—",
  `<button onclick='issueToken(${js(u.name)},null)'>New token</button> <button onclick='deleteUser(${js(u.name)})'>Delete</button>`]))+
 `<div class="bar" style="margin-top:8px"><input id="nu" placeholder="user name"><select id="np2"><option>reader</option><option>writer</option><option>admin</option><option>custom</option></select><button class="primary" onclick='const v=document.getElementById("nu").value.trim();if(v)createUser(v,document.getElementById("np2").value)'>Create user</button><span id="uerr" class="err"></span></div>`+
 `<p class="muted">Users sign in to the UI, the REST APIs and Spark Connect (<code>sc://host:15002/;token=…</code>) with their token. Profiles: <b>admin</b> can do anything; <b>writer</b> and <b>reader</b> are members of the <code>writers</code> / <code>readers</code> groups (by default allowed to write / read catalog <code>main</code>; change their grants in Access) and get restricted Spark Connect sessions: SQL and DataFrames over catalog tables only, no UDFs, file paths or table creation; <b>custom</b> users get only the grants you give them.</p>`},
async locations(){const r=await api(UC+"/external-locations");if(!r){M().innerHTML=`<div class="empty">Unity Catalog is not enabled on this master.</div>`;return}
 const ls=r.external_locations||[];const l=ls.find(x=>x.name===sel.loc);
 const tree=ls.map(x=>`<div class="${sel.loc===x.name?"on":""}" onclick='sel={loc:${js(x.name)}};render()'>📁 ${esc(x.name)}</div>`).join("")||'<div class="muted">No external locations</div>';
 let d=`<h2>New external location</h2><div class="bar"><input id="eln" placeholder="name"><input id="elu" placeholder="s3://bucket/prefix/ or /abs/path" style="flex:1"><input id="elc" placeholder="comment"><button class="primary" onclick='createLocation()'>Create</button><span id="elerr" class="err"></span></div>`+
  `<p class="muted">External tables (<code>CREATE TABLE … LOCATION</code>) may only live inside an external location, and need <code>CREATE_EXTERNAL_TABLE</code> on it. Locations cannot overlap. Storage is accessed with each node's own cloud credentials (see deployment docs).</p>`;
 if(l)d=`<h2>📁 ${esc(l.name)}</h2><div class="grid">${card("URL",`<code>${esc(l.url)}</code>`)}${ownerCard("external-locations",l.name,l.owner)}${card("Created",l.created_at?t(l.created_at):"—")}</div>`+(l.comment?`<p>${esc(l.comment)}</p>`:"")+
  await permsEditor("external_location",l.name)+`<div class="bar" style="margin-top:12px"><button onclick='deleteLocation(${js(l.name)})'>Delete location</button><span id="elerr" class="err"></span></div>`;
 M().innerHTML=`<div class="row"><div class="tree">${tree}</div><div>${d}</div></div>`},
async groups(){const r=await api(UC+"/groups");if(!r){M().innerHTML=`<div class="empty">Unity Catalog is not enabled on this master.</div>`;return}
 const gs=r.groups||[];const g=gs.find(x=>x.name===sel.group);
 const tree=gs.map(x=>`<div class="${sel.group===x.name?"on":""}" onclick='sel={group:${js(x.name)}};render()'>👥 ${esc(x.name)} <span class="muted">${x.members.length}</span></div>`).join("")+
  `<div style="cursor:default"><input id="ng" placeholder="New group ⏎" style="width:100%" onkeydown='if(event.key==="Enter"&&this.value.trim())groupChange(this.value.trim(),[],[])'></div>`;
 let d=`<div class="empty">Pick a group, or type a name to create one. Members may be users or other groups; <code>account users</code> always contains everyone.</div>`;
 if(g){const parents=gs.filter(x=>x.members.includes(g.name)).map(x=>x.name);
  d=`<h2>👥 ${esc(g.name)}</h2>`+(parents.length?`<p class="muted">Member of: ${parents.map(esc).join(", ")}</p>`:"")+
  `<h3>Members</h3>`+(g.members.length?g.members.map(m=>`<span class=pill>${gs.some(x=>x.name===m)?"👥":"👤"} ${esc(m)}<a title="Remove" onclick='groupChange(${js(g.name)},[],[${js(m)}])'>×</a></span>`).join(" "):`<div class="empty">No members yet.</div>`)+
  `<div class="bar" style="margin-top:8px"><input id="gm" placeholder="user or group"><button class="primary" onclick='const v=document.getElementById("gm").value.trim();if(v)groupChange(${js(g.name)},[v],[])'>Add member</button>`+
  `<button onclick='deleteGroup(${js(g.name)})'>Delete group</button><span id="gerr" class="err"></span></div>`+
  `<p class="muted">Grants made to this group apply to all its members; see them in the Access tab.</p>`}
 M().innerHTML=`<div class="row"><div class="tree">${tree}</div><div>${d}</div></div>`},
async access(){const r=await api(UC+"/grants");if(!r){M().innerHTML=`<div class="empty">Unity Catalog is not enabled on this master.</div>`;return}
 PRIVS=r.privileges;const by={};for(const g of r.grants)(by[g.principal]=by[g.principal]||[]).push(g);if(sel.who&&!by[sel.who])by[sel.who]=[];
 const tree=Object.keys(by).sort().map(p=>`<div class="${sel.who===p?"on":""}" onclick='pickWho(${js(p)})'>👤 ${esc(p)}</div>`).join("")+
  `<div style="cursor:default"><input id="np" placeholder="Add user or group ⏎" style="width:100%" onkeydown='if(event.key==="Enter"&&this.value.trim())pickWho(this.value.trim())'></div>`;
 let d=`<div class="empty">Pick a user or group to see and edit its grants.</div>`;
 if(sel.who){const gs=by[sel.who].sort((a,b)=>(a.securable_type+a.full_name).localeCompare(b.securable_type+b.full_name));
  d=`<h2>👤 ${esc(sel.who)}</h2>`+tableOf(["Securable","Name","Privileges"],gs.map(g=>[esc(g.securable_type),`<code>${esc(g.full_name)}</code>`,g.privileges.map(p=>chip(g.securable_type,g.full_name,sel.who,p)).join(" ")]))+
  `<h3>Grant</h3><div class="bar"><select id="gk">${opts(["catalog","schema","table","volume","external_location"])}</select><input id="gn" placeholder="name, e.g. main.default.t" style="min-width:260px"><select id="gv">${opts(PRIVS)}</select><button class="primary" onclick='grant(document.getElementById("gk").value,document.getElementById("gn").value.trim(),${js(sel.who)})'>Grant</button><span id="gerr" class="err"></span></div>`+
  `<p class="muted">Grants on a catalog or schema reach everything inside it; owners hold every privilege. Reading a table also needs USE_CATALOG and USE_SCHEMA.</p>`}
 M().innerHTML=`<div class="row"><div class="tree">${tree}</div><div>${d}</div></div>`}};
function pickWho(p){sel={who:p};render()}
function pickJob(i){sel={job:window._jobs[i].job_id};render()}
function newJob(){sel={...sel,newJob:true};render()}
async function createJob(){try{await api("/api/2.2/jobs/create",{method:"POST",body:document.getElementById("jobjson").value});sel={};render()}catch(e){document.getElementById("joberr").textContent=e.message}}
async function runNow(id){await api("/api/2.2/jobs/run-now",{method:"POST",body:JSON.stringify({job_id:id})});sel={job:id};render()}
async function cancelRun(id){await api("/api/2.2/jobs/runs/cancel",{method:"POST",body:JSON.stringify({run_id:id})});render()}
function pickPipe(i){sel={pipe:window._pipes[i].pipeline_id};render()}
async function startPipe(id,full){try{await api(`/api/2.0/pipelines/${id}/updates`,{method:"POST",body:JSON.stringify({full_refresh:full})})}catch(e){alert(e.message)}sel={pipe:id};render()}
async function stopPipe(id){await api(`/api/2.0/pipelines/${id}/stop`,{method:"POST"});render()}
async function ing(id,op){try{await api(`/api/2.0/ingestion/${id}/${op}`,{method:"POST"})}catch(e){alert(e.message)}render()}
function pickCat(c){sel={cat:c};render()}function pickSch(s){sel={cat:sel.cat,sch:s};render()}
function pickTbl(n){sel={cat:sel.cat,sch:sel.sch,tbl:n,kind:"table"};render()}function pickVol(n){sel={cat:sel.cat,sch:sel.sch,tbl:n,kind:"volume"};render()}
window.onhashchange=()=>{const k=location.hash.slice(1);if(k&&k!==tab){tab=k;sel={};render()}};
render();
</script>
</body>
</html>
"##;
