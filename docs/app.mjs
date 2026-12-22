import {Engine,topics} from "./engine.mjs";
const $=id=>document.getElementById(id);
const safe=v=>String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const short=id=>id?.slice(0,8)??"—";
const time=ms=>new Date(ms).toLocaleTimeString([], {hour:"2-digit",minute:"2-digit",second:"2-digit",hour12:false});
const palette={pending:"sky",processing:"sky",retry:"amber",delivered:"mint",dead:"rose",accepted:"sky",duplicate:"mint",conflict:"rose",claimed:"sky",replayed:"amber"};
let engine=new Engine(), mode="simulation", paused=false, current=engine.snapshot(), lastEnvelope=null, selectedId=null, processing=[], refreshInFlight=false, toastTimer;
const workerDelay=280;
const uid=()=>crypto.randomUUID().slice(0,13);
function setKey(){ $("key").value="evt-"+uid(); }
function flash(message){$("toast").textContent=message;$("toast").hidden=false;clearTimeout(toastTimer);toastTimer=setTimeout(()=>$("toast").hidden=true,3000);}
function feedback(text,color="muted"){$("feedback").textContent=text;$("feedback").style.color=color==="mint"?"var(--teal)":color==="rose"?"var(--rose)":"var(--muted)";}
function badge(value){return '<span class="pill '+(palette[value]??"sky")+'">'+safe(value)+'</span>';}
function metric(id,value){$(id).textContent=String(value);}
async function api(path,options={}){
  const response=await fetch(path,{...options,headers:{"X-Tenant":"demo","Content-Type":"application/json",...options.headers}});
  let result;
  try{result=await response.json();}catch{result=null;}
  if(!response.ok&&response.status!==409)throw Error(result?.error??"Request failed: "+response.status);
  return {response,result};
}
async function detect(){
  // GitHub Pages (including custom domains) and file previews must not rely on an API.
  if(location.protocol==="file:")return;
  try{
    const res=await fetch("/health",{signal:AbortSignal.timeout(1800),cache:"no-store"});
    if(!res.ok)return;
    const health=await res.json();
    if(health.service==="RelayGrid"&&health.mode==="api"){
      mode="api";$("mode").textContent="LIVE API";$("mode-side").textContent=".NET / SQLite";
      $("mode-title").textContent="Connected to .NET API";$("mode-message").textContent=" — Durable SQLite-backed events, background delivery workers and audit records.";
      $("pause").disabled=true;$("pause").textContent="Workers managed by API";$("reset").hidden=true;
    }
  }catch{}
}
async function submit(envelope){
  if(mode==="api"){
    const {result}=await api("/api/events",{method:"POST",body:JSON.stringify(envelope)});
    if(!result?.outcome)throw Error(result?.error??"No receipt received.");
    return result;
  }
  return engine.ingest(envelope);
}
function readForm(){
  return {key:$("key").value.trim(),topic:$("topic").value,payload:$("payload").value,fault:$("fault").value};
}
function handleReceipt(receipt){
  if(receipt.outcome==="accepted"){feedback("202 · Accepted new event "+short(receipt.id),"mint");flash("Event accepted");}
  else if(receipt.outcome==="duplicate"){feedback("200 · Duplicate safely matched original "+short(receipt.id),"mint");flash("Duplicate prevented");}
  else{feedback("409 · Idempotency conflict; original event unchanged.","rose");flash("Conflicting payload rejected");}
}
async function inject(envelope,remember=true){
  try{const receipt=await submit(envelope);if(remember&&receipt.outcome==="accepted")lastEnvelope={...envelope};handleReceipt(receipt);await refresh();}
  catch(error){feedback(error.message,"rose");}
}
function sample(n,index){
  return {key:"evt-"+uid(),topic:topics[index%topics.length],payload:JSON.stringify({reference:"RG-"+(1000+index),source:"synthetic-lab",batch:n}),fault:["none","none","transient","none","poison","none","persistent","none","transient","none","none","none"][index%12]};
}
async function generate(n,announce=true){
  $("traffic").disabled=true;
  try{
    const batch=uid();
    for(let i=0;i<n;i++)await submit(sample(batch,i));
    if(announce)flash(n+" synthetic events accepted");
    await refresh();
  }catch(e){feedback(e.message,"rose");}
  finally{$("traffic").disabled=false;}
}
function render(snapshot){
  current=snapshot;
  const jobs=snapshot.jobs??[], count=Object.fromEntries(["pending","processing","retry","delivered","dead"].map(s=>[s,jobs.filter(j=>j.status===s).length]));
  for(const k of ["accepted","delivered","retried","dead","duplicates","conflicts"])metric(k,snapshot[k]??0);
  metric("ratio",snapshot.accepted?Math.round(snapshot.delivered/snapshot.accepted*100)+"%":"0%");
  metric("queued",(count.pending+count.retry)+" waiting");
  metric("dead-current",count.dead+" active");metric("replayed-label",snapshot.replayed+" replayed");
  for(const s of Object.keys(count)){
    metric("stage-"+s,count[s]);
    const stage=$("stage-"+s).parentElement;
    stage.querySelector(".stage-bar span").style.width=(jobs.length?count[s]/jobs.length*100:0)+"%";
  }
  renderTable(); renderAudit(); renderChart();
  if($("detail").open)renderDetail();
}
function renderTable(){
  const query=$("search").value.toLowerCase().trim(), filter=$("filter").value;
  const jobs=current.jobs.filter(j=>(filter==="all"||j.status===filter)&&(!query||[j.id,j.key,j.topic].some(v=>v.toLowerCase().includes(query))));
  $("event-count").textContent=jobs.length+" of "+current.jobs.length;
  $("empty").hidden=jobs.length>0;
  $("jobs").innerHTML=jobs.slice(0,60).map(j=>'<tr><td><strong>'+safe(j.topic)+'</strong><small>'+safe(short(j.id))+' · '+safe(time(j.createdAt))+'</small></td><td>'+badge(j.status)+'</td><td>'+safe(j.attempts)+'/4</td><td><button class="inspect" data-event="'+safe(j.id)+'" aria-label="Inspect event '+safe(short(j.id))+'">Inspect →</button></td></tr>').join("");
}
function renderAudit(){
  const audit=current.audit.slice(0,30);
  $("activity").innerHTML=audit.length?audit.map(a=>'<div class="activity"><span class="mono muted">'+safe(time(a.at))+'</span><span>'+badge(a.action)+'</span><span class="message">'+safe(a.message)+'</span><span class="id">'+safe(short(a.jobId))+'</span></div>').join(""):'<div class="empty">Audit entries appear as events are processed.</div>';
}
function renderChart(){
  const now=current.now??Date.now(), buckets=Array.from({length:12},()=>[0,0,0]);
  for(const a of current.audit){const age=Math.floor((now-a.at)/1000),index=11-age,kind=["delivered","retry","dead"].indexOf(a.action);if(age>=0&&age<12&&kind>=0)buckets[index][kind]++;}
  const max=Math.max(1,...buckets.map(b=>b.reduce((a,c)=>a+c,0)));
  $("bars").innerHTML=buckets.map((b,i)=>'<div class="bar-col" title="'+safe((11-i)+"s ago: "+b[0]+" delivered, "+b[1]+" retries, "+b[2]+" dead")+'">'+b.map(v=>'<i style="height:'+v/max*100+'%"></i>').join("")+'</div>').join("");
}
function renderDetail(){
  const j=current.jobs.find(j=>j.id===selectedId);
  if(!j){$("detail").close();return;}
  $("detail-id").textContent=j.id;
  $("detail-body").innerHTML='<div class="detail-grid"><div>Topic<b>'+safe(j.topic)+'</b></div><div>Current state<b>'+badge(j.status)+'</b></div><div>Idempotency key<b class="mono">'+safe(j.key)+'</b></div><div>Attempts<b>'+j.attempts+'/4</b></div><div>Downstream mode<b>'+safe(j.fault)+'</b></div><div>Last result<b>'+safe(j.lastError??"—")+'</b></div></div><h3>Envelope payload</h3><pre class="payload-box">'+safe(j.payload)+'</pre><h3>Trace timeline</h3><div class="detail-audit">'+current.audit.filter(a=>a.jobId===j.id).map(a=>'<div class="activity"><span class="mono muted">'+safe(time(a.at))+'</span><span>'+badge(a.action)+'</span><span class="message">'+safe(a.message)+'</span></div>').join("")+'</div>';
  $("replay").hidden=j.status!=="dead";
}
async function refresh(){
  if(refreshInFlight)return;
  refreshInFlight=true;
  try{
    if(mode==="api"){
      const {result}=await api("/api/snapshot");
      if(!result?.jobs)throw Error("Invalid snapshot response.");
      render(result);
    }else render(engine.snapshot());
  }catch(e){$("mode-message").textContent=" — API unavailable: "+e.message+" (last successful snapshot retained).";}
  finally{refreshInFlight=false;}
}
function tick(){
  if(mode==="simulation"&&!paused){
    const at=Date.now();
    for(const item of processing.filter(p=>p.doneAt<=at))engine.complete(item.job);
    processing=processing.filter(p=>p.doneAt>at);
    while(processing.length<3){
      const job=engine.claim();if(!job)break;
      processing.push({job,doneAt:at+workerDelay});
    }
  }
  refresh();
}
$("inject").addEventListener("click",()=>inject(readForm()));
$("duplicate").addEventListener("click",()=>lastEnvelope?inject(lastEnvelope,false):feedback("Send an event first.","rose"));
$("conflict").addEventListener("click",()=>lastEnvelope?inject({...lastEnvelope,payload:JSON.stringify({modified:true,original:lastEnvelope.payload})},false):feedback("Send an event first.","rose"));
$("new-key").addEventListener("click",setKey);
$("traffic").addEventListener("click",()=>generate(12));
$("pause").addEventListener("click",()=>{if(mode!=="simulation")return;paused=!paused;$("pause").textContent=paused?"▶ Resume workers":"Ⅱ Pause workers";flash(paused?"Simulation workers paused":"Simulation workers resumed");});
$("reset").addEventListener("click",()=>{if(mode!=="simulation")return;engine=new Engine();processing=[];lastEnvelope=null;setKey();refresh();feedback("Fresh browser simulation.");flash("Simulation reset");});
$("search").addEventListener("input",renderTable);$("filter").addEventListener("change",renderTable);
$("jobs").addEventListener("click",e=>{const button=e.target.closest("button[data-event]");if(button){selectedId=button.dataset.event;renderDetail();$("detail").showModal();}});
$("close").addEventListener("click",()=>$("detail").close());
$("replay").addEventListener("click",async()=>{
  const id=selectedId;if(!id)return;$("replay").disabled=true;
  try{
    let success;
    if(mode==="api"){const {response}=await api("/api/jobs/"+encodeURIComponent(id)+"/replay",{method:"POST",body:JSON.stringify({repair:true})});success=response.ok;}
    else success=engine.replay(id,true);
    if(success){flash("Repaired event requeued");$("detail").close();await refresh();}else flash("Event is no longer eligible for replay");
  }catch(e){flash(e.message);}finally{$("replay").disabled=false;}
});
document.querySelectorAll(".nav").forEach(a=>a.addEventListener("click",()=>{document.querySelectorAll(".nav").forEach(n=>n.classList.remove("active"));a.classList.add("active");}));
setKey();
await detect();
if(mode==="simulation")await generate(12,false);else await refresh();
setInterval(tick,300);
