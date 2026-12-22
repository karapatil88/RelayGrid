// Browser-only deterministic simulation; intentionally independent of the .NET API.
// No network, server or customer systems are contacted in this mode.
export const topics = ["order.created","invoice.ready","device.alert","report.completed","shipment.updated"];
export const faults = ["none","transient","poison","persistent"];
export const maxAttempts = 4;
export function backoff(attempt) { return Math.min(8000, 500 * 2 ** Math.max(0, Math.min(4, attempt - 1))); }
export function outcome(fault, attempts) {
  if (fault === "poison") return {status:"dead",error:"422 · downstream rejected schema"};
  if (fault === "persistent" || (fault === "transient" && attempts < 3))
    return {status: attempts >= maxAttempts ? "dead" : "retry", error:"503 · dependency unavailable"};
  return {status:"delivered",error:null};
}
export class Engine {
  constructor(now = () => Date.now(), id = () => crypto.randomUUID()) {
    this.now=now;this.id=id;this.jobs=[];this.audit=[];this.counts={accepted:0,duplicates:0,conflicts:0,delivered:0,retried:0,dead:0,replayed:0};
    this.keys=new Map();this.receipts=new Set();this.sequence=0;
  }
  trace(job,action,message) {
    this.audit.unshift({jobId:job.id,action,message,at:this.now()});
    if(this.audit.length>500)this.audit.pop();
    const key={duplicate:"duplicates",conflict:"conflicts",retry:"retried"}[action]??action;
    if (key in this.counts) this.counts[key]++;
  }
  ingest(input) {
    if(!input || typeof input.key!=="string" || !input.key.trim() || input.key.length>100 ||
      !topics.includes(input.topic) || !faults.includes(input.fault) ||
      typeof input.payload!=="string" || input.payload.length>16384) throw Error("Invalid event envelope.");
    let json;try{json=JSON.parse(input.payload);}catch{throw Error("Payload must be valid JSON.");}
    if(!json||typeof json!=="object"||Array.isArray(json))throw Error("Payload must be a JSON object.");
    const hash=JSON.stringify([input.topic,input.payload,input.fault]);
    const current=this.keys.get(input.key);
    if(current){
      const same=current.hash===hash;
      this.trace(current.job,same?"duplicate":"conflict",same?"Repeated key and envelope; original retained.":"Key already bound to a different envelope.");
      return {id:current.job.id,outcome:same?"duplicate":"conflict",status:current.job.status};
    }
    const at=this.now(), job={...input,id:this.id(),status:"pending",attempts:0,createdAt:at,updatedAt:at,nextAt:at,lease:null,leaseUntil:null,lastError:null};
    this.jobs.push(job);this.keys.set(input.key,{hash,job});this.trace(job,"accepted","Envelope accepted by local simulation.");
    return {id:job.id,outcome:"accepted",status:job.status};
  }
  claim() {
    const at=this.now();
    for (const j of this.jobs) if(j.status==="processing" && j.leaseUntil<=at){
      j.status=j.attempts>=maxAttempts?"dead":"retry";j.lastError="Worker lease expired";j.lease=null;j.leaseUntil=null;j.updatedAt=at;j.nextAt=at;
      this.trace(j,j.status,"Worker lease expired; stale completion fenced.");
    }
    const j=this.jobs.filter(j=>["pending","retry"].includes(j.status)&&j.nextAt<=at).sort((a,b)=>a.nextAt-b.nextAt||a.createdAt-b.createdAt)[0];
    if(!j)return null;
    j.attempts++;j.status="processing";j.lease=this.id();j.leaseUntil=at+15000;j.updatedAt=at;
    this.trace(j,"claimed","Worker acquired fenced 15-second lease.");
    return {...j};
  }
  complete(claimed) {
    const j=this.jobs.find(j=>j.id===claimed.id);
    if(!j||j.status!=="processing"||j.lease!==claimed.lease||j.leaseUntil<=this.now())return false;
    const result=outcome(j.fault,j.attempts), at=this.now();
    j.status=result.status;j.lastError=result.error;j.nextAt=at+(result.status==="retry"?backoff(j.attempts):0);
    j.updatedAt=at;j.lease=null;j.leaseUntil=null;
    if(j.status==="delivered")this.receipts.add(j.id);
    this.trace(j,j.status,result.error??"Delivery receipt recorded.");
    return true;
  }
  replay(id,repair=false){
    const j=this.jobs.find(job=>job.id===id);
    if(!j||j.status!=="dead")return false;
    j.status="pending";j.attempts=0;j.updatedAt=this.now();j.nextAt=this.now();j.lastError=null;
    if(repair)j.fault="none";
    this.trace(j,"replayed",repair?"Operator simulated dependency repair and replay.":"Operator requested replay.");
    return true;
  }
  snapshot(){
    return {jobs:[...this.jobs].reverse().slice(0,200).map(j=>({...j})),audit:this.audit.slice(0,200).map(a=>({...a})),...this.counts,now:this.now()};
  }
}
