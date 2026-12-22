using RelayGrid;

var root=Path.Combine(Path.GetTempPath(),"relaygrid-tests-"+Guid.NewGuid().ToString("N"));
Directory.CreateDirectory(root);
var checks=0;
void Check(bool success,string description)
{
    if(!success)throw new Exception("FAIL: "+description);
    checks++;Console.WriteLine("PASS: "+description);
}
var clock=new ManualClock();
JobStore Store(string name)=>new(Path.Combine(root,name+".db"),clock);
EventInput Event(string key,string fault="none",string payload="{\"source\":\"tests\"}")=>new(key,"order.created",payload,fault);
try
{
    var first=Store("idem");var receipt=first.Ingest("alpha",Event("idempotent"));
    Check(first.Ingest("alpha",Event("idempotent")).Id==receipt.Id,"repeat uses original id");
    Check(first.Ingest("alpha",Event("idempotent",payload:"{\"changed\":true}")).Outcome=="conflict","changed envelope rejected");
    Check(first.Ingest("beta",Event("idempotent")).Id!=receipt.Id,"keys scoped by tenant");
    Check(first.Read("alpha").Jobs.Count==1&&first.Read("beta").Jobs.Count==1,"tenant snapshot isolation");
    var concurrent=Store("concurrent");
    var results=await Task.WhenAll(Enumerable.Range(0,20).Select(_=>Task.Run(()=>concurrent.Ingest("t",Event("race")))));
    Check(results.Select(r=>r.Id).Distinct().Count()==1&&results.Count(r=>r.Outcome=="accepted")==1,"concurrent idempotency");
    var claimResults=await Task.WhenAll(Enumerable.Range(0,8).Select(_=>Task.Run(()=>concurrent.Claim())));
    Check(claimResults.Count(j=>j is not null)==1,"atomic competing workers");
    var claim=claimResults.Single(j=>j is not null)!;
    clock.Advance(15_001);
    var fresh=concurrent.Claim()!;
    Check(fresh.Lease!=claim.Lease&&!concurrent.Complete(claim,(true,false,null)),"expired lease fences stale worker");
    Check(concurrent.Complete(fresh,(true,false,null)),"new lease may finalize");
    Check(concurrent.Read("t").Delivered==1,"exactly one receipt transition");
    var reopened=Store("concurrent");
    Check(reopened.Read("t").Jobs.Single().Status=="delivered"&&reopened.Read("t").Duplicates==19,"restart preserves state and counters");
    var poison=Store("poison");
    var p=poison.Ingest("t",Event("poison","poison"));
    var work=poison.Claim()!;poison.Complete(work,DeliveryPolicy.Deliver(work.Fault,work.Attempts));
    Check(poison.Read("t").Jobs.Single().Status=="dead","permanent failure to dead letter");
    Check(!poison.Replay("other",p.Id,true),"cross-tenant replay rejected");
    Check(poison.Replay("t",p.Id,true)&&!poison.Replay("t",p.Id,true),"only dead jobs replayable");
    work=poison.Claim()!;
    poison.Complete(work,DeliveryPolicy.Deliver(work.Fault,work.Attempts));
    Check(poison.Read("t").Jobs.Single().Status=="delivered","repair and replay works");
    Check(poison.Ingest("t",Event("poison","poison")).Outcome=="duplicate","repair preserves original envelope hash");
    var retry=Store("retry");
    retry.Ingest("t",Event("transient","transient"));
    for(var i=1;i<=3;i++)
    {
        work=retry.Claim()!;
        Check(work.Attempts==i,$"attempt count {i}");
        retry.Complete(work,DeliveryPolicy.Deliver(work.Fault,work.Attempts));
        if(i<3){Check(retry.Claim() is null,"backoff enforces next eligibility");clock.Advance(DeliveryPolicy.BackoffMillis(i));}
    }
    Check(retry.Read("t").Delivered==1&&retry.Read("t").Retried==2,"transient failure recovers");
    var max=Store("max");max.Ingest("t",Event("persistent","persistent"));
    for(var i=1;i<=DeliveryPolicy.MaxAttempts;i++)
    {work=max.Claim()!;max.Complete(work,DeliveryPolicy.Deliver(work.Fault,work.Attempts));clock.Advance(DeliveryPolicy.BackoffMillis(i));}
    Check(max.Read("t").Dead==1&&max.Claim() is null,"bounded persistent failures");
    Check(DeliveryPolicy.Validate(Event("","none")) is not null&&DeliveryPolicy.Validate(Event("valid","none","[]")) is not null,"invalid payload validation");
    Console.WriteLine($"All {checks} backend checks passed.");
}
finally
{
    Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
    Directory.Delete(root,true);
}
sealed class ManualClock : TimeProvider
{
    private DateTimeOffset now=DateTimeOffset.Parse("2026-01-01T00:00:00Z");
    public override DateTimeOffset GetUtcNow()=>now;
    public void Advance(long milliseconds)=>now=now.AddMilliseconds(milliseconds);
}
