using System.Threading.RateLimiting;
using RelayGrid;

var builder = WebApplication.CreateBuilder(new WebApplicationOptions { Args = args, WebRootPath = Path.Combine(AppContext.BaseDirectory,"wwwroot") });
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton(sp => new JobStore(
    builder.Configuration["RELAYGRID_DB"] ?? Path.Combine(AppContext.BaseDirectory,"data","relaygrid.db"),
    sp.GetRequiredService<TimeProvider>()));
builder.Services.AddHostedService<DeliveryWorker>();
builder.Services.AddRateLimiter(options => {
    options.RejectionStatusCode=429;
    options.AddPolicy("ingress",ctx=>RateLimitPartition.GetFixedWindowLimiter(
        ctx.Connection.RemoteIpAddress?.ToString()??"local",
        _=>new FixedWindowRateLimiterOptions{PermitLimit=240,Window=TimeSpan.FromMinutes(1),QueueLimit=0}));
});
builder.Services.ConfigureHttpJsonOptions(o=>o.SerializerOptions.PropertyNamingPolicy=System.Text.Json.JsonNamingPolicy.CamelCase);
var app=builder.Build();
app.UseExceptionHandler(handler=>handler.Run(async context=>{
    context.Response.StatusCode=500;
    await context.Response.WriteAsJsonAsync(new{error="Request failed. See server logs.",traceId=context.TraceIdentifier});
}));
app.UseRateLimiter();
app.UseDefaultFiles(); app.UseStaticFiles();
app.MapGet("/health",()=>Results.Ok(new{service="RelayGrid",mode="api",status="ok"}));
string? Tenant(HttpContext context)
{
    var tenant=context.Request.Headers["X-Tenant"].FirstOrDefault()??"demo";
    return tenant.Length is >0 and <=40 && tenant.All(c=>char.IsAsciiLetterOrDigit(c)||c=='-'||c=='_')?tenant:null;
}
app.MapPost("/api/events",(HttpContext context,EventInput input,JobStore store)=>{
    var tenant=Tenant(context);
    if(tenant is null)return Results.BadRequest(new{error="Invalid tenant."});
    var error=DeliveryPolicy.Validate(input);
    if(error is not null)return Results.BadRequest(new{error});
    var receipt=store.Ingest(tenant,input);
    return receipt.Outcome=="conflict"?Results.Conflict(receipt):
           receipt.Outcome=="duplicate"?Results.Ok(receipt):Results.Accepted($"/api/snapshot",receipt);
}).RequireRateLimiting("ingress");
app.MapGet("/api/snapshot",(HttpContext context,JobStore store)=>{
    var tenant=Tenant(context);
    return tenant is null?Results.BadRequest(new{error="Invalid tenant."}):Results.Ok(store.Read(tenant));
});
app.MapPost("/api/jobs/{id}/replay",(HttpContext context,string id,ReplayInput input,JobStore store)=>{
    var tenant=Tenant(context);
    if(tenant is null)return Results.BadRequest(new{error="Invalid tenant."});
    return store.Replay(tenant,id,input.Repair)?Results.Accepted():Results.Conflict(new{error="Only dead-letter jobs in this tenant can be replayed."});
}).RequireRateLimiting("ingress");
app.MapFallbackToFile("index.html");
app.Run();

public sealed class DeliveryWorker(JobStore store,ILogger<DeliveryWorker> logger):BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while(!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var claimed=store.Claim();
                if(claimed is null){await Task.Delay(200,stoppingToken);continue;}
                await Task.Delay(220,stoppingToken); // Synthetic downstream latency; no external calls.
                if(!store.Complete(claimed,DeliveryPolicy.Deliver(claimed.Fault,claimed.Attempts)))
                    logger.LogWarning("Stale worker completion rejected: {JobId}",claimed.Id);
            }
            catch(OperationCanceledException) when(stoppingToken.IsCancellationRequested){break;}
            catch(Exception ex)
            {
                logger.LogError(ex,"Delivery loop failed; durable queue will recover via lease expiry.");
                await Task.Delay(1_000,stoppingToken);
            }
        }
    }
}
