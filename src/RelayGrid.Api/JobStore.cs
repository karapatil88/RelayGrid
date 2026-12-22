using Microsoft.Data.Sqlite;

namespace RelayGrid;

public sealed class JobStore
{
    private readonly string connectionString;
    private readonly TimeProvider clock;
    public JobStore(string path, TimeProvider clock)
    {
        this.clock = clock;
        var fullPath = Path.GetFullPath(path);
        Directory.CreateDirectory(Path.GetDirectoryName(fullPath)!);
        connectionString = new SqliteConnectionStringBuilder { DataSource = fullPath, DefaultTimeout = 10 }.ToString();
        using var db = Open();
        Execute(db, null, """
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS jobs(
              id TEXT PRIMARY KEY, tenant TEXT NOT NULL, idem_key TEXT NOT NULL, fingerprint TEXT NOT NULL,
              topic TEXT NOT NULL, payload TEXT NOT NULL, fault TEXT NOT NULL, status TEXT NOT NULL,
              attempts INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
              next_at INTEGER NOT NULL, lease TEXT, lease_until INTEGER, last_error TEXT,
              UNIQUE(tenant, idem_key),
              CHECK(status IN ('pending','processing','retry','delivered','dead'))
            );
            CREATE INDEX IF NOT EXISTS ix_jobs_claim ON jobs(status, next_at, lease_until);
            CREATE INDEX IF NOT EXISTS ix_jobs_tenant_time ON jobs(tenant, updated_at DESC);
            CREATE TABLE IF NOT EXISTS audit(
              seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL, tenant TEXT NOT NULL,
              action TEXT NOT NULL, message TEXT NOT NULL, at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS ix_audit_tenant ON audit(tenant, seq DESC);
            CREATE TABLE IF NOT EXISTS counters(
              tenant TEXT NOT NULL, action TEXT NOT NULL, count INTEGER NOT NULL,
              PRIMARY KEY(tenant, action)
            );
            CREATE TABLE IF NOT EXISTS delivery_receipts(
              job_id TEXT PRIMARY KEY, tenant TEXT NOT NULL, delivered_at INTEGER NOT NULL
            );
            """);
    }
    private long Now => clock.GetUtcNow().ToUnixTimeMilliseconds();
    private SqliteConnection Open()
    {
        var db = new SqliteConnection(connectionString);
        db.Open();
        Execute(db, null, "PRAGMA busy_timeout=10000; PRAGMA synchronous=FULL;");
        return db;
    }
    private static SqliteCommand Command(SqliteConnection db, SqliteTransaction? tx, string sql, params (string Key, object? Value)[] args)
    {
        var cmd = db.CreateCommand(); cmd.Transaction = tx; cmd.CommandText = sql;
        foreach (var (key, value) in args) cmd.Parameters.AddWithValue(key, value ?? DBNull.Value);
        return cmd;
    }
    private static int Execute(SqliteConnection db, SqliteTransaction? tx, string sql, params (string Key, object? Value)[] args)
    {
        using var cmd = Command(db, tx, sql, args);
        return cmd.ExecuteNonQuery();
    }
    private static void Trace(SqliteConnection db, SqliteTransaction tx, string tenant, string id, string action, string message, long at)
    {
        Execute(db, tx, "INSERT INTO audit(job_id,tenant,action,message,at) VALUES($id,$tenant,$action,$message,$at)",
            ("$id", id), ("$tenant", tenant), ("$action", action), ("$message", message), ("$at", at));
        Execute(db, tx, """
           INSERT INTO counters(tenant,action,count) VALUES($tenant,$action,1)
           ON CONFLICT(tenant,action) DO UPDATE SET count=count+1
           """, ("$tenant", tenant), ("$action", action));
    }
    private const string Columns = "id,idem_key,topic,payload,fault,status,attempts,created_at,updated_at,next_at,lease,lease_until,last_error";
    private static Job ReadJob(SqliteDataReader row) => new(row.GetString(0),row.GetString(1),row.GetString(2),row.GetString(3),
        row.GetString(4),row.GetString(5),row.GetInt32(6),row.GetInt64(7),row.GetInt64(8),row.GetInt64(9),
        row.IsDBNull(10)?null:row.GetString(10),row.IsDBNull(11)?null:row.GetInt64(11),row.IsDBNull(12)?null:row.GetString(12));

    public Receipt Ingest(string tenant, EventInput input)
    {
        var validation = DeliveryPolicy.Validate(input);
        if (validation is not null) throw new ArgumentException(validation);
        var key = input.Key!; var fingerprint = DeliveryPolicy.Fingerprint(input); var at = Now;
        using var db = Open(); using var tx = db.BeginTransaction(deferred: false);
        using (var cmd = Command(db, tx, "SELECT id,fingerprint,status FROM jobs WHERE tenant=$tenant AND idem_key=$key",
                   ("$tenant",tenant),("$key",key)))
        {
            using var reader = cmd.ExecuteReader();
            if (reader.Read())
            {
                var id = reader.GetString(0); var same = reader.GetString(1) == fingerprint; var status = reader.GetString(2);
                reader.Close();
                Trace(db,tx,tenant,id,same?"duplicate":"conflict",same?"Repeated key and envelope; original retained.":"Key already bound to a different envelope.",at);
                tx.Commit(); return new(id,same?"duplicate":"conflict",status);
            }
        }
        var newId = Guid.NewGuid().ToString("N");
        Execute(db,tx,"""
            INSERT INTO jobs(id,tenant,idem_key,fingerprint,topic,payload,fault,status,created_at,updated_at,next_at)
            VALUES($id,$tenant,$key,$hash,$topic,$payload,$fault,'pending',$at,$at,$at)
            """, ("$id",newId),("$tenant",tenant),("$key",key),("$hash",fingerprint),("$topic",input.Topic),
            ("$payload",input.Payload),("$fault",input.Fault),("$at",at));
        Trace(db,tx,tenant,newId,"accepted","Envelope persisted before acknowledgement.",at);
        tx.Commit(); return new(newId,"accepted","pending");
    }

    public Job? Claim()
    {
        var at = Now;
        using var db = Open(); using var tx = db.BeginTransaction(deferred:false);
        var expired = new List<(string Id,string Tenant,int Attempts)>();
        using(var cmd = Command(db,tx,"SELECT id,tenant,attempts FROM jobs WHERE status='processing' AND lease_until <= $now LIMIT 128",("$now",at)))
        using(var reader = cmd.ExecuteReader()) while(reader.Read()) expired.Add((reader.GetString(0),reader.GetString(1),reader.GetInt32(2)));
        foreach(var job in expired)
        {
            var dead = job.Attempts >= DeliveryPolicy.MaxAttempts;
            Execute(db,tx,"UPDATE jobs SET status=$status,lease=NULL,lease_until=NULL,updated_at=$now,next_at=$now,last_error='Worker lease expired' WHERE id=$id",
                ("$status",dead?"dead":"retry"),("$now",at),("$id",job.Id));
            Trace(db,tx,job.Tenant,job.Id,dead?"dead":"retry","Worker lease expired; stale completion fenced.",at);
        }
        string? id = null, tenant = null;
        using(var cmd = Command(db,tx,"SELECT id,tenant FROM jobs WHERE status IN ('pending','retry') AND next_at <= $now ORDER BY next_at,created_at,id LIMIT 1",("$now",at)))
        using(var reader = cmd.ExecuteReader()) if(reader.Read()){id=reader.GetString(0);tenant=reader.GetString(1);}
        if(id is null){tx.Commit();return null;}
        var lease = Guid.NewGuid().ToString("N");
        Execute(db,tx,"UPDATE jobs SET status='processing',attempts=attempts+1,lease=$lease,lease_until=$expires,updated_at=$now WHERE id=$id",
            ("$lease",lease),("$expires",at+15_000),("$now",at),("$id",id));
        Trace(db,tx,tenant!,id,"claimed","Worker acquired fenced 15-second lease.",at);
        Job result;
        using(var cmd = Command(db,tx,$"SELECT {Columns} FROM jobs WHERE id=$id",("$id",id)))
        using(var reader = cmd.ExecuteReader()){reader.Read();result=ReadJob(reader);}
        tx.Commit();return result;
    }
    public bool Complete(Job claimed, (bool Success,bool Permanent,string? Error) outcome)
    {
        var at=Now;
        using var db=Open();using var tx=db.BeginTransaction(deferred:false);
        string? tenant = null;
        using(var cmd=Command(db,tx,"SELECT tenant FROM jobs WHERE id=$id AND status='processing' AND lease=$lease AND lease_until>$now",
            ("$id",claimed.Id),("$lease",claimed.Lease),("$now",at)))
            tenant=cmd.ExecuteScalar() as string;
        if(tenant is null){tx.Rollback();return false;}
        var status=outcome.Success?"delivered":outcome.Permanent||claimed.Attempts>=DeliveryPolicy.MaxAttempts?"dead":"retry";
        var next=at+(status=="retry"?DeliveryPolicy.BackoffMillis(claimed.Attempts):0);
        if(outcome.Success)
            Execute(db,tx,"INSERT INTO delivery_receipts(job_id,tenant,delivered_at) VALUES($id,$tenant,$at) ON CONFLICT(job_id) DO NOTHING",
                ("$id",claimed.Id),("$tenant",tenant),("$at",at));
        Execute(db,tx,"UPDATE jobs SET status=$status,updated_at=$now,next_at=$next,lease=NULL,lease_until=NULL,last_error=$error WHERE id=$id",
            ("$status",status),("$now",at),("$next",next),("$error",outcome.Error),("$id",claimed.Id));
        Trace(db,tx,tenant,claimed.Id,status,outcome.Success?"Delivery receipt and status committed together.":outcome.Error!,at);
        tx.Commit();return true;
    }
    public bool Replay(string tenant,string id,bool repair)
    {
        var at=Now;
        using var db=Open();using var tx=db.BeginTransaction(deferred:false);
        var count=Execute(db,tx,"""
          UPDATE jobs SET status='pending',attempts=0,next_at=$at,updated_at=$at,last_error=NULL,
            fault=CASE WHEN $repair=1 THEN 'none' ELSE fault END
          WHERE tenant=$tenant AND id=$id AND status='dead'
          """,("$at",at),("$tenant",tenant),("$id",id),("$repair",repair?1:0));
        if(count==0){tx.Rollback();return false;}
        Trace(db,tx,tenant,id,"replayed",repair?"Operator simulated dependency repair and replay.":"Operator requested replay; original envelope retained.",at);
        tx.Commit();return true;
    }
    public Snapshot Read(string tenant)
    {
        using var db=Open();using var tx=db.BeginTransaction(deferred:true);
        var jobs=new List<Job>();var audit=new List<Audit>();var counts=new Dictionary<string,long>();
        using(var cmd=Command(db,tx,$"SELECT {Columns} FROM jobs WHERE tenant=$tenant ORDER BY created_at DESC,id LIMIT 200",("$tenant",tenant)))
        using(var rows=cmd.ExecuteReader()) while(rows.Read())jobs.Add(ReadJob(rows));
        using(var cmd=Command(db,tx,"SELECT job_id,action,message,at FROM audit WHERE tenant=$tenant ORDER BY seq DESC LIMIT 200",("$tenant",tenant)))
        using(var rows=cmd.ExecuteReader())while(rows.Read())audit.Add(new(rows.GetString(0),rows.GetString(1),rows.GetString(2),rows.GetInt64(3)));
        using(var cmd=Command(db,tx,"SELECT action,count FROM counters WHERE tenant=$tenant",("$tenant",tenant)))
        using(var rows=cmd.ExecuteReader())while(rows.Read())counts[rows.GetString(0)]=rows.GetInt64(1);
        long Count(string action)=>counts.GetValueOrDefault(action);
        var snapshot=new Snapshot(jobs,audit,Count("accepted"),Count("duplicate"),Count("conflict"),Count("delivered"),Count("retry"),Count("dead"),Count("replayed"),Now);
        tx.Commit();return snapshot;
    }
}
