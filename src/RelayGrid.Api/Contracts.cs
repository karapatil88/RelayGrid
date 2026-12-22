using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace RelayGrid;

public sealed record EventInput(string? Key, string? Topic, string? Payload, string? Fault);
public sealed record Job(string Id, string Key, string Topic, string Payload, string Fault,
    string Status, int Attempts, long CreatedAt, long UpdatedAt, long NextAt, string? Lease,
    long? LeaseUntil, string? LastError);
public sealed record Audit(string JobId, string Action, string Message, long At);
public sealed record Snapshot(IReadOnlyList<Job> Jobs, IReadOnlyList<Audit> Audit,
    long Accepted, long Duplicates, long Conflicts, long Delivered, long Retried, long Dead,
    long Replayed, long Now);
public sealed record Receipt(string Id, string Outcome, string Status);
public sealed record ReplayInput(bool Repair = false);

public static class DeliveryPolicy
{
    public const int MaxAttempts = 4;
    public static readonly string[] Topics = ["order.created", "invoice.ready", "device.alert", "report.completed", "shipment.updated"];
    public static readonly string[] Faults = ["none", "transient", "poison", "persistent"];
    public static string? Validate(EventInput e)
    {
        if (string.IsNullOrWhiteSpace(e.Key) || e.Key.Length > 100) return "Key must be 1–100 characters.";
        if (e.Topic is null || !Topics.Contains(e.Topic)) return "Unsupported topic.";
        if (e.Payload is null || e.Payload.Length > 16_384) return "Payload must be at most 16 KB.";
        if (e.Fault is null || !Faults.Contains(e.Fault)) return "Unsupported fault mode.";
        try { using var document = JsonDocument.Parse(e.Payload); if (document.RootElement.ValueKind != JsonValueKind.Object) return "Payload must be a JSON object."; }
        catch (JsonException) { return "Payload must be valid JSON."; }
        return null;
    }

    // Hash normalized envelope bytes. Payload text is intentionally byte-sensitive;
    // a retry must repeat exactly the same payload (including whitespace).
    public static string Fingerprint(EventInput e) => Convert.ToHexString(SHA256.HashData(
        Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new[] { e.Topic, e.Payload, e.Fault }))));
    public static long BackoffMillis(int attempt) => Math.Min(8_000, 500L * (1L << Math.Clamp(attempt - 1, 0, 4)));
    public static (bool Success, bool Permanent, string? Error) Deliver(string fault, int attempt) => fault switch
    {
        "poison" => (false, true, "422 · downstream rejected schema"),
        "persistent" => (false, false, "503 · dependency unavailable"),
        "transient" when attempt < 3 => (false, false, "503 · temporary dependency outage"),
        _ => (true, false, null)
    };
}
