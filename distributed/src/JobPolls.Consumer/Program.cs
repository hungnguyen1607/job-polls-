using System.Globalization;
using System.Text.Json;
using JobPolls.Contracts;
using JobPolls.Consumer;
using JobPolls.Native;
using StackExchange.Redis;

var options = Options.Parse(args);
if (options.Help) { Options.PrintUsage(); return 0; }

using var mux = await ConnectionMultiplexer.ConnectAsync(options.Redis);
var redis = mux.GetDatabase();

var store = new Store(options.Store);
store.Init();

var seenKeys = store.LoadKeys();
var dedup = new CompanyDedup(options.Threshold);
foreach (var (bucket, key, hash) in store.LoadCanonicals()) dedup.Seed(bucket, key, hash);
var statsKey = "jobs:stats";

try
{
    await redis.StreamCreateConsumerGroupAsync(options.Stream, options.Group, "0", createStream: true);
}
catch (RedisServerException ex) when (ex.Message.Contains("BUSYGROUP", StringComparison.Ordinal))
{
    // group exists
}

Console.WriteLine(
    $"consumer[{options.Name}]: stream={options.Stream} group={options.Group} store={options.Store} " +
    $"existing={seenKeys.Count} threshold={options.Threshold} native={NativeDedup.Version()}");

long processed = 0, duplicates = 0, errors = 0;
var idle = 0;

while (processed < options.Count)
{
    var entries = await redis.StreamReadGroupAsync(
        options.Stream, options.Group, options.Name, ">", count: options.Batch);

    if (entries.Length == 0)
    {
        idle += 250;
        if (options.Once || idle >= options.IdleMs) break;
        await Task.Delay(250);
        continue;
    }

    idle = 0;

    var events = new List<(StreamEntry Entry, PostingEvent Event)>();
    foreach (var entry in entries)
    {
        try
        {
            var payload = Field(entry, "payload");
            var evt = JsonSerializer.Deserialize<PostingEvent>(payload);
            if (evt is not null) events.Add((entry, evt));
            else
            {
                errors++;
                Console.Error.WriteLine($"null event payload {entry.Id}");
                await redis.StreamAcknowledgeAsync(options.Stream, options.Group, entry.Id);
            }
        }
        catch (Exception ex)
        {
            errors++;
            Console.Error.WriteLine($"bad event {entry.Id}: {ex.Message}");
            await redis.StreamAcknowledgeAsync(options.Stream, options.Group, entry.Id);
        }
    }

    if (events.Count == 0) continue;

    // Keys already stored are updates (last_seen / open / url) and keep their stored dedup link.
    // New keys are classified within their own company; near-duplicates are stored with dup_of set, never dropped.
    var freshIdx = new List<int>();
    var batchKeys = new HashSet<string>(StringComparer.Ordinal);
    for (var i = 0; i < events.Count; i++)
    {
        var k = events[i].Event.Key;
        if (!seenKeys.Contains(k) && batchKeys.Add(k)) freshIdx.Add(i);
    }

    var classified = dedup.Classify(freshIdx
        .Select(i => new DedupItem(
            DedupBucket.For(events[i].Event.CompanyKey, events[i].Event.Company, events[i].Event.Key, events[i].Event.Location),
            events[i].Event.Key,
            events[i].Event.Title))
        .ToList());
    var resultAt = new Dictionary<int, DedupResult>();
    for (var j = 0; j < freshIdx.Count; j++) resultAt[freshIdx[j]] = classified[j];

    var storedList = new List<(StoredPosting Posting, RedisValue EntryId, bool IsNew, DedupResult Result, string Bucket)>();
    var batchLinked = 0;

    for (var i = 0; i < events.Count; i++)
    {
        var (entry, evt) = events[i];
        var isNew = resultAt.TryGetValue(i, out var result);
        var bucket = DedupBucket.For(evt.CompanyKey, evt.Company, evt.Key, evt.Location);

        var stored = new StoredPosting(
            evt.Key, evt.Source, evt.Company, evt.Title, evt.Location,
            evt.PostedAt, evt.Url, evt.FirstSeen, evt.LastSeen, evt.Open,
            RegionDetector.Classify(evt.Location),
            isNew ? result.Hash : 0, bucket, isNew ? result.DupOf : null);

        storedList.Add((stored, entry.Id, isNew, result, bucket));
    }

    var batchProcessed = 0;
    var batchDuplicates = 0;

    try
    {
        store.UpsertBatch(storedList.Select(s => s.Posting).ToList());
        foreach (var item in storedList)
        {
            seenKeys.Add(item.Posting.Key);
            await redis.StreamAcknowledgeAsync(options.Stream, options.Group, item.EntryId);
            batchProcessed++;
            if (item.IsNew && item.Result.DupOf is not null)
            {
                batchDuplicates++;
                batchLinked++;
            }
        }
    }
    catch (Exception ex)
    {
        Console.Error.WriteLine($"batch upsert failed, falling back to per-row upsert: {ex.Message}");
        foreach (var item in storedList)
        {
            try
            {
                store.Upsert(item.Posting);
                seenKeys.Add(item.Posting.Key);
                await redis.StreamAcknowledgeAsync(options.Stream, options.Group, item.EntryId);
                batchProcessed++;
                if (item.IsNew && item.Result.DupOf is not null)
                {
                    batchDuplicates++;
                    batchLinked++;
                }
            }
            catch (Exception rowEx)
            {
                errors++;
                Console.Error.WriteLine($"store failed {item.Posting.Key}: {rowEx.Message}");
                if (item.IsNew && item.Result.DupOf is null) dedup.Forget(item.Bucket, item.Posting.Key);
            }
        }
    }

    processed += batchProcessed;
    duplicates += batchDuplicates;

    if (batchProcessed > 0) await redis.HashIncrementAsync(statsKey, "events", batchProcessed);
    if (batchDuplicates > 0) await redis.HashIncrementAsync(statsKey, "duplicates", batchDuplicates);
    if (errors > 0) await redis.HashSetAsync(statsKey, "errors", errors);
    await redis.HashSetAsync(statsKey, "lastEventMs", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

    if (events.Count > 0)
        Console.WriteLine($"[{options.Name}] {events.Count} processed ({batchLinked} linked as near-dup), total={processed}");
}

Console.WriteLine(
    $"consumer[{options.Name}] done: stored={processed} linked-duplicates={duplicates} errors={errors} " +
    $"arena={NativeDedup.ArenaBytes}B");
return 0;

static string Field(StreamEntry entry, string name)
{
    foreach (var value in entry.Values)
    {
        if (value.Name.ToString() == name) return value.Value.ToString();
    }

    return "";
}

internal sealed record Options
{
    public string Redis { get; init; } = Environment.GetEnvironmentVariable("JOBPOLLS_REDIS") ?? "localhost:6379";
    public string Stream { get; init; } = "jobs:events";
    public string Group { get; init; } = "jobs:consumers";
    public string Name { get; init; } = $"{Environment.MachineName}-{Environment.ProcessId}";
    public string Store { get; init; } = Environment.GetEnvironmentVariable("JOBPOLLS_STORE") ?? "jobpolls.consumer.db";
    public int Batch { get; init; } = 64;
    public uint Threshold { get; init; } = 3;
    public long Count { get; init; } = long.MaxValue;
    public int IdleMs { get; init; } = 30_000;
    public bool Once { get; init; }
    public bool Help { get; init; }

    public static Options Parse(string[] args)
    {
        var o = new Options();
        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--redis": o = o with { Redis = args[++i] }; break;
                case "--stream": o = o with { Stream = args[++i] }; break;
                case "--group": o = o with { Group = args[++i] }; break;
                case "--name": o = o with { Name = args[++i] }; break;
                case "--store": o = o with { Store = args[++i] }; break;
                case "--batch": o = o with { Batch = int.Parse(args[++i], CultureInfo.InvariantCulture) }; break;
                case "--threshold": o = o with { Threshold = uint.Parse(args[++i], CultureInfo.InvariantCulture) }; break;
                case "--count": o = o with { Count = long.Parse(args[++i], CultureInfo.InvariantCulture) }; break;
                case "--idle-ms": o = o with { IdleMs = int.Parse(args[++i], CultureInfo.InvariantCulture) }; break;
                case "--once": o = o with { Once = true }; break;
                case "-h" or "--help": o = o with { Help = true }; break;
                default: throw new ArgumentException($"unknown option: {args[i]}");
            }
        }

        return o;
    }

    public static void PrintUsage()
    {
        Console.WriteLine("""
            JobPolls.Consumer — consume Redis Stream events, dedup with the native core, store rows.

              --redis HOST:PORT   (default localhost:6379)
              --stream NAME       (default jobs:events)
              --group NAME        (default jobs:consumers)
              --name ID           consumer name
              --store PATH        SQLite store (default jobpolls.consumer.db)
              --batch N           events per read (default 64)
              --threshold N       SimHash Hamming threshold (default 3)
              --count N           stop after N stored events
              --idle-ms MS        exit after this much idle (default 30000)
              --once              drain once, then exit
            """);
    }
}
