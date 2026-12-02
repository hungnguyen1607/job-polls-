using JobPolls.Contracts;
using Microsoft.Data.Sqlite;

namespace JobPolls.Consumer;

/// <summary>Consumer-owned store. SQLite by default; swap for Postgres in a later step. Rows are never deleted: near-duplicates are stored with dup_of set.</summary>
public sealed class Store
{
    private readonly string _connectionString;

    public Store(string path)
    {
        var full = Path.GetFullPath(path);
        var dir = Path.GetDirectoryName(full);
        if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);
        _connectionString = $"Data Source={full};Cache=Shared";
    }

    public void Init()
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS postings (
                key TEXT PRIMARY KEY, source TEXT, company TEXT, title TEXT, location TEXT,
                posted_at TEXT, url TEXT, first_seen TEXT, last_seen TEXT, open INTEGER,
                region TEXT, simhash INTEGER, company_key TEXT, dup_of TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_postings_region ON postings(region);
            CREATE INDEX IF NOT EXISTS idx_postings_first_seen ON postings(first_seen);
            """;
        cmd.ExecuteNonQuery();

        // A store created by the old consumer has no company_key/dup_of. Never alter it in place:
        // refuse, so the old file stays untouched and a new store is used instead.
        using var check = conn.CreateCommand();
        check.CommandText = "SELECT COUNT(*) FROM pragma_table_info('postings') WHERE name IN ('company_key','dup_of')";
        if (Convert.ToInt64(check.ExecuteScalar()) != 2)
            throw new InvalidOperationException(
                "store uses the old schema (no company_key/dup_of). Leave it as is and point --store at a new file.");
    }

    public HashSet<string> LoadKeys()
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT key FROM postings";
        var keys = new HashSet<string>(StringComparer.Ordinal);
        using var reader = cmd.ExecuteReader();
        while (reader.Read()) keys.Add(reader.GetString(0));
        return keys;
    }

    /// <summary>Canonical postings (dup_of is null) with their company bucket and SimHash, for seeding the dedup index.</summary>
    public List<(string Bucket, string Key, ulong Hash)> LoadCanonicals()
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT company_key, key, simhash FROM postings WHERE dup_of IS NULL AND simhash IS NOT NULL AND company_key IS NOT NULL";
        var rows = new List<(string, string, ulong)>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read()) rows.Add((reader.GetString(0), reader.GetString(1), unchecked((ulong)reader.GetInt64(2))));
        return rows;
    }

    public void Upsert(StoredPosting p)
    {
        UpsertBatch([p]);
    }

    public void UpsertBatch(IReadOnlyList<StoredPosting> postings)
    {
        if (postings.Count == 0) return;
        using var conn = Open();
        using var tx = conn.BeginTransaction();
        using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO postings
                (key, source, company, title, location, posted_at, url, first_seen, last_seen, open, region, simhash, company_key, dup_of)
            VALUES
                ($key, $source, $company, $title, $location, $posted_at, $url, $first_seen, $last_seen, $open, $region, $simhash, $company_key, $dup_of)
            ON CONFLICT(key) DO UPDATE SET
                source=excluded.source, company=excluded.company, title=excluded.title,
                location=excluded.location, posted_at=COALESCE(excluded.posted_at, postings.posted_at),
                url=excluded.url, last_seen=excluded.last_seen, open=excluded.open,
                region=excluded.region
            """;
        var pKey = cmd.Parameters.Add("$key", SqliteType.Text);
        var pSource = cmd.Parameters.Add("$source", SqliteType.Text);
        var pCompany = cmd.Parameters.Add("$company", SqliteType.Text);
        var pTitle = cmd.Parameters.Add("$title", SqliteType.Text);
        var pLocation = cmd.Parameters.Add("$location", SqliteType.Text);
        var pPostedAt = cmd.Parameters.Add("$posted_at", SqliteType.Text);
        var pUrl = cmd.Parameters.Add("$url", SqliteType.Text);
        var pFirstSeen = cmd.Parameters.Add("$first_seen", SqliteType.Text);
        var pLastSeen = cmd.Parameters.Add("$last_seen", SqliteType.Text);
        var pOpen = cmd.Parameters.Add("$open", SqliteType.Integer);
        var pRegion = cmd.Parameters.Add("$region", SqliteType.Text);
        var pSimhash = cmd.Parameters.Add("$simhash", SqliteType.Integer);
        var pCompanyKey = cmd.Parameters.Add("$company_key", SqliteType.Text);
        var pDupOf = cmd.Parameters.Add("$dup_of", SqliteType.Text);

        foreach (var p in postings)
        {
            pKey.Value = p.Key;
            pSource.Value = p.Source;
            pCompany.Value = p.Company;
            pTitle.Value = p.Title;
            pLocation.Value = p.Location;
            pPostedAt.Value = (object?)p.PostedAt ?? DBNull.Value;
            pUrl.Value = p.Url;
            pFirstSeen.Value = p.FirstSeen;
            pLastSeen.Value = p.LastSeen;
            pOpen.Value = p.Open ? 1 : 0;
            pRegion.Value = p.Region;
            pSimhash.Value = unchecked((long)p.SimHash);
            pCompanyKey.Value = p.CompanyKey;
            pDupOf.Value = (object?)p.DupOf ?? DBNull.Value;
            cmd.ExecuteNonQuery();
        }

        tx.Commit();
    }

    public (long total, long open, long canada, long us) Stats()
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT COUNT(*),
                   COALESCE(SUM(open), 0),
                   COALESCE(SUM(CASE WHEN region='canada' THEN 1 ELSE 0 END), 0),
                   COALESCE(SUM(CASE WHEN region='us' THEN 1 ELSE 0 END), 0)
            FROM postings WHERE dup_of IS NULL
            """;
        using var reader = cmd.ExecuteReader();
        reader.Read();
        return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3));
    }

    private SqliteConnection Open()
    {
        var conn = new SqliteConnection(_connectionString);
        conn.Open();
        using var busy = conn.CreateCommand();
        busy.CommandText = "PRAGMA busy_timeout=5000";
        busy.ExecuteNonQuery();
        return conn;
    }
}
