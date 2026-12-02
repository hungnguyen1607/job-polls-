namespace JobPolls.Contracts;

/// <summary>Immutable event published to the Redis Stream by the publisher.</summary>
public sealed record PostingEvent(
    string Key,
    string Source,
    string CompanyKey,
    string Company,
    string Title,
    string Location,
    string? PostedAt,
    string? PostedText,
    string Url,
    string FirstSeen,
    string LastSeen,
    bool Open,
    string Origin,
    bool Baseline,
    string EventType)
{
    public const string New = "new";
    public const string Updated = "updated";
    public const string Closed = "closed";
}

/// <summary>Row stored by the consumer and served by the API.</summary>
public sealed record StoredPosting(
    string Key,
    string Source,
    string Company,
    string Title,
    string Location,
    string? PostedAt,
    string Url,
    string FirstSeen,
    string LastSeen,
    bool Open,
    string Region,
    ulong SimHash,
    string CompanyKey = "",
    string? DupOf = null);

public static class DedupBucket
{
    /// <summary>
    /// The group of postings that may be compared for near-duplicates: same company, same region and same
    /// city. The same title at two different cities (or a US and a Canadian office) are different jobs, so
    /// they never share a bucket. A posting with no company or no city falls back to its own key, so it
    /// is never treated as a duplicate of anything. Wrongly separating copies is harmless; wrongly merging
    /// different jobs would hide them.
    /// </summary>
    public static string For(string companyKey, string company, string key, string? location)
    {
        var who = !string.IsNullOrWhiteSpace(companyKey) ? companyKey.Trim().ToLowerInvariant()
                : !string.IsNullOrWhiteSpace(company) ? "name:" + company.Trim().ToLowerInvariant()
                : "";
        var city = City(location);
        if (who.Length == 0 || city.Length == 0) return "key:" + key;
        return $"{who}|{RegionDetector.Classify(location)}|{city}";
    }

    /// <summary>Lower-cased text before the first comma or "·", letters and digits only.</summary>
    public static string City(string? location)
    {
        if (string.IsNullOrWhiteSpace(location)) return "";
        var end = location.IndexOfAny([',', '·', '|', ';']);
        var head = end >= 0 ? location[..end] : location;
        var sb = new System.Text.StringBuilder();
        foreach (var ch in head)
        {
            if (char.IsLetterOrDigit(ch)) sb.Append(char.ToLowerInvariant(ch));
            else if (char.IsWhiteSpace(ch) && sb.Length > 0 && sb[^1] != ' ') sb.Append(' ');
        }

        return sb.ToString().Trim();
    }
}

public static class RegionDetector
{
    private static readonly string[] CanadaTokens =
    [
        "canada", "ontario", "quebec", "québec", "british columbia", "alberta",
        "manitoba", "saskatchewan", "nova scotia", "new brunswick", "toronto",
        "ottawa", "vancouver", "montreal", "montréal", "waterloo", "kitchener",
        "calgary", "edmonton", "mississauga", "halifax", "winnipeg", "burnaby",
        ", on", ", qc", ", bc", ", ab", ", mb", ", sk", ", ns", ", nb",
    ];

    private static readonly string[] UsVetoTokens =
    [
        ", wa", ", ia", ", ny", ", oh", ", ky", "washington", "iowa",
        "united states", ", usa", ", us", "usa", "ohio"
    ];

    public static string Classify(string? location)
    {
        var value = (location ?? "").ToLowerInvariant();
        if (value.Contains("canada", StringComparison.Ordinal))
            return "canada";

        foreach (var veto in UsVetoTokens)
        {
            if (value.Contains(veto, StringComparison.Ordinal))
                return "us";
        }

        foreach (var token in CanadaTokens)
        {
            if (value.Contains(token, StringComparison.Ordinal))
                return "canada";
        }

        return "us";
    }
}
