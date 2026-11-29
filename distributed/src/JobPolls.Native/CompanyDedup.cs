namespace JobPolls.Native;

/// <summary>One posting to classify: the company bucket it belongs to, its key, and its title.</summary>
public readonly record struct DedupItem(string Bucket, string Key, string Title);

/// <summary>Outcome for one posting. <c>DupOf</c> is the canonical posting's key, or null if this one is canonical.</summary>
public readonly record struct DedupResult(ulong Hash, string? DupOf);

/// <summary>
/// Near-duplicate classification scoped to a company bucket. Two postings are only ever compared when
/// they share a bucket, so "Software Engineer Intern" at two different companies is never a duplicate.
/// Nothing is dropped: a near-duplicate is reported with the key of the canonical posting it matches
/// (<see cref="DedupResult.DupOf"/>) and the caller stores it with that link.
/// </summary>
public sealed class CompanyDedup
{
    private readonly uint _threshold;
    private readonly Dictionary<string, List<(ulong Hash, string Key)>> _canonical = new(StringComparer.Ordinal);

    public CompanyDedup(uint threshold = 3) => _threshold = threshold;

    /// <summary>Register an already-stored canonical posting (one whose dup_of is null).</summary>
    public void Seed(string bucket, string key, ulong hash) => Add(bucket, hash, key);

    /// <summary>Un-register a canonical posting that failed to store, so nothing gets linked to a row that does not exist.</summary>
    public void Forget(string bucket, string key)
    {
        if (_canonical.TryGetValue(bucket, out var list)) list.RemoveAll(e => e.Key == key);
    }

    /// <summary>
    /// Classify a batch. Results are in input order. Canonical postings are remembered so later
    /// batches (and later items in this batch) can match against them.
    /// </summary>
    public DedupResult[] Classify(IReadOnlyList<DedupItem> items)
    {
        var results = new DedupResult[items.Count];

        // Group by bucket, keeping input order inside each group.
        var groups = new Dictionary<string, List<int>>(StringComparer.Ordinal);
        for (var i = 0; i < items.Count; i++)
        {
            if (!groups.TryGetValue(items[i].Bucket, out var list))
                groups[items[i].Bucket] = list = [];
            list.Add(i);
        }

        foreach (var (bucket, indexes) in groups)
        {
            var titles = new string[indexes.Count];
            for (var p = 0; p < indexes.Count; p++) titles[p] = items[indexes[p]].Title;

            // Native pass: normalize + SimHash + intra-group near-dup flags (arena allocated).
            var (flags, hashes) = NativeDedup.DedupBatch(titles, _threshold);
            NativeDedup.ArenaReset();

            for (var p = 0; p < indexes.Count; p++)
            {
                var idx = indexes[p];
                string? dupOf = null;

                if (flags[p])
                {
                    // Matches an earlier item in this group: point at that item's canonical posting.
                    for (var q = 0; q < p; q++)
                    {
                        if (NativeDedup.Hamming(hashes[p], hashes[q]) > _threshold) continue;
                        var earlier = results[indexes[q]];
                        dupOf = earlier.DupOf ?? items[indexes[q]].Key;
                        break;
                    }
                }
                else
                {
                    dupOf = FindCanonical(bucket, hashes[p]);
                }

                results[idx] = new DedupResult(hashes[p], dupOf);
                if (dupOf is null) Add(bucket, hashes[p], items[idx].Key);
            }
        }

        return results;
    }

    private string? FindCanonical(string bucket, ulong hash)
    {
        if (!_canonical.TryGetValue(bucket, out var list)) return null;
        foreach (var (otherHash, key) in list)
        {
            if (NativeDedup.Hamming(hash, otherHash) <= _threshold) return key;
        }

        return null;
    }

    private void Add(string bucket, ulong hash, string key)
    {
        if (!_canonical.TryGetValue(bucket, out var list))
            _canonical[bucket] = list = [];
        list.Add((hash, key));
    }
}
