using JobPolls.Contracts;
using JobPolls.Native;
using Xunit;

namespace JobPolls.Tests;

public class CompanyDedupTests
{
    private static DedupItem Item(string company, string key, string title, string location = "Toronto, ON") =>
        new(DedupBucket.For(company, company, key, location), key, title);

    [Fact]
    public void SameTitleAtDifferentCompaniesAreBothCanonical()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            Item("google", "g|1", "Software Engineer Intern"),
            Item("shopify", "s|1", "Software Engineer Intern"),
        ]);

        Assert.Null(r[0].DupOf);
        Assert.Null(r[1].DupOf);
    }

    [Fact]
    public void NearDuplicateAtSameCompanyIsLinkedToTheFirst()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            Item("google", "g|1", "Software Engineer Intern"),
            Item("google", "g|2", "software   engineer intern!"),
        ]);

        Assert.Null(r[0].DupOf);
        Assert.Equal("g|1", r[1].DupOf);
    }

    [Fact]
    public void ThirdCopyPointsAtTheCanonicalNotAtTheDuplicate()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            Item("google", "g|1", "Software Engineer Intern"),
            Item("google", "g|2", "Software Engineer Intern"),
            Item("google", "g|3", "software engineer intern"),
        ]);

        Assert.Null(r[0].DupOf);
        Assert.Equal("g|1", r[1].DupOf);
        Assert.Equal("g|1", r[2].DupOf);
    }

    [Fact]
    public void MatchesAcrossBatches()
    {
        var dedup = new CompanyDedup();
        dedup.Classify([Item("google", "g|1", "Software Engineer Intern")]);

        var second = dedup.Classify([Item("google", "g|2", "Software Engineer Intern.")]);
        var otherCompany = dedup.Classify([Item("shopify", "s|1", "Software Engineer Intern")]);

        Assert.Equal("g|1", second[0].DupOf);
        Assert.Null(otherCompany[0].DupOf);
    }

    [Fact]
    public void SeededCanonicalsAreMatchedAfterARestart()
    {
        var hash = NativeDedup.SimHash("Software Engineer Intern");
        var dedup = new CompanyDedup();
        dedup.Seed(DedupBucket.For("google", "google", "g|1", "Toronto, ON"), "g|1", hash);

        var r = dedup.Classify([Item("google", "g|9", "Software Engineer Intern")]);

        Assert.Equal("g|1", r[0].DupOf);
    }

    [Fact]
    public void DifferentRolesAtOneCompanyAreNotDuplicates()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            Item("google", "g|1", "Software Engineer Intern"),
            Item("google", "g|2", "Mechanical Design Engineer"),
        ]);

        Assert.Null(r[0].DupOf);
        Assert.Null(r[1].DupOf);
    }

    [Fact]
    public void ForgottenCanonicalIsNotLinkedTo()
    {
        var dedup = new CompanyDedup();
        var bucket = DedupBucket.For("google", "google", "g|1", "Toronto, ON");
        dedup.Classify([Item("google", "g|1", "Software Engineer Intern")]);
        dedup.Forget(bucket, "g|1");

        var r = dedup.Classify([Item("google", "g|2", "Software Engineer Intern")]);

        Assert.Null(r[0].DupOf);
    }

    [Fact]
    public void PostingsWithNoCompanyAreNeverDuplicates()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            new DedupItem(DedupBucket.For("", "", "a|1", "Toronto, ON"), "a|1", "Software Engineer Intern"),
            new DedupItem(DedupBucket.For("", "", "b|1", "Toronto, ON"), "b|1", "Software Engineer Intern"),
        ]);

        Assert.Null(r[0].DupOf);
        Assert.Null(r[1].DupOf);
    }

    [Fact]
    public void ResultsKeepInputOrderAcrossInterleavedCompanies()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            Item("a", "a|1", "Backend Developer Co-op"),
            Item("b", "b|1", "Backend Developer Co-op"),
            Item("a", "a|2", "backend developer co-op"),
            Item("b", "b|2", "Backend Developer Co-op!"),
        ]);

        Assert.Null(r[0].DupOf);
        Assert.Null(r[1].DupOf);
        Assert.Equal("a|1", r[2].DupOf);
        Assert.Equal("b|1", r[3].DupOf);
    }

    [Fact]
    public void SameTitleAtDifferentCitiesAreDifferentJobs()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            Item("rtx", "r|1", "Software Engineering Intern", "North York, ON, Canada"),
            Item("rtx", "r|2", "Software Engineering Intern", "Largo, FL, United States"),
            Item("rtx", "r|3", "Software Engineering Intern", "Sterling, VA, United States"),
        ]);

        Assert.All(r, x => Assert.Null(x.DupOf));
    }

    [Fact]
    public void SameCityDifferentLocationFormattingIsStillADuplicate()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            Item("shopify", "s|1", "Software Engineering Intern", "Toronto, ON"),
            Item("shopify", "s|2", "Software Engineering Intern!", "Toronto, Ontario, Canada"),
        ]);

        Assert.Null(r[0].DupOf);
        Assert.Equal("s|1", r[1].DupOf);
    }

    [Fact]
    public void MissingLocationIsNeverMerged()
    {
        var dedup = new CompanyDedup();
        var r = dedup.Classify([
            Item("acme", "a|1", "Software Engineer Intern", ""),
            Item("acme", "a|2", "Software Engineer Intern", ""),
        ]);

        Assert.Null(r[0].DupOf);
        Assert.Null(r[1].DupOf);
    }

    [Theory]
    [InlineData("Toronto, ON", "toronto")]
    [InlineData("San Jose California United States of, AMERICA · 5 Locations", "san jose california united states of")]
    [InlineData("Santa Clara, California · Santa Clara, CA", "santa clara")]
    [InlineData("  ", "")]
    [InlineData(null, "")]
    public void CityTakesTheTextBeforeTheFirstSeparator(string? location, string expected)
    {
        Assert.Equal(expected, DedupBucket.City(location));
    }
}
