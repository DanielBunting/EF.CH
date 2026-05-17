using EF.CH.Extensions;
using EF.CH.SystemTests.Fixtures;
using EF.CH.SystemTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.SystemTests.Schema;

/// <summary>
/// Hardening: pin EF Core <c>OwnsOne</c> behaviour. Owned entities normally
/// flatten into the parent table as additional columns
/// (<c>OwnerId_OwnedField1</c>, <c>OwnerId_OwnedField2</c>). The provider
/// must handle this column-prefix scheme for DDL emission and round-trip.
/// </summary>
[Collection(SingleNodeCollection.Name)]
public sealed class OwnedTypesHardeningTests
{
    private readonly SingleNodeClickHouseFixture _fx;
    public OwnedTypesHardeningTests(SingleNodeClickHouseFixture fx) => _fx = fx;
    private string Conn => _fx.ConnectionString;

    [Fact]
    public async Task OwnedEntity_DdlFlattensIntoParentTable()
    {
        await using var ctx = TestContextFactory.Create<OwnedCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        // EF Core default column naming for an owned property is
        // "{ParentNav}_{Field}". Owned columns end up Nullable even with
        // IsRequired because the owned reference itself is optional —
        // pin both that the columns exist and that they are Nullable.
        var streetType = await RawClickHouse.ColumnTypeAsync(Conn,
            "OwnedTypes_People", "Address_Street");
        var cityType = await RawClickHouse.ColumnTypeAsync(Conn,
            "OwnedTypes_People", "Address_City");
        Assert.Equal("Nullable(String)", streetType);
        Assert.Equal("Nullable(String)", cityType);
    }

    [Fact]
    public async Task OwnedEntity_RoundTripsOwnedFieldsAsPartOfParent()
    {
        await using var ctx = TestContextFactory.Create<OwnedCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.People.Add(new Person
        {
            Id = 1,
            Name = "Alice",
            Address = new Address { Street = "1 Long Street", City = "Springfield" },
        });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var p = await ctx.People.SingleAsync();
        Assert.Equal("Alice", p.Name);
        Assert.NotNull(p.Address);
        Assert.Equal("1 Long Street", p.Address.Street);
        Assert.Equal("Springfield", p.Address.City);
    }

    [Fact]
    public async Task OwnedEntity_QueryOnOwnedField_FiltersServerSide()
    {
        await using var ctx = TestContextFactory.Create<OwnedCtx>(Conn);
        await ctx.Database.EnsureDeletedAsync();
        await ctx.Database.EnsureCreatedAsync();

        ctx.People.AddRange(
            new Person { Id = 1, Name = "Alice", Address = new() { Street = "1st", City = "NYC" } },
            new Person { Id = 2, Name = "Bob",   Address = new() { Street = "2nd", City = "LA" } },
            new Person { Id = 3, Name = "Carol", Address = new() { Street = "3rd", City = "NYC" } });
        await ctx.SaveChangesAsync();
        ctx.ChangeTracker.Clear();

        var ids = await ctx.People
            .Where(p => p.Address!.City == "NYC")
            .OrderBy(p => p.Id)
            .Select(p => p.Id)
            .ToListAsync();

        Assert.Equal(new uint[] { 1, 3 }, ids);
    }

    public sealed class Address
    {
        public string Street { get; set; } = string.Empty;
        public string City { get; set; } = string.Empty;
    }

    public sealed class Person
    {
        public uint Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public Address? Address { get; set; }
    }

    public sealed class OwnedCtx(DbContextOptions<OwnedCtx> o) : DbContext(o)
    {
        public DbSet<Person> People => Set<Person>();
        protected override void OnModelCreating(ModelBuilder mb)
        {
            mb.Entity<Person>(e =>
            {
                e.ToTable("OwnedTypes_People");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.OwnsOne(p => p.Address, a =>
                {
                    a.Property(x => x.Street).IsRequired();
                    a.Property(x => x.City).IsRequired();
                });
            });
        }
    }
}
