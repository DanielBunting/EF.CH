using EF.CH.Extensions;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.Tests.Storage;

/// <summary>
/// Hardening: pin that <see cref="ValueTuple{T1, T2}"/> /
/// <see cref="System.Tuple{T1, T2}"/> element types preserve their
/// <see cref="System.Nullable{T}"/> wrappers all the way through to the emitted
/// DDL. The same root cause as the F35b <c>FindArrayMapping</c> fix from 10.1.1
/// — EF Core's <c>RelationalTypeMappingInfo(Type)</c> constructor unwraps
/// <c>Nullable&lt;T&gt;</c> internally, so when <c>FindTupleMapping</c> resolves
/// element mappings via that path the wrapper is lost and the column emits as
/// <c>Tuple(Int32, String)</c> instead of <c>Tuple(Nullable(Int32), String)</c>.
/// Lower-impact than the array case because <c>Tuple&lt;int?, …&gt;</c> columns
/// are rare in ClickHouse workloads — but the bug is structurally identical.
/// </summary>
public sealed class ClickHouseTupleNullableElementHardeningTests
{
    [Fact]
    public void ValueTuple_WithNullableIntFirstElement_EmitsNullableInDdl()
    {
        // Source CLR type: ValueTuple<int?, string>. Expected DDL element: Nullable(Int32).
        using var ctx = new NullableTupleShapeContext();
        var script = ctx.Database.GenerateCreateScript();

        // The Pair column should declare Tuple(Nullable(Int32), String). A bug
        // would emit Tuple(Int32, String) — dropping the Nullable wrapper.
        Assert.Contains("Tuple(Nullable(Int32), String)", script);
        Assert.DoesNotContain("Tuple(Int32, String)", script);
    }

    [Fact]
    public void ValueTuple_WithNullableSecondElement_EmitsNullableInDdl()
    {
        // The unwrap bug is positional — first-element vs second-element matters
        // only if the iteration is broken. Both should preserve their Nullable.
        using var ctx = new NullableTupleShapeContextSecond();
        var script = ctx.Database.GenerateCreateScript();

        Assert.Contains("Tuple(String, Nullable(Int32))", script);
        Assert.DoesNotContain("Tuple(String, Int32)", script);
    }

    private sealed class TupleRowFirst
    {
        public uint Id { get; set; }
        public (int? Score, string Name) Pair { get; set; }
    }

    private sealed class NullableTupleShapeContext : DbContext
    {
        public DbSet<TupleRowFirst> Rows => Set<TupleRowFirst>();

        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        {
            optionsBuilder.UseClickHouse("Host=localhost;Port=8123;Username=default;Database=default");
        }

        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<TupleRowFirst>(e =>
            {
                e.ToTable("NullableTupleShape_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }

    private sealed class TupleRowSecond
    {
        public uint Id { get; set; }
        public (string Name, int? Score) Pair { get; set; }
    }

    private sealed class NullableTupleShapeContextSecond : DbContext
    {
        public DbSet<TupleRowSecond> Rows => Set<TupleRowSecond>();

        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        {
            optionsBuilder.UseClickHouse("Host=localhost;Port=8123;Username=default;Database=default");
        }

        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<TupleRowSecond>(e =>
            {
                e.ToTable("NullableTupleShape_RowsSecond");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
            });
    }
}
