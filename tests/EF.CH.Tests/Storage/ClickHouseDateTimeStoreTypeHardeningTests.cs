using EF.CH.Extensions;
using Microsoft.EntityFrameworkCore;
using Xunit;

namespace EF.CH.Tests.Storage;

/// <summary>
/// Hardening: pin that <c>HasColumnType(literal)</c> emits *exactly* the literal the
/// user wrote, not a silently-upsized variant. F13b's investigation surfaced that
/// <c>HasColumnType("DateTime")</c> emitted <c>DateTime64(3)</c> — different range
/// (1900–2299 vs 1970–2106), different storage size (8 vs 4 bytes), different
/// fractional-second handling. Users picking the 32-bit form are doing so
/// deliberately; the provider must respect that choice.
/// </summary>
public sealed class ClickHouseDateTimeStoreTypeHardeningTests
{
    [Fact]
    public void HasColumnType_DateTime_EmitsDateTime32_NotDateTime64()
    {
        // User-facing claim: HasColumnType("DateTime") should result in CREATE TABLE
        // with the exact "DateTime" type (32-bit, 1970-2106, second precision).
        // Before the fix, this silently routed to the default DateTime mapping which
        // emits "DateTime64(3)".
        using var ctx = new DateTimeShapeContext();
        var script = ctx.Database.GenerateCreateScript();

        // Match the column declaration with the trailing punctuation/whitespace that
        // EF Core's CREATE TABLE emitter produces — could be `,`, `)`, or whitespace
        // depending on column position. Crucially: no `64(` suffix.
        Assert.Matches(@"""At""\s+DateTime[\s,)]", script);
        Assert.DoesNotContain("\"At\" DateTime64", script);
        Assert.DoesNotContain("\"At\" DateTime(", script); // no spurious empty parens
    }

    [Fact]
    public void HasColumnType_DateTime64_PrecisionExplicit_StillWorks()
    {
        // Companion: the precision-bearing form must continue to emit DateTime64(N).
        using var ctx = new DateTime64ShapeContext();
        var script = ctx.Database.GenerateCreateScript();

        Assert.Contains("\"At\" DateTime64(3)", script);
    }

    private sealed class DateTimeRow
    {
        public uint Id { get; set; }
        public DateTime At { get; set; }
    }

    private sealed class DateTimeShapeContext : DbContext
    {
        public DbSet<DateTimeRow> Rows => Set<DateTimeRow>();

        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        {
            optionsBuilder.UseClickHouse("Host=localhost;Port=8123;Username=default;Database=default");
        }

        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DateTimeRow>(e =>
            {
                e.ToTable("DateTimeShape_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.At).HasColumnType("DateTime");
            });
    }

    private sealed class DateTime64ShapeContext : DbContext
    {
        public DbSet<DateTimeRow> Rows => Set<DateTimeRow>();

        protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
        {
            optionsBuilder.UseClickHouse("Host=localhost;Port=8123;Username=default;Database=default");
        }

        protected override void OnModelCreating(ModelBuilder mb) =>
            mb.Entity<DateTimeRow>(e =>
            {
                e.ToTable("DateTime64Shape_Rows");
                e.HasKey(x => x.Id);
                e.UseMergeTree(x => x.Id);
                e.Property(x => x.At).HasColumnType("DateTime64(3)");
            });
    }
}
