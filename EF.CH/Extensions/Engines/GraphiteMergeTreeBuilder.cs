using System.Linq.Expressions;
using EF.CH.Metadata;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace EF.CH.Extensions.Engines;

/// <summary>
/// A builder that provides fluent chaining for configuring GraphiteMergeTree-specific options.
/// </summary>
/// <remarks>
/// Returned by <see cref="ClickHouseEntityTypeBuilderExtensions.UseGraphiteMergeTree{TEntity}(EntityTypeBuilder{TEntity}, Expression{Func{TEntity, object}})"/>.
/// The rollup-config section name is required — ClickHouse looks up the named section in its
/// <c>&lt;graphite_rollup&gt;</c> server-side config to drive bucketed aggregation during merges.
/// Replication, cluster, table-group, and primary-key knobs are inherited from
/// <see cref="MergeTreeFamilyBuilder{TBuilder, TEntity}"/>.
/// </remarks>
/// <typeparam name="TEntity">The entity type being configured.</typeparam>
public sealed class GraphiteMergeTreeBuilder<TEntity>
    : MergeTreeFamilyBuilder<GraphiteMergeTreeBuilder<TEntity>, TEntity>
    where TEntity : class
{
    internal GraphiteMergeTreeBuilder(EntityTypeBuilder<TEntity> builder) : base(builder)
    {
    }

    /// <summary>
    /// Configures the <c>&lt;graphite_rollup&gt;</c> config section that drives rollup aggregation.
    /// </summary>
    /// <remarks>
    /// The named section must exist in the ClickHouse server's <c>config.xml</c> or a
    /// <c>config.d/*.xml</c> file at table-creation time — ClickHouse rejects the
    /// <c>CREATE TABLE</c> otherwise. This builder only references the section by name; it
    /// does not generate or validate the XML.
    /// </remarks>
    /// <param name="sectionName">Name of the <c>&lt;graphite_rollup&gt;</c> config section.</param>
    public GraphiteMergeTreeBuilder<TEntity> WithRollupConfig(string sectionName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);
        Builder.HasAnnotation(ClickHouseAnnotationNames.GraphiteConfigSection, sectionName);
        return this;
    }
}
