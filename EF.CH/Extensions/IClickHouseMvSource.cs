namespace EF.CH.Extensions;

/// <summary>
/// Marker for the lambda parameters of
/// <c>MaterializedView&lt;T&gt;().From&lt;...&gt;().DefinedAs(...)</c>. Inherits
/// <see cref="IQueryable{T}"/> so standard LINQ continues to compose, while
/// also unlocking the ClickHouse-specific MV-only join family
/// (<c>AnyJoin</c>, <c>FullOuterJoin</c>, <c>LeftSemiJoin</c>, <c>CrossJoin</c>,
/// etc.) defined in <see cref="MaterializedViewQueryableExtensions"/>. Outside
/// an MV definition lambda there is no way to obtain an instance, so those
/// methods cannot be invoked on a runtime <c>DbSet&lt;T&gt;</c> — the type
/// system rejects it at compile time.
/// </summary>
public interface IClickHouseMvSource<out T> : IQueryable<T>
{
}
