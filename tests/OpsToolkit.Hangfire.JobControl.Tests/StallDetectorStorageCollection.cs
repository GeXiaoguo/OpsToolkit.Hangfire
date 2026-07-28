using Xunit;

namespace OpsToolkit.Hangfire.JobControl.Tests;

// Both suites exercise the same storage-wide detector lease. Running either suite alongside another
// PostgreSQL-backed collection can make Hangfire.PostgreSql abort its serializable lease transaction.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class StallDetectorStorageCollection
{
    public const string Name = "Stall detector storage";
}
