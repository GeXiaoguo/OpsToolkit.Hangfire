using Shouldly;
using Xunit;

namespace OpsToolkit.Hangfire.JobControl.Tests;

// OPS-008 regression guard, pure — no storage. The Core assembly is what a split deployment's
// worker-only host references; if it ever gains a reference to an ASP.NET Core assembly, every such
// consumer needs the Microsoft.AspNetCore.App shared framework again and a framework-dependent
// worker on a runtime-only machine (e.g. the dotnet/runtime container image) crashes at startup.
// The csproj enforces the split at the dependency level (no FrameworkReference in Core); this test
// catches the code-level leak that would force one back — an HTTP type used in a server-plane file.
public class PackagePlaneSeparationTests
{
    [Fact]
    public void CoreAssembly_ReferencesNoAspNetCoreAssemblies_Test()
    {
        var core = typeof(StallDetector).Assembly;
        core.GetName().Name.ShouldBe("OpsToolkit.Hangfire.JobControl.Core");

        var aspNetReferences = core.GetReferencedAssemblies()
            .Where(reference => reference.Name!.StartsWith("Microsoft.AspNetCore", StringComparison.Ordinal))
            .Select(reference => reference.Name)
            .ToList();

        aspNetReferences.ShouldBeEmpty();
    }

    [Fact]
    public void EndpointsAssembly_IsWhereTheAspNetCoreDependencyLives_Test()
    {
        var endpoints = typeof(JobControlEndpoints).Assembly;
        endpoints.GetName().Name.ShouldBe("OpsToolkit.Hangfire.JobControl");

        endpoints.GetReferencedAssemblies()
            .ShouldContain(reference => reference.Name!.StartsWith("Microsoft.AspNetCore", StringComparison.Ordinal));
    }
}
