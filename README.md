# OpsToolkit.Hangfire

Hangfire provides the scheduling and execution engine, together with basic operational controls. `OpsToolkit.Hangfire` adds the durable governance, runtime control, and long-running-job supervision needed for business-critical production workflows.

When jobs carry operational, financial, or customer impact, teams need more than queue visibility and manual action buttons. They need changes that survive deployments, a record of who intervened and why, and evidence that a long-running job is still making progress.

## The enterprise operations gap

| Enterprise need | Native Hangfire behavior | What OpsToolkit adds |
|---|---|---|
| Accountable intervention | Dashboard actions do not produce an operator audit trail that records who acted, why, and what happened | Records every OpsToolkit intervention with its actor, reason, and outcome |
| Durable job suspension | A recurring job deleted in the Dashboard is recreated when application code calls `RecurringJob.AddOrUpdate` again | Stores disable state that survives registration, restarts, and deployments |
| Long-running job supervision | A server heartbeat proves that a worker is alive, not that an individual job is making progress; job-level heartbeat and stall detection are not built in | Adds job heartbeat, progress reporting, stall detection, mid-flight cancellation, and cancellation acknowledgment |
| Runtime configuration | The Dashboard cannot durably override cron schedules or parameter values; code registration remains authoritative | Stores validated cron and parameter overrides, with reset and reconciliation |

The first module, `OpsToolkit.Hangfire.JobControl`, provides these controls through two embedded operator UIs. Both UIs ship with the package and require no frontend build.

## What it provides

### 1. Audit trail for operator intervention

Every operator or system intervention made through OpsToolkit creates an audit entry. Each entry records the UTC timestamp, actor, action, job, reason, outcome, and relevant details. The trail covers recurring-job controls, run controls, cancellation acknowledgments, and liveness events.

Audit entries are stored in Hangfire storage and retained up to a configurable count. No toolkit-specific table, migration, or cleanup job is required. Separate view and manage policies protect reads and mutations. Expected-state checks and per-job locks reject actions based on stale or concurrently changing job state.

![Operator audit trail showing actor, action, job, reason, and outcome](https://raw.githubusercontent.com/GeXiaoguo/OpsToolkit.Hangfire/main/docs/images/audit-trail.png)

### 2. Long-running job support

Add `[Heartbeat]` to a long-running job and call `context.Beat()` after real units of work complete. The Job Runs UI shows the latest heartbeat, percentage, and progress message. The stall detector flags executions whose progress has stopped and reports whether the detector itself is healthy.

Stall detection is flag-only by default. A job can explicitly opt in to governed retry-on-stall and set its own retry budget.

Operators can cancel queued, scheduled, or processing jobs. Mid-flight cancellation is cooperative: a running job must observe a `CancellationToken` or `IJobCancellationToken`. OpsToolkit records whether the job stopped, faulted, or completed anyway. It blocks normal requeue until the cancelled execution acknowledges that it has stopped.

![Long-running job reporting heartbeat progress in the Processing view](https://raw.githubusercontent.com/GeXiaoguo/OpsToolkit.Hangfire/main/docs/images/long-running-job-progress.png)

### 3. Persisted runtime parameter and cron overrides

Operators can change a recurring job's parameter values or cron schedule without deploying new application code. OpsToolkit stores the overrides in Hangfire storage, where they survive restarts, deployments, and recurring-job reconciliation:

```text
effective value = operator override ?? code default
```

OpsToolkit validates each override against the deployed job definition before saving it. Cron and parameter overrides can be reset independently to their code defaults and reconciled on demand. An operator can also invoke a one-off run with edited parameter values, with the option to persist those values for later scheduled runs.

![Runtime parameter override editor with deployed defaults and validation](https://raw.githubusercontent.com/GeXiaoguo/OpsToolkit.Hangfire/main/docs/images/runtime-overrides.png)

### 4. Persisted disable

An operator can disable a recurring job with a required reason. OpsToolkit stores the disabled state in Hangfire storage. It survives restarts and `RecurringJob.AddOrUpdate`, and prevents future occurrences from executing the job body.

Disabling a recurring job does not stop a run already in progress. Enabling it does not backfill occurrences skipped while it was disabled. Use the Job Runs cancellation action to stop a processing job. Manual invoke is the explicit force-run path and remains available while the recurring job is disabled.

## Install

```bash
dotnet add package OpsToolkit.Hangfire.JobControl
```

[View `OpsToolkit.Hangfire.JobControl` on NuGet.org](https://www.nuget.org/packages/OpsToolkit.Hangfire.JobControl/).

The library is split along the ASP.NET Core dependency line, mirroring
`Hangfire.Core` and `Hangfire.AspNetCore`:

- `OpsToolkit.Hangfire.JobControl` provides the HTTP API and both embedded operator UIs. It depends
  on the Core package and the ASP.NET Core shared framework. Install it in a colocated host or the
  web host in a split deployment.
- `OpsToolkit.Hangfire.JobControl.Core` provides the server plane: enforcement filters, stores,
  recurring-job registration, and stall detection. It depends on `Hangfire.Core` and
  `Microsoft.Extensions.DependencyInjection.Abstractions`, but not ASP.NET Core. Install it in a
  worker-only host to remain deployable on a runtime-only machine.

## Quick start

```csharp
var jobControl = new JobControlOptions();

builder.Services.AddHangfire(configuration => configuration
    .UsePostgreSqlStorage(/* ... */)
    .UseJobControl(jobControl));

builder.Services.AddJobControlStallDetector(jobControl); // optional: stall detection for [Heartbeat] jobs

app.MapJobControl(
    viewPolicy: "CanViewJobs",
    managePolicy: "CanManageJobs",
    apiBase: "/hangfire/api",
    options: jobControl,
    actorProvider: context =>
        context.User.FindFirst("email")?.Value ?? "unknown");
```

`UseJobControl()` installs the server-side filters that enforce recurring-job disable and record processing-job cancellation acknowledgments. `MapJobControl()` maps the recurring-job API, Job Runs API, and both UIs. `AddJobControlStallDetector()` starts the optional background process that finds `[Heartbeat]` jobs whose progress has stopped. Pass the same options to each registration so the worker and HTTP surfaces use the same settings.

Persisted schedule and parameter overrides require recurring jobs to be declared through a `RecurringJobRegistrar` instead of `RecurringJob.AddOrUpdate`:

```csharp
var registrar = new RecurringJobRegistrar();
var jobControl = new JobControlOptions { Registrar = registrar };
// ... UseJobControl(jobControl) + MapJobControl(..., options: jobControl) as above ...

registrar.Register<ReportingJobs>("nightly-report", x => x.Run(), Cron.Daily());
registrar.Apply(JobStorage.Current, jobControl);   // projects effective = override ?? code default
```

All other capabilities work without a registrar. When no registrar is configured, the override and invoke endpoints return 501 and the UI hides those controls. See [Recurring Jobs control](HangfireRecurringJobs.md) for reconciliation, rollback behavior, and rollout caveats.

`apiBase` is the shared API root. JobControl maps recurring-job endpoints under
`{apiBase}/recurring` and run endpoints under `{apiBase}/runs`. To use unrelated paths, map
`MapJobControlApi()` and `MapJobRunsApi()` directly.

> **0.3.0 routing change:** in 0.2.x, `apiBase` represented the complete recurring API path and
> `runsApiBase` configured runs separately. In 0.3.0, `apiBase` is their shared root and
> `runsApiBase` is removed from `MapJobControl()`. `DefaultApiBase` now names the shared root; use
> `DefaultRecurringApiBase` when calling a lower-level recurring mapper.

The default pages are:

- `/hangfire/job-control/recurring` - recurring-job controls and history
- `/hangfire/job-control/runs` - run monitoring, details, and actions
- `/hangfire/job-control` - redirect to the recurring-jobs page

Both authorization policies are required. The view policy protects reads and both UIs. The manage policy protects every mutation.

## Configuration

```csharp
var options = new JobControlOptions
{
    AuditMaxEntries = 10_000,
    AuditDefaultReadLimit = 200,
    RunsDefaultPageSize = 50,
};
```

`JobControlOptions` contains no HTTP types, so the same configuration can be used by worker-only
hosts. Actor extraction is configured through the `actorProvider` parameter on `MapJobControl()`,
`MapJobControlApi()`, or `MapJobRunsApi()`; it defaults to
`HttpContext.User.Identity?.Name ?? "unknown"`.

> **API change:** `JobControlOptions.ActorProvider` moved to the endpoint-mapper
> `actorProvider` parameter. Hosts that used the default actor provider require no change.

OpsToolkit keeps its state in Hangfire storage. This includes recurring-job control fields, the count-capped audit list, and per-job cancellation markers. The host application needs no toolkit-specific schema or migration.

Cancellation of a processing job is cooperative. The job must pass a `CancellationToken` to awaited work or check `IJobCancellationToken`. Otherwise, it can finish its side effects after Hangfire has moved it to Deleted. OpsToolkit records this outcome as `completed-anyway`.

### Built-in Dashboard hosting requirement

OpsToolkit can govern only the mutations that pass through its own APIs. Expected-state checks,
cancellation acknowledgments, per-job locks, required reasons, and audit records do not apply to
actions performed through Hangfire's native Dashboard.

The native Dashboard understands the `Deleted` state, but it does not understand OpsToolkit's
cancellation protocol. Its requeue action can restart a processing job before the cancelled body has
acknowledged that it stopped (OPS-003). In governed mode, map the native Dashboard as read-only. It
remains available for queues, servers, states, and history:

```csharp
app.MapHangfireDashboard("/hangfire", new DashboardOptions
{
    Authorization = new[] { new HostDashboardAuthorizationFilter() },
    IsReadOnlyFunc = _ => true,
});
```

| Mode | Native Dashboard | Guarantee |
|---|---|---|
| Governed mode (recommended) | `IsReadOnlyFunc = _ => true` | OpsToolkit is the only operator mutation surface; acknowledgment-gated requeue and audit guarantees apply |
| Compatibility mode | Writable | Native delete/requeue/recurring-job actions bypass OpsToolkit policy: they can requeue an unacknowledged cancellation, skip intervention audits and required reasons, skip the expected-state and per-job locking rules, and leave OpsToolkit workflow projections disagreeing with Hangfire's state |

Read-only Dashboard mode closes the operator UI bypass. It is not a security boundary. Application
code, another service, or a storage administrator can still call Hangfire's state APIs directly.
Every writer that shares the Hangfire storage must follow the same cancellation and requeue protocol
when the governed guarantee is required.

## Split deployments

The dashboard/API host and the Hangfire workers can run in separate processes. Enforcement filters
run in the worker process, while endpoint mapping belongs in the web host:

| Process | Package | Registration |
|---|---|---|
| Worker running `AddHangfireServer` | `OpsToolkit.Hangfire.JobControl.Core` | `UseJobControl(options)`, `AddJobControlStallDetector(options)`, and recurring-job registration |
| Web host serving the dashboard and APIs | `OpsToolkit.Hangfire.JobControl` | `AddHangfire(...)` against the shared storage and `MapJobControl(...)` with the same option values |

Declare recurring jobs in an assembly referenced by both processes. Run `registrar.Apply(...)` in
one process only—normally the worker, whose code defaults are authoritative.

The Core package has no ASP.NET Core dependency. A framework-dependent worker therefore requires
only `Microsoft.NETCore.App` and can use a runtime-only machine or the
`mcr.microsoft.com/dotnet/runtime` container image. Referencing the full
`OpsToolkit.Hangfire.JobControl` package from a worker remains supported, but also brings the
`Microsoft.AspNetCore.App` shared-framework requirement needed by its endpoints.

## Feature documentation

- [Operator audit trail](HangfireAuditTrail.md)
- [Long-running job liveness: heartbeat, progress, stall detection, and governed retry](HangfireLiveness.md)
- [Job Runs dashboard and cancellation](HangfireJobRuns.md)
- [Recurring Jobs control](HangfireRecurringJobs.md)
- [Liveness design: the two-layer model, the retry state machine, and rejected alternatives](HangfireLivenessDesign.md)

## Run the demo

```bash
cd tests/OpsToolkit.Hangfire.Host
docker compose -f docker-compose.postgres.yaml up -d
dotnet run
```

Open the built-in Hangfire dashboard or either toolkit page at the address printed by the host.

## License

MIT - see [LICENSE](LICENSE).

