namespace OpsToolkit.Hangfire.JobControl;

/// <summary>
/// Names of the job parameters this library stamps on background jobs — the cross-plane storage
/// contract between the endpoints that write them and the server plane that reads them back.
/// </summary>
public static class JobControlJobParameters
{
    /// <summary>
    /// Stamped on every background job the invoke endpoint creates, carrying the recurring job id it
    /// was invoked from. Deliberately <b>not</b> <c>RecurringJobId</c> (Hangfire's own trigger stamp):
    /// <see cref="DisabledRecurringJobFilter"/> skips on that one, and a manual invoke must run even
    /// when the job is disabled — the intended force-run. Lives here rather than with the endpoint
    /// that writes it because <see cref="AuditStore.TryGetRecurringJobId"/> reads it back to correlate
    /// manually invoked runs with their recurring definition. Value is JSON-encoded in storage
    /// (Hangfire serializes <c>CreateContext.Parameters</c> values), like <c>RecurringJobId</c> itself
    /// — see <see cref="AuditStore.TryGetRecurringJobId"/>'s remarks.
    /// </summary>
    public const string ManualInvokeOf = "JobControl.ManualInvokeOf";
}
