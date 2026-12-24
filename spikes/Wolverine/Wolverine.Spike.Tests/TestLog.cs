using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Wolverine;

namespace WolverineSpike;

/// <summary>Collects log lines so a failing spike test carries its own diagnosis in the failure message.</summary>
public sealed class TestLog : ILoggerProvider
{
    public ConcurrentQueue<string> Lines { get; } = new();

    public ILogger CreateLogger(string categoryName) => new L(this, categoryName);

    public void Dispose()
    {
    }

    public string Dump(int max = 60) => string.Join("\n", Lines.TakeLast(max));

    /// <summary>Writes all collected lines to the diagnostics folder (SPIKE_LOG_DIR) and returns a short pointer.</summary>
    public string Flush([System.Runtime.CompilerServices.CallerMemberName] string name = "")
    {
        var dir = Environment.GetEnvironmentVariable("SPIKE_LOG_DIR") ?? "/private/tmp/claude-501/s/566877460455/scratchpad/spike-logs";
        Directory.CreateDirectory(dir);
        var path = Path.Combine(dir, name + ".log");
        File.WriteAllText(path, string.Join("\n", Lines));
        return path;
    }

    private sealed class L(TestLog owner, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel)) return;
            var text = $"[{logLevel}] {category.Split('.').Last()}: {formatter(state, exception)}";
            if (exception != null) text += $" | {exception.GetType().Name}: {exception.Message}";
            owner.Lines.Enqueue(text);
        }
    }
}

public static class WolverineLogging
{
    public static void Capture(this WolverineOptions opts, TestLog log) =>
        opts.Services.AddLogging(b => b.ClearProviders().AddProvider(log).SetMinimumLevel(LogLevel.Information));
}
