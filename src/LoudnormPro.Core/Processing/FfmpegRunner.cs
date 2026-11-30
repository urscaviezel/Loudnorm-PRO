using System.Diagnostics;
using System.Globalization;
using LoudnormPro.Core.Platform;

namespace LoudnormPro.Core.Processing;

public sealed record FfmpegRunResult(int ExitCode, string StdErr, bool Cancelled, bool PrivateDataWarning)
{
    public string FirstErrors { get; init; } = string.Empty;
    public string PrivateDataDetails { get; init; } = string.Empty;
    public bool Stalled { get; init; }

    public string FailureDetails => FirstErrors.Length > 0
        ? $"FFmpeg (exit {ExitCode}): {FirstErrors}"
        : string.Join(" | ", StdErr.Split('\n', StringSplitOptions.RemoveEmptyEntries).TakeLast(12).Select(line => line.Trim()));
}

/// <summary>
/// Fuehrt ffmpeg aus und meldet den Fortschritt.
/// v2: Fortschritt ueber "-progress pipe:1" statt Temp-Datei (plattformunabhaengig).
/// </summary>
public static class FfmpegRunner
{
    private const int MaxStdErrLines = 600;
    private const int MaxErrorLines = 12;
    private static readonly System.Text.RegularExpressions.Regex LevelPrefix =
        new(@"^(?<context>\[[^\]]+ @ [^\]]+\] )?\[(?<level>trace|debug|verbose|info|warning|error|fatal|panic)\] ");

    public static async Task<FfmpegRunResult> RunAsync(
        string ffmpegPath,
        IReadOnlyList<string> args,
        double durationSeconds,
        Action<int>? onPercent,
        CancellationToken ct,
        TimeSpan? inactivityTimeout = null)
    {
        var fullArgs = new List<string> { "-hide_banner", "-nostats", "-progress", "pipe:1" };
        fullArgs.AddRange(args);

        using var proc = new Process { StartInfo = ProcessRunner.CreateStartInfo(ffmpegPath, fullArgs), EnableRaisingEvents = true };
        var stderr = new Queue<string>();
        var firstErrors = new List<string>();
        var privateDataWarnings = new List<string>();
        using var watchdog = inactivityTimeout.HasValue ? CancellationTokenSource.CreateLinkedTokenSource(ct) : null;
        var lastTimestamp = double.NegativeInfinity;
        var lastPct = -1;

        proc.ErrorDataReceived += (_, e) =>
        {
            if (e.Data == null) return;
            lock (stderr)
            {
                var prefix = LevelPrefix.Match(e.Data);
                var line = prefix.Success ? prefix.Groups["context"].Value + e.Data[prefix.Length..] : e.Data;
                if (line.Contains("may not be recognized upon reading", StringComparison.OrdinalIgnoreCase))
                    privateDataWarnings.Add(line.Trim());
                if (firstErrors.Count < MaxErrorLines && prefix.Groups["level"].Value is "error" or "fatal" or "panic")
                    firstErrors.Add(line.Trim());
                stderr.Enqueue(line);
                while (stderr.Count > MaxStdErrLines) stderr.Dequeue();
            }
        };
        proc.OutputDataReceived += (_, e) =>
        {
            var line = e.Data;
            if (line == null) return;
            // out_time_us (neu) bzw. out_time_ms (alt, ebenfalls Mikrosekunden)
            if (!line.StartsWith("out_time_us=", StringComparison.Ordinal) && !line.StartsWith("out_time_ms=", StringComparison.Ordinal))
                return;
            if (!double.TryParse(line.AsSpan(line.IndexOf('=') + 1), NumberStyles.Float, CultureInfo.InvariantCulture, out var us))
                return;
            if (us > lastTimestamp)
            {
                lastTimestamp = us;
                if (watchdog != null) watchdog.CancelAfter(inactivityTimeout!.Value);
            }
            if (durationSeconds <= 0) return;
            var pct = (int)Math.Clamp(us / 1_000_000.0 / durationSeconds * 100.0, 0, 100);
            if (pct > lastPct)
            {
                lastPct = pct;
                onPercent?.Invoke(pct);
            }
        };

        if (watchdog != null) watchdog.CancelAfter(inactivityTimeout!.Value);
        proc.Start();
        proc.BeginErrorReadLine();
        proc.BeginOutputReadLine();

        var cancelled = false;
        var stalled = false;
        try
        {
            await proc.WaitForExitAsync(watchdog?.Token ?? ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            cancelled = ct.IsCancellationRequested;
            stalled = !cancelled;
            ProcessRunner.TryKill(proc);
            try { await proc.WaitForExitAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false); }
            catch { /* ignoriert */ }
        }

        // Restliche Ausgabe einsammeln
        try { proc.WaitForExit(2000); } catch { /* ignoriert */ }

        int exit;
        try { exit = proc.ExitCode; } catch { exit = -1; }
        lock (stderr)
            return new FfmpegRunResult(exit, string.Join(Environment.NewLine, stderr), cancelled, privateDataWarnings.Count > 0)
            {
                FirstErrors = string.Join(" | ", firstErrors),
                PrivateDataDetails = string.Join(" | ", privateDataWarnings),
                Stalled = stalled,
            };
    }
}
