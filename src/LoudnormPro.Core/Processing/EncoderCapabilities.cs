using LoudnormPro.Core.Platform;

namespace LoudnormPro.Core.Processing;

/// <summary>Welche HEVC-Encoder sind auf diesem System nutzbar?</summary>
public sealed record EncoderCapabilities
{
    public bool Nvenc { get; init; }
    public bool Amf { get; init; }
    public bool Vaapi { get; init; }
    public bool VideoToolbox { get; init; }
    public bool AvcAmf { get; init; }
    public bool AvcNvenc { get; init; }
    public bool X264 { get; init; }
    public bool Vp9 { get; init; }
    public bool Av1Nvenc { get; init; }
    public bool Av1Amf { get; init; }
    public string? Av1VaapiDevice { get; init; }
    public bool Av1 { get; init; }
    public bool X265 { get; init; }
    public string? VaapiDevice { get; init; }
    public string GpuVendor { get; init; } = string.Empty;
    public string FfmpegVersion { get; init; } = string.Empty;

    public static readonly EncoderCapabilities None = new();

    public IEnumerable<string> AvailableModes()
    {
        yield return VideoModes.Copy;
        if (AvcNvenc) yield return VideoModes.AvcNvenc;
        if (AvcAmf) yield return VideoModes.AvcAmf;
        if (X264) yield return VideoModes.X264;
        if (Nvenc) yield return VideoModes.Nvenc;
        if (Amf) yield return VideoModes.Amf;
        if (Vaapi) yield return VideoModes.Vaapi;
        if (VideoToolbox) yield return VideoModes.VideoToolbox;
        if (X265) yield return VideoModes.X265;
        if (Vp9) yield return VideoModes.Vp9;
        if (Av1Nvenc) yield return VideoModes.Av1Nvenc;
        if (Av1Amf) yield return VideoModes.Av1Amf;
        if (Av1VaapiDevice != null) yield return VideoModes.Av1Vaapi;
        if (Av1) yield return VideoModes.Av1;
    }

    public bool Supports(string mode) => AvailableModes().Contains(mode);
}

public static class EncoderDetector
{
    public static async Task<EncoderCapabilities> DetectAsync(string? ffmpegPath, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(ffmpegPath))
            return EncoderCapabilities.None;

        string encoders = string.Empty, version = string.Empty;
        try
        {
            var r = await ProcessRunner.RunAsync(ffmpegPath, new[] { "-hide_banner", "-encoders" }, TimeSpan.FromSeconds(10), ct);
            encoders = (r.StdOut + "\n" + r.StdErr).ToLowerInvariant();
            var v = await ProcessRunner.RunAsync(ffmpegPath, new[] { "-version" }, TimeSpan.FromSeconds(10), ct);
            version = ParseVersion(v.StdOut);
        }
        catch (OperationCanceledException) { throw; }
        catch
        {
            return EncoderCapabilities.None;
        }

        var encoderNames = encoders.Split('\n').Select(line => line.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries))
            .Where(parts => parts.Length >= 2 && parts[0].Length == 6)
            .Select(parts => parts[1]).ToHashSet(StringComparer.Ordinal);
        bool Has(string name) => encoderNames.Contains(name);

        var vendor = OperatingSystem.IsWindows() ? await DetectWindowsGpuVendorAsync(ct) : string.Empty;
        var caps = new EncoderCapabilities
        {
            X264 = Has("libx264"),
            X265 = Has("libx265"),
            Vp9 = Has("libvpx-vp9"),
            Av1 = Has("libsvtav1"),
            FfmpegVersion = version,
            GpuVendor = vendor,
        };

        bool windows = OperatingSystem.IsWindows();
        bool linux = OperatingSystem.IsLinux();
        var av1Nvenc = (windows || linux) && Has("av1_nvenc")
            ? ProbeEncoderAsync(ffmpegPath, VideoModes.Av1Nvenc, caps with { Av1Nvenc = true }, ct) : Task.FromResult(false);
        var av1Amf = windows && Has("av1_amf")
            ? ProbeEncoderAsync(ffmpegPath, VideoModes.Av1Amf, caps with { Av1Amf = true }, ct) : Task.FromResult(false);
        var av1Vaapi = linux && Has("av1_vaapi")
            ? FindAv1VaapiDeviceAsync(ffmpegPath, caps, ct) : Task.FromResult<string?>(null);
        var avcAmf = windows && Has("h264_amf")
            ? ProbeEncoderAsync(ffmpegPath, VideoModes.AvcAmf, caps with { AvcAmf = true }, ct) : Task.FromResult(false);
        var hevcAmf = windows && Has("hevc_amf")
            ? ProbeEncoderAsync(ffmpegPath, VideoModes.Amf, caps with { Amf = true }, ct) : Task.FromResult(false);
        await Task.WhenAll(av1Nvenc, av1Amf, av1Vaapi, avcAmf, hevcAmf).ConfigureAwait(false);
        caps = caps with { Av1Nvenc = await av1Nvenc, Av1Amf = await av1Amf, Av1VaapiDevice = await av1Vaapi, AvcAmf = await avcAmf };

        if (windows)
        {
            return caps with
            {
                AvcNvenc = Has("h264_nvenc") && vendor == "nvidia",
                Nvenc = Has("hevc_nvenc") && vendor == "nvidia",
                Amf = await hevcAmf,
            };
        }

        if (OperatingSystem.IsMacOS())
        {
            return caps with { VideoToolbox = Has("hevc_videotoolbox"), GpuVendor = "apple" };
        }

        var vaapiDevice = FindVaapiDevice();
        return caps with
        {
            AvcNvenc = Has("h264_nvenc") && HasNvidiaRuntimeLinux(),
            Nvenc = Has("hevc_nvenc") && HasNvidiaRuntimeLinux(),
            Vaapi = Has("hevc_vaapi") && vaapiDevice != null,
            VaapiDevice = vaapiDevice,
            GpuVendor = HasNvidiaRuntimeLinux() ? "nvidia" : vaapiDevice != null ? "vaapi" : string.Empty,
        };
    }

    public static string ParseVersion(string versionOutput)
    {
        var first = versionOutput.Split('\n').FirstOrDefault()?.Trim() ?? string.Empty;
        // "ffmpeg version 7.1-full_build-www.gyan.dev Copyright ..."
        const string marker = "ffmpeg version ";
        if (first.StartsWith(marker, StringComparison.OrdinalIgnoreCase))
        {
            var rest = first[marker.Length..];
            var space = rest.IndexOf(' ');
            return space > 0 ? rest[..space] : rest;
        }
        return first;
    }

    private static async Task<string> DetectWindowsGpuVendorAsync(CancellationToken ct)
    {
        try
        {
            var r = await ProcessRunner.RunAsync("powershell",
                new[] { "-NoProfile", "-NonInteractive", "-Command", "(Get-CimInstance Win32_VideoController | Select-Object -ExpandProperty Name) -join \"`n\"" },
                TimeSpan.FromSeconds(10), ct);
            var info = (r.StdOut + "\n" + r.StdErr).ToLowerInvariant();
            if (info.Contains("nvidia")) return "nvidia";
            if (info.Contains("amd") || info.Contains("radeon") || info.Contains("advanced micro devices")) return "amd";
            if (info.Contains("intel")) return "intel";
        }
        catch (OperationCanceledException) { throw; }
        catch
        {
            // PowerShell nicht verfuegbar
        }
        return string.Empty;
    }

    private static bool HasNvidiaRuntimeLinux() =>
        File.Exists("/dev/nvidia0") || File.Exists("/dev/nvidiactl") || File.Exists("/proc/driver/nvidia/version");

    private static async Task<bool> ProbeEncoderAsync(string ffmpeg, string mode, EncoderCapabilities caps, CancellationToken ct)
    {
        try
        {
            var plan = VideoPlanBuilder.Build(mode, VideoModes.DefaultPreset, false, 21, 8, caps);
            var args = new List<string> { "-hide_banner", "-nostdin", "-v", "error", "-xerror",
                "-f", "lavfi", "-i", "color=s=640x480:r=30", "-frames:v", "3" };
            args.AddRange(plan.Args);
            args.AddRange(new[] { "-f", "null", "-" });
            var result = await ProcessRunner.RunAsync(ffmpeg, args, TimeSpan.FromSeconds(8), ct).ConfigureAwait(false);
            return result.ExitCode == 0;
        }
        catch (OperationCanceledException) { throw; }
        catch { return false; }
    }

    private static async Task<string?> FindAv1VaapiDeviceAsync(string ffmpeg, EncoderCapabilities caps, CancellationToken ct)
    {
        foreach (var device in VaapiDevices())
            if (await ProbeEncoderAsync(ffmpeg, VideoModes.Av1Vaapi, caps with { Av1VaapiDevice = device }, ct).ConfigureAwait(false))
                return device;
        return null;
    }

    private static string? FindVaapiDevice() => VaapiDevices().FirstOrDefault();

    private static string[] VaapiDevices()
    {
        const string dri = "/dev/dri";
        try
        {
            if (!Directory.Exists(dri)) return [];
            var preferred = Path.Combine(dri, "renderD128");
            return Directory.GetFiles(dri, "renderD*").OrderBy(x => x != preferred).ThenBy(x => x, StringComparer.Ordinal).ToArray();
        }
        catch
        {
            return [];
        }
    }
}
