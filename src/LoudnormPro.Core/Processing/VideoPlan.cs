namespace LoudnormPro.Core.Processing;

/// <summary>Video-Modi. Die String-Werte sind kompatibel zu v1 (Einstellungsdatei).</summary>
public static class VideoModes
{
    public const string Copy = "COPY";
    public const string Nvenc = "HEVC NVENC";
    public const string Amf = "HEVC AMF";
    public const string Vaapi = "HEVC VAAPI";
    public const string VideoToolbox = "HEVC VideoToolbox";
    public const string AvcAmf = "H.264 AMF";
    public const string AvcNvenc = "H.264 NVENC";
    public const string X264 = "H.264 x264 (CPU)";
    public const string Vp9 = "VP9 (CPU)";
    public const string Av1Nvenc = "AV1 NVENC";
    public const string Av1Amf = "AV1 AMF";
    public const string Av1Vaapi = "AV1 VAAPI";
    public const string Av1 = "AV1 (CPU)";
    public const string X265 = "HEVC x265 (CPU)";

    public static readonly string[] Presets = { "P7", "P6", "P5", "P4", "P3", "P2", "P1" };
    public const string DefaultPreset = "P4";
    public const string CqQuality = "CQ 19 (quality)"; // legacy settings
    public static readonly string[] Bitrates = { "4", "6", "8", "12", "20", "30", "50" };
    public static string NormalizePreset(string? preset)
    {
        var key = preset?.Trim().Split(' ')[0].ToUpperInvariant();
        return key != null && Presets.Contains(key) ? key : DefaultPreset;
    }

    public static string AmfPreset(string preset) => NormalizePreset(preset) switch
    {
        "P7" or "P6" => "quality",
        "P5" => "balanced",
        _ => "speed",
    };

    public static bool SupportsQp(string? mode) => mode is Nvenc or AvcNvenc or Amf or Vaapi or Av1Nvenc or Av1Amf or AvcAmf;
    public static bool IsVp9OrAv1(string? mode) => mode is Vp9 or Av1 or Av1Nvenc or Av1Amf or Av1Vaapi;
    public static bool SupportsContainer(string? mode, string format) => format switch
    {
        ".webm" => mode == Copy || IsVp9OrAv1(mode),
        ".mkv" or ".mp4" => true,
        _ => !IsVp9OrAv1(mode),
    };
    public static bool IsHardware(string mode) => mode is Nvenc or AvcNvenc or Amf or Vaapi or VideoToolbox or Av1Nvenc or Av1Amf or Av1Vaapi or AvcAmf;
    public static bool UsesVaapi(string mode) => mode is Vaapi or Av1Vaapi;
    public static bool UsesAmf(string? mode) => mode is Amf or Av1Amf or AvcAmf;
}

/// <summary>Fertig aufgeloeste Video-Einstellungen fuer einen Durchlauf.</summary>
public sealed record VideoPlan(
    string Mode,
    string ShortName,
    IReadOnlyList<string> Args,
    string Tag,
    string PresetLabel,
    string QualityLabel,
    string? FallbackNotice)
{
    public bool IsHevc => Mode is VideoModes.Nvenc or VideoModes.Amf or VideoModes.Vaapi or VideoModes.X265 or VideoModes.VideoToolbox;
    public bool IsReencode => Mode != VideoModes.Copy;
}

public static class VideoPlanBuilder
{
    public static VideoPlan Build(string requestedMode, string preset, bool useQp, int qp, decimal mbps, EncoderCapabilities caps)
    {
        var inv = System.Globalization.CultureInfo.InvariantCulture;
        var rate = mbps.ToString("0.###", inv) + "M";
        var peak = (2 * mbps).ToString("0.###", inv) + "M";
        var q = qp.ToString(inv);
        var label = useQp && VideoModes.SupportsQp(requestedMode) ? $"QP {qp}" : $"{mbps} Mbit/s";
        preset = VideoModes.NormalizePreset(preset);
        switch (requestedMode)
        {
            case VideoModes.Av1Nvenc when caps.Av1Nvenc:
            case VideoModes.AvcNvenc when caps.AvcNvenc:
            case VideoModes.Nvenc when caps.Nvenc:
            {
                var avc = requestedMode == VideoModes.AvcNvenc;
                var av1 = requestedMode == VideoModes.Av1Nvenc;
                var args = new List<string> { "-c:v", av1 ? "av1_nvenc" : avc ? "h264_nvenc" : "hevc_nvenc", "-preset", preset.ToLowerInvariant() };
                args.AddRange(useQp ? new[] { "-rc", "constqp", "-qp", q }
                    : new[] { "-rc", "vbr", "-b:v", rate, "-maxrate", peak, "-bufsize", peak });
                if (av1) return new(requestedMode, "AV1 NVENC", args, "_loudnorm_av1_nvenc", preset, label, null);
                return new(requestedMode, avc ? "H.264 NVENC" : "NVENC", args, avc ? "_loudnorm_h264_nvenc" : "_loudnorm_nvenc", preset, label, null);
            }
            case VideoModes.AvcAmf when caps.AvcAmf:
            case VideoModes.Av1Amf when caps.Av1Amf:
            case VideoModes.Amf when caps.Amf:
            {
                var av1 = requestedMode == VideoModes.Av1Amf;
                var avc = requestedMode == VideoModes.AvcAmf;
                var args = new List<string> { "-c:v", av1 ? "av1_amf" : avc ? "h264_amf" : "hevc_amf", "-quality", VideoModes.AmfPreset(preset) };
                args.AddRange(useQp ? new[] { "-rc", "cqp", "-qp_i", q, "-qp_p", q }
                    : new[] { "-rc", "vbr_peak", "-b:v", rate, "-maxrate", peak });
                if (av1) return new(requestedMode, "AV1 AMF", args, "_loudnorm_av1_amf", VideoModes.AmfPreset(preset), label, null);
                if (avc) return new(requestedMode, "H.264 AMF", args, "_loudnorm_h264_amf", VideoModes.AmfPreset(preset), label, null);
                return new(VideoModes.Amf, "AMF", args, "_loudnorm_amf", VideoModes.AmfPreset(preset), label, null);
            }
            case VideoModes.Vaapi when caps.Vaapi && caps.VaapiDevice != null:
            {
                var args = new List<string> { "-vaapi_device", caps.VaapiDevice, "-filter:v:0", "format=nv12,hwupload",
                    "-c:v:0", "hevc_vaapi", "-profile:v:0", "main", "-bf:v:0", "0" };
                args.AddRange(useQp ? new[] { "-rc_mode:v:0", "CQP", "-qp:v:0", q }
                    : new[] { "-rc_mode:v:0", "VBR", "-b:v:0", rate, "-maxrate:v:0", peak });
                return new(VideoModes.Vaapi, "VAAPI", args, "_loudnorm_vaapi", "-", label, null);
            }
            case VideoModes.Av1Vaapi when caps.Av1VaapiDevice is { } av1Device:
                return new(requestedMode, "AV1 VAAPI",
                    new[] { "-vaapi_device", av1Device, "-filter:v:0", "format=nv12,hwupload",
                        "-c:v:0", "av1_vaapi", "-b:v:0", rate },
                    "_loudnorm_av1_vaapi", "-", label, null);
            case VideoModes.VideoToolbox when caps.VideoToolbox:
                return new(VideoModes.VideoToolbox, "VideoToolbox",
                    new[] { "-c:v", "hevc_videotoolbox", "-allow_sw", "1", "-b:v", rate },
                    "_loudnorm_vt", "-", label, null);
            case VideoModes.X264 when caps.X264:
                return new(VideoModes.X264, "x264", new[] { "-c:v:0", "libx264", "-pix_fmt:v:0", "yuv420p",
                    "-preset:v:0", "medium", "-b:v:0", rate }, "_loudnorm_x264", "medium", label, null);
            case VideoModes.Vp9 when caps.Vp9:
                return new(VideoModes.Vp9, "VP9", new[] { "-c:v:0", "libvpx-vp9", "-deadline:v:0", "good",
                    "-cpu-used:v:0", "3", "-row-mt:v:0", "1", "-b:v:0", rate }, "_loudnorm_vp9", "-", label, null);
            case VideoModes.Av1 when caps.Av1:
                return new(VideoModes.Av1, "AV1", new[] { "-c:v:0", "libsvtav1",
                    "-preset:v:0", "8", "-b:v:0", rate }, "_loudnorm_av1", "-", label, null);
            case VideoModes.X265 when caps.X265:
                return new(VideoModes.X265, "x265",
                    new[] { "-c:v:0", "libx265", "-preset:v:0", "medium", "-b:v:0", rate },
                    "_loudnorm_x265", "medium", label, null);
        }
        var notice = requestedMode != VideoModes.Copy ? requestedMode : null;
        return new(VideoModes.Copy, "COPY", new[] { "-c:v", "copy" }, "_loudnorm", "-", "-", notice);
    }
}
