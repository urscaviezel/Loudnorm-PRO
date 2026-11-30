using System.Globalization;
using System.Text.Json;
using LoudnormPro.Core.Platform;

namespace LoudnormPro.Core.Media;

/// <summary>Liest Dauer und Audiospuren per ffprobe.</summary>
public sealed class MediaProbe
{
    private readonly string _ffprobePath;

    public MediaProbe(string ffprobePath) => _ffprobePath = ffprobePath;

    public async Task<MediaInfo> ProbeAsync(string file, CancellationToken ct = default)
    {
        var args = new[]
        {
            "-v", "error",
            "-show_entries",
            "format=duration:stream=index,codec_type,width,height,sample_aspect_ratio,codec_name,channels,channel_layout,sample_rate:stream_side_data=rotation,side_data_type,type,inverted:stream_tags=language,title,stereo_mode:stream_disposition=default,forced,attached_pic",
            "-of", "json",
            file,
        };
        var result = await ProcessRunner.RunAsync(_ffprobePath, args, TimeSpan.FromSeconds(60), ct).ConfigureAwait(false);
        return Parse(result.StdOut) with { FileName = Path.GetFileNameWithoutExtension(file) };
    }

    /// <summary>Parst die JSON-Ausgabe von ffprobe (oeffentlich fuer Tests).</summary>
    public static MediaInfo Parse(string json)
    {
        double duration = 1.0;
        var streams = new List<AudioStreamInfo>();
        var subtitleCodecs = new List<string>();
        int width = 0, height = 0;
        double aspect = 1;
        string stereo = "";
        bool rotated = false;
        var canCopyToWebm = true;
        var hasCoverArt = false;
        var incompatibleWebmAuxiliary = false;
        if (string.IsNullOrWhiteSpace(json))
            return new MediaInfo(duration, streams);

        try
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            if (root.TryGetProperty("format", out var format) &&
                format.TryGetProperty("duration", out var d) &&
                double.TryParse(GetString(d), NumberStyles.Float, CultureInfo.InvariantCulture, out var dur) &&
                dur > 0)
            {
                duration = dur;
            }

            if (root.TryGetProperty("streams", out var arr) && arr.ValueKind == JsonValueKind.Array)
            {
                var pos = 0;
                foreach (var s in arr.EnumerateArray())
                {
                    var type = s.TryGetProperty("codec_type", out var ctp) ? GetString(ctp) : "audio";
                    if (!string.Equals(type, "audio", StringComparison.OrdinalIgnoreCase))
                    {
                        var codec = s.TryGetProperty("codec_name", out var name) ? GetString(name) : "";
                        if (type == "subtitle") subtitleCodecs.Add(codec);
                        if (type == "video" && s.TryGetProperty("disposition", out var videoDisposition) &&
                            videoDisposition.TryGetProperty("attached_pic", out var attachedPic) && attachedPic.GetInt32() == 1)
                        {
                            hasCoverArt = true;
                            continue;
                        }
                        if (type == "video" && width == 0 && s.TryGetProperty("width", out var w) && s.TryGetProperty("height", out var h))
                        {
                            width = w.GetInt32();
                            height = h.GetInt32();
                            if (s.TryGetProperty("sample_aspect_ratio", out var sar))
                            {
                                var pair = GetString(sar).Split(':');
                                if (pair.Length == 2 && int.TryParse(pair[0], out int x) && int.TryParse(pair[1], out int y) && x > 0 && y > 0)
                                    aspect = (double)x / y;
                            }
                            if (s.TryGetProperty("side_data_list", out var sideList))
                                rotated = sideList.EnumerateArray().Any(side => side.TryGetProperty("rotation", out var angle) && angle.GetInt32() % 360 != 0);
                            if (s.TryGetProperty("side_data_list", out var sides) && sides.EnumerateArray().Any(side =>
                                side.TryGetProperty("rotation", out var rot) && Math.Abs(rot.GetInt32() % 180) == 90))
                            {
                                (width, height) = (height, width);
                                aspect = 1 / aspect;
                            }
                            if (s.TryGetProperty("tags", out var vt)) stereo = GetTag(vt, "stereo_mode");
                            if (stereo.Length == 0 && sides.ValueKind == JsonValueKind.Array)
                            {
                                foreach (var side in sides.EnumerateArray())
                                {
                                    if (GetTag(side, "side_data_type") != "Stereo 3D") continue;
                                    bool inverted = GetTag(side, "inverted") == "1";
                                    stereo = GetTag(side, "type") switch
                                    {
                                        "side by side" => inverted ? "right_left" : "left_right",
                                        "top and bottom" => inverted ? "bottom_top" : "top_bottom",
                                        _ => "unsupported",
                                    };
                                    break;
                                }
                            }
                        }
                        incompatibleWebmAuxiliary |= type is not ("video" or "subtitle");
                        canCopyToWebm &= type switch
                        {
                            "video" => codec is "vp8" or "vp9" or "av1",
                            "subtitle" => true, // Checked separately when subtitles are included.
                            _ => false,
                        };
                        continue;
                    }

                    var tags = s.TryGetProperty("tags", out var t) ? t : default;
                    var disp = s.TryGetProperty("disposition", out var dp) ? dp : default;

                    streams.Add(new AudioStreamInfo
                    {
                        Position = pos++,
                        StreamIndex = s.TryGetProperty("index", out var idx) && idx.TryGetInt32(out var i) ? i : -1,
                        Language = GetTag(tags, "language"),
                        Title = GetTag(tags, "title"),
                        IsDefault = GetFlag(disp, "default"),
                        IsForced = GetFlag(disp, "forced"),
                        Codec = s.TryGetProperty("codec_name", out var cn) ? GetString(cn) : string.Empty,
                        Channels = s.TryGetProperty("channels", out var ch) && ch.TryGetInt32(out var c) ? c : null,
                        ChannelLayout = s.TryGetProperty("channel_layout", out var cl) ? GetString(cl) : string.Empty,
                        SampleRate = s.TryGetProperty("sample_rate", out var sr) ? GetString(sr) : string.Empty,
                    });
                }
            }
        }
        catch (JsonException)
        {
            // unvollstaendige Ausgabe -> leere Info
        }

        return new MediaInfo(duration, streams) { SubtitleCodecs = subtitleCodecs, CanCopyOtherStreamsToWebm = canCopyToWebm, HasCoverArt = hasCoverArt, HasWebmIncompatibleAuxiliaryStreams = incompatibleWebmAuxiliary, Width = width, Height = height, PixelAspect = aspect, RotatedVideo = rotated, StereoTag = stereo };
    }

    private static string GetString(JsonElement e) => e.ValueKind switch
    {
        JsonValueKind.String => e.GetString() ?? string.Empty,
        JsonValueKind.Number => e.GetRawText(),
        _ => string.Empty,
    };

    private static string GetTag(JsonElement tags, string name)
    {
        if (tags.ValueKind != JsonValueKind.Object) return string.Empty;
        foreach (var p in tags.EnumerateObject())
        {
            if (string.Equals(p.Name, name, StringComparison.OrdinalIgnoreCase))
                return GetString(p.Value).Trim();
        }
        return string.Empty;
    }

    private static bool GetFlag(JsonElement disp, string name)
    {
        if (disp.ValueKind != JsonValueKind.Object || !disp.TryGetProperty(name, out var v)) return false;
        return v.ValueKind == JsonValueKind.Number && v.TryGetInt32(out var i) && i != 0;
    }
}
