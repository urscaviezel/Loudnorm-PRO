using LoudnormPro.Core.Media;
using LoudnormPro.Core.Localization;
using System.Text.RegularExpressions;

namespace LoudnormPro.Core.Processing;

public sealed record VideoGeometry
{
    public VideoGeometry() { }

    [System.Text.Json.Serialization.JsonConstructor]
    public VideoGeometry(string mode = "off", string layout = "auto", bool rightFirst = false,
        bool copyAudio = false, bool keepAspect = true, int width = 0, int height = DefaultScaleHeight)
    {
        Mode = mode;
        Layout = layout;
        RightFirst = rightFirst;
        CopyAudio = copyAudio;
        KeepAspect = keepAspect;
        Width = width;
        Height = height;
    }

    public string Mode { get; init; } = "off";
    public string Layout { get; init; } = "auto";
    public bool RightFirst { get; init; }
    public bool CopyAudio { get; init; }
    public const int DefaultScaleWidth = 1920;
    public const int DefaultScaleHeight = 1080;
    public bool KeepAspect { get; init; } = true;
    public int Width { get; init; } // Zero keeps legacy height-only presets.
    public int Height { get; init; } = DefaultScaleHeight;
    public bool Stereo => Mode is "tb" or "tb4k" or "tag";
    public bool Active => Stereo || Mode == "scale";

    public VideoGeometry Resolve(MediaInfo source)
    {
        if (!Stereo || Layout != "auto") return this;
        var unknown = L.T("geometry.unknown");
        if (source.RotatedVideo) throw new InvalidOperationException(unknown);

        string tag = source.StereoTag.ToLowerInvariant();
        string axis = tag switch
        {
            "1" or "11" or "left_right" or "right_left" => "sbs",
            "2" or "3" or "top_bottom" or "bottom_top" => "tb",
            "" => "",
            _ => throw new InvalidOperationException(unknown),
        };
        // A plain resolution cannot distinguish a 2D frame from packed stereo.
        var name = Regex.Match(source.FileName, @"(?<![a-z0-9])(?<size>full|half|f|h)?[ _.\-]*(?<axis>sbs|tab|tb|ou)(?![a-z0-9])",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
        string packing = "";
        if (name.Success)
        {
            string namedAxis = name.Groups["axis"].Value.Equals("sbs", StringComparison.OrdinalIgnoreCase) ? "sbs" : "tb";
            if (axis.Length > 0 && axis != namedAxis) throw new InvalidOperationException(unknown);
            axis = namedAxis;
            packing = name.Groups["size"].Value.ToLowerInvariant() switch { "half" or "h" => "half", "full" or "f" => "full", _ => "" };
        }
        if (axis.Length == 0) throw new InvalidOperationException(unknown);
        if (packing.Length == 0)
        {
            double ratio = (double)source.Width / source.Height;
            // Only infer packing for conventional 16:9 eye images.
            double fullRatio = axis == "sbs" ? 32.0 / 9 : 8.0 / 9;
            packing = Math.Abs(ratio / fullRatio - 1) < .015 ? "full" :
                Math.Abs(ratio / (16.0 / 9) - 1) < .015 ? "half" : Mode == "tag" ? "unknown" : throw new InvalidOperationException(unknown);
        }
        return this with { Layout = packing + "-" + axis,
            RightFirst = tag.Length > 0 ? tag is "11" or "2" or "right_left" or "bottom_top" : RightFirst };
    }

    public (int Width, int Height, string Filter) Plan(MediaInfo source)
    {
        int w = source.Width, h = source.Height;
        if (w < 1 || h < 1) throw new InvalidOperationException("Kein Videobild gefunden.");
        if (Mode == "scale")
        {
            var aspect = w * source.PixelAspect / h;
            int height = Height;
            int width = KeepAspect ? Even(aspect * height) : Width;
            if (width < 2 || height < 2 || width % 2 != 0 || height % 2 != 0)
                throw new InvalidOperationException(L.T("geometry.invalid-size"));
            return (width, height, $"scale={width}:{height}:flags=lanczos,setsar=1");
        }

        var sbs = Layout.EndsWith("-sbs", StringComparison.Ordinal);
        var half = Layout.StartsWith("half-", StringComparison.Ordinal);
        if ((sbs ? w : h) % 2 != 0)
            throw new InvalidOperationException("Bildgrösse lässt sich nicht in zwei gleich grosse Augenbilder teilen.");
        if (Mode == "tag") return (w, h, "");
        int cropW = sbs ? w / 2 : w, cropH = sbs ? h : h / 2;
        int eyeH = Mode == "tb4k" ? 2160 : Even(cropH * (!sbs && half ? 2 : 1));
        // Some packed sources already signal the half-frame stretch in their SAR.
        double packingAspect = sbs ? 2.0 : 0.5;
        double eyeAspect = half && Math.Abs(source.PixelAspect / packingAspect - 1) < .015
            ? 1 : source.PixelAspect;
        int eyeW = Even((double)cropW * (sbs && half ? 2 : 1) * eyeAspect * eyeH /
            (cropH * (!sbs && half ? 2 : 1)));
        string eyeFilter = $"scale={eyeW}:{eyeH}:flags=lanczos,setsar=1";
        string first = RightFirst ? "b" : "a", second = RightFirst ? "a" : "b";
        string filter = $"[0:v:0]split=2[p][q];[p]crop={cropW}:{cropH}:0:0:exact=1,{eyeFilter}[a];" +
            $"[q]crop={cropW}:{cropH}:{(sbs ? cropW : 0)}:{(sbs ? 0 : cropH)}:exact=1,{eyeFilter}[b];" +
            $"[{first}][{second}]vstack=inputs=2,sidedata=mode=delete:type=STEREO3D";
        return (eyeW, 2 * eyeH, filter);
    }

    public string StereoMode => Mode != "tag" ? "3" : Layout.EndsWith("-sbs", StringComparison.Ordinal)
        ? (RightFirst ? "11" : "1") : (RightFirst ? "2" : "3");

    private static int Even(double value) => Math.Max(2, checked((int)Math.Round(value / 2) * 2));
}
