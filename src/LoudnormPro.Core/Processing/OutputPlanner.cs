using LoudnormPro.Core.Media;
using System.Text.RegularExpressions;
using System.Security.Cryptography;
using System.Text;

namespace LoudnormPro.Core.Processing;

/// <summary>Bestimmt Ausgabe- und Temp-Pfade und erkennt bereits vorhandene Ergebnisse (aus v1).</summary>
public static class OutputPlanner
{
    public sealed record Plan(string FinalOutput, string EncodeOutput, bool OverwriteOriginal, string? ExistingOutput, string? Notice);

    public static Plan Create(SourceFile source, ProcessingOptions o)
    {
        var input = Path.GetFullPath(source.Path);
        var stem = Path.GetFileNameWithoutExtension(input);
        var ext = Path.GetExtension(input);
        var outExt = FileNaming.OutputExtensionFor(input, o.Video.IsReencode, o.OutputFormat, o.AudioCodec, VideoModes.IsVp9OrAv1(o.Video.Mode));
        var containerChanges = !string.Equals(outExt, ext, StringComparison.OrdinalIgnoreCase);

        // Muss der Container wechseln (WebM -> MKV, M4V+HEVC -> MP4), bleibt die Quelle erhalten.
        var overwrite = o.OverwriteOriginal && !containerChanges && !o.AnalyzeOnly;
        string? notice = o.OverwriteOriginal && containerChanges ? "webm_preserved" : null;

        if (overwrite)
        {
            string tempDir;
            string tmpName;
            if (VideoModes.UsesAmf(o.Video.Mode) || string.IsNullOrWhiteSpace(o.TempWorkDir))
            {
                // Neben der Quelle: gleiche Festplatte -> atomares Ersetzen (v1: nur AMF)
                tempDir = Path.GetDirectoryName(input)!;
                tmpName = VideoModes.UsesAmf(o.Video.Mode) ? $"{stem}.__ln_tmp_amf__{ext}" : $"{stem}.__ln_tmp__{ext}";
            }
            else
            {
                tempDir = EnsureWritableDir(o.TempWorkDir);
                tmpName = $"{stem}.__ln_tmp__{ext}";
            }
            return new Plan(input, Path.Combine(tempDir, tmpName), true, null, notice);
        }

        var final = FinalPath(source, o);
        var targetDir = Path.GetDirectoryName(final)!;
        var temp = Path.Combine(targetDir, $".__ln_tmp_{Guid.NewGuid():N}{outExt}");
        return new Plan(final, temp, false, File.Exists(final) ? final : null, notice);
    }

    public static string FinalPath(SourceFile source, ProcessingOptions o)
    {
        var input = Path.GetFullPath(source.Path);
        var outExt = FileNaming.OutputExtensionFor(input, o.Video.IsReencode, o.OutputFormat, o.AudioCodec, VideoModes.IsVp9OrAv1(o.Video.Mode));
        if (o.OverwriteOriginal && !o.AnalyzeOnly && string.Equals(outExt, Path.GetExtension(input), StringComparison.OrdinalIgnoreCase))
            return input;
        var root = Path.GetFullPath(source.Root);
        // Ohne Ausgabeordner (z. B. Ueberschreib-Modus mit Containerwechsel): neben die Quelle
        var outputRoot = string.IsNullOrWhiteSpace(o.OutputRoot) ? root : o.OutputRoot;
        var rel = Path.GetRelativePath(root, Path.GetDirectoryName(input)!);
        var targetDir = rel is "." or "" || rel.StartsWith("..", StringComparison.Ordinal)
            ? outputRoot
            : Path.Combine(outputRoot, rel);

        var tag = o.TagMode switch
        {
            "custom" when FileNaming.ValidTag(o.CustomTag) => o.CustomTag,
            "none" when !SamePath(Path.TrimEndingDirectorySeparator(targetDir), Path.GetDirectoryName(input)!) => "",
            _ => o.Video.Tag,
        };
        var stem = Path.GetFileNameWithoutExtension(input);
        if (o.Geometry.Stereo)
        {
            // Keep conflicting input-layout hints away from filename-based stereo detection.
            var clean = Regex.Replace(stem,
                @"(?<![a-z0-9])(?:(?:full|half|f|h)[ ._-]*)?(?:sbs|tb|tab|ou|side[ ._-]*by[ ._-]*side|over[ ._-]*under|top[ ._-]*bottom|3dh|3dv|lr|rl)(?![a-z0-9])",
                "", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
            if (clean != stem)
            {
                // Inputs differing only by their layout marker still need distinct output paths.
                var id = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(stem)))[..8];
                stem = clean.Trim(' ', '.', '_', '-') + "_" + id;
            }
            if (o.CopyAudio) tag += "_acopy";
            if (o.Geometry.Mode == "tb4k") tag += "_2160p-per-eye";
            if (o.Geometry.Mode == "tag")
            {
                if (o.Geometry.RightFirst) tag += "_RightFirst";
                tag += o.Geometry.Layout switch
                {
                    "full-sbs" => "_Full_SBS", "half-sbs" => "_HSBS",
                    "full-tb" => "_Full_TB", "half-tb" => "_HOU",
                    "unknown-sbs" => "_SBS", "unknown-tb" => "_TB",
                    _ => "_3D",
                };
            }
            else tag += "_Full_TB";
        }
        else if (o.Geometry.Active)
        {
            var g = o.Geometry;
            tag += g.KeepAspect ? $"_{g.Height}p" : $"_{g.Width}x{g.Height}";
            if (o.CopyAudio) tag += "_acopy";
        }
        return Path.Combine(targetDir, stem + tag + outExt);
    }

    public static bool SamePath(string a, string b)
    {
        var cmp = OperatingSystem.IsWindows() || OperatingSystem.IsMacOS() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
        return string.Equals(Path.GetFullPath(a), Path.GetFullPath(b), cmp);
    }

    public static string EnsureWritableDir(string dir)
    {
        var full = Path.GetFullPath(dir.Trim().Trim('"'));
        Directory.CreateDirectory(full);
        var probe = Path.Combine(full, $".write_test_{Guid.NewGuid():N}.tmp");
        try
        {
            File.WriteAllText(probe, "ok");
        }
        catch (Exception ex)
        {
            throw new IOException($"Temp work dir is not writable: {full}", ex);
        }
        finally
        {
            try { File.Delete(probe); } catch { /* ignoriert */ }
        }
        return full;
    }
}
