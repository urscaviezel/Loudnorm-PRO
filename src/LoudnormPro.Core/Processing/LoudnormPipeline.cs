using System.Globalization;
using LoudnormPro.Core.Localization;
using LoudnormPro.Core.Media;

namespace LoudnormPro.Core.Processing;

/// <summary>Die drei Schritte pro Datei: Vorbereiten, Pass 1 (Analyse), Pass 2 (Normalisierung).</summary>
public sealed class LoudnormPipeline
{
    private readonly ProcessingOptions _o;
    private readonly IBatchObserver _obs;
    private readonly MediaProbe _probe;

    /// <summary>Mindestgroesse einer gueltigen Ausgabe (v1: 1 MB; v2 kleiner, damit kurze Clips nicht scheitern).</summary>
    public const long MinValidOutputBytes = 16 * 1024;

    internal static bool IsMovAv1CopyError(string mode, string outputPath, string stderr) =>
        mode == VideoModes.Copy &&
        Path.GetExtension(outputPath).Equals(".mov", StringComparison.OrdinalIgnoreCase) &&
        stderr.Contains("av1 only supported in MP4 and AVIF", StringComparison.OrdinalIgnoreCase);

    internal static string? FindMuxerError(string stderr) =>
        stderr.Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(line => line.Trim())
            .FirstOrDefault(line =>
                line.Contains("Could not find tag for codec", StringComparison.OrdinalIgnoreCase) ||
                line.Contains("not supported in container", StringComparison.OrdinalIgnoreCase) ||
                line.Contains("is not supported by this format", StringComparison.OrdinalIgnoreCase) ||
                line.Contains("Only VP8 or VP9 or AV1", StringComparison.OrdinalIgnoreCase));

    internal static string? EncoderHintKey(string mode, string stderr)
    {
        if (VideoModes.UsesAmf(mode) && System.Text.RegularExpressions.Regex.IsMatch(stderr,
                @"(?im)^\[(?:hevc|av1|h264)_amf[^\r\n]*?\]\s*encoder->Init\(\) failed with error 5\b"))
            return mode == VideoModes.Av1Amf ? "error.av1_hw_init" : "error.amf_init_range";
        if (!VideoModes.UsesVaapi(mode)) return null;

        if (stderr.Contains("Hardware does not support encoding at size", StringComparison.OrdinalIgnoreCase)
            || stderr.Contains("resolution not supported", StringComparison.OrdinalIgnoreCase))
            return mode == VideoModes.Av1Vaapi ? "error.av1_hw_init" : "error.vaapi_size";
        if (System.Text.RegularExpressions.Regex.IsMatch(stderr,
                @"(?im)^\[[^\r\n]*(?:hevc|av1)_vaapi[^\r\n]*?\][^\r\n]*(?:Failed to create encode pipeline context|Error while opening encoder|Could not open encoder before EOF)"))
            return mode == VideoModes.Av1Vaapi ? "error.av1_hw_init" : "error.vaapi_init";
        return null;
    }

    public LoudnormPipeline(ProcessingOptions options, IBatchObserver observer)
    {
        _o = options;
        _obs = observer;
        _probe = new MediaProbe(options.FfprobePath);
    }

    private FileResult Result(FileJob? job, SourceFile src, string status, string phase, string details, DateTime started, string? output = null) => new()
    {
        File = src.Path,
        Output = output ?? job?.Output ?? string.Empty,
        Status = status,
        Phase = phase,
        Details = details,
        DisplayName = Path.GetFileName(src.Path),
        Elapsed = DateTime.UtcNow - started,
        MeasuredBefore = job?.Stats.Values.FirstOrDefault()?.InputIntegrated,
    };

    /// <summary>Plant Ausgabe, prueft vorhandene Ergebnisse und liest die Audiospuren.</summary>
    public async Task<(FileJob? Job, FileResult? Early)> PrepareAsync(SourceFile src, CancellationToken ct)
    {
        var started = DateTime.UtcNow;
        var name = Path.GetFileName(src.Path);

        MediaInfo? info = null;
        var resolved = _o.Geometry;
        OutputPlanner.Plan plan;
        try
        {
            if (resolved.Mode == "tag" && resolved.Layout == "auto")
            {
                info = await _probe.ProbeAsync(src.Path, ct).ConfigureAwait(false);
                resolved = resolved.Resolve(info);
            }
            plan = OutputPlanner.Create(src, _o with { Geometry = resolved });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (null, Result(null, src, JobStatus.ErrorPrepare, L.T("phase.prepare"), ex.Message, started));
        }

        if (plan.Notice == "webm_preserved")
            _obs.Log(LogLevel.Warning, L.F("log.webm_preserved", ("name", name), ("ext", Path.GetExtension(plan.FinalOutput).ToUpperInvariant().TrimStart('.'))));

        if (plan.ExistingOutput != null && !_o.AnalyzeOnly)
            return (null, Result(null, src, JobStatus.SkipExists, L.T("job.skipped"), string.Empty, started, plan.ExistingOutput));

        if (!_o.AnalyzeOnly && !_o.CopyAudio && _o.AudioCodec == "eac3" &&
            string.Equals(Path.GetExtension(plan.FinalOutput), ".m4v", StringComparison.OrdinalIgnoreCase))
            return (null, Result(null, src, JobStatus.ErrorPrepare, L.T("phase.prepare"),
                L.T("error.m4v_eac3"), started, plan.FinalOutput));

        var extension = Path.GetExtension(plan.FinalOutput);
        if (!_o.AnalyzeOnly && ((!_o.CopyAudio && !FileNaming.SupportsAudio(extension, _o.AudioCodec)) ||
            !VideoModes.SupportsContainer(_o.Video.Mode, extension.ToLowerInvariant())))
            return (null, Result(null, src, JobStatus.ErrorPrepare, L.T("phase.prepare"),
                L.T("error.codec_container"), started, plan.FinalOutput));

        if (plan.OverwriteOriginal)
            _obs.Log(LogLevel.Muted, L.F("log.overwrite_prepared", ("name", name), ("path", plan.EncodeOutput)));

        info ??= await _probe.ProbeAsync(src.Path, ct).ConfigureAwait(false);
        var job = new FileJob
        {
            File = src.Path,
            DisplayName = name,
            Output = plan.FinalOutput,
            EncodeOutput = plan.EncodeOutput,
            OverwriteOriginal = plan.OverwriteOriginal,
            OutputSize = (info.Width, info.Height),
            DurationSeconds = info.DurationSeconds,
            AudioStreams = info.AudioStreams,
            SubtitleCodecs = info.SubtitleCodecs,
            HasCoverArt = info.HasCoverArt,
            Started = started,
        };

        if (_o.Geometry.Active)
        {
            if (_o.Geometry.Mode != "tag" && !_o.Video.IsReencode)
                return (null, Result(job, src, JobStatus.ErrorPrepare, L.T("phase.prepare"), L.T("geometry.encoder"), started));
            try
            {
                resolved = resolved.Resolve(info);
                var geometry = resolved.Plan(info);
                if (resolved.Stereo) job.OutputStereoMode = resolved.StereoMode;
                job.OutputSize = (geometry.Width, geometry.Height);
                job.GeometryFilter = geometry.Filter;
                _obs.Log(LogLevel.Info, $"{name}: {info.Width} × {info.Height} → {geometry.Width} × {geometry.Height}");
            }
            catch (Exception ex) when (ex is InvalidOperationException or OverflowException)
            {
                return (null, Result(job, src, JobStatus.ErrorPrepare, L.T("phase.prepare"), ex.Message, started));
            }
        }
        bool IncompatibleWebmTracks() => FileNaming.IsWebm(plan.FinalOutput) &&
            (info.HasWebmIncompatibleAuxiliaryStreams || (!_o.Video.IsReencode && !info.CanCopyOtherStreamsToWebm) ||
             (_o.KeepSubtitles && info.SubtitleCodecs.Any(c => c != "webvtt")) ||
             job.OutputOrder.Except(job.SelectedIndices).Any(i => info.AudioStreams[i].Codec is not ("opus" or "vorbis")));

        if (_o.CopyAudio)
        {
            job.OutputOrder = Enumerable.Range(0, info.AudioStreams.Count).ToList();
            if (IncompatibleWebmTracks())
                return (null, Result(job, src, JobStatus.ErrorPrepare, L.T("phase.prepare"), L.T("error.webm_tracks"), started));
            return (job, null);
        }
        if (info.AudioStreams.Count == 0)
            return (null, Result(job, src, JobStatus.ErrorNoAudio, L.T("phase.prepare"), L.T("error.no_audio"), started));

        job.SelectedIndices = _o.Tracks.SelectedIndices(info.AudioStreams);
        job.OutputOrder = _o.Tracks.OutputOrder(info.AudioStreams);
        job.DefaultOutputIndex = _o.Tracks.DefaultOutputIndex(info.AudioStreams, job.OutputOrder);

        if (job.SelectedIndices.Count == 0)
        {
            var tags = info.AudioStreams.Select(s => string.IsNullOrWhiteSpace(s.Language)
                ? "UND" : s.Language.ToUpperInvariant()).Distinct();
            var details = L.F("error.no_matching_audio", ("lang", L.T("lang." + _o.Tracks.PreferredLanguage)),
                ("tags", string.Join(", ", tags)));
            return (null, Result(job, src, JobStatus.ErrorNoMatchingAudio, L.T("phase.prepare"), details, started));
        }

        if (!_o.AnalyzeOnly && IncompatibleWebmTracks())
            return (null, Result(job, src, JobStatus.ErrorPrepare, L.T("phase.prepare"), L.T("error.webm_tracks"), started));

        if (_o.Tracks.Mode == AudioTrackMode.Auto)
        {
            var pref = _o.Tracks.PreferredIndices(info.AudioStreams);
            _obs.Log(LogLevel.Muted, pref.Count > 0
                ? L.F("log.auto_uses_track", ("name", name), ("track", pref[0] + 1))
                : L.F("log.auto_no_preferred", ("name", name)));
        }

        return (job, null);
    }

    /// <summary>Pass 1: Lautheit jeder gewaehlten Spur messen.</summary>
    public async Task<FileResult?> AnalyzeAsync(FileJob job, Guid jobId, Action<double> fileProgress, CancellationToken ct)
    {
        if (_o.CopyAudio) return null;
        var count = job.SelectedIndices.Count;
        var pos = 0;
        var cache = AnalysisCache.Open(job.File, _o);
        var reused = 0;
        foreach (var idx in job.SelectedIndices)
        {
            pos++;
            ct.ThrowIfCancellationRequested();
            if (cache?.Get(idx) is { } cached)
            {
                job.Stats[idx] = cached;
                reused++;
                fileProgress((double)pos / count);
                continue;
            }
            var phase = L.F("phase.pass1_track", ("current", pos), ("total", count));
            _obs.JobProgress(jobId, phase, 0);

            var args = new List<string>
            {
                "-loglevel", "level+info",
                "-i", job.File,
                "-map", $"0:a:{idx}",
                "-vn", "-sn", "-dn",
                "-af", $"loudnorm={_o.Target.ToFilterArgs()}:print_format=json",
                "-f", "null", "-",
            };

            var p = pos;
            var r = await FfmpegRunner.RunAsync(_o.FfmpegPath, args, job.DurationSeconds, pct =>
            {
                _obs.JobProgress(jobId, phase, pct);
                fileProgress(((p - 1) + pct / 100.0) / count);
            }, ct).ConfigureAwait(false);

            if (r.Cancelled) throw new OperationCanceledException(ct);

            var stats = LoudnormStats.FromFfmpegOutput(r.StdErr);
            if (r.ExitCode != 0 || stats == null)
            {
                var tail = r.FailureDetails;
                return new FileResult
                {
                    File = job.File,
                    Output = job.Output,
                    Status = JobStatus.ErrorPass1,
                    Phase = L.F("phase.pass1_track_n", ("track", idx + 1)),
                    Details = tail.Length == 0 ? L.F("error.pass1_missing_stats", ("track", idx + 1)) : string.Empty,
                    DiagnosticDetails = tail,
                    DisplayName = job.DisplayName,
                    Elapsed = DateTime.UtcNow - job.Started,
                };
            }
            job.Stats[idx] = stats;
        }

        if (reused > 0)
            _obs.Log(LogLevel.Info, L.F("log.analysis_reused", ("name", job.DisplayName), ("count", reused)));
        if (reused < count) cache?.Save(job.Stats);

        if (_o.AnalyzeOnly)
        {
            var details = string.Join("; ", job.Stats.Select(kv =>
                string.Create(CultureInfo.InvariantCulture, $"#{kv.Key + 1}: I={kv.Value.InputI} LUFS, TP={kv.Value.InputTp} dBTP, LRA={kv.Value.InputLra}")));
            return new FileResult
            {
                File = job.File,
                Output = string.Empty,
                Status = JobStatus.Analyzed,
                Phase = L.T("phase.analysis_done"),
                Details = details,
                DisplayName = job.DisplayName,
                Elapsed = DateTime.UtcNow - job.Started,
                MeasuredBefore = job.Stats.Values.FirstOrDefault()?.InputIntegrated,
            };
        }

        return null; // weiter mit Pass 2
    }

    /// <summary>Pass 2: normalisieren und schreiben.</summary>
    public async Task<FileResult> EncodeAsync(FileJob job, Guid jobId, Action<double> fileProgress, CancellationToken ct)
    {
        var phase = L.T("phase.pass2");
        _obs.JobProgress(jobId, phase, 0);

        var args = BuildPass2Args(job, _o);
        var outDir = Path.GetDirectoryName(job.EncodeOutput);
        if (!string.IsNullOrEmpty(outDir)) Directory.CreateDirectory(outDir);

        FfmpegRunResult r;
        var watchAac = _o.AudioCodec == "aac" && _o.AudioBitrate == "384k" && job.Stats.Count > 0;
        try
        {
            r = await FfmpegRunner.RunAsync(_o.FfmpegPath, args, job.DurationSeconds, pct =>
            {
                int progress = job.OverwriteOriginal ? Math.Min(99, pct) : pct;
                _obs.JobProgress(jobId, phase, progress);
                fileProgress(progress / 100.0);
            }, ct, watchAac ? TimeSpan.FromMinutes(2) : null).ConfigureAwait(false);
        }
        catch
        {
            SafeReplace.TryDelete(job.EncodeOutput);
            throw;
        }

        if (r.Cancelled)
        {
            // v2: auch im Normalmodus die halbfertige Datei entfernen, sonst wuerde sie beim
            // naechsten Lauf als "bereits vorhanden" uebersprungen.
            SafeReplace.TryDelete(job.EncodeOutput);
            throw new OperationCanceledException(ct);
        }

        var after = LoudnormSummary.ParseOutputIntegrated(r.StdErr);
        var before = job.Stats.Values.FirstOrDefault()?.InputIntegrated;
        var ok = !r.Stalled && r.ExitCode == 0 && File.Exists(job.EncodeOutput);
        if (ok && _o.Geometry.Active)
        {
            try
            {
                var output = await _probe.ProbeAsync(job.EncodeOutput, ct).ConfigureAwait(false);
                ok = output.Width > 0 && output.Height > 0;
                if (_o.Geometry.Stereo)
                {
                    var expected = job.OutputStereoMode switch { "1" => "left_right", "11" => "right_left", "2" => "bottom_top", _ => "top_bottom" };
                    ok &= output.StereoTag == expected;
                }
            }
            catch { SafeReplace.TryDelete(job.EncodeOutput); throw; }
        }
        else if (ok)
            ok = new FileInfo(job.EncodeOutput).Length >= MinValidOutputBytes;

        // MPEG-TS can accept incompatible tracks as private data and still return success.
        var privateDataWarning = Path.GetExtension(job.EncodeOutput).Equals(".ts", StringComparison.OrdinalIgnoreCase) && r.PrivateDataWarning;
        if (!ok || privateDataWarning)
        {
            SafeReplace.TryDelete(job.EncodeOutput);
            _obs.Log(LogLevel.Muted, "ffmpeg " + string.Join(" ", args.Select(QuoteArg)));
            var tail = r.FailureDetails;
            var hint = string.Empty;
            if (privateDataWarning)
            {
                tail = r.PrivateDataDetails;
                var warnings = tail.Split(" | ");
                var imageWarnings = warnings.Count(line =>
                    line.Contains("codec png,", StringComparison.OrdinalIgnoreCase) ||
                    line.Contains("codec mjpeg,", StringComparison.OrdinalIgnoreCase));
                hint = job.HasCoverArt && imageWarnings > 0 ? L.T("error.ts_cover") : L.T("error.ts_private_data");
                if (job.HasCoverArt && imageWarnings > 0 && imageWarnings < warnings.Length)
                    hint += " " + L.T("error.ts_private_data");
            }
            var muxerError = r.ExitCode != 0 ? FindMuxerError(r.StdErr) ?? FindMuxerError(r.FirstErrors) : null;
            var hintKey = r.ExitCode != 0 ? EncoderHintKey(_o.Video.Mode, r.StdErr) : null;
            if (r.Stalled)
            {
                hint = L.T("error.aac_stalled");
                tail = r.FailureDetails;
            }
            else if (!privateDataWarning && r.ExitCode != 0 &&
                IsMovAv1CopyError(_o.Video.Mode, job.EncodeOutput, r.FirstErrors + "\n" + r.StdErr))
            {
                hint = L.T("error.mov_av1_copy");
            }
            else if (!privateDataWarning && muxerError != null)
            {
                hint = L.F("error.muxer_tracks", ("format", Path.GetExtension(job.EncodeOutput)));
            }
            else if (!privateDataWarning && hintKey != null && job.OutputSize.Width > 0 && job.OutputSize.Height > 0)
            {
                hint = L.F(hintKey, ("width", job.OutputSize.Width), ("height", job.OutputSize.Height), ("encoder", _o.Video.Mode),
                    ("cpuEncoder", _o.Video.Mode == VideoModes.AvcAmf ? VideoModes.X264 : VideoModes.X265));
            }
            return new FileResult
            {
                File = job.File,
                Output = job.Output,
                Status = JobStatus.ErrorPass2,
                Phase = "Pass 2",
                Details = hint.Length > 0 ? hint : tail.Length == 0 ? L.T("error.pass2_failed") : string.Empty,
                DiagnosticDetails = tail,
                DisplayName = job.DisplayName,
                Elapsed = DateTime.UtcNow - job.Started,
                MeasuredBefore = before,
            };
        }

        if (job.OverwriteOriginal)
        {
            try
            {
                _obs.JobProgress(jobId, L.T("phase.replace"), 99);
                SafeReplace.Replace(job.EncodeOutput, job.Output, _o.PreserveTimestamp);
                _obs.Log(LogLevel.Muted, L.F("log.overwrite_done", ("name", job.DisplayName)));
            }
            catch (Exception ex)
            {
                SafeReplace.TryDelete(job.EncodeOutput);
                return new FileResult
                {
                    File = job.File,
                    Output = job.Output,
                    Status = JobStatus.ErrorReplace,
                    Phase = L.T("job.done"),
                    Details = L.F("error.replace_failed", ("error", ex.Message)),
                    DisplayName = job.DisplayName,
                    Elapsed = DateTime.UtcNow - job.Started,
                    MeasuredBefore = before,
                    MeasuredAfter = after,
                };
            }
        }

        if (!job.OverwriteOriginal && !OutputPlanner.SamePath(job.EncodeOutput, job.Output))
        {
            try { File.Move(job.EncodeOutput, job.Output); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                SafeReplace.TryDelete(job.EncodeOutput);
                return new FileResult { File = job.File, Output = job.Output, Status = JobStatus.ErrorPass2,
                    Phase = phase, Details = ex.Message, DisplayName = job.DisplayName, Elapsed = DateTime.UtcNow - job.Started };
            }
        }

        return new FileResult
        {
            File = job.File,
            Output = job.Output,
            Status = JobStatus.Ok,
            Phase = "Pass 2",
            DisplayName = job.DisplayName,
            Elapsed = DateTime.UtcNow - job.Started,
            MeasuredBefore = before,
            MeasuredAfter = after,
        };
    }

    private static string QuoteArg(string a) => a.Contains(' ') || a.Contains(';') ? $"\"{a}\"" : a;

    /// <summary>Argumente fuer Pass 2 (1:1 aus v1, Zielwerte jetzt einstellbar). Oeffentlich fuer Tests.</summary>
    public static List<string> BuildPass2Args(FileJob job, ProcessingOptions o)
    {
        var target = o.Target.ToFilterArgs();
        // loudnorm arbeitet intern mit 192 kHz. Das Zuruecksetzen auf die Original-Abtastrate passiert
        // direkt in der Filterkette (aresample). Ein "-ar" als Ausgabeoption fuehrt bei neueren
        // ffmpeg-Versionen (8.x) zu "Invalid argument" im Filtergraph.
        var filterParts = job.SelectedIndices.Select(idx =>
        {
            var s = job.Stats[idx];
            var info = job.AudioStreams[idx];
            var rate = o.AudioCodec != "libopus" && info.HasNumericSampleRate ? info.SampleRate : "48000";
            // Opus uses rear surround labels for five/six channels. Relabel the
            // side pair after measurement without mixing or dropping channels.
            var channelMap = o.AudioCodec == "libopus" ? info.ChannelLayout switch
            {
                "5.1(side)" => ",channelmap=map=FL-FL|FR-FR|FC-FC|LFE-LFE|SL-BL|SR-BR:channel_layout=5.1",
                "5.0(side)" => ",channelmap=map=FL-FL|FR-FR|FC-FC|SL-BL|SR-BR:channel_layout=5.0",
                _ => "",
            } : "";
            return $"[0:a:{idx}]loudnorm={target}:" +
                   $"measured_I={s.InputI}:measured_TP={s.InputTp}:measured_LRA={s.InputLra}:" +
                   $"measured_thresh={s.InputThresh}:offset={s.TargetOffset}:linear=true:print_format=summary," +
                   $"aresample={rate}{channelMap}[anorm{idx}]";
        });

        var args = new List<string>
        {
            "-loglevel", "level+info",
            "-y",
            "-i", job.File,
            "-map_metadata", "0",
            "-map_chapters", "0",
        };

        var filters = filterParts.ToList();
        var webm = FileNaming.IsWebm(job.EncodeOutput);
        var transform = job.GeometryFilter.Length > 0;
        var videoArgs = o.Video.Args.ToList();
        if (transform)
        {
            string graph = o.Geometry.Mode == "scale" ? (webm ? "[0:V:0]" : "[0:v:0]") + job.GeometryFilter : job.GeometryFilter;
            if (VideoModes.UsesVaapi(o.Video.Mode))
            {
                int vf = videoArgs.IndexOf("-filter:v:0");
                graph += "," + videoArgs[vf + 1];
                videoArgs.RemoveRange(vf, 2);
            }
            filters.Add(graph + "[vout]");
        }
        if (filters.Count > 0) args.AddRange(new[] { "-filter_complex", string.Join(";", filters) });
        if (transform) args.AddRange(new[] { "-map", "[vout]" });
        else if (webm || !o.KeepCoverArt) args.AddRange(new[] { "-map", o.Video.IsReencode ? "0:V:0?" : "0:V?" });
        else args.AddRange(new[] { "-map", o.Video.IsReencode ? "0:v:0?" : "0:v?" });

        foreach (var inIdx in job.OutputOrder)
        {
            args.Add("-map");
            args.Add(job.Stats.ContainsKey(inIdx) ? $"[anorm{inIdx}]" : $"0:a:{inIdx}?");
        }

        if (o.KeepSubtitles) args.AddRange(new[] { "-map", "0:s?" });
        else args.Add("-sn");
        args.AddRange(new[] { "-map", "0:d?", "-map", "0:t?" });
        args.AddRange(videoArgs);
        if (o.Geometry.Stereo) args.AddRange(new[] { "-metadata:s:v:0", "stereo_mode=" + (job.OutputStereoMode ?? o.Geometry.StereoMode) });
        // Nicht bei VAAPI: hevc_vaapi (z. B. Mesa/radeonsi) schreibt im Stream andere SPS/PPS als in
        // den globalen Header. Bei "hvc1" verwirft der MP4-Muxer die In-Band-Parametersaetze, der
        // Decoder nutzt dann die falschen aus hvcC -> gruenes Bild/Datenmuell. "hev1" behaelt sie.
        if (o.Video.IsHevc && o.Video.Mode != VideoModes.Vaapi && FileNaming.IsMp4Family(job.EncodeOutput))
            args.AddRange(new[] { "-tag:v:0", "hvc1" });

        for (var outIdx = 0; outIdx < job.OutputOrder.Count; outIdx++)
        {
            var inIdx = job.OutputOrder[outIdx];
            if (job.Stats.ContainsKey(inIdx))
            {
                args.AddRange(new[] { $"-c:a:{outIdx}", o.AudioCodec });
                if (o.AudioCodec != "pcm_s24le") args.AddRange(new[] { $"-b:a:{outIdx}", o.AudioBitrate });
            }
            else
            {
                args.AddRange(new[] { $"-c:a:{outIdx}", "copy" });
            }
        }

        for (var outIdx = 0; !o.CopyAudio && outIdx < job.OutputOrder.Count; outIdx++)
        {
            var info = job.AudioStreams[job.OutputOrder[outIdx]];
            if (!string.IsNullOrWhiteSpace(info.Language))
                args.AddRange(new[] { $"-metadata:s:a:{outIdx}", $"language={info.Language.Trim()}" });
            if (!string.IsNullOrWhiteSpace(info.Title))
                args.AddRange(new[] { $"-metadata:s:a:{outIdx}", $"title={info.Title.Trim()}" });

            var disp = new List<string>();
            if (job.DefaultOutputIndex == outIdx) disp.Add("default");
            if (info.IsForced) disp.Add("forced");
            args.AddRange(new[] { $"-disposition:a:{outIdx}", disp.Count > 0 ? string.Join("+", disp) : "0" });
        }

        args.AddRange(new[] { "-c:d", "copy", "-c:t", "copy" });
        if (o.KeepSubtitles)
        {
            args.AddRange(new[] { "-c:s", "copy" });
            var ext = Path.GetExtension(job.EncodeOutput).ToLowerInvariant();
            for (int i = 0; i < job.SubtitleCodecs.Count; i++)
                if (FileNaming.IsMp4Family(job.EncodeOutput) && job.SubtitleCodecs[i] == "webvtt")
                    args.AddRange(new[] { $"-c:s:{i}", "mov_text" });
                else if (ext == ".mkv" && job.SubtitleCodecs[i] == "mov_text")
                    args.AddRange(new[] { $"-c:s:{i}", "srt" });
        }
        args.Add(job.EncodeOutput);
        return args;
    }
}
