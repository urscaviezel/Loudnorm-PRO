using System.Diagnostics;
using Avalonia.Controls;
using LoudnormPro.App.Localization;
using LoudnormPro.App.Views;
using LoudnormPro.Core.Platform;
using LoudnormPro.Core.Services;

namespace LoudnormPro.App.Services;

internal static class WindowsUpdate
{
    public static bool CanInstall(ReleaseInfo release) => OperatingSystem.IsWindows() &&
        !AppPaths.IsPortable && File.Exists(Path.Combine(AppPaths.AppDir, "unins000.exe")) &&
        UpdateInstaller.PickInstaller(release) != null;

    public static async Task<bool> DownloadAndStartAsync(Window owner, ReleaseInfo release)
    {
        var l = Loc.Instance;
        using var cancel = new CancellationTokenSource();
        var dialog = new DialogWindow(l["update.title"]);
        var label = new TextBlock { Text = l.F("update.downloading", ("percent", 0)) };
        var bar = new ProgressBar { Minimum = 0, Maximum = 100, Height = 8 };
        dialog.AddControl(label).AddControl(bar);
        dialog.AddButton(l["common.cancel"], null, isCancel: true);
        var finished = false;
        dialog.Closing += (_, e) =>
        {
            if (finished) return;
            e.Cancel = true;
            cancel.Cancel();
        };
        var shown = dialog.ShowDialog(owner);
        var directory = Path.Combine(Path.GetTempPath(), "LoudnormPRO-update-" + Guid.NewGuid().ToString("N"));
        var launched = false;
        try
        {
            var progress = new Progress<int>(percent =>
            {
                if (finished) return;
                bar.Value = percent;
                label.Text = l.F("update.downloading", ("percent", percent));
            });
            var installer = await UpdateInstaller.DownloadAsync(release, directory, progress, cancel.Token);
            cancel.Token.ThrowIfCancellationRequested();
            label.Text = l["update.starting"];
            var start = new ProcessStartInfo(installer) { UseShellExecute = true };
            start.ArgumentList.Add("/NORESTART");
            start.ArgumentList.Add("/DIR=" + Path.TrimEndingDirectorySeparator(AppPaths.AppDir));
            using var process = Process.Start(start) ?? throw new InvalidOperationException(l["update.start_failed"]);
            launched = true;
            return true;
        }
        catch (OperationCanceledException) when (cancel.IsCancellationRequested)
        {
            return false;
        }
        catch (System.ComponentModel.Win32Exception ex) when (ex.NativeErrorCode == 1223)
        {
            // The user cancelled Windows elevation. Keep Loudnorm running.
            return false;
        }
        catch (Exception ex)
        {
            finished = true;
            dialog.Close();
            await shown;
            await DialogWindow.ShowMessageAsync(owner, l["update.title"],
                l.F("update.install_failed", ("error", ex.Message)), DialogKind.Warning);
            return false;
        }
        finally
        {
            finished = true;
            dialog.Close();
            await shown;
            // A launched installer must remain on disk while setup is running.
            if (!launched && Directory.Exists(directory))
            {
                try { Directory.Delete(directory, recursive: true); }
                catch (IOException) { }
                catch (UnauthorizedAccessException) { }
            }
        }
    }
}
