using System.Net.Http.Headers;
using System.Security.Cryptography;

namespace LoudnormPro.Core.Services;

/// <summary>Downloads the official Windows installer; never executes unverified content.</summary>
public static class UpdateInstaller
{
    private static readonly HttpClient Http = CreateClient();

    private static HttpClient CreateClient()
    {
        var client = new HttpClient { Timeout = Timeout.InfiniteTimeSpan };
        client.DefaultRequestHeaders.UserAgent.Add(new ProductInfoHeaderValue("Loudnorm-PRO", AppInfo.Version));
        return client;
    }

    public static ReleaseAsset? PickInstaller(ReleaseInfo release)
    {
        var version = release.Version.TrimStart('v', 'V');
        if (!Version.TryParse(version, out _)) return null;
        var name = $"LoudnormPRO-Setup-{version}.exe";
        var url = $"{AppInfo.RepoUrl}/releases/download/{Uri.EscapeDataString(release.Tag)}/{name}";
        return release.Assets.FirstOrDefault(a => a.Name == name && a.DownloadUrl == url &&
            a.Size > 0 && HasSha256(a.Digest));
    }

    private static bool HasSha256(string digest) => digest.StartsWith("sha256:", StringComparison.OrdinalIgnoreCase)
        && digest.Length == 71 && digest[7..].All(Uri.IsHexDigit);

    public static async Task<string> DownloadAsync(ReleaseInfo release, string destinationDirectory,
        IProgress<int>? progress = null, CancellationToken ct = default)
        => await DownloadAsync(release, destinationDirectory, Http, progress, ct).ConfigureAwait(false);

    internal static async Task<string> DownloadAsync(ReleaseInfo release, string destinationDirectory,
        HttpClient client, IProgress<int>? progress, CancellationToken ct)
    {
        var asset = PickInstaller(release) ?? throw new InvalidOperationException("No verified Windows installer is available.");
        Directory.CreateDirectory(destinationDirectory);
        var path = Path.Combine(destinationDirectory, asset.Name);
        var partial = path + ".part";
        // A unique directory belongs to each update attempt. Never overwrite another download.
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromMinutes(15));
        try
        {
            using var response = await client.GetAsync(asset.DownloadUrl, HttpCompletionOption.ResponseHeadersRead, timeout.Token).ConfigureAwait(false);
            response.EnsureSuccessStatusCode();
            if (response.Content.Headers.ContentLength is long length && length != asset.Size)
                throw new InvalidDataException("The installer download size does not match the release.");
            await using (var input = await response.Content.ReadAsStreamAsync(timeout.Token).ConfigureAwait(false))
            await using (var output = new FileStream(partial, FileMode.CreateNew, FileAccess.Write, FileShare.None, 81920, true))
            using (var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
            {
                var buffer = new byte[81920];
                long received = 0;
                var lastPercent = -1;
                int count;
                while ((count = await input.ReadAsync(buffer, timeout.Token).ConfigureAwait(false)) > 0)
                {
                    received += count;
                    if (received > asset.Size) throw new InvalidDataException("The installer exceeds the expected size.");
                    hash.AppendData(buffer, 0, count);
                    await output.WriteAsync(buffer.AsMemory(0, count), timeout.Token).ConfigureAwait(false);
                    var percent = (int)(received * 100.0 / asset.Size);
                    if (percent != lastPercent) { progress?.Report(percent); lastPercent = percent; }
                }
                if (received != asset.Size || !Convert.ToHexString(hash.GetHashAndReset()).Equals(asset.Digest[7..], StringComparison.OrdinalIgnoreCase))
                    throw new InvalidDataException("The installer checksum or size does not match the release.");
            }
            timeout.Token.ThrowIfCancellationRequested();
            File.Move(partial, path);
            return path;
        }
        catch (OperationCanceledException ex) when (!ct.IsCancellationRequested)
        {
            throw new TimeoutException("The installer download timed out.", ex);
        }
        finally
        {
            if (File.Exists(partial)) File.Delete(partial);
        }
    }
}
