using System.Net;
using System.Security.Cryptography;
using System.Text;
using LoudnormPro.Core;
using LoudnormPro.Core.Services;

namespace LoudnormPro.Core.Tests;

public class UpdateInstallerTests
{
    private static readonly byte[] Payload = Encoding.UTF8.GetBytes("test installer bytes");

    private static ReleaseInfo Release() => new("v2.2.0", "2.2.0", "", AppInfo.ReleasesUrl,
        [new ReleaseAsset("LoudnormPRO-Setup-2.2.0.exe",
            AppInfo.RepoUrl + "/releases/download/v2.2.0/LoudnormPRO-Setup-2.2.0.exe", Payload.Length)
        { Digest = "sha256:" + Convert.ToHexString(SHA256.HashData(Payload)).ToLowerInvariant() }]);

    [Fact]
    public void ParsesGithubDigest()
    {
        var parsed = UpdateChecker.Parse("""
            {"tag_name":"v2.2.0","assets":[{"name":"setup.exe","size":123,"digest":"sha256:abc","browser_download_url":"https://example.com/setup.exe"}]}
            """);
        Assert.Equal("sha256:abc", Assert.Single(parsed.Assets).Digest);
    }

    [Theory]
    [InlineData("name")]
    [InlineData("url")]
    [InlineData("digest")]
    [InlineData("size")]
    [InlineData("version")]
    public void RejectsWrongOrUnverifiableInstaller(string field)
    {
        var release = Release();
        var asset = release.Assets[0];
        asset = field switch
        {
            "name" => asset with { Name = "LoudnormPRO.exe" },
            "url" => asset with { DownloadUrl = "https://example.com/setup.exe" },
            "digest" => asset with { Digest = "" },
            "size" => asset with { Size = 0 },
            _ => asset,
        };
        release = release with { Assets = [asset], Tag = field == "version" ? "v2.3.0" : release.Tag };
        Assert.Null(UpdateInstaller.PickInstaller(release));
    }

    [Theory]
    [InlineData("valid")]
    [InlineData("corrupt")]
    [InlineData("truncated")]
    [InlineData("http-error")]
    [InlineData("cancelled")]
    public async Task DownloadVerifiesContentAndCleansPartialFiles(string scenario)
    {
        var directory = Directory.CreateTempSubdirectory("loudnorm-update-test-");
        try
        {
            using var cts = new CancellationTokenSource();
            using var client = new HttpClient(new Handler((_, ct) =>
            {
                if (scenario == "cancelled") { cts.Cancel(); ct.ThrowIfCancellationRequested(); }
                var bytes = scenario switch
                {
                    "corrupt" => Enumerable.Repeat((byte)'x', Payload.Length).ToArray(),
                    "truncated" => Payload[..^1],
                    _ => Payload,
                };
                var content = new ByteArrayContent(bytes);
                // Force the streaming byte-count check for a truncated body.
                content.Headers.ContentLength = Payload.Length;
                return new HttpResponseMessage(scenario == "http-error" ? HttpStatusCode.NotFound : HttpStatusCode.OK)
                    { Content = content };
            }));
            if (scenario == "valid")
            {
                var path = await UpdateInstaller.DownloadAsync(Release(), directory.FullName, client, null, cts.Token);
                Assert.Equal(Payload, await File.ReadAllBytesAsync(path));
                Assert.Single(Directory.GetFiles(directory.FullName));
            }
            else
            {
                var error = await Record.ExceptionAsync(() => UpdateInstaller.DownloadAsync(Release(), directory.FullName, client, null, cts.Token));
                Assert.NotNull(error);
                if (scenario == "cancelled") Assert.IsAssignableFrom<OperationCanceledException>(error);
                else if (scenario == "http-error") Assert.IsType<HttpRequestException>(error);
                else Assert.IsType<InvalidDataException>(error);
                Assert.Empty(Directory.GetFiles(directory.FullName));
            }
        }
        finally { directory.Delete(true); }
    }

    private sealed class Handler(Func<HttpRequestMessage, CancellationToken, HttpResponseMessage> response) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => Task.FromResult(response(request, cancellationToken));
    }
}
