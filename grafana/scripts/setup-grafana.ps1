# Download a portable official Grafana release into the ignored local runtime.
$ErrorActionPreference = 'Stop'
$pluginRoot = Split-Path $PSScriptRoot -Parent
$runtimeRoot = Join-Path $pluginRoot '.runtime'
$grafanaRoot = Join-Path $runtimeRoot 'grafana-13.3.2'
if (Test-Path -LiteralPath (Join-Path $grafanaRoot 'bin/grafana.exe')) {
    Write-Host "Grafana already available: $grafanaRoot"
    exit 0
}
New-Item -ItemType Directory -Path $runtimeRoot -Force | Out-Null
$archivePath = Join-Path $runtimeRoot 'grafana.tar.gz'
$releaseUrl = 'https://dl.grafana.com/grafana/release/13.3.2/grafana_13.3.2_44555861735_windows_amd64.tar.gz'
& curl.exe --fail --location --retry 3 $releaseUrl -o $archivePath
if ($LASTEXITCODE -ne 0) { throw 'Grafana download failed' }
$expectedHash = '8545e8702b219220dddf687053ddfc0503f3acd5bb80a4a401daa2d5faae1056'
if ((Get-FileHash -LiteralPath $archivePath -Algorithm SHA256).Hash.ToLowerInvariant() -ne $expectedHash) {
    throw 'Grafana SHA256 mismatch'
}
# Resolve the physical directory; Windows tar refuses some directory junctions.
$physicalRuntime = (& node -e 'console.log(require("node:fs").realpathSync(process.argv[1]))' $runtimeRoot).Trim()
& tar.exe -xzf $archivePath -C $physicalRuntime
if ($LASTEXITCODE -ne 0) { throw 'Grafana extraction failed' }
Write-Host "Grafana ready: $grafanaRoot"
