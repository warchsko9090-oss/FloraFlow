# Point home ERP Telegram egress at local SOCKS (127.0.0.1:10808).
# Removes work-PC relay 192.168.1.33:18080 from local-pg.env.
#
#   powershell -File scripts\set-home-tg-local-socks.ps1
#   powershell -File scripts\set-home-tg-local-socks.ps1 -RestartErp

[CmdletBinding()]
param(
  [switch]$RestartErp,
  [string]$EnvPath = $(Join-Path $env:USERPROFILE ".floraflow\local-pg.env"),
  [string]$Proxy = "socks5h://127.0.0.1:10808"
)

$ErrorActionPreference = "Stop"
if (-not (Test-Path $EnvPath)) { throw "Missing $EnvPath" }

$keys = @("TG_PROXY", "HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "https_proxy", "http_proxy", "all_proxy")
$lines = Get-Content $EnvPath
$seen = @{}
$out = foreach ($line in $lines) {
  $trim = $line.Trim()
  if (-not $trim -or $trim.StartsWith("#")) { $line; continue }
  $i = $trim.IndexOf("=")
  if ($i -lt 1) { $line; continue }
  $k = $trim.Substring(0, $i).Trim()
  if ($keys -contains $k) {
    $seen[$k] = $true
    "$k=$Proxy"
  } else {
    $line
  }
}
foreach ($k in @("TG_PROXY", "HTTPS_PROXY", "HTTP_PROXY")) {
  if (-not $seen.ContainsKey($k)) {
    $out += "$k=$Proxy"
  }
}
# Keep LAN/direct hosts out of the proxy
if (-not ($out | Where-Object { $_ -match '^NO_PROXY=' })) {
  $out += "NO_PROXY=localhost,127.0.0.1,::1,192.168.1.0/24,.local,amvera.tech,amvera.ru"
}

$bak = "$EnvPath.bak-tg-socks-$(Get-Date -Format 'yyyyMMdd-HHmmss')"
Copy-Item $EnvPath $bak
Set-Content -Path $EnvPath -Value $out -Encoding utf8
Write-Host "Updated $EnvPath (backup $bak)"
Write-Host "TG_* / HTTP(S)_PROXY -> $Proxy"

if ($RestartErp) {
  Write-Host "Restarting ERP (kill waitress on :5000, start scripts\start-local-erp.ps1)..."
  $owners = Get-NetTCPConnection -LocalPort 5000 -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique
  foreach ($opid in $owners) {
    Stop-Process -Id $opid -Force -ErrorAction SilentlyContinue
  }
  Start-Sleep -Seconds 2
  $repo = Split-Path -Parent $PSScriptRoot
  if (-not (Test-Path (Join-Path $repo "scripts\start-local-erp.ps1"))) {
    $repo = "C:\FloraFlow"
  }
  Start-Process -FilePath "powershell.exe" `
    -ArgumentList "-NoProfile -ExecutionPolicy Bypass -File `"$repo\scripts\start-local-erp.ps1`"" `
    -WorkingDirectory $repo -WindowStyle Hidden
  Write-Host "ERP start launched from $repo"
}
