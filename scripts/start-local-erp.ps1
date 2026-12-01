# Start FloraFlow ERP on this PC (local Postgres)
# HTTPS с домена: Caddy (scripts\start-caddy.ps1) + %USERPROFILE%\.floraflow\home-https.env (BEHIND_PROXY=1)
# VPN full-tunnel на этом ПК ломает доступ с LTE — не держи TUN на хосте сервера.
#
# Слушает ТОЛЬКО 127.0.0.1:5000 — снаружи только через Caddy.
# Логи: <repo>\logs\erp\erp-YYYY-MM-DD.log (7 дней).
$ErrorActionPreference = "Stop"
# App root = parent of scripts\ (C:\FloraFlow на сервере, dev-путь на рабочем ПК)
Set-Location (Split-Path -Parent $PSScriptRoot)

. (Join-Path $PSScriptRoot 'server-log.ps1')
$logPath = New-FloraFlowServiceLog -Service 'erp'
Add-FloraFlowLogBanner -Path $logPath -Message 'ERP start'

function Import-DotEnv([string]$path) {
  if (-not (Test-Path $path)) { return }
  Get-Content $path | ForEach-Object {
    $line = $_.Trim()
    if (-not $line -or $line.StartsWith("#")) { return }
    $i = $line.IndexOf("=")
    if ($i -lt 1) { return }
    Set-Item -Path ("Env:" + $line.Substring(0, $i).Trim()) -Value $line.Substring($i + 1).Trim()
  }
}

Import-DotEnv "$env:USERPROFILE\.floraflow\local-pg.env"
Import-DotEnv "$env:USERPROFILE\.floraflow\home-https.env"

if (-not $env:SECRET_KEY -or $env:SECRET_KEY -in @('my_secret_key_123', 'floraflow-local-home-2026', 'change-me')) {
  Add-FloraFlowLogLine -Path $logPath -Message 'SECRET_KEY missing or weak — refuse start'
  Write-Host "SECRET_KEY отсутствует или слабый. Задай в %USERPROFILE%\.floraflow\local-pg.env" -ForegroundColor Red
  Write-Host "  python -c `"import secrets; print(secrets.token_hex(32))`""
  exit 1
}
$env:DISABLE_AI_SEED = "1"
$env:FLASK_ENV = "production"
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUNBUFFERED = "1"

# Secure-cookies (BEHIND_PROXY) только при реальном домене — иначе http://127.0.0.1:5000 не залогинит
$dom = ""
if ($env:FLORAFLOW_DOMAIN) { $dom = $env:FLORAFLOW_DOMAIN.Trim() }
$domainReady = $dom -and ($dom -notmatch 'example\.ru$')
if ($domainReady) {
  $env:BEHIND_PROXY = "1"
} else {
  Remove-Item Env:BEHIND_PROXY -ErrorAction SilentlyContinue
}

$proxyNote = if ($env:BEHIND_PROXY -match '^(1|true|yes)$') { "BEHIND_PROXY=1 HTTPS/$dom" } else { "BEHIND_PROXY off (local http ok)" }
Add-FloraFlowLogLine -Path $logPath -Message "DATABASE_URL host local, $proxyNote, listen 127.0.0.1:5000, log=$logPath"
$code = Invoke-FloraFlowLoggedCommand -LogPath $logPath -Command {
  python -u -m waitress --listen=127.0.0.1:5000 --threads=8 run:app
}
Add-FloraFlowLogBanner -Path $logPath -Message ("ERP exit $code")
exit $code
