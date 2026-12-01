# Start knyajestvo shop on this PC (local Postgres, loopback only)
# Env: %USERPROFILE%\.floraflow\shop.env
# Caddy: knyajestvo.ru → 127.0.0.1:5001
# Логи: <FloraFlow-repo>\logs\shop\shop-YYYY-MM-DD.log (7 дней).
$ErrorActionPreference = "Stop"
$shopRoot = "C:\FloraFlow-Shop"
if (-not (Test-Path (Join-Path $shopRoot "wsgi.py"))) {
  Write-Host "Нет $shopRoot\wsgi.py — сначала скопируй knyajestvo-code" -ForegroundColor Red
  exit 1
}

. (Join-Path $PSScriptRoot 'server-log.ps1')
$logPath = New-FloraFlowServiceLog -Service 'shop'
Add-FloraFlowLogBanner -Path $logPath -Message 'Shop start'

Set-Location $shopRoot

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

Import-DotEnv "$env:USERPROFILE\.floraflow\shop.env"
Import-DotEnv "$env:USERPROFILE\.floraflow\home-https.env"

if (-not $env:DATABASE_URL) {
  Add-FloraFlowLogLine -Path $logPath -Message 'DATABASE_URL missing in shop.env'
  Write-Host "DATABASE_URL не задан в shop.env" -ForegroundColor Red
  exit 1
}
if (-not $env:SECRET_KEY -or $env:SECRET_KEY -in @('my_secret_key_123', 'change-me', 'замените-на-случайную-строку')) {
  Add-FloraFlowLogLine -Path $logPath -Message 'SECRET_KEY weak/empty in shop.env'
  Write-Host "SECRET_KEY слабый/пустой в shop.env" -ForegroundColor Red
  exit 1
}

$env:FLASK_ENV = "production"
$env:BEHIND_PROXY = "1"
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
$env:PYTHONUNBUFFERED = "1"
$env:DISABLE_AI_SEED = "1"
$env:DISABLE_SCHEDULER = "1"

$erpBase = ($env:ERP_PUBLIC_BASE_URL -as [string]).Trim().TrimEnd('/')
Add-FloraFlowLogLine -Path $logPath -Message "Shop DATABASE_URL local, ERP_PUBLIC_BASE_URL=$erpBase, listen 127.0.0.1:5001, log=$logPath"
$code = Invoke-FloraFlowLoggedCommand -LogPath $logPath -Command {
  python -u -m waitress --listen=127.0.0.1:5001 --threads=4 wsgi:app
}
Add-FloraFlowLogBanner -Path $logPath -Message ("Shop exit $code")
exit $code
