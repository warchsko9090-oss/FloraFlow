# FloraFlow: Caddy HTTPS перед waitress :5000 (без CDN, трафик на белый IP)
#
# Перед первым запуском:
# 1) DNS у регистратора: A-запись домена → 95.31.41.191, без «прокси/CDN»
# 2) Скопируй env и укажи домен:
#      copy C:\Users\warch\Documents\FloraFlow\scripts\home-https.env.example $env:USERPROFILE\.floraflow\home-https.env
#      notepad $env:USERPROFILE\.floraflow\home-https.env
# 3) Keenetic → Переадресация портов:
#      TCP/80  → 80  на 192.168.1.33
#      TCP/443 → 443 на 192.168.1.33
#      старое 443→5000 — выключить
# 4) Файрвол (админ, один раз):
#      netsh advfirewall firewall add rule name="FloraFlow Caddy 80" dir=in action=allow protocol=TCP localport=80 profile=any
#      netsh advfirewall firewall add rule name="FloraFlow Caddy 443" dir=in action=allow protocol=TCP localport=443 profile=any
# 5) ERP уже слушает :5000 (start-local-erp.ps1)
# 6) Caddy: https://caddyserver.com/docs/install#windows  → caddy.exe в PATH или CADDY_EXE
#
# Запуск:
#   powershell -ExecutionPolicy Bypass -File C:\Users\warch\Documents\FloraFlow\scripts\start-caddy.ps1
#
# Логи: <repo>\logs\caddy\ (process + access, 7 дней).
# VPN: full-tunnel на этом ПК ломает доступ с LTE — не включай TUN на хосте сервера.

param(
  [string]$CaddyExe = "",
  [string]$EnvFile = ""
)

$ErrorActionPreference = "Stop"
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$caddyfile = Join-Path $scriptDir "Caddyfile"

. (Join-Path $scriptDir 'server-log.ps1')
$logPath = New-FloraFlowServiceLog -Service 'caddy'
$nativeLogRoot = Get-FloraFlowLogRoot
New-Item -ItemType Directory -Force -Path (Join-Path $nativeLogRoot 'caddy') | Out-Null
# Caddyfile {$FLORAFLOW_LOG_DIR}/caddy/... needs forward slashes on Windows
$env:FLORAFLOW_LOG_DIR = $nativeLogRoot -replace '\\', '/'
Add-FloraFlowLogBanner -Path $logPath -Message 'Caddy start'

if (-not $EnvFile) {
  $EnvFile = Join-Path $env:USERPROFILE ".floraflow\home-https.env"
}

function Import-DotEnv([string]$path) {
  if (-not (Test-Path $path)) { return $false }
  Get-Content $path | ForEach-Object {
    $line = $_.Trim()
    if (-not $line -or $line.StartsWith("#")) { return }
    $i = $line.IndexOf("=")
    if ($i -lt 1) { return }
    $k = $line.Substring(0, $i).Trim()
    $v = $line.Substring($i + 1).Trim()
    Set-Item -Path ("Env:" + $k) -Value $v
  }
  return $true
}

Write-Host "FloraFlow start-caddy" -ForegroundColor White
Add-FloraFlowLogLine -Path $logPath -Message "process log=$logPath access dir=$nativeLogRoot\caddy"

if (-not (Import-DotEnv $EnvFile)) {
  Add-FloraFlowLogLine -Path $logPath -Message "missing env $EnvFile"
  Write-Host "Нет $EnvFile" -ForegroundColor Red
  Write-Host "Скопируй scripts\home-https.env.example → %USERPROFILE%\.floraflow\home-https.env и укажи FLORAFLOW_DOMAIN"
  exit 1
}

# Dotenv may override; always re-assert path Caddyfile expects
$env:FLORAFLOW_LOG_DIR = (Get-FloraFlowLogRoot) -replace '\\', '/'

$domain = ($env:FLORAFLOW_DOMAIN -as [string]).Trim()
if (-not $domain -or $domain -match "example\.ru$" -or $domain -eq "твой.домен") {
  Add-FloraFlowLogLine -Path $logPath -Message "bad FLORAFLOW_DOMAIN='$domain'"
  Write-Host "Задай реальный FLORAFLOW_DOMAIN в $EnvFile (сейчас: '$domain')" -ForegroundColor Red
  exit 1
}

if (-not (Test-Path $caddyfile)) {
  Add-FloraFlowLogLine -Path $logPath -Message "missing Caddyfile $caddyfile"
  Write-Host "Не найден Caddyfile: $caddyfile" -ForegroundColor Red
  exit 1
}

# Найти caddy.exe
if (-not $CaddyExe) { $CaddyExe = $env:CADDY_EXE }
if (-not $CaddyExe) {
  $cmd = Get-Command caddy -ErrorAction SilentlyContinue
  if ($cmd) { $CaddyExe = $cmd.Source }
}
if (-not $CaddyExe) {
  $repoRoot = Split-Path $scriptDir
  $candidates = @(
    (Join-Path $repoRoot "tools\caddy.exe"),
    "$env:LOCALAPPDATA\Programs\Caddy\caddy.exe",
    "$env:ProgramFiles\Caddy\caddy.exe",
    "C:\Caddy\caddy.exe",
    (Join-Path $scriptDir "caddy.exe"),
    (Join-Path $repoRoot "caddy.exe")
  )
  foreach ($c in $candidates) {
    if ($c -and (Test-Path $c)) { $CaddyExe = $c; break }
  }
}
if (-not $CaddyExe -or -not (Test-Path $CaddyExe)) {
  Add-FloraFlowLogLine -Path $logPath -Message 'caddy.exe not found'
  Write-Host "caddy.exe не найден. Установи Caddy или задай CADDY_EXE=путь\caddy.exe" -ForegroundColor Red
  Write-Host "https://caddyserver.com/docs/install#windows"
  exit 1
}

# ERP должен слушать 5000
try {
  $r = Invoke-WebRequest -Uri "http://127.0.0.1:5000/login" -UseBasicParsing -TimeoutSec 5
  Write-Host "ERP :5000 → $($r.StatusCode)" -ForegroundColor Green
  Add-FloraFlowLogLine -Path $logPath -Message "ERP :5000 → $($r.StatusCode)"
} catch {
  Write-Host "WARN: ERP на :5000 не отвечает — сначала start-local-erp.ps1" -ForegroundColor Yellow
  Add-FloraFlowLogLine -Path $logPath -Message 'WARN ERP :5000 not responding'
}

Write-Host "DOMAIN=$domain"
Write-Host "Caddyfile=$caddyfile"
Write-Host "Caddy=$CaddyExe"
Write-Host "FLORAFLOW_LOG_DIR=$($env:FLORAFLOW_LOG_DIR)"
Write-Host "Слушает :80/:443 и :8443 → reverse_proxy 127.0.0.1:5000 (ERP только loopback)"
Write-Host "После выдачи сертификата: https://$domain/login  или  https://$domain:8443/login"
Write-Host ""

Add-FloraFlowLogLine -Path $logPath -Message "run DOMAIN=$domain Caddy=$CaddyExe"
$code = Invoke-FloraFlowLoggedCommand -LogPath $logPath -Command {
  & $CaddyExe run --config $caddyfile --adapter caddyfile
}
Add-FloraFlowLogBanner -Path $logPath -Message ("Caddy exit $code")
exit $code
