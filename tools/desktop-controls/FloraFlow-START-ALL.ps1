#Requires -Version 5.1
<#
  FloraFlow — ВКЛЮЧИТЬ всё нужное для продакшена:
  Postgres, Tailscale, ERP, Shop, Caddy, Failover-Watch.
  Happ/full-tunnel НЕ включаем (ломает входящий HTTPS).
  Логи: C:\FloraFlow\logs\ (7 дней). Полный бэкап: D:\FloraFlow-backups\YYYY-MM-DD\ (03:00, 7 дней).
#>
$ErrorActionPreference = 'Continue'
$Host.UI.RawUI.WindowTitle = 'FloraFlow ВКЛЮЧИТЬ'

function Write-Ok($m) { Write-Host "OK  $m" -ForegroundColor Green }
function Write-Warn($m) { Write-Host "WARN $m" -ForegroundColor Yellow }
function Write-Fail($m) { Write-Host "FAIL $m" -ForegroundColor Red }
function Test-Port([int]$port) {
  return [bool](Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)
}
function Start-FfTask([string]$name) {
  $t = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
  if (-not $t) { Write-Warn "Нет задачи $name"; return }
  if ($t.State -eq 'Running') { Write-Ok "Задача $name уже Running"; return }
  try {
    Start-ScheduledTask -TaskName $name -ErrorAction Stop
    Write-Ok "Запущена задача $name"
  } catch {
    Write-Fail "$name : $($_.Exception.Message)"
  }
}

$AppRoot = 'C:\FloraFlow'
$hereControls = $PSScriptRoot
if ($hereControls -and (Test-Path (Join-Path (Split-Path $hereControls) '..\scripts'))) {
  # tools\desktop-controls → repo root
  $repoGuess = Split-Path (Split-Path $hereControls)
  if (Test-Path (Join-Path $repoGuess 'scripts\ensure-server-ops-tasks.ps1')) {
    $AppRoot = $repoGuess
  }
}

Write-Host ''
Write-Host '=== FloraFlow ВКЛЮЧИТЬ ===' -ForegroundColor Cyan
Write-Host ("Время: {0}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'))
Write-Host ''

# 0) After power-loss: re-ensure log dirs + Logs-Cleanup + Full-Daily-Backup + TG-Socks-Watchdog + Shop-Heartbeat schtasks
$ensure = Join-Path $AppRoot 'scripts\ensure-server-ops-tasks.ps1'
if (Test-Path -LiteralPath $ensure) {
  try {
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $ensure
  } catch {
    Write-Warn "ensure-server-ops-tasks: $($_.Exception.Message)"
  }
} else {
  $logRoot = Join-Path $AppRoot 'logs'
  try {
    New-Item -ItemType Directory -Force -Path $logRoot | Out-Null
    Write-Ok "Логи → $logRoot (erp/shop/caddy/failover, 7 дней)"
  } catch {
    Write-Warn "Не удалось создать $logRoot : $($_.Exception.Message)"
  }
}

# 1) Postgres
$pg = Get-Service -Name 'postgresql*' -ErrorAction SilentlyContinue | Select-Object -First 1
if (-not $pg) {
  Write-Warn 'Служба PostgreSQL не найдена'
} elseif ($pg.Status -eq 'Running') {
  Write-Ok ("Postgres {0} Running" -f $pg.Name)
} else {
  Write-Host ("Стартую Postgres {0}..." -f $pg.Name)
  try {
    Start-Service $pg.Name
    Start-Sleep -Seconds 3
    $pg.Refresh()
    if ($pg.Status -eq 'Running') { Write-Ok ("Postgres {0}" -f $pg.Name) }
    else { Write-Fail ("Postgres статус {0}" -f $pg.Status) }
  } catch { Write-Fail $_.Exception.Message }
}

# 2) Tailscale (удалённый доступ)
$ts = Get-Service -Name 'Tailscale' -ErrorAction SilentlyContinue
if ($ts) {
  if ($ts.Status -ne 'Running') {
    try { Start-Service Tailscale; Start-Sleep 2; Write-Ok 'Tailscale' }
    catch { Write-Fail ("Tailscale: {0}" -f $_.Exception.Message) }
  } else { Write-Ok 'Tailscale Running' }
}

# 3) Local Telegram SOCKS before ERP (START-ALL path, not only AtStartup)
Start-FfTask 'FloraFlow-TG-SocksEgress'

# 4) Apps via scheduler
Start-FfTask 'FloraFlow-ERP'
Start-FfTask 'FloraFlow-Shop'
Start-FfTask 'FloraFlow-Caddy'
Start-FfTask 'FloraFlow-Failover-Watch'
# LAN SOCKS для Telegram с ERP (если задача есть)
Start-FfTask 'FloraFlow-EgressProxy'

Write-Host ''
Write-Host 'Ждём порты...' -ForegroundColor White
$need = @{ 5432 = 'Postgres'; 5000 = 'ERP'; 5001 = 'Shop'; 80 = 'Caddy:80'; 443 = 'Caddy:443' }
for ($i = 1; $i -le 30; $i++) {
  $missing = @()
  foreach ($p in $need.Keys) {
    if (-not (Test-Port $p)) { $missing += $need[$p] }
  }
  if (-not $missing) { break }
  Start-Sleep -Seconds 1
  if ($i % 5 -eq 0) { Write-Host ("  ... ещё нет: {0} ({1}/30)" -f ($missing -join ', '), $i) }
}

Write-Host ''
foreach ($p in @(5432, 5000, 5001, 80, 443, 3389)) {
  if (Test-Port $p) { Write-Ok (":{0} LISTENING" -f $p) }
  else { Write-Warn (":{0} не слушается" -f $p) }
}

$vpn = Get-Process -ErrorAction SilentlyContinue | Where-Object { @('Happ', 'happd', 'xray') -contains $_.ProcessName }
if ($vpn) {
  Write-Warn 'На сервере виден Happ/xray — для прода лучше выключить (ломает входящий сайт).'
}

Write-Host ''
Write-Host 'Готово. Сайт: https://knyajestvo.ru/  ERP: https://erp.floraflow.netcraze.link/' -ForegroundColor Cyan
Write-Host 'Ошибки: Get-Content C:\FloraFlow\logs\erp\erp-$(Get-Date -Format yyyy-MM-dd).log -Tail 80' -ForegroundColor DarkGray
Write-Host 'Бэкапы: D:\FloraFlow-backups\YYYY-MM-DD\  (задача FloraFlow-Full-Daily-Backup, 03:00)' -ForegroundColor DarkGray
if ($Host.Name -eq 'ConsoleHost' -and -not $env:FLORAFLOW_START_ALL_NO_PAUSE) {
  Read-Host 'Enter — закрыть'
}
