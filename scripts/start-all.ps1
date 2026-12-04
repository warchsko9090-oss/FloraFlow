#Requires -Version 5.1
<#
  FloraFlow — start production stack via scheduled tasks (same as desktop START-ALL).
  Ensures log dirs + Logs-Cleanup + Full-Daily-Backup + TG-Socks-Watchdog
  + Shop-Heartbeat tasks are registered, then delegates to
  tools\desktop-controls\FloraFlow-START-ALL.ps1 when present.
#>
param(
  [switch]$SkipEnsureOpsTasks
)

$ErrorActionPreference = 'Continue'
$Host.UI.RawUI.WindowTitle = 'FloraFlow START-ALL'

if (-not $SkipEnsureOpsTasks) {
  $ensure = Join-Path $PSScriptRoot 'ensure-server-ops-tasks.ps1'
  if (Test-Path -LiteralPath $ensure) {
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $ensure
  } else {
    . (Join-Path $PSScriptRoot 'server-log.ps1')
    $logRoot = Get-FloraFlowLogRoot
    New-Item -ItemType Directory -Force -Path $logRoot | Out-Null
    Write-Host "Logs → $logRoot (keep $(Get-FloraFlowKeepDays) days)"
  }
}

$desktop = Join-Path (Split-Path -Parent $PSScriptRoot) 'tools\desktop-controls\FloraFlow-START-ALL.ps1'
if (Test-Path -LiteralPath $desktop) {
  $env:FLORAFLOW_START_ALL_NO_PAUSE = '1'
  & $desktop
  return
}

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

Write-Host ''
Write-Host '=== FloraFlow START-ALL ===' -ForegroundColor Cyan
Start-FfTask 'FloraFlow-TG-SocksEgress'
Start-FfTask 'FloraFlow-ERP'
Start-FfTask 'FloraFlow-Shop'
Start-FfTask 'FloraFlow-Caddy'
Start-FfTask 'FloraFlow-Failover-Watch'
Start-FfTask 'FloraFlow-EgressProxy'

Write-Host ''
Write-Host 'Ждём порты...' -ForegroundColor White
for ($i = 1; $i -le 30; $i++) {
  $missing = @()
  foreach ($pair in @(
      @{ P = 5000; N = 'ERP' },
      @{ P = 5001; N = 'Shop' },
      @{ P = 80; N = 'Caddy:80' }
    )) {
    if (-not (Test-Port $pair.P)) { $missing += $pair.N }
  }
  if (-not $missing) { break }
  Start-Sleep -Seconds 1
}

foreach ($p in @(5432, 5000, 5001, 80, 443)) {
  if (Test-Port $p) { Write-Ok (":{0} LISTENING" -f $p) }
  else { Write-Warn (":{0} не слушается" -f $p) }
}
