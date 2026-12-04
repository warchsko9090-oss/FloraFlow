#Requires -Version 5.1
<#
.SYNOPSIS
  Idempotent: ensure log dirs + FloraFlow-Logs-Cleanup + FloraFlow-Full-Daily-Backup
  + FloraFlow-TG-Socks-Watchdog + FloraFlow-Shop-Heartbeat are registered.
  Safe to call from START-ALL after every power-cycle / cold start.

.EXAMPLE
  powershell -NoProfile -ExecutionPolicy Bypass -File C:\FloraFlow\scripts\ensure-server-ops-tasks.ps1
#>
param(
  [string]$AppRoot = '',
  [string]$LogRoot = '',
  [string]$BackupRoot = 'D:\FloraFlow-backups',
  [string]$BackupScheduleTime = '03:00',
  [switch]$SkipBackupRegister,
  [switch]$SkipLogCleanupRegister,
  [switch]$SkipTgSocksWatchdogRegister,
  [switch]$SkipShopHeartbeatRegister
)

$ErrorActionPreference = 'Continue'
if (-not $AppRoot) {
  $AppRoot = Split-Path -Parent $PSScriptRoot
}

function Write-Ok($m) { Write-Host "OK  $m" -ForegroundColor Green }
function Write-Warn($m) { Write-Host "WARN $m" -ForegroundColor Yellow }

# --- log helper ---
$serverLog = Join-Path $PSScriptRoot 'server-log.ps1'
if (Test-Path -LiteralPath $serverLog) {
  . $serverLog
  if (-not $LogRoot) { $LogRoot = Get-FloraFlowLogRoot }
} elseif (-not $LogRoot) {
  $LogRoot = Join-Path $AppRoot 'logs'
}

try {
  New-Item -ItemType Directory -Force -Path $LogRoot | Out-Null
  foreach ($sub in @('erp', 'shop', 'caddy', 'failover', 'tg-socks')) {
    New-Item -ItemType Directory -Force -Path (Join-Path $LogRoot $sub) | Out-Null
  }
  [Environment]::SetEnvironmentVariable('FLORAFLOW_LOG_DIR', $LogRoot, 'User')
  $env:FLORAFLOW_LOG_DIR = $LogRoot
  Write-Ok "Log dirs → $LogRoot\{erp,shop,caddy,failover,tg-socks}"
} catch {
  Write-Warn "Log dirs: $($_.Exception.Message)"
}

# Prefer D: for backups when present
try {
  if (Test-Path -LiteralPath 'D:\') {
    New-Item -ItemType Directory -Force -Path $BackupRoot | Out-Null
    New-Item -ItemType Directory -Force -Path (Join-Path $BackupRoot '_logs') | Out-Null
    Write-Ok "Backup root → $BackupRoot"
  } else {
    Write-Warn 'D: not found — backup script will fail until D: exists or FLORAFLOW_BACKUP_ROOT is set'
  }
} catch {
  Write-Warn "Backup root: $($_.Exception.Message)"
}

if (-not $SkipLogCleanupRegister) {
  $cleanup = Join-Path $PSScriptRoot 'cleanup-server-logs.ps1'
  if (Test-Path -LiteralPath $cleanup) {
    try {
      & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $cleanup -RegisterSchedule
      Write-Ok 'FloraFlow-Logs-Cleanup registered/refreshed'
    } catch {
      Write-Warn "Logs-Cleanup register: $($_.Exception.Message)"
    }
  } else {
    Write-Warn "Missing $cleanup"
  }
}

if (-not $SkipBackupRegister) {
  $full = Join-Path $PSScriptRoot 'backup-full-daily.ps1'
  if (Test-Path -LiteralPath $full) {
    try {
      & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $full `
        -RegisterSchedule -ScheduleTime $BackupScheduleTime
      Write-Ok "FloraFlow-Full-Daily-Backup registered/refreshed ($BackupScheduleTime)"
    } catch {
      Write-Warn "Full-Backup register: $($_.Exception.Message)"
    }
  } else {
    Write-Warn "Missing $full"
  }
}

if (-not $SkipTgSocksWatchdogRegister) {
  $wd = Join-Path $PSScriptRoot 'tg-socks-watchdog.ps1'
  if (Test-Path -LiteralPath $wd) {
    try {
      & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $wd -RegisterSchedule
      Write-Ok 'FloraFlow-TG-Socks-Watchdog registered/refreshed (every 30 min)'
    } catch {
      Write-Warn "TG-Socks-Watchdog register: $($_.Exception.Message)"
    }
  } else {
    Write-Warn "Missing $wd"
  }
}

if (-not $SkipShopHeartbeatRegister) {
  $hb = Join-Path $PSScriptRoot 'shop-heartbeat.ps1'
  if (Test-Path -LiteralPath $hb) {
    try {
      & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $hb -RegisterSchedule
      Write-Ok 'FloraFlow-Shop-Heartbeat registered/refreshed (every 3 min)'
    } catch {
      Write-Warn "Shop-Heartbeat register: $($_.Exception.Message)"
    }
  } else {
    Write-Warn "Missing $hb"
  }
}

# Show task presence (no secrets)
foreach ($name in @(
    'FloraFlow-Logs-Cleanup',
    'FloraFlow-Full-Daily-Backup',
    'FloraFlow-TG-SocksEgress',
    'FloraFlow-TG-Socks-Watchdog',
    'FloraFlow-Shop-Heartbeat',
    'FloraFlow-Shop'
  )) {
  $t = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
  if ($t) {
    Write-Ok ("Task {0} = {1}" -f $name, $t.State)
  } else {
    Write-Warn "Task $name not found"
  }
}
