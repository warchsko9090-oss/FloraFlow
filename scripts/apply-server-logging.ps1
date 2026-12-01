#Requires -Version 5.1
<#
.SYNOPSIS
  On the HOME SERVER: register log cleanup + carefully restart ERP/Shop/Caddy
  so new logging wrappers take effect. Verifies health after.

.EXAMPLE
  powershell -NoProfile -ExecutionPolicy Bypass -File C:\FloraFlow\scripts\apply-server-logging.ps1
#>
param(
  [switch]$SkipRestart,
  [switch]$SkipShop,
  [switch]$SkipCaddy
)

$ErrorActionPreference = 'Continue'
$AppRoot = Split-Path -Parent $PSScriptRoot

. (Join-Path $PSScriptRoot 'server-log.ps1')
$logRoot = Get-FloraFlowLogRoot
New-Item -ItemType Directory -Force -Path $logRoot | Out-Null
Write-Host "Log root: $logRoot"

# Register daily cleanup (idempotent)
try {
  & (Join-Path $PSScriptRoot 'cleanup-server-logs.ps1') -RegisterSchedule
} catch {
  Write-Host "cleanup register: $($_.Exception.Message)" -ForegroundColor Yellow
}

function Test-UrlOk([string]$url) {
  try {
    $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 8
    return ($r.StatusCode -ge 200 -and $r.StatusCode -lt 500)
  } catch {
    if ($_.Exception.Response) {
      try { return ([int]$_.Exception.Response.StatusCode) -lt 500 } catch { return $false }
    }
    return $false
  }
}

function Restart-Ff([string]$name, [int]$port = 0) {
  $t = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
  if (-not $t) {
    Write-Host "SKIP no task $name" -ForegroundColor Yellow
    return
  }
  Write-Host "Restart $name ..."
  Stop-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
  Start-Sleep -Seconds 2
  if ($port -gt 0) {
    Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
      ForEach-Object { Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue }
  }
  if ($name -eq 'FloraFlow-Caddy') {
    Get-Process caddy -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
  }
  Start-ScheduledTask -TaskName $name
}

if (-not $SkipRestart) {
  Restart-Ff 'FloraFlow-ERP' 5000
  if (-not $SkipShop) { Restart-Ff 'FloraFlow-Shop' 5001 }
  if (-not $SkipCaddy) { Restart-Ff 'FloraFlow-Caddy' 0 }

  Write-Host 'Waiting for health...'
  $ok = $false
  for ($i = 1; $i -le 40; $i++) {
    Start-Sleep -Seconds 1
    $erp = Test-UrlOk 'http://127.0.0.1:5000/login'
    $shop = $SkipShop -or (Test-UrlOk 'http://127.0.0.1:5001/health') -or (Test-UrlOk 'http://127.0.0.1:5001/')
    if ($erp -and $shop) { $ok = $true; break }
    if ($i % 5 -eq 0) {
      Write-Host ("  ... erp={0} shop={1} ({2}/40)" -f $erp, $shop, $i)
    }
  }

  $stamp = Get-Date -Format 'yyyy-MM-dd'
  Write-Host ''
  if ($ok) {
    Write-Host 'Health OK after restart' -ForegroundColor Green
  } else {
    Write-Host 'Health CHECK FAILED — inspect logs' -ForegroundColor Red
  }
  Write-Host "ERP log:  $logRoot\erp\erp-$stamp.log"
  Write-Host "Shop log: $logRoot\shop\shop-$stamp.log"
  Write-Host "Caddy:    $logRoot\caddy\"
  if (-not $ok) { exit 1 }
} else {
  Write-Host 'SkipRestart: scripts updated; restart tasks later to enable logging.' -ForegroundColor Yellow
}
