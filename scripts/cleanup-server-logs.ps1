#Requires -Version 5.1
<#
.SYNOPSIS
  Delete FloraFlow server logs older than KeepDays (default 7).

.EXAMPLE
  .\scripts\cleanup-server-logs.ps1
  .\scripts\cleanup-server-logs.ps1 -RegisterSchedule
  .\scripts\cleanup-server-logs.ps1 -UnregisterSchedule
#>
param(
  [int]$KeepDays = 0,
  [string]$LogRoot = '',
  [switch]$RegisterSchedule,
  [switch]$UnregisterSchedule,
  [string]$ScheduleTime = '04:10'
)

$ErrorActionPreference = 'Stop'
$TaskName = 'FloraFlow-Logs-Cleanup'

. (Join-Path $PSScriptRoot 'server-log.ps1')

if ($UnregisterSchedule) {
  Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
  Write-Host "Task '$TaskName' removed (if it existed)." -ForegroundColor Yellow
  return
}

if ($RegisterSchedule) {
  $scriptPath = $PSCommandPath
  if (-not $scriptPath) { $scriptPath = $MyInvocation.MyCommand.Path }
  $action = New-ScheduledTaskAction -Execute 'powershell.exe' `
    -Argument "-NoProfile -ExecutionPolicy Bypass -File `"$scriptPath`""
  $trigger = New-ScheduledTaskTrigger -Daily -At $ScheduleTime
  $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
  $principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited
  Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
    -Settings $settings -Principal $principal -Force | Out-Null
  Write-Host "Task '$TaskName' created: daily at $ScheduleTime" -ForegroundColor Green
  return
}

if ($LogRoot) { $env:FLORAFLOW_LOG_DIR = $LogRoot }
if ($KeepDays -gt 0) { $env:FLORAFLOW_LOG_KEEP_DAYS = "$KeepDays" }

$root = Get-FloraFlowLogRoot
$days = Get-FloraFlowKeepDays
New-Item -ItemType Directory -Force -Path $root | Out-Null
Write-Host "Pruning logs under $root older than $days days"

$removed = 0
Get-ChildItem -LiteralPath $root -Directory -ErrorAction SilentlyContinue | ForEach-Object {
  $before = @(Get-ChildItem -LiteralPath $_.FullName -File -ErrorAction SilentlyContinue)
  Remove-FloraFlowOldLogs -Directory $_.FullName -KeepDays $days
  $after = @(Get-ChildItem -LiteralPath $_.FullName -File -ErrorAction SilentlyContinue)
  $delta = $before.Count - $after.Count
  if ($delta -gt 0) {
    Write-Host ("  {0}: removed {1}" -f $_.Name, $delta)
    $removed += $delta
  }
}
# orphaned flat logs in root
Remove-FloraFlowOldLogs -Directory $root -KeepDays $days
Write-Host "Done. Removed ~$removed file(s)."
