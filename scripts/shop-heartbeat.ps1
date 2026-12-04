#Requires -Version 5.1
<#
.SYNOPSIS
  Lightweight Shop liveness: GET http://127.0.0.1:5001/ every few minutes.
  Append one heartbeat line; on fail write a death dump and optionally restart Shop.

.DESCRIPTION
  Safe / tiny load — no ProcMon, ETW, or continuous tracing.
  Heartbeat: C:\FloraFlow\logs\shop\heartbeat-YYYY-MM-DD.log
  Death dump: C:\FloraFlow\logs\shop\shop-death-YYYYMMDD-HHMMSS.log
  Restart rate-limit: max 1 per RestartCooldownMinutes (default 10).

.EXAMPLE
  .\scripts\shop-heartbeat.ps1
  .\scripts\shop-heartbeat.ps1 -RegisterSchedule
  .\scripts\shop-heartbeat.ps1 -CheckOnly
#>
param(
  [switch]$RegisterSchedule,
  [switch]$UnregisterSchedule,
  [switch]$CheckOnly,
  [switch]$NoRestart,
  [int]$IntervalMinutes = 3,
  [int]$HttpTimeoutSec = 2,
  [int]$RestartCooldownMinutes = 10,
  [int]$EventLookbackMinutes = 15,
  [int]$ShopLogTailLines = 80,
  [string]$AppRoot = '',
  [string]$ShopUrl = 'http://127.0.0.1:5001/',
  [int]$ShopPort = 5001
)

$ErrorActionPreference = 'Stop'
$TaskName = 'FloraFlow-Shop-Heartbeat'
$ShopTaskName = 'FloraFlow-Shop'

if (-not $AppRoot) {
  $AppRoot = Split-Path -Parent $PSScriptRoot
  if (-not (Test-Path -LiteralPath (Join-Path $AppRoot 'scripts'))) {
    $AppRoot = 'C:\FloraFlow'
  }
}

$script:ShopLogDir = $null
$script:HeartbeatPath = $null

function Get-ShopLogDir {
  $serverLog = Join-Path $PSScriptRoot 'server-log.ps1'
  if (Test-Path -LiteralPath $serverLog) {
    . $serverLog
    return (Initialize-FloraFlowLogDir -Service 'shop')
  }
  $dir = Join-Path $AppRoot 'logs\shop'
  New-Item -ItemType Directory -Force -Path $dir | Out-Null
  return $dir
}

function Write-HbLine([string]$Message) {
  $line = '{0:yyyy-MM-dd HH:mm:ss} {1}' -f (Get-Date), $Message
  Write-Host $line
  if ($script:HeartbeatPath) {
    try { Add-Content -LiteralPath $script:HeartbeatPath -Value $line -Encoding UTF8 } catch {}
  }
}

function Get-ShopListenerPid {
  $conn = Get-NetTCPConnection -LocalPort $ShopPort -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalAddress -in @('127.0.0.1', '0.0.0.0', '::1', '::') } |
    Select-Object -First 1
  if ($conn) { return [int]$conn.OwningProcess }
  return $null
}

function Test-ShopHttp {
  param([int]$TimeoutSec = 2)
  $sw = [System.Diagnostics.Stopwatch]::StartNew()
  try {
    # HttpWebRequest: reliable short timeout on PS 5.1 (IWR -TimeoutSec is flaky under 5s).
    $req = [System.Net.HttpWebRequest]::Create($ShopUrl)
    $req.Method = 'GET'
    $req.Timeout = [Math]::Max(500, $TimeoutSec * 1000)
    $req.ReadWriteTimeout = $req.Timeout
    $req.AllowAutoRedirect = $true
    $req.UserAgent = 'FloraFlow-Shop-Heartbeat/1.0'
    $resp = $null
    try {
      $resp = $req.GetResponse()
      $code = [int]$resp.StatusCode
      return @{ Ok = ($code -eq 200); Status = $code; Detail = 'http'; ElapsedMs = $sw.ElapsedMilliseconds }
    } finally {
      if ($resp) { $resp.Close() }
    }
  } catch [System.Net.WebException] {
    $ex = $_.Exception
    $code = 0
    if ($ex.Response -and $ex.Response.StatusCode) {
      try { $code = [int]$ex.Response.StatusCode } catch { $code = 0 }
      try { $ex.Response.Close() } catch {}
    }
    $detail = if ($code -gt 0) { "http_status=$code" } else { ($ex.Status.ToString() + ' ' + $ex.Message) }
    if ($detail.Length -gt 120) { $detail = $detail.Substring(0, 120) }
    return @{
      Ok = $false
      Status = $code
      Detail = $detail
      ElapsedMs = $sw.ElapsedMilliseconds
    }
  } catch {
    $msg = $_.Exception.Message
    if ($msg.Length -gt 120) { $msg = $msg.Substring(0, 120) }
    return @{ Ok = $false; Status = 0; Detail = $msg; ElapsedMs = $sw.ElapsedMilliseconds }
  }
}

function Get-ShopTaskSnapshot {
  $t = Get-ScheduledTask -TaskName $ShopTaskName -ErrorAction SilentlyContinue
  if (-not $t) { return "Task ${ShopTaskName}: NOT FOUND" }
  $info = $t | Get-ScheduledTaskInfo
  $lines = @(
    "Task=$ShopTaskName State=$($t.State) RestartCount=$($t.Settings.RestartCount) RestartInterval=$($t.Settings.RestartInterval)"
    "LastRun=$($info.LastRunTime) LastResult=$($info.LastTaskResult) NextRun=$($info.NextRunTime)"
    "Action=$(($t.Actions | ForEach-Object { "$($_.Execute) $($_.Arguments)" }) -join ' | ')"
  )
  return ($lines -join [Environment]::NewLine)
}

function Get-RecentWinEvents([int]$Minutes = 15) {
  $since = (Get-Date).AddMinutes(-[Math]::Abs($Minutes))
  $out = New-Object System.Collections.Generic.List[string]
  foreach ($logName in @('Application', 'System')) {
    $out.Add("--- Event Log: $logName (since $since) ---")
    try {
      $events = Get-WinEvent -FilterHashtable @{
        LogName   = $logName
        StartTime = $since
      } -MaxEvents 40 -ErrorAction Stop
      foreach ($e in @($events)) {
        $msg = ($e.Message -replace '\s+', ' ').Trim()
        if ($msg.Length -gt 240) { $msg = $msg.Substring(0, 240) + '...' }
        $out.Add(('{0:yyyy-MM-dd HH:mm:ss} [{1}/{2}] {3}' -f $e.TimeCreated, $e.LevelDisplayName, $e.ProviderName, $msg))
      }
      if (-not $events) { $out.Add('(none)') }
    } catch {
      $out.Add("(query failed: $($_.Exception.Message))")
    }
  }
  return $out
}

function Get-ShopLogTail([int]$Lines = 80) {
  $candidates = @()
  if ($script:ShopLogDir) {
    $candidates += Get-ChildItem -LiteralPath $script:ShopLogDir -Filter 'shop-*.log' -File -ErrorAction SilentlyContinue |
      Sort-Object LastWriteTime -Descending
  }
  if (-not $candidates) { return @('(no shop-*.log found)') }
  $path = $candidates[0].FullName
  $tail = @(Get-Content -LiteralPath $path -Tail $Lines -ErrorAction SilentlyContinue)
  $header = @("--- Last $Lines lines of $($candidates[0].Name) ---")
  if (-not $tail) { return ($header + '(empty)') }
  return ($header + $tail)
}

function Write-DeathDump {
  param(
    [hashtable]$Probe,
    $PidValue
  )
  $stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
  $dumpPath = Join-Path $script:ShopLogDir ("shop-death-{0}.log" -f $stamp)
  $sb = New-Object System.Text.StringBuilder
  [void]$sb.AppendLine(('===== Shop death dump {0:yyyy-MM-dd HH:mm:ss} Europe/Moscow machine-local =====' -f (Get-Date)))
  [void]$sb.AppendLine(("Probe: ok={0} status={1} detail={2} elapsed_ms={3} pid={4}" -f `
      $Probe.Ok, $Probe.Status, $Probe.Detail, $Probe.ElapsedMs, $PidValue))
  [void]$sb.AppendLine('')
  [void]$sb.AppendLine('--- Listeners :5001 ---')
  $listeners = Get-NetTCPConnection -LocalPort $ShopPort -ErrorAction SilentlyContinue |
    Select-Object LocalAddress, LocalPort, State, OwningProcess
  if ($listeners) {
    foreach ($l in @($listeners)) {
      [void]$sb.AppendLine(("$($l.LocalAddress):$($l.LocalPort) $($l.State) pid=$($l.OwningProcess)"))
    }
  } else {
    [void]$sb.AppendLine('(no connections on port)')
  }
  [void]$sb.AppendLine('')
  [void]$sb.AppendLine('--- Scheduled task ---')
  [void]$sb.AppendLine((Get-ShopTaskSnapshot))
  [void]$sb.AppendLine('')
  foreach ($line in @(Get-ShopLogTail -Lines $ShopLogTailLines)) {
    [void]$sb.AppendLine([string]$line)
  }
  [void]$sb.AppendLine('')
  foreach ($line in @(Get-RecentWinEvents -Minutes $EventLookbackMinutes)) {
    [void]$sb.AppendLine([string]$line)
  }
  [System.IO.File]::WriteAllText($dumpPath, $sb.ToString(), (New-Object System.Text.UTF8Encoding $false))
  return $dumpPath
}

function Test-RestartAllowed {
  $marker = Join-Path $script:ShopLogDir '.last-shop-heartbeat-restart'
  if (-not (Test-Path -LiteralPath $marker)) { return $true }
  try {
    $raw = (Get-Content -LiteralPath $marker -Raw -ErrorAction Stop).Trim()
    $when = [DateTime]::Parse($raw)
    $age = (Get-Date) - $when
    return ($age.TotalMinutes -ge $RestartCooldownMinutes)
  } catch {
    return $true
  }
}

function Set-RestartMarker {
  $marker = Join-Path $script:ShopLogDir '.last-shop-heartbeat-restart'
  Set-Content -LiteralPath $marker -Value ((Get-Date).ToString('o')) -Encoding ASCII
}

function Restart-ShopOnce {
  $task = Get-ScheduledTask -TaskName $ShopTaskName -ErrorAction SilentlyContinue
  if (-not $task) {
    Write-HbLine "restart=skipped reason=no_task_$ShopTaskName"
    return $false
  }
  Write-HbLine "restart=attempt task=$ShopTaskName"
  try { Stop-ScheduledTask -TaskName $ShopTaskName -ErrorAction SilentlyContinue } catch {}
  Start-Sleep -Seconds 1
  # Clear leftover listeners so waitress can bind.
  $owners = Get-NetTCPConnection -LocalPort $ShopPort -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique
  foreach ($opid in @($owners)) {
    if ($opid) {
      Stop-Process -Id $opid -Force -ErrorAction SilentlyContinue
    }
  }
  Start-Sleep -Seconds 1
  Start-ScheduledTask -TaskName $ShopTaskName
  Set-RestartMarker
  # Brief wait; do not block the heartbeat for long.
  for ($i = 0; $i -lt 15; $i++) {
    Start-Sleep -Seconds 1
    $pidNow = Get-ShopListenerPid
    if ($pidNow) {
      $probe2 = Test-ShopHttp -TimeoutSec $HttpTimeoutSec
      Write-HbLine ("restart=done listen_pid={0} http_ok={1} status={2}" -f $pidNow, $probe2.Ok, $probe2.Status)
      return $probe2.Ok
    }
  }
  Write-HbLine 'restart=done listen_pid=none (still starting or failed)'
  return $false
}

function Register-HeartbeatTask {
  $scriptPath = $PSCommandPath
  if (-not $scriptPath) { $scriptPath = $MyInvocation.MyCommand.Path }
  $action = New-ScheduledTaskAction -Execute 'powershell.exe' `
    -Argument "-NoProfile -ExecutionPolicy Bypass -File `"$scriptPath`""
  $start = (Get-Date).AddMinutes(1)
  $trigger = New-ScheduledTaskTrigger -Once -At $start `
    -RepetitionInterval (New-TimeSpan -Minutes $IntervalMinutes) `
    -RepetitionDuration (New-TimeSpan -Days 9999)
  $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 5) `
    -MultipleInstances IgnoreNew
  $principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited
  Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
    -Settings $settings -Principal $principal -Force | Out-Null
  Write-Host "Task '$TaskName' registered: every $IntervalMinutes min (StartWhenAvailable)" -ForegroundColor Green
}

function Unregister-HeartbeatTask {
  Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
  Write-Host "Task '$TaskName' removed (if it existed)." -ForegroundColor Yellow
}

function Ensure-ShopTaskRestartSettings {
  # Soft ensure: keep Restart-on-failure without re-registering / stopping Shop.
  $t = Get-ScheduledTask -TaskName $ShopTaskName -ErrorAction SilentlyContinue
  if (-not $t) { return }
  $need = $false
  if ([int]$t.Settings.RestartCount -lt 1) { $need = $true }
  if ($need) {
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
      -StartWhenAvailable -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
      -ExecutionTimeLimit (New-TimeSpan -Hours 72) `
      -MultipleInstances IgnoreNew
    Set-ScheduledTask -TaskName $ShopTaskName -Settings $settings | Out-Null
    Write-Host "Soft-ensured RestartCount=3 on $ShopTaskName (72h limit, IgnoreNew)" -ForegroundColor Green
  }
}

# --- schedule management ---
if ($UnregisterSchedule) {
  Unregister-HeartbeatTask
  return
}
if ($RegisterSchedule) {
  Register-HeartbeatTask
  Ensure-ShopTaskRestartSettings
  return
}

# --- heartbeat ---
$script:ShopLogDir = Get-ShopLogDir
$script:HeartbeatPath = Join-Path $script:ShopLogDir ('heartbeat-{0:yyyy-MM-dd}.log' -f (Get-Date))
if (-not (Test-Path -LiteralPath $script:HeartbeatPath)) {
  [System.IO.File]::WriteAllText($script:HeartbeatPath, '', (New-Object System.Text.UTF8Encoding $false))
}

$pidVal = Get-ShopListenerPid
$probe = Test-ShopHttp -TimeoutSec $HttpTimeoutSec
$pidPart = if ($null -ne $pidVal) { "pid=$pidVal" } else { 'pid=none' }
$statusPart = if ($probe.Status -gt 0) { "status=$($probe.Status)" } else { "status=0 detail=$($probe.Detail)" }

if ($probe.Ok) {
  Write-HbLine ("ok {0} {1} ms={2}" -f $statusPart, $pidPart, $probe.ElapsedMs)
  exit 0
}

Write-HbLine ("fail {0} {1} ms={2}" -f $statusPart, $pidPart, $probe.ElapsedMs)

$dumpPath = $null
try {
  $dumpPath = Write-DeathDump -Probe $probe -PidValue $pidVal
  Write-HbLine "death_dump=$dumpPath"
} catch {
  Write-HbLine ("death_dump_error=$($_.Exception.Message)")
}

if ($CheckOnly -or $NoRestart) {
  Write-HbLine 'restart=skipped reason=check_only_or_norestart'
  exit 1
}

if (-not (Test-RestartAllowed)) {
  Write-HbLine ("restart=skipped reason=cooldown_{0}min" -f $RestartCooldownMinutes)
  exit 1
}

try {
  $ok = Restart-ShopOnce
  if ($ok) { exit 0 }
  exit 1
} catch {
  Write-HbLine ("restart_error=$($_.Exception.Message)")
  exit 1
}
