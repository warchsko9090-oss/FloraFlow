#Requires -Version 5.1
<#
.SYNOPSIS
  Every ~30 minutes: verify TG egress via local SOCKS actually reaches api.telegram.org.
  Listening on 127.0.0.1:10808 alone is NOT enough (dead VLESS node still binds SOCKS).

.DESCRIPTION
  Healthy path: curl getMe through socks5h://127.0.0.1:10808 → log OK → exit 0.
  Dead path: probe cached subscription nodes (tg-socks-probe-nodes.py), persist
  TG_EGRESS_NODE_INDEX, restart FloraFlow-TG-SocksEgress / xray. ERP stays up
  unless -RestartErp (proxy URL does not change, so usually not needed).

  Secrets stay in %USERPROFILE%\.floraflow\ — never written to the watchdog log.

.EXAMPLE
  .\scripts\tg-socks-watchdog.ps1
  .\scripts\tg-socks-watchdog.ps1 -RegisterSchedule
  .\scripts\tg-socks-watchdog.ps1 -CheckOnly
#>
param(
  [switch]$RegisterSchedule,
  [switch]$UnregisterSchedule,
  [switch]$CheckOnly,
  [switch]$ForceRotate,
  [switch]$RestartErp,
  [int]$IntervalMinutes = 30,
  [int]$CurlTimeoutSec = 20,
  [string]$AppRoot = '',
  [string]$SocksHost = '127.0.0.1',
  [int]$SocksPort = 10808
)

$ErrorActionPreference = 'Stop'
$TaskName = 'FloraFlow-TG-Socks-Watchdog'
$EgressTaskName = 'FloraFlow-TG-SocksEgress'
$ErpTaskName = 'FloraFlow-ERP'

if (-not $AppRoot) {
  $AppRoot = Split-Path -Parent $PSScriptRoot
  if (-not (Test-Path -LiteralPath (Join-Path $AppRoot 'scripts'))) {
    $AppRoot = 'C:\FloraFlow'
  }
}

$script:LogPath = $null

function Write-WdLog([string]$Message, [string]$Level = 'INFO') {
  $line = '{0:yyyy-MM-dd HH:mm:ss} [{1}] {2}' -f (Get-Date), $Level, $Message
  Write-Host $line
  if ($script:LogPath) {
    try { Add-Content -LiteralPath $script:LogPath -Value $line -Encoding UTF8 } catch {}
  }
}

function Initialize-WatchdogLog {
  $serverLog = Join-Path $PSScriptRoot 'server-log.ps1'
  if (Test-Path -LiteralPath $serverLog) {
    . $serverLog
    $script:LogPath = New-FloraFlowServiceLog -Service 'tg-socks'
  } else {
    $dir = Join-Path $AppRoot 'logs\tg-socks'
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $script:LogPath = Join-Path $dir ('tg-socks-{0:yyyy-MM-dd}.log' -f (Get-Date))
  }
}

function Import-DotEnv([string]$Path) {
  if (-not (Test-Path -LiteralPath $Path)) { return }
  Get-Content -LiteralPath $Path -Encoding UTF8 | ForEach-Object {
    $line = $_.Trim()
    if (-not $line -or $line.StartsWith('#')) { return }
    $i = $line.IndexOf('=')
    if ($i -lt 1) { return }
    $k = $line.Substring(0, $i).Trim()
    $v = $line.Substring($i + 1).Trim()
    if (($v.StartsWith('"') -and $v.EndsWith('"')) -or ($v.StartsWith("'") -and $v.EndsWith("'"))) {
      $v = $v.Substring(1, $v.Length - 2)
    }
    Set-Item -Path "Env:$k" -Value $v
  }
}

function Get-BotToken {
  $candidates = @(
    (Join-Path $env:USERPROFILE '.floraflow\local-pg.env'),
    (Join-Path $AppRoot '.env')
  )
  foreach ($path in $candidates) {
    if (-not (Test-Path -LiteralPath $path)) { continue }
    Import-DotEnv $path
    foreach ($k in @('TELEGRAM_BOT_TOKEN', 'TG_BOT_TOKEN', 'BOT_TOKEN')) {
      $v = [Environment]::GetEnvironmentVariable($k, 'Process')
      if ($v) { return $v }
    }
  }
  throw 'Bot token not found in local-pg.env / .env'
}

function Test-SocksListen {
  return [bool](Get-NetTCPConnection -LocalPort $SocksPort -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalAddress -eq $SocksHost })
}

function Test-TgViaSocks {
  param([string]$Token, [int]$TimeoutSec = 20)
  $url = "https://api.telegram.org/bot$Token/getMe"
  $body = Join-Path $env:TEMP 'tg-socks-watchdog-body.txt'
  if (Test-Path -LiteralPath $body) { Remove-Item -LiteralPath $body -Force -ErrorAction SilentlyContinue }
  $args = @(
    '-sS', '-m', "$TimeoutSec",
    '--socks5-hostname', "${SocksHost}:${SocksPort}",
    $url, '-o', $body
  )
  $proc = Start-Process -FilePath 'curl.exe' -ArgumentList $args -Wait -PassThru -NoNewWindow `
    -RedirectStandardError (Join-Path $env:TEMP 'tg-socks-watchdog-curl.err')
  if ($proc.ExitCode -ne 0) {
    $err = ''
    $errPath = Join-Path $env:TEMP 'tg-socks-watchdog-curl.err'
    if (Test-Path -LiteralPath $errPath) {
      $err = ((Get-Content -LiteralPath $errPath -Raw -ErrorAction SilentlyContinue) -replace [regex]::Escape($Token), '***').Trim()
      if ($err.Length -gt 120) { $err = $err.Substring(0, 120) }
    }
    return @{ Ok = $false; Detail = "curl_exit=$($proc.ExitCode) $err" }
  }
  $raw = if (Test-Path -LiteralPath $body) {
    (Get-Content -LiteralPath $body -Raw -ErrorAction SilentlyContinue) -replace [regex]::Escape($Token), '***'
  } else { '' }
  $compact = ($raw -replace '\s', '')
  if ($compact -match '"ok":true') {
    $uname = '?'
    if ($compact -match '"username":"([^"]+)"') { $uname = $Matches[1] }
    return @{ Ok = $true; Detail = "username=$uname" }
  }
  $snip = if ($raw) { $raw.Substring(0, [Math]::Min(80, $raw.Length)) } else { 'empty' }
  return @{ Ok = $false; Detail = $snip }
}

function Restart-TgSocksEgress {
  # Do NOT call home-tg-socks.ps1 here: Update-Config fetches the subscription URL and can hang on home.
  # Probe already rewrote config.json + TG_EGRESS_NODE_INDEX; only bounce the listener.
  $egressDir = Join-Path $env:USERPROFILE '.floraflow\tg-egress'
  $startCmd = Join-Path $egressDir 'start-xray.cmd'
  $task = Get-ScheduledTask -TaskName $EgressTaskName -ErrorAction SilentlyContinue
  if ($task) {
    Write-WdLog "Restarting scheduled task $EgressTaskName"
    try { Stop-ScheduledTask -TaskName $EgressTaskName -ErrorAction SilentlyContinue } catch {}
    Start-Sleep -Seconds 1
    # Stop any leftover xray still holding :10808 from the probe's detached start.
    Get-CimInstance Win32_Process -Filter "Name='xray.exe'" -ErrorAction SilentlyContinue |
      Where-Object { $_.CommandLine -and $_.CommandLine -like '*tg-egress*config.json*' } |
      ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    Start-Sleep -Seconds 1
    Start-ScheduledTask -TaskName $EgressTaskName
  } elseif (Test-Path -LiteralPath $startCmd) {
    Write-WdLog "Egress task missing — starting $startCmd"
    Get-CimInstance Win32_Process -Filter "Name='xray.exe'" -ErrorAction SilentlyContinue |
      Where-Object { $_.CommandLine -and $_.CommandLine -like '*tg-egress*config.json*' } |
      ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    Start-Process -FilePath $startCmd -WindowStyle Hidden
  } else {
    throw "Neither $EgressTaskName nor $startCmd available"
  }
  for ($i = 0; $i -lt 20; $i++) {
    Start-Sleep -Seconds 1
    if (Test-SocksListen) { return }
  }
  throw "SOCKS ${SocksHost}:${SocksPort} not listening after egress restart"
}

function Invoke-NodeProbe {
  $probe = Join-Path $PSScriptRoot 'tg-socks-probe-nodes.py'
  if (-not (Test-Path -LiteralPath $probe)) {
    $probe = Join-Path $PSScriptRoot '_probe-tg-socks-nodes.py'
  }
  if (-not (Test-Path -LiteralPath $probe)) {
    throw 'tg-socks-probe-nodes.py missing'
  }
  $py = Get-Command python -ErrorAction SilentlyContinue
  if (-not $py) { throw 'python not on PATH' }
  Write-WdLog "Probing cached nodes via $(Split-Path -Leaf $probe)"
  $out = & $py.Source $probe 2>&1
  $code = $LASTEXITCODE
  foreach ($line in @($out)) {
    $s = "$line"
    # belt-and-suspenders: never keep token-looking strings
    if ($env:TELEGRAM_BOT_TOKEN) { $s = $s -replace [regex]::Escape($env:TELEGRAM_BOT_TOKEN), '***' }
    Write-WdLog "probe: $s"
  }
  return $code
}

function Restart-ErpIfRequested {
  if (-not $RestartErp) {
    Write-WdLog 'ERP left running (proxy URL unchanged; pass -RestartErp if pickup needed)'
    return
  }
  Write-WdLog "Restarting $ErpTaskName for proxy pickup"
  $task = Get-ScheduledTask -TaskName $ErpTaskName -ErrorAction SilentlyContinue
  if (-not $task) {
    Write-WdLog "Task $ErpTaskName missing — skip ERP restart" 'WARN'
    return
  }
  try { Stop-ScheduledTask -TaskName $ErpTaskName -ErrorAction SilentlyContinue } catch {}
  $owners = Get-NetTCPConnection -LocalPort 5000 -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique
  foreach ($opid in @($owners)) {
    Stop-Process -Id $opid -Force -ErrorAction SilentlyContinue
  }
  Start-Sleep -Seconds 2
  Start-ScheduledTask -TaskName $ErpTaskName
  Write-WdLog "Started $ErpTaskName"
}

function Register-WatchdogTask {
  $scriptPath = $PSCommandPath
  if (-not $scriptPath) { $scriptPath = $MyInvocation.MyCommand.Path }
  $action = New-ScheduledTaskAction -Execute 'powershell.exe' `
    -Argument "-NoProfile -ExecutionPolicy Bypass -File `"$scriptPath`""
  # Once + 30-min repetition (PS 5.1 has no -RepetitionInterval on Daily alone).
  $start = (Get-Date).AddMinutes(1)
  $trigger = New-ScheduledTaskTrigger -Once -At $start `
    -RepetitionInterval (New-TimeSpan -Minutes $IntervalMinutes) `
    -RepetitionDuration (New-TimeSpan -Days 9999)
  $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 25) `
    -MultipleInstances IgnoreNew
  $principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited
  Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
    -Settings $settings -Principal $principal -Force | Out-Null
  Write-Host "Task '$TaskName' registered: every $IntervalMinutes min (StartWhenAvailable)" -ForegroundColor Green
}

function Unregister-WatchdogTask {
  Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
  Write-Host "Task '$TaskName' removed (if it existed)." -ForegroundColor Yellow
}

# --- schedule management ---
if ($UnregisterSchedule) {
  Unregister-WatchdogTask
  return
}
if ($RegisterSchedule) {
  Register-WatchdogTask
  return
}

# --- health / rotate ---
Initialize-WatchdogLog
Write-WdLog "=== TG SOCKS watchdog start (checkOnly=$CheckOnly forceRotate=$ForceRotate) ==="

$egressEnv = Join-Path $env:USERPROFILE '.floraflow\tg-egress\tg-egress.env'
$nodeIdx = '?'
if (Test-Path -LiteralPath $egressEnv) {
  $m = Select-String -Path $egressEnv -Pattern '^TG_EGRESS_NODE_INDEX=(\d+)' | Select-Object -First 1
  if ($m) { $nodeIdx = $m.Matches[0].Groups[1].Value }
}
Write-WdLog "Configured node index=$nodeIdx socks=${SocksHost}:${SocksPort}"

try {
  $token = Get-BotToken
} catch {
  Write-WdLog $_.Exception.Message 'ERROR'
  exit 2
}

$listen = Test-SocksListen
if (-not $listen) {
  Write-WdLog 'SOCKS not listening — attempting egress restart' 'WARN'
  try {
    Restart-TgSocksEgress
    $listen = Test-SocksListen
  } catch {
    Write-WdLog ("egress restart failed: {0}" -f $_.Exception.Message) 'ERROR'
  }
}

$health = @{ Ok = $false; Detail = 'skipped' }
if ($listen -and -not $ForceRotate) {
  $health = Test-TgViaSocks -Token $token -TimeoutSec $CurlTimeoutSec
  Write-WdLog ("getMe via SOCKS: ok={0} {1}" -f $health.Ok, $health.Detail)
} elseif (-not $listen) {
  Write-WdLog 'getMe skipped — SOCKS still down' 'ERROR'
} else {
  Write-WdLog 'ForceRotate set — skipping healthy short-circuit'
}

if ($health.Ok -and -not $ForceRotate) {
  Write-WdLog 'Healthy — no rotate'
  exit 0
}

if ($CheckOnly) {
  Write-WdLog 'CheckOnly — not rotating' 'WARN'
  exit 1
}

Write-WdLog 'Unhealthy — probing nodes / rotating' 'WARN'
$probeCode = 1
try {
  $probeCode = Invoke-NodeProbe
} catch {
  Write-WdLog ("probe failed: {0}" -f $_.Exception.Message) 'ERROR'
  exit 1
}

# Probe starts xray detached; also bounce the scheduled task so AtStartup path stays consistent.
try {
  Restart-TgSocksEgress
} catch {
  Write-WdLog ("post-probe egress refresh: {0}" -f $_.Exception.Message) 'WARN'
}

$health2 = Test-TgViaSocks -Token $token -TimeoutSec $CurlTimeoutSec
Write-WdLog ("post-rotate getMe: ok={0} {1}" -f $health2.Ok, $health2.Detail)

if ($health2.Ok) {
  $newIdx = '?'
  if (Test-Path -LiteralPath $egressEnv) {
    $m2 = Select-String -Path $egressEnv -Pattern '^TG_EGRESS_NODE_INDEX=(\d+)' | Select-Object -First 1
    if ($m2) { $newIdx = $m2.Matches[0].Groups[1].Value }
  }
  Write-WdLog "Recovered with node index=$newIdx (probe_exit=$probeCode)"
  Restart-ErpIfRequested
  exit 0
}

Write-WdLog "Still dead after rotate (probe_exit=$probeCode)" 'ERROR'
exit 1
