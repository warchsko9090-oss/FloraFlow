# FloraFlow home Telegram egress: SOCKS-only xray on 127.0.0.1:10808 (NO TUN).
# Does not need the work PC LAN relay (192.168.1.33:18080).
#
# Secrets stay outside git:
#   %USERPROFILE%\.floraflow\tg-egress\tg-egress.env
#     TG_EGRESS_SUB_URL=https://...   (Happ/Liberty JSON subscription)
# Optional:
#     TG_EGRESS_NODE_INDEX=1          (0=auto bundle, 1..=single node)
#     TG_EGRESS_XRAY=C:\Program Files\FlyFrogLLC\Happ\core\xray.exe
#
# Usage:
#   powershell -File scripts\home-tg-socks.ps1           # refresh config + (re)start
#   powershell -File scripts\home-tg-socks.ps1 -Stop
#   powershell -File scripts\home-tg-socks.ps1 -Status
#   powershell -File scripts\home-tg-socks.ps1 -RegisterTask

[CmdletBinding()]
param(
  [switch]$Stop,
  [switch]$Status,
  [switch]$RegisterTask,
  [switch]$NoStart
)

$ErrorActionPreference = "Stop"
$EgressDir = Join-Path $env:USERPROFILE ".floraflow\tg-egress"
$EnvFile = Join-Path $EgressDir "tg-egress.env"
$ConfigPath = Join-Path $EgressDir "config.json"
$LogPath = Join-Path $EgressDir "xray.log"
$PidPath = Join-Path $EgressDir "xray.pid"
$TaskName = "FloraFlow-TG-SocksEgress"
$DefaultXray = "C:\Program Files\FlyFrogLLC\Happ\core\xray.exe"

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

function Get-XrayProc {
  Get-CimInstance Win32_Process -Filter "Name='xray.exe'" -ErrorAction SilentlyContinue |
    Where-Object {
      ($_.CommandLine -and $_.CommandLine -match [regex]::Escape($ConfigPath)) -or
      (Test-Path $PidPath -and $_.ProcessId -eq ((Get-Content $PidPath -ErrorAction SilentlyContinue | Select-Object -First 1) -as [int]))
    }
}

function Show-Status {
  $listening = Get-NetTCPConnection -LocalPort 10808 -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalAddress -in @("127.0.0.1", "::1") }
  $procs = @(Get-XrayProc)
  Write-Host "config: $ConfigPath exists=$(Test-Path $ConfigPath)"
  Write-Host "listen 127.0.0.1:10808 = $([bool]$listening)"
  if ($procs.Count) {
    $procs | ForEach-Object { Write-Host "xray pid=$($_.ProcessId)" }
  } else {
    Write-Host "xray: not running (our config)"
  }
  $happ = Get-Service HappService -ErrorAction SilentlyContinue
  if ($happ) {
    Write-Host "HappService: $($happ.Status) / $($happ.StartType) (must stay Stopped/Disabled — no TUN)"
  }
}

function Stop-Egress {
  $procs = @(Get-XrayProc)
  foreach ($p in $procs) {
    Write-Host "Stopping xray pid=$($p.ProcessId)"
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
  }
  # Also stop orphans that listen only on 10808 without TUN parent if ours vanished
  $owners = Get-NetTCPConnection -LocalPort 10808 -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalAddress -eq "127.0.0.1" } |
    Select-Object -ExpandProperty OwningProcess -Unique
  foreach ($opid in $owners) {
    $cmd = (Get-CimInstance Win32_Process -Filter "ProcessId=$opid" -ErrorAction SilentlyContinue).CommandLine
    if ($cmd -and $cmd -match [regex]::Escape($ConfigPath)) {
      Stop-Process -Id $opid -Force -ErrorAction SilentlyContinue
    }
  }
  Remove-Item $PidPath -ErrorAction SilentlyContinue
}

function Update-Config {
  New-Item -ItemType Directory -Force -Path $EgressDir | Out-Null
  Import-DotEnv $EnvFile
  $sub = ($env:TG_EGRESS_SUB_URL -as [string]).Trim()
  if (-not $sub) {
    throw "Set TG_EGRESS_SUB_URL in $EnvFile"
  }
  $idx = 1
  if ($env:TG_EGRESS_NODE_INDEX) {
    $idx = [int]$env:TG_EGRESS_NODE_INDEX
  }
  Write-Host "Fetching subscription (node index=$idx)..."
  $tmp = Join-Path $EgressDir "sub.raw.txt"
  Invoke-WebRequest -Uri $sub -UseBasicParsing -TimeoutSec 60 -OutFile $tmp
  $py = @"
import json, sys
from pathlib import Path
raw = Path(r'$tmp').read_text(encoding='utf-8-sig').strip()
data = json.loads(raw)
if not isinstance(data, list) or not data:
    raise SystemExit('subscription JSON must be a non-empty list of xray configs')
idx = int(sys.argv[1])
if idx < 0 or idx >= len(data):
    raise SystemExit(f'node index {idx} out of range 0..{len(data)-1}')
cfg = data[idx]
# Keep only local SOCKS/HTTP inbounds — never TUN.
inbounds = []
for ib in cfg.get('inbounds') or []:
    proto = (ib.get('protocol') or '').lower()
    if proto in ('socks', 'http'):
        ib = dict(ib)
        ib['listen'] = '127.0.0.1'
        if proto == 'socks':
            ib['port'] = 10808
        elif proto == 'http':
            ib['port'] = 10809
        inbounds.append(ib)
if not any((ib.get('protocol') or '').lower() == 'socks' for ib in inbounds):
    inbounds.insert(0, {
        'tag': 'socks',
        'port': 10808,
        'listen': '127.0.0.1',
        'protocol': 'socks',
        'settings': {'auth': 'noauth', 'udp': True},
    })
cfg['inbounds'] = inbounds
cfg['log'] = {'loglevel': 'warning', 'access': None}
Path(r'$ConfigPath').write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding='utf-8')
remarks = (cfg.get('remarks') or '')[:80]
print(f'wrote config remarks={remarks!r} outbounds={len(cfg.get("outbounds") or [])}')
"@
  python -c $py $idx
}

function Write-StartCmd {
  Import-DotEnv $EnvFile
  $xray = ($env:TG_EGRESS_XRAY -as [string]).Trim()
  if (-not $xray) { $xray = $DefaultXray }
  if (-not (Test-Path $xray)) {
    throw "xray.exe not found: $xray (install Happ or set TG_EGRESS_XRAY)"
  }
  $cmdPath = Join-Path $EgressDir "start-xray.cmd"
  $coreDir = Split-Path -Parent $xray
  # Detached start so WinRM/agent sessions do not kill xray when they exit.
  @"
@echo off
cd /d "$coreDir"
start "" /b "$xray" -config "$ConfigPath"
"@ | Set-Content -Path $cmdPath -Encoding ascii
  return $cmdPath
}

function Start-Egress {
  if (-not (Test-Path $ConfigPath)) {
    throw "Missing $ConfigPath — run without -NoStart first"
  }
  # Refuse if Happ TUN service is running
  $happ = Get-Service HappService -ErrorAction SilentlyContinue
  if ($happ -and $happ.Status -eq "Running") {
    throw "HappService is Running (TUN). Stop/Disable it before SOCKS-only egress."
  }
  Stop-Egress
  $cmdPath = Write-StartCmd
  Write-Host "Starting via $cmdPath (detached)"
  # Prefer scheduled task so the process outlives remote PowerShell jobs.
  $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
  if ($task) {
    Start-ScheduledTask -TaskName $TaskName
  } else {
    Start-Process -FilePath $cmdPath -WindowStyle Hidden
  }
  Start-Sleep -Seconds 3
  $ok = Get-NetTCPConnection -LocalPort 10808 -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalAddress -eq "127.0.0.1" }
  if (-not $ok) {
    Write-Host "xray failed to listen; log:"
    if (Test-Path $LogPath) { Get-Content $LogPath -Tail 40 }
    throw "127.0.0.1:10808 not listening"
  }
  $owner = ($ok | Select-Object -First 1).OwningProcess
  Set-Content -Path $PidPath -Value $owner -Encoding ascii
  Write-Host "SOCKS ready socks5h://127.0.0.1:10808 (pid=$owner)"
}

function Register-EgressTask {
  $cmdPath = Write-StartCmd
  $action = New-ScheduledTaskAction -Execute "cmd.exe" -Argument "/c `"$cmdPath`""
  $trigger = New-ScheduledTaskTrigger -AtStartup
  $principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Highest
  $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -StartWhenAvailable -RestartCount 5 -RestartInterval (New-TimeSpan -Minutes 1) `
    -ExecutionTimeLimit ([TimeSpan]::Zero)
  Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
    -Principal $principal -Settings $settings -Force | Out-Null
  Write-Host "Scheduled task registered: $TaskName (AtStartup -> $cmdPath)"
}

New-Item -ItemType Directory -Force -Path $EgressDir | Out-Null

if ($Status) { Show-Status; exit 0 }
if ($Stop) { Stop-Egress; Show-Status; exit 0 }
if ($RegisterTask) { Register-EgressTask }

Update-Config
if (-not $NoStart) {
  Start-Egress
}
Show-Status
