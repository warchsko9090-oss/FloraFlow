#Requires -Version 5.1
<#
.SYNOPSIS
  Full daily FloraFlow backup: Postgres + ERP data/uploads + shop + configs + Caddy + TG offset.

.DESCRIPTION
  Writes a separate dated folder (never overwrites yesterday):
    D:\FloraFlow-backups\YYYY-MM-DD\...
  Keeps KeepDays (default 7), then deletes older day folders.
  Secrets are copied into the archive but never printed to the console/log.

  Schedule (home server, Europe/Moscow / local clock):
    .\scripts\backup-full-daily.ps1 -RegisterSchedule
  Task name: FloraFlow-Full-Daily-Backup (default 03:00).

.EXAMPLE
  .\scripts\backup-full-daily.ps1 -DryRun
  .\scripts\backup-full-daily.ps1 -SkipLargeFiles
  .\scripts\backup-full-daily.ps1 -RegisterSchedule
#>
param(
  [string]$BackupRoot = '',
  [int]$KeepDays = 7,
  [string]$ScheduleTime = '03:00',
  [string]$AppRoot = 'C:\FloraFlow',
  [string]$ShopRoot = 'C:\FloraFlow-Shop',
  [string]$DataDir = 'C:\data',
  [string]$EnvDir = '',
  [string]$MinFreeGB = '8',
  [switch]$RegisterSchedule,
  [switch]$UnregisterSchedule,
  [switch]$DryRun,
  [switch]$SkipPostgres,
  [switch]$SkipLargeFiles,
  [switch]$SkipShop,
  [switch]$SkipCaddy
)

$ErrorActionPreference = 'Stop'
$TaskName = 'FloraFlow-Full-Daily-Backup'
$script:LogPath = $null

function Write-Log([string]$Message, [string]$Level = 'INFO') {
  $line = '{0:yyyy-MM-dd HH:mm:ss} [{1}] {2}' -f (Get-Date), $Level, $Message
  Write-Host $line
  if ($script:LogPath) {
    try { Add-Content -LiteralPath $script:LogPath -Value $line -Encoding UTF8 } catch {}
  }
}

function Get-PgDumpPath {
  $cmd = Get-Command pg_dump -ErrorAction SilentlyContinue
  if ($cmd) { return $cmd.Source }
  foreach ($ver in 19, 18, 17, 16, 15, 14) {
    $p = "C:\Program Files\PostgreSQL\$ver\bin\pg_dump.exe"
    if (Test-Path -LiteralPath $p) { return $p }
  }
  throw 'pg_dump not found (install PostgreSQL client tools).'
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
    [Environment]::SetEnvironmentVariable($k, $v, 'Process')
    Set-Item -Path "Env:$k" -Value $v
  }
}

function Convert-ToPgUri([string]$Url) {
  $u = if ($null -eq $Url) { '' } else { ([string]$Url).Trim() }
  if ($u.StartsWith('postgres://')) {
    $u = 'postgresql://' + $u.Substring('postgres://'.Length)
  }
  if (-not $u.StartsWith('postgresql://')) {
    throw 'DATABASE_URL must look like postgresql://user:pass@host:5432/dbname'
  }
  return $u
}

function Get-FreeBytes([string]$PathRoot) {
  $root = [System.IO.Path]::GetPathRoot($PathRoot)
  if (-not $root) { return [int64]0 }
  try {
    $drive = Get-PSDrive -Name $root.TrimEnd('\').TrimEnd(':') -ErrorAction Stop
    return [int64]$drive.Free
  } catch {
    $item = Get-Item -LiteralPath $root -ErrorAction SilentlyContinue
    if ($item -and $item.PSDrive) { return [int64]$item.PSDrive.Free }
    return [int64]0
  }
}

function Register-FullBackupTask {
  $scriptPath = $PSCommandPath
  if (-not $scriptPath) { $scriptPath = $MyInvocation.MyCommand.Path }
  $action = New-ScheduledTaskAction -Execute 'powershell.exe' `
    -Argument "-NoProfile -ExecutionPolicy Bypass -File `"$scriptPath`""
  $trigger = New-ScheduledTaskTrigger -Daily -At $ScheduleTime
  $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Hours 4)
  $principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited
  Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
    -Settings $settings -Principal $principal -Force | Out-Null
  Write-Host "Task '$TaskName' registered: daily at $ScheduleTime (StartWhenAvailable)" -ForegroundColor Green
}

function Unregister-FullBackupTask {
  Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
  Write-Host "Task '$TaskName' removed (if it existed)." -ForegroundColor Yellow
}

function Copy-TreeRobocopy {
  param(
    [string]$Source,
    [string]$Dest,
    [string[]]$ExcludeDirs = @('.venv', 'venv', 'env', 'node_modules', '__pycache__', '.git', '.cursor'),
    [string[]]$ExcludeFiles = @('tg_poll.lock'),
    [switch]$WhatIfCopy
  )
  if (-not (Test-Path -LiteralPath $Source)) {
    Write-Log "SKIP missing source $Source" 'WARN'
    return $false
  }
  New-Item -ItemType Directory -Force -Path $Dest | Out-Null
  if ($WhatIfCopy) {
    Write-Log "DRYRUN robocopy `"$Source`" → `"$Dest`""
    return $true
  }
  $xd = @()
  foreach ($d in $ExcludeDirs) { $xd += @('/XD', $d) }
  $xf = @()
  foreach ($f in $ExcludeFiles) { $xf += @('/XF', $f) }
  # /E subdirs incl empty; /R:1 /W:1 quick retry; /NFL /NDL quieter; /NP no progress
  $args = @($Source, $Dest, '/E', '/R:1', '/W:1', '/NFL', '/NDL', '/NJH', '/NJS', '/NP') + $xd + $xf
  & robocopy @args | Out-Null
  $code = $LASTEXITCODE
  # Bit flags: 0-7 OK; 8+ includes copy errors (e.g. locked file). Accept if dest has data.
  $destCount = @(Get-ChildItem -LiteralPath $Dest -Recurse -File -ErrorAction SilentlyContinue).Count
  if ($code -ge 16) {
    Write-Log "robocopy fatal code=$code source=$Source destFiles=$destCount" 'ERROR'
    return $false
  }
  if ($code -ge 8) {
    if ($destCount -gt 0) {
      Write-Log "OK copy $Source → $Dest (robocopy=$code partial/locked files skipped, destFiles=$destCount)" 'WARN'
      return $true
    }
    Write-Log "robocopy failed code=$code source=$Source (empty dest)" 'ERROR'
    return $false
  }
  Write-Log "OK copy $Source → $Dest (robocopy=$code)"
  return $true
}

function Copy-FileSafe([string]$Source, [string]$DestDir, [switch]$WhatIfCopy) {
  if (-not (Test-Path -LiteralPath $Source)) { return $false }
  New-Item -ItemType Directory -Force -Path $DestDir | Out-Null
  if ($WhatIfCopy) {
    Write-Log "DRYRUN file $(Split-Path $Source -Leaf) → $DestDir"
    return $true
  }
  try {
    Copy-Item -LiteralPath $Source -Destination (Join-Path $DestDir (Split-Path $Source -Leaf)) -Force -ErrorAction Stop
    return $true
  } catch {
    Write-Log ("WARN copy locked/failed {0}: {1}" -f (Split-Path $Source -Leaf), $_.Exception.Message) 'WARN'
    return $false
  }
}

if ($UnregisterSchedule) {
  Unregister-FullBackupTask
  return
}
if ($RegisterSchedule) {
  Register-FullBackupTask
  return
}

# --- resolve paths ---
if (-not $BackupRoot) {
  if ($env:FLORAFLOW_BACKUP_ROOT) { $BackupRoot = $env:FLORAFLOW_BACKUP_ROOT }
  else { $BackupRoot = 'D:\FloraFlow-backups' }
}
$BackupRoot = [System.IO.Path]::GetFullPath($BackupRoot)
if (-not $EnvDir) { $EnvDir = Join-Path $env:USERPROFILE '.floraflow' }

$stamp = Get-Date -Format 'yyyy-MM-dd'
$dayDir = Join-Path $BackupRoot $stamp
$runLogDir = Join-Path $BackupRoot '_logs'
New-Item -ItemType Directory -Force -Path $BackupRoot | Out-Null
New-Item -ItemType Directory -Force -Path $runLogDir | Out-Null
$script:LogPath = Join-Path $runLogDir ("backup-full-{0}.log" -f $stamp)

Write-Log "=== Full backup start (DryRun=$DryRun SkipLarge=$SkipLargeFiles) ==="
Write-Log "Target root: $BackupRoot"
Write-Log "Day folder: $dayDir"

$free = Get-FreeBytes $BackupRoot
$minFree = [int64]([double]$MinFreeGB * 1GB)
$freeGB = [math]::Round($free / 1GB, 1)
Write-Log ("Free on backup volume: {0:N1} GB (min {1} GB)" -f $freeGB, $MinFreeGB)
if ($free -gt 0 -and $free -lt $minFree) {
  Write-Log "Not enough free space on backup volume — abort" 'ERROR'
  exit 3
}

if (-not $DryRun) {
  New-Item -ItemType Directory -Force -Path $dayDir | Out-Null
}

$manifest = New-Object System.Collections.Generic.List[string]
$manifest.Add(("FloraFlow full backup {0}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss')))
$manifest.Add("Host=$env:COMPUTERNAME User=$env:USERNAME")
$manifest.Add("BackupRoot=$BackupRoot")
$manifest.Add('')

$ok = $true
$whatIf = [bool]$DryRun

# 1) Postgres dump
$pgDir = Join-Path $dayDir 'postgres'
if (-not $SkipPostgres) {
  Import-DotEnv (Join-Path $EnvDir 'local-pg.env')
  Import-DotEnv (Join-Path $EnvDir 'backup-pg.env')
  $dbUrl = $env:FLORAFLOW_BACKUP_DATABASE_URL
  if (-not $dbUrl) { $dbUrl = $env:DATABASE_URL }
  if (-not $dbUrl) {
    Write-Log 'No DATABASE_URL / FLORAFLOW_BACKUP_DATABASE_URL — skip Postgres dump' 'WARN'
    $manifest.Add('postgres: SKIPPED (no URL)')
  } else {
    try {
      $uri = Convert-ToPgUri $dbUrl
      $pgDump = Get-PgDumpPath
      # Redact for logs: never print URI
      Write-Log "pg_dump via $pgDump (URL host redacted)"
      if ($DryRun) {
        Write-Log 'DRYRUN would run pg_dump --format=custom'
        $manifest.Add('postgres: DRYRUN')
      } else {
        New-Item -ItemType Directory -Force -Path $pgDir | Out-Null
        $out = Join-Path $pgDir 'floraflow.dump'
        $tmp = Join-Path $pgDir ('floraflow.{0}.tmp' -f ([guid]::NewGuid().ToString('N').Substring(0, 8)))
        & $pgDump --format=custom --no-owner --no-acl --dbname=$uri --file=$tmp
        if ($LASTEXITCODE -ne 0) { throw "pg_dump exit $LASTEXITCODE" }
        $size = (Get-Item -LiteralPath $tmp).Length
        if ($size -lt 1024) { throw "Dump too small ($size bytes)" }
        Move-Item -LiteralPath $tmp -Destination $out -Force
        Write-Log ("OK postgres dump size={0:N0} bytes" -f $size)
        $manifest.Add(("postgres/floraflow.dump bytes={0}" -f $size))
      }
    } catch {
      $ok = $false
      Write-Log $_.Exception.Message 'ERROR'
      $manifest.Add(('postgres: ERROR {0}' -f $_.Exception.Message))
    }
  }
} else {
  $manifest.Add('postgres: SKIPPED (-SkipPostgres)')
}

# 2) ERP persistent data (uploads, photos, TG offset)
$erpDataDest = Join-Path $dayDir 'erp-data'
if ($SkipLargeFiles) {
  # smoke: only TG offset / small marker files from data dir
  $small = @(
    'tg_updates_offset.txt',
    'tg_last_update.json',
    'tg_poll.lock'
  )
  foreach ($name in $small) {
    $src = Join-Path $DataDir $name
    if (Copy-FileSafe -Source $src -DestDir $erpDataDest -WhatIfCopy:$whatIf) {
      $manifest.Add("erp-data/$name")
    }
  }
  Write-Log 'SkipLargeFiles: only TG offset markers from C:\data'
} else {
  if (Copy-TreeRobocopy -Source $DataDir -Dest $erpDataDest -WhatIfCopy:$whatIf) {
    $manifest.Add("erp-data/ from $DataDir")
  } else {
    $ok = $false
    $manifest.Add("erp-data: MISSING or FAILED ($DataDir)")
  }
}

# 3) Shop tree (no venv)
$shopDest = Join-Path $dayDir 'shop'
if ($SkipShop -or $SkipLargeFiles) {
  $manifest.Add('shop: SKIPPED')
} else {
  if (Copy-TreeRobocopy -Source $ShopRoot -Dest $shopDest -WhatIfCopy:$whatIf) {
    $manifest.Add("shop/ from $ShopRoot")
  } else {
    Write-Log "Shop source missing or failed: $ShopRoot" 'WARN'
    $manifest.Add("shop: MISSING or FAILED ($ShopRoot)")
  }
}

# 4) Configs from %USERPROFILE%\.floraflow (files only; never echo contents)
$configDest = Join-Path $dayDir 'config-floraflow'
if (Test-Path -LiteralPath $EnvDir) {
  New-Item -ItemType Directory -Force -Path $configDest | Out-Null
  $cfgFiles = Get-ChildItem -LiteralPath $EnvDir -File -ErrorAction SilentlyContinue
  foreach ($f in $cfgFiles) {
    # skip huge / irrelevant
    if ($f.Extension -match '\.(dump|zip|bak)$') { continue }
    if ($DryRun) {
      Write-Log "DRYRUN config $($f.Name)"
    } else {
      Copy-Item -LiteralPath $f.FullName -Destination (Join-Path $configDest $f.Name) -Force
    }
    $manifest.Add(("config-floraflow/{0} bytes={1}" -f $f.Name, $f.Length))
  }
  # tg-egress dir if present
  $tgEg = Join-Path $EnvDir 'tg-egress'
  if (Test-Path -LiteralPath $tgEg) {
    $null = Copy-TreeRobocopy -Source $tgEg -Dest (Join-Path $configDest 'tg-egress') -WhatIfCopy:$whatIf
    $manifest.Add('config-floraflow/tg-egress/')
  }
} else {
  Write-Log "No env dir $EnvDir" 'WARN'
  $manifest.Add("config-floraflow: MISSING ($EnvDir)")
}

# 5) Caddyfile + certs
$caddyDest = Join-Path $dayDir 'caddy'
New-Item -ItemType Directory -Force -Path $caddyDest | Out-Null
$caddyfile = Join-Path $AppRoot 'scripts\Caddyfile'
if (Copy-FileSafe -Source $caddyfile -DestDir $caddyDest -WhatIfCopy:$whatIf) {
  $manifest.Add('caddy/Caddyfile')
}
if (-not $SkipCaddy) {
  $caddyData = Join-Path $env:APPDATA 'Caddy'
  if (Test-Path -LiteralPath $caddyData) {
    $null = Copy-TreeRobocopy -Source $caddyData -Dest (Join-Path $caddyDest 'AppData-Roaming-Caddy') -WhatIfCopy:$whatIf
    $manifest.Add('caddy/AppData-Roaming-Caddy/')
  } else {
    $manifest.Add('caddy/certs: no AppData\Roaming\Caddy (Let''s Encrypt will re-issue)')
  }
}

# 6) Useful ops scripts snapshot (small)
$opsDest = Join-Path $dayDir 'ops-scripts'
$opsScripts = @(
  'start-local-erp.ps1',
  'start-local-shop.ps1',
  'start-caddy.ps1',
  'backup-full-daily.ps1',
  'backup-pg-daily.ps1',
  'cleanup-server-logs.ps1',
  'apply-server-logging.ps1',
  'ensure-server-ops-tasks.ps1',
  'home-tg-socks.ps1'
)
foreach ($name in $opsScripts) {
  $src = Join-Path $AppRoot "scripts\$name"
  if (Copy-FileSafe -Source $src -DestDir $opsDest -WhatIfCopy:$whatIf) {
    $manifest.Add("ops-scripts/$name")
  }
}

# 7) Failover state if any
$failoverState = Join-Path $AppRoot 'failover\state.json'
if (Copy-FileSafe -Source $failoverState -DestDir (Join-Path $dayDir 'failover') -WhatIfCopy:$whatIf) {
  $manifest.Add('failover/state.json')
}

# Manifest + retention
if (-not $DryRun) {
  $manifestPath = Join-Path $dayDir 'MANIFEST.txt'
  $manifest.Add('')
  $manifest.Add(("Finished ok={0} at {1}" -f $ok, (Get-Date -Format 'yyyy-MM-dd HH:mm:ss')))
  Set-Content -LiteralPath $manifestPath -Value $manifest -Encoding UTF8

  # Retention: delete day folders older than KeepDays
  if ($KeepDays -gt 0) {
    $cutoff = (Get-Date).Date.AddDays(-1 * $KeepDays)
    Get-ChildItem -LiteralPath $BackupRoot -Directory -ErrorAction SilentlyContinue |
      Where-Object { $_.Name -match '^\d{4}-\d{2}-\d{2}$' } |
      ForEach-Object {
        try {
          $day = [datetime]::ParseExact($_.Name, 'yyyy-MM-dd', $null)
        } catch { return }
        if ($day -lt $cutoff) {
          Write-Log "Retention: remove $($_.FullName)"
          Remove-Item -LiteralPath $_.FullName -Recurse -Force -ErrorAction SilentlyContinue
        }
      }
  }
} else {
  Write-Log 'DRYRUN manifest preview:'
  $manifest | ForEach-Object { Write-Host "  $_" }
}

Write-Log ("=== Full backup done ok={0} ===" -f $ok)
if ($ok) { exit 0 } else { exit 1 }
