#Requires -Version 5.1
<#
.SYNOPSIS
  Shared helpers: dated process logs + 7-day retention for FloraFlow home server.

.DESCRIPTION
  Log root (first match):
    1) $env:FLORAFLOW_LOG_DIR
    2) <repo>\logs   (parent of scripts\)

  Layout:
    logs\erp\erp-YYYY-MM-DD.log
    logs\shop\shop-YYYY-MM-DD.log
    logs\caddy\caddy-YYYY-MM-DD.log   (process stdout/stderr)
    logs\caddy\access-*.log           (Caddy native, rolled by Caddy)
    logs\failover\watch-YYYY-MM-DD.log

  Do not log .env contents. KeepDays default = 7.
#>

$script:FloraFlowLogKeepDaysDefault = 7

function Get-FloraFlowLogRoot {
  if ($env:FLORAFLOW_LOG_DIR) {
    $p = $env:FLORAFLOW_LOG_DIR.Trim().TrimEnd('\', '/')
    if ($p) { return [System.IO.Path]::GetFullPath($p) }
  }
  $scriptsDir = $PSScriptRoot
  if (-not $scriptsDir) {
    $scriptsDir = Split-Path -Parent $MyInvocation.MyCommand.Path
  }
  $repoRoot = Split-Path -Parent $scriptsDir
  return [System.IO.Path]::GetFullPath((Join-Path $repoRoot 'logs'))
}

function Get-FloraFlowKeepDays {
  $raw = $env:FLORAFLOW_LOG_KEEP_DAYS
  if ($raw -match '^\d+$') {
    $n = [int]$raw
    if ($n -ge 1 -and $n -le 90) { return $n }
  }
  return $script:FloraFlowLogKeepDaysDefault
}

function Initialize-FloraFlowLogDir {
  param(
    [Parameter(Mandatory)][string]$Service,
    [int]$KeepDays = 0
  )
  if ($KeepDays -le 0) { $KeepDays = Get-FloraFlowKeepDays }
  $root = Get-FloraFlowLogRoot
  $dir = Join-Path $root $Service
  New-Item -ItemType Directory -Force -Path $dir | Out-Null
  $env:FLORAFLOW_LOG_DIR = $root
  Remove-FloraFlowOldLogs -Directory $dir -KeepDays $KeepDays
  # Also prune other service folders lightly when any service starts
  if (Test-Path -LiteralPath $root) {
    Get-ChildItem -LiteralPath $root -Directory -ErrorAction SilentlyContinue | ForEach-Object {
      if ($_.FullName -ne $dir) {
        Remove-FloraFlowOldLogs -Directory $_.FullName -KeepDays $KeepDays
      }
    }
  }
  return $dir
}

function New-FloraFlowServiceLog {
  param(
    [Parameter(Mandatory)][string]$Service,
    [int]$KeepDays = 0
  )
  $dir = Initialize-FloraFlowLogDir -Service $Service -KeepDays $KeepDays
  $stamp = Get-Date -Format 'yyyy-MM-dd'
  $path = Join-Path $dir ('{0}-{1}.log' -f $Service, $stamp)
  if (-not (Test-Path -LiteralPath $path)) {
    # UTF-8 without BOM so tools can append freely
    [System.IO.File]::WriteAllText($path, '', (New-Object System.Text.UTF8Encoding $false))
  }
  return $path
}

function Remove-FloraFlowOldLogs {
  param(
    [Parameter(Mandatory)][string]$Directory,
    [int]$KeepDays = 0
  )
  if ($KeepDays -le 0) { $KeepDays = Get-FloraFlowKeepDays }
  if (-not (Test-Path -LiteralPath $Directory)) { return }
  $cutoff = (Get-Date).AddDays(-$KeepDays)
  Get-ChildItem -LiteralPath $Directory -File -ErrorAction SilentlyContinue |
    Where-Object {
      $_.Extension -match '^\.(log|out|err)$' -or $_.Name -match '\.log\.\d+$'
    } |
    Where-Object { $_.LastWriteTime -lt $cutoff } |
    ForEach-Object {
      try { Remove-Item -LiteralPath $_.FullName -Force -ErrorAction Stop }
      catch { }
    }
}

function Add-FloraFlowLogLine {
  param(
    [Parameter(Mandatory)][string]$Path,
    [Parameter(Mandatory)][string]$Message
  )
  $line = '{0:yyyy-MM-dd HH:mm:ss} {1}' -f (Get-Date), $Message
  Add-Content -LiteralPath $Path -Value $line -Encoding UTF8
  Write-Host $line
}

function Add-FloraFlowLogBanner {
  param(
    [Parameter(Mandatory)][string]$Path,
    [Parameter(Mandatory)][string]$Message
  )
  $line = '----- {0:yyyy-MM-ddTHH:mm:ss} {1} -----' -f (Get-Date), $Message
  Add-Content -LiteralPath $Path -Value $line -Encoding UTF8
  Write-Host $line
}

function Invoke-FloraFlowLoggedCommand {
  <#
  .SYNOPSIS
    Run a scriptblock, tee stdout/stderr to the log and to the host.
    Native stderr becomes ErrorRecords under 2>&1 — do not treat as terminating.
  #>
  param(
    [Parameter(Mandatory)][string]$LogPath,
    [Parameter(Mandatory)][scriptblock]$Command
  )
  $prevEap = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  try {
    & $Command 2>&1 | ForEach-Object {
      if ($_ -is [System.Management.Automation.ErrorRecord]) {
        $text = $_.ToString()
      } else {
        $text = "$_"
      }
      Add-Content -LiteralPath $LogPath -Value $text -Encoding UTF8
      Write-Host $text
    }
    if ($null -eq $LASTEXITCODE) { return 0 }
    return [int]$LASTEXITCODE
  } finally {
    $ErrorActionPreference = $prevEap
  }
}
