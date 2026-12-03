# Runner for Task Scheduler (home server). UTF-8 + dated log, 7-day retention.
$ErrorActionPreference = 'Stop'
$FailoverDir = $PSScriptRoot
$RepoRoot = Split-Path -Parent $FailoverDir
$env:PYTHONIOENCODING = 'utf-8'
$env:PYTHONUTF8 = '1'
$env:PYTHONUNBUFFERED = '1'

$envFile = Join-Path $FailoverDir '.env'
if (Test-Path $envFile) {
  Get-Content $envFile -Encoding UTF8 | ForEach-Object {
    $line = $_.Trim()
    if (-not $line -or $line.StartsWith('#')) { return }
    $i = $line.IndexOf('=')
    if ($i -lt 1) { return }
    $k = $line.Substring(0, $i).Trim()
    $v = $line.Substring($i + 1).Trim().Trim('"').Trim("'")
    [Environment]::SetEnvironmentVariable($k, $v, 'Process')
  }
}

$py = 'C:\Program Files\Python312\python.exe'
if (-not (Test-Path $py)) {
  $cmd = Get-Command python -ErrorAction SilentlyContinue
  if ($cmd) { $py = $cmd.Source } else { throw 'python not found' }
}

# Prefer shared server-log helper when present (repo checkout)
$serverLog = Join-Path $RepoRoot 'scripts\server-log.ps1'
if (Test-Path -LiteralPath $serverLog) {
  . $serverLog
  $log = New-FloraFlowServiceLog -Service 'failover'
} else {
  $logDir = Join-Path $RepoRoot 'logs\failover'
  New-Item -ItemType Directory -Force -Path $logDir | Out-Null
  $log = Join-Path $logDir ('watch-{0}.log' -f (Get-Date -Format 'yyyy-MM-dd'))
  $cutoff = (Get-Date).AddDays(-7)
  Get-ChildItem -LiteralPath $logDir -Filter '*.log' -ErrorAction SilentlyContinue |
    Where-Object { $_.LastWriteTime -lt $cutoff } |
    Remove-Item -Force -ErrorAction SilentlyContinue
}

Set-Location $FailoverDir
$ts = Get-Date -Format 'yyyy-MM-ddTHH:mm:ss'
Add-Content -LiteralPath $log -Value "----- $ts start -----" -Encoding UTF8
& $py (Join-Path $FailoverDir 'watch.py') *>> $log
$code = $LASTEXITCODE
Add-Content -LiteralPath $log -Value "----- exit $code -----" -Encoding UTF8
exit $code
