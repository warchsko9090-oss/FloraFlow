#Requires -Version 5.1
<#
  FloraFlow — ВЫКЛЮЧИТЬ сайты и серверные процессы:
  Failover-Watch, Caddy, Shop, ERP, EgressProxy; остатки на портах;
  Postgres останавливаем. Tailscale / TG-SocksEgress оставляем
  (чтобы можно было зайти удалённо и включить обратно).
  Happ не трогаем (и так должен быть выключен).
  Задачи бэкапа и очистки логов не снимаем.
#>
$ErrorActionPreference = 'Continue'
$Host.UI.RawUI.WindowTitle = 'FloraFlow ВЫКЛЮЧИТЬ'

function Write-Ok($m) { Write-Host "OK  $m" -ForegroundColor Green }
function Write-Warn($m) { Write-Host "WARN $m" -ForegroundColor Yellow }
function Write-Fail($m) { Write-Host "FAIL $m" -ForegroundColor Red }
function Stop-FfTask([string]$name) {
  $t = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
  if (-not $t) { Write-Warn "Нет задачи $name"; return }
  if ($t.State -eq 'Ready' -or $t.State -eq 'Disabled') {
    Write-Ok "Задача $name уже остановлена ($($t.State))"
    return
  }
  try {
    Stop-ScheduledTask -TaskName $name -ErrorAction Stop
    Write-Ok "Остановлена задача $name"
  } catch {
    Write-Fail "$name : $($_.Exception.Message)"
  }
}
function Stop-Listeners([int[]]$ports) {
  foreach ($port in $ports) {
    $conns = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
    if (-not $conns) { continue }
    $pids = $conns | Select-Object -ExpandProperty OwningProcess -Unique
    foreach ($procId in $pids) {
      try {
        $p = Get-Process -Id $procId -ErrorAction Stop
        Stop-Process -Id $procId -Force -ErrorAction Stop
        Write-Ok ("Убит {0} PID {1} (порт {2})" -f $p.ProcessName, $procId, $port)
      } catch {
        Write-Fail ("PID {0} порт {1}: {2}" -f $procId, $port, $_.Exception.Message)
      }
    }
  }
}

Write-Host ''
Write-Host '=== FloraFlow ВЫКЛЮЧИТЬ ===' -ForegroundColor Cyan
Write-Host ("Время: {0}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'))
Write-Host ''

# Сначала задачи (чтобы не перезапустили процессы)
Stop-FfTask 'FloraFlow-Failover-Watch'
Stop-FfTask 'FloraFlow-Caddy'
Stop-FfTask 'FloraFlow-Shop'
Stop-FfTask 'FloraFlow-ERP'
Stop-FfTask 'FloraFlow-EgressProxy'
# SOCKS / Tailscale: оставляем (как раньше) — лёгкий удалённый возврат

Start-Sleep -Seconds 2
Stop-Listeners @(80, 443, 8443, 5000, 5001, 18080)
Get-Process -Name 'caddy','waitress' -ErrorAction SilentlyContinue | ForEach-Object {
  try {
    Stop-Process -Id $_.Id -Force
    Write-Ok ("{0} PID {1}" -f $_.ProcessName, $_.Id)
  } catch { Write-Fail $_.Exception.Message }
}

# Postgres
$pg = Get-Service -Name 'postgresql*' -ErrorAction SilentlyContinue | Select-Object -First 1
if ($pg -and $pg.Status -eq 'Running') {
  Write-Host ("Останавливаю Postgres {0}..." -f $pg.Name)
  try {
    Stop-Service $pg.Name -Force
    Start-Sleep -Seconds 2
    $pg.Refresh()
    if ($pg.Status -ne 'Running') { Write-Ok ("Postgres {0} остановлен" -f $pg.Name) }
    else { Write-Warn ("Postgres всё ещё {0}" -f $pg.Status) }
  } catch { Write-Fail $_.Exception.Message }
} elseif ($pg) {
  Write-Ok ("Postgres уже {0}" -f $pg.Status)
}

Write-Host ''
$left = Get-NetTCPConnection -LocalPort 80,443,5000,5001 -State Listen -ErrorAction SilentlyContinue
if ($left) {
  Write-Warn 'Ещё слушают:'
  $left | Format-Table LocalAddress, LocalPort, OwningProcess -AutoSize
} else {
  Write-Ok 'Порты 80/443/5000/5001 свободны'
}

Write-Host ''
Write-Host 'Tailscale / TG-SocksEgress оставлены — можно зайти по RDP и нажать ВКЛЮЧИТЬ.' -ForegroundColor Gray
Write-Host 'DNS на Amvera сам не переключался этим скриптом.' -ForegroundColor Gray
if ($Host.Name -eq 'ConsoleHost' -and -not $env:FLORAFLOW_STOP_ALL_NO_PAUSE) {
  Read-Host 'Enter — закрыть'
}
