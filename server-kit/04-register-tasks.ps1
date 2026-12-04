#Requires -RunAsAdministrator
# Планировщик: автозапуск ERP / Shop / Caddy при входе + бэкап + очистка логов
#   .\04-register-tasks.ps1 -AppRoot C:\FloraFlow -CaddyExe C:\FloraFlow\tools\caddy.exe

param(
  [string]$AppRoot = "C:\FloraFlow",
  [string]$CaddyExe = "C:\FloraFlow\tools\caddy.exe",
  [string]$ShopRoot = "C:\FloraFlow-Shop",
  [string]$User = ""
)

$ErrorActionPreference = "Stop"
if (-not $User) { $User = $env:USERNAME }

$erp = Join-Path $AppRoot "scripts\start-local-erp.ps1"
$caddy = Join-Path $AppRoot "scripts\start-caddy.ps1"
$shop = Join-Path $AppRoot "scripts\start-local-shop.ps1"
$cleanup = Join-Path $AppRoot "scripts\cleanup-server-logs.ps1"
if (-not (Test-Path $erp)) { throw "Нет $erp" }
if (-not (Test-Path $caddy)) { throw "Нет $caddy" }

if (Test-Path $CaddyExe) {
  [Environment]::SetEnvironmentVariable("CADDY_EXE", $CaddyExe, "User")
  $env:CADDY_EXE = $CaddyExe
  Write-Host "CADDY_EXE=$CaddyExe (User env)"
} else {
  Write-Host "WARN: нет $CaddyExe — задай CADDY_EXE вручную" -ForegroundColor Yellow
}

# Ensure log root exists
$logRoot = Join-Path $AppRoot "logs"
New-Item -ItemType Directory -Force -Path $logRoot | Out-Null
[Environment]::SetEnvironmentVariable("FLORAFLOW_LOG_DIR", $logRoot, "User")
$env:FLORAFLOW_LOG_DIR = $logRoot
Write-Host "FLORAFLOW_LOG_DIR=$logRoot (User env, 7-day retention via start scripts + cleanup task)"

function Register-AtLogon([string]$name, [string]$ps1) {
  $action = New-ScheduledTaskAction -Execute "powershell.exe" `
    -Argument "-NoProfile -ExecutionPolicy Bypass -File `"$ps1`""
  $trigger = New-ScheduledTaskTrigger -AtLogOn -User $User
  $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -StartWhenAvailable -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
  Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings `
    -User $User -RunLevel Highest -Force | Out-Null
  Write-Host "Task $name → $ps1" -ForegroundColor Green
}

Register-AtLogon "FloraFlow-ERP" $erp
Register-AtLogon "FloraFlow-Caddy" $caddy

if ((Test-Path $shop) -and (Test-Path (Join-Path $ShopRoot "wsgi.py"))) {
  Register-AtLogon "FloraFlow-Shop" $shop
} else {
  Write-Host "WARN: Shop не зарегистрирован (нет $shop или $ShopRoot\wsgi.py)" -ForegroundColor Yellow
}

# Полный дневной бэкап + очистка логов (идемпотентно; также из START-ALL)
$ensure = Join-Path $AppRoot "scripts\ensure-server-ops-tasks.ps1"
if (Test-Path $ensure) {
  Write-Host "Регистрация логов + полного бэкапа + TG-SOCKS watchdog + Shop heartbeat..."
  try {
    & powershell -NoProfile -ExecutionPolicy Bypass -File $ensure
  } catch {
    Write-Host "ensure-server-ops-tasks: $($_.Exception.Message)" -ForegroundColor Yellow
  }
} else {
  $bak = Join-Path $AppRoot "scripts\backup-full-daily.ps1"
  if (-not (Test-Path $bak)) { $bak = Join-Path $AppRoot "scripts\backup-pg-daily.ps1" }
  if (Test-Path $bak) {
    Write-Host "Регистрация бэкапа..."
    try {
      & powershell -NoProfile -ExecutionPolicy Bypass -File $bak -RegisterSchedule
    } catch {
      Write-Host "Бэкап не зарегистрирован: $($_.Exception.Message)" -ForegroundColor Yellow
    }
  }
  if (Test-Path $cleanup) {
    Write-Host "Регистрация очистки логов (7 дней)..."
    try {
      & powershell -NoProfile -ExecutionPolicy Bypass -File $cleanup -RegisterSchedule
    } catch {
      Write-Host "Очистка логов не зарегистрирована: $($_.Exception.Message)" -ForegroundColor Yellow
    }
  }
}

Write-Host ""
Write-Host "Задачи созданы (AtLogOn для $User). Первый раз можно:"
Write-Host "  Start-ScheduledTask FloraFlow-ERP"
Write-Host "  Start-ScheduledTask FloraFlow-Shop"
Write-Host "  Start-ScheduledTask FloraFlow-Caddy"
Write-Host "Или вручную start-local-erp.ps1 / start-local-shop.ps1 / start-caddy.ps1"
Write-Host "Логи: $logRoot\{erp,shop,caddy,failover,tg-socks}\*-YYYY-MM-DD.log"
Write-Host "Бэкапы: D:\FloraFlow-backups\YYYY-MM-DD\ (FloraFlow-Full-Daily-Backup, 03:00, 7 дней)"
Write-Host "TG SOCKS: FloraFlow-TG-Socks-Watchdog (каждые 30 мин, getMe + rotate)"
Write-Host "Shop heartbeat: FloraFlow-Shop-Heartbeat (каждые 3 мин, death dump + rate-limited restart)"
Write-Host "Важно: пользователь $User должен войти в систему после перезагрузки (или настрой автовход осторожно / службу)."
