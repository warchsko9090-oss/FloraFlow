# На СЕРВЕРЕ: перезапуск задач ERP (+ опционально Shop / Caddy)
# Деплой с рабочего ПК может вызвать этот файл через UNC, если есть права.
#   .\restart-erp-tasks.ps1
#   .\restart-erp-tasks.ps1 -WithCaddy
#   .\restart-erp-tasks.ps1 -WithShop -WithCaddy

param(
  [switch]$WithCaddy,
  [switch]$WithShop,
  [string]$ErpTask = "FloraFlow-ERP",
  [string]$ShopTask = "FloraFlow-Shop",
  [string]$CaddyTask = "FloraFlow-Caddy"
)

$ErrorActionPreference = "Continue"

function Restart-Task([string]$name) {
  $t = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
  if (-not $t) {
    Write-Host "Нет задачи $name" -ForegroundColor Yellow
    return
  }
  Stop-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
  Start-Sleep -Seconds 2
  # Добиваем слушатели на случай зависшего процесса
  if ($name -eq $ErpTask) {
    Get-NetTCPConnection -LocalPort 5000 -State Listen -ErrorAction SilentlyContinue |
      ForEach-Object { Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue }
  }
  if ($name -eq $ShopTask) {
    Get-NetTCPConnection -LocalPort 5001 -State Listen -ErrorAction SilentlyContinue |
      ForEach-Object { Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue }
  }
  if ($name -eq $CaddyTask) {
    Get-Process caddy -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
  }
  Start-ScheduledTask -TaskName $name
  Write-Host "Restarted $name" -ForegroundColor Green
}

Restart-Task $ErpTask
if ($WithShop) { Restart-Task $ShopTask }
if ($WithCaddy) { Restart-Task $CaddyTask }
