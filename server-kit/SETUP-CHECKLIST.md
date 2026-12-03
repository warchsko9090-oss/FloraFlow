# Чеклист: голый ПК → сервер FloraFlow (Windows)

Цель: ERP на этом ПК, снаружи только **HTTPS по домену** (Caddy :80/:443 → waitress :5000).  
Деплой с рабочего ПК — **без git pull**: см. [DEPLOY.md](DEPLOY.md).

Флешка (пример раскладки):

```text
USB:\
  FloraFlow\                 ← копия проекта
  server-kit\                ← эта папка (можно внутри FloraFlow\server-kit)
    installers\              ← скачанные .exe/.zip из DOWNLOADS.md
    SETUP-CHECKLIST.md
    DEPLOY.md
    DOWNLOADS.md
    *.ps1
```

---

## 0. До приезда к серверу (на тесте / этом ПК)

- [ ] Скачать установщики по [DOWNLOADS.md](DOWNLOADS.md) в `server-kit\installers\`
- [ ] Скопировать на флешку `FloraFlow\` + `server-kit\`
- [ ] Знать: белый IP (`95.31.41.191`), LAN сервера (часто `192.168.1.33`), **домен**, пароль Postgres
- [ ] DNS у регистратора: **A** домена → белый IP, **без CDN/прокси**
- [ ] Keenetic заранее или на месте: см. шаг 8

---

## 1. Windows на голом ПК

- [ ] Windows 10/11 **Pro** (или Server), обновления
- [ ] Создать пользователя `floraflow` (админ) — под ним сервисы/задачи
- [ ] **Автологин выключить**
- [ ] BitLocker — по желанию
- [ ] Имя ПК запомнить (для шары / deploy)
- [ ] **Не ставить** Happ/Outline/Radmin в режиме TUN на этом ПК (ломает вход с LTE)

Проверка: обычный вход паролем, сеть Keenetic, интернет есть.

---

## 2. Установщики с флешки

Запусти **PowerShell от администратора**:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
cd E:\server-kit          # буква флешки своя
# или: cd E:\FloraFlow\server-kit
.\01-install-from-usb.ps1
```

Скрипт попытается тихо поставить то, что лежит в `installers\` (Python, VC++, 7-Zip, Caddy из zip).  
PostgreSQL лучше поставить **вручную** из того же `installers\` (пароль суперпользователя записать).

Ручной минимум, если скрипт чего-то не нашёл:

1. `VC_redist.x64.exe`
2. Python 3.12 — **Add to PATH**, pip
3. PostgreSQL 16 — порт 5432, запомнить пароль `postgres`
4. Caddy: распаковать `caddy.exe` → например `C:\FloraFlow\tools\caddy.exe`
5. 7-Zip, Firefox/Notepad++ — по желанию

- [ ] `python --version` → 3.12.x  
- [ ] `psql --version` или служба `postgresql-x64-16` Running  

---

## 3. Скопировать проект на диск

```powershell
# от администратора, буква флешки своя
.\02-bootstrap-app.ps1 -UsbProjectRoot E:\FloraFlow -TargetRoot C:\FloraFlow
```

Скрипт:

- копирует проект в `C:\FloraFlow` (исключая мусор)
- создаёт `%USERPROFILE%\.floraflow\` из примеров env
- ставит pip-зависимости (`requirements.txt` / `requirements-amvera.txt` — что найдёт)
- напоминает про правку `home-https.env` и `local-pg.env`

- [ ] В `C:\Users\floraflow\.floraflow\home-https.env` — реальный `FLORAFLOW_DOMAIN=...`
- [ ] В `local-pg.env` — `DATABASE_URL` на **локальный** Postgres  
- [ ] `BEHIND_PROXY` включится сам, когда домен не `example.ru` (см. `start-local-erp.ps1`)

---

## 4. База данных

На сервере (под пользователем сервиса):

1. Создать БД/роль (как на тесте) либо восстановить дамп:
   ```text
   pg_restore -h 127.0.0.1 -U postgres -d floraflow --clean --if-exists путь\к\floraflow-latest.dump
   ```
2. Postgres: `listen_addresses = 'localhost'` (не торчать в LAN/WAN без нужды)
3. Проверка: `psql -h 127.0.0.1 -U ... -d ... -c "select 1"`

- [ ] Дамп восстановлен / БД пустая инициализирована  
- [ ] Снаружи порт **5432 закрыт**  

---

## 5. Файрвол Windows

```powershell
# админ
.\03-firewall.ps1
```

Открывает **входящие TCP 80 и 443**. Порт 5000 снаружи не нужен (только localhost через Caddy).

- [ ] Правила `FloraFlow Caddy 80/443` есть  

---

## 6. Автозапуск ERP + Caddy + бэкап

```powershell
# админ, пути поправь если не C:\FloraFlow
.\04-register-tasks.ps1 -AppRoot C:\FloraFlow -CaddyExe C:\FloraFlow\tools\caddy.exe
```

Создаёт задачи планировщика:

- `FloraFlow-ERP` — `scripts\start-local-erp.ps1`
- `FloraFlow-Shop` — `scripts\start-local-shop.ps1` (если есть `C:\FloraFlow-Shop`)
- `FloraFlow-Caddy` — `scripts\start-caddy.ps1`
- `FloraFlow-Logs-Cleanup` — ежедневная очистка `logs\` старше 7 дней
- `FloraFlow-Full-Daily-Backup` — полный бэкап в `D:\FloraFlow-backups\YYYY-MM-DD\` в **03:00**, хранение **7 дней** (Postgres dump + `C:\data` + shop + `.floraflow` configs + Caddyfile/certs + TG offset). Регистрируется через `scripts\ensure-server-ops-tasks.ps1` / START-ALL / `backup-full-daily.ps1 -RegisterSchedule`

Логи процессов: `C:\FloraFlow\logs\erp|shop|caddy\*-YYYY-MM-DD.log`

Вручную первый старт (два окна):

```powershell
cd C:\FloraFlow
.\scripts\start-local-erp.ps1
# второе окно:
.\scripts\start-caddy.ps1
```

- [ ] http://127.0.0.1:5000/login → 200  
- [ ] Caddy слушает 80/443  

---

## 7. Шара для деплоя с рабочего ПК (без git)

```powershell
# админ
.\05-share-for-deploy.ps1 -AppRoot C:\FloraFlow -ShareName FloraFlow
```

- [ ] С рабочего ПК по VPN: `\\ИМЯ-СЕРВЕРА\FloraFlow` открывается  
- [ ] Права только у нужных учёток  

Подробности обмена — [DEPLOY.md](DEPLOY.md).

---

## 8. Keenetic + DNS + проверка с LTE

Keenetic → Переадресация портов:

| Внешний | Внутренний | Куда |
|---|---|---|
| TCP 80 | 80 | IP сервера (напр. 192.168.1.33) |
| TCP 443 | 443 | тот же |

Старое правило **443→5000** — выключить.

DNS: A → белый IP, без CDN.

На сервере (VPN на хосте выключен):

```powershell
cd C:\FloraFlow
.\scripts\diagnose-external-access.ps1
```

- [ ] Исходящий IP = белый IP роутера  
- [ ] С телефона **LTE**, Wi‑Fi выкл.: `https://твой.домен/login`  

---

## 9. Безопасность (минимум)

- [ ] Пароль Windows и Postgres длинные, не дефолт  
- [ ] Пароль admin в ERP сменён  
- [ ] RDP **не** проброшен на белый IP (удалёнка только через Tailscale/WireGuard)  
- [ ] На сервере нет full-tunnel VPN  
- [ ] Бэкап Postgres ежедневно + копия на второй диск/NAS  
- [ ] ИБП + софт штатного выключения  

---

## 10. Рабочий ПК разработчика

- [ ] Tailscale/WireGuard до сервера  
- [ ] Скопировать `server-kit\deploy\*` или использовать `scripts\deploy-to-server.ps1` из репо  
- [ ] Один раз заполнить `deploy.env` (путь к шаре)  
- [ ] Проверка: `.\scripts\deploy-to-server.ps1 -WhatIf` затем боевой деплой  

---

## Быстрый порядок команд на сервере (шпаргалка)

```powershell
# Админ PowerShell, флешка E:
cd E:\FloraFlow\server-kit
.\01-install-from-usb.ps1
# вручную: PostgreSQL из installers\
.\02-bootstrap-app.ps1 -UsbProjectRoot E:\FloraFlow -TargetRoot C:\FloraFlow
# правка .floraflow\*.env + restore dump
.\03-firewall.ps1
.\04-register-tasks.ps1 -AppRoot C:\FloraFlow -CaddyExe C:\FloraFlow\tools\caddy.exe
.\05-share-for-deploy.ps1 -AppRoot C:\FloraFlow
# Keenetic 80/443, DNS, start ERP+Caddy, LTE-тест
```
