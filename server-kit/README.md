# FloraFlow server-kit (флешка)

| Файл | Назначение |
|---|---|
| [SETUP-CHECKLIST.md](SETUP-CHECKLIST.md) | Полный чеклист голого ПК → сервер |
| [HOME-NETWORK-HARDEN.md](HOME-NETWORK-HARDEN.md) | Безопасность дома после открытия портов (**без ломки Wi‑Fi**) |
| [DEPLOY.md](DEPLOY.md) | Деплой с рабочего ПК **без git** (robocopy) |
| [DOWNLOADS.md](DOWNLOADS.md) | Ссылки на установщики → папка `installers\` |
| `01`…`05-*.ps1` | Установка, bootstrap, firewall, задачи, шара |
| `06-harden-host.ps1` | Firewall + Postgres localhost + секреты + отчёт |
| `07-perimeter-audit.ps1` | Только отчёт слушающих портов |
| `deploy-to-server.ps1` | Обёртка → `scripts\deploy-to-server.ps1` |
| `restart-erp-tasks.ps1` | Перезапуск ERP (+Shop/Caddy) на сервере |
| `deploy.env.example` | Цель шары для рабочего ПК |

Логи (7 дней): `C:\FloraFlow\logs\{erp,shop,caddy,failover}\` — см. `logs\README.md`, задача `FloraFlow-Logs-Cleanup`.

Полный бэкап (7 дней): `D:\FloraFlow-backups\YYYY-MM-DD\` в **03:00** — `scripts\backup-full-daily.ps1`, задача `FloraFlow-Full-Daily-Backup` (регистрируется из START-ALL / `ensure-server-ops-tasks.ps1` / `04-register-tasks.ps1`).

Порядок на сервере: **01 → Postgres вручную → 02 → env/дамп → 03 → 04 → 05 → Keenetic/DNS → 06**.
