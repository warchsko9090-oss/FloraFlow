# FloraFlow server logs (home)

Process + access logs for post-outage debugging. **Keep 7 days.**

| Path | Contents |
|------|----------|
| `erp/erp-YYYY-MM-DD.log` | ERP waitress stdout/stderr (Flask/app logging) |
| `shop/shop-YYYY-MM-DD.log` | Shop waitress stdout/stderr |
| `shop/heartbeat-YYYY-MM-DD.log` | Shop liveness probe (every ~3 min) |
| `shop/shop-death-YYYYMMDD-HHMMSS.log` | On fail: last shop lines + task/listeners + App/System events |
| `caddy/caddy-YYYY-MM-DD.log` | Caddy process stdout/stderr |
| `caddy/access-*.log` | Caddy access/server logs (native roll ~7d) |
| `failover/watch-YYYY-MM-DD.log` | Failover watch task output |
| `tg-socks/tg-socks-YYYY-MM-DD.log` | TG VLESS/SOCKS watchdog (getMe + node rotate) |

Override root with env `FLORAFLOW_LOG_DIR`. Retention: `FLORAFLOW_LOG_KEEP_DAYS` (default 7) + task `FloraFlow-Logs-Cleanup`.

Read last ERP errors:

```powershell
Get-Content C:\FloraFlow\logs\erp\erp-$(Get-Date -Format yyyy-MM-dd).log -Tail 80
```
