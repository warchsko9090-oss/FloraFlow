import os
import logging
from datetime import datetime, timedelta
from flask import Flask
from werkzeug.exceptions import RequestEntityTooLarge
from werkzeug.middleware.proxy_fix import ProxyFix
from flask_login import LoginManager
from app.models import db, User
from . import main, auth, directory, orders, stock, finance, hr, crm, chat # <--- Добавили chat
import sqlite3 # <--- Добавлено
from sqlalchemy import event # <--- Добавлено
from sqlalchemy.engine import Engine # <--- Добавлено
from sqlalchemy.exc import OperationalError

login_manager = LoginManager()
login_manager.login_view = 'auth.login'

# --- ИСПРАВЛЕНИЕ ДЛЯ РУССКОГО ПОИСКА В SQLITE ---
@event.listens_for(Engine, "connect")
def set_sqlite_pragma(dbapi_connection, connection_record):
    if isinstance(dbapi_connection, sqlite3.Connection):
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("PRAGMA foreign_keys=ON")
            # WAL — конкурентные чтения и устойчивость к падениям воркеров gunicorn.
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA synchronous=NORMAL")
            cursor.execute("PRAGMA busy_timeout=5000")
        except Exception:
            pass
        cursor.close()
        # Регистрируем python-функцию lower для SQL, чтобы работало lower('Сосна') == 'сосна'
        dbapi_connection.create_function("lower", 1, lambda x: x.lower() if x else None)


def _is_behind_proxy():
    """Определяем, работает ли приложение за reverse-proxy (Amvera, Nginx и т.п.)."""
    if os.environ.get('BEHIND_PROXY', '').lower() in ('1', 'true', 'yes'):
        return True
    # Признаки Amvera / облачного окружения
    if os.environ.get('AMVERA') or os.path.exists('/data'):
        return True
    return False


def create_app():
    app = Flask(__name__)

    # --- ЛОГИ В STDOUT (Amvera/gunicorn подхватят) ---
    logging.basicConfig(
        level=os.environ.get('LOG_LEVEL', 'INFO').upper(),
        format='%(asctime)s %(levelname)s [%(name)s] %(message)s'
    )

    # --- КОНФИГУРАЦИЯ ---
    _weak_secrets = frozenset({
        '', 'my_secret_key_123', 'floraflow-local-home-2026', 'change-me', 'secret',
    })
    secret = (os.environ.get('SECRET_KEY') or '').strip()
    _is_dev = (os.environ.get('FLASK_ENV') or '').lower() == 'development' or os.environ.get('FLASK_DEBUG') == '1'
    if secret in _weak_secrets:
        if _is_dev:
            secret = 'dev-only-insecure-key'
            app.logger.warning('SECRET_KEY слабый/пустой — только для development.')
        else:
            raise RuntimeError(
                'SECRET_KEY обязателен и не должен быть дефолтным. '
                'Задайте в окружении (python -c "import secrets; print(secrets.token_hex(32))").'
            )
    app.config['SECRET_KEY'] = secret
    app.config['SESSION_COOKIE_HTTPONLY'] = True
    app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'
    # За HTTPS-прокси (Amvera) — безопасная кука и https-ссылки в url_for(_external=True)
    if _is_behind_proxy():
        app.config['SESSION_COOKIE_SECURE'] = True
        app.config['PREFERRED_URL_SCHEME'] = 'https'
        # x_for=1 безопасно только если waitress недоступен с сети (127.0.0.1)
        app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

    # CSRF: Origin/Referer для cookie-сессий (без Flask-WTF токенов во всех формах —
    # PWA/login и hx-boost остаются рабочими). Логин/logout/public/TG exempt.
    @app.before_request
    def _csrf_origin_referer_guard():
        from flask import request, abort, session
        if request.method in ('GET', 'HEAD', 'OPTIONS', 'TRACE'):
            return None
        ep = request.endpoint or ''
        path = request.path or ''
        # Публичные / бот / miniapp / логин — без Origin-CSRF (PWA login не ломаем)
        if ep in ('auth.login', 'auth.logout', 'static'):
            return None
        if ep.startswith('public_client_api.') or ep.startswith('tg_pay.') or ep.startswith('tg_sale.') \
                or ep.startswith('tg_hub.') or ep.startswith('tg_admin.') or ep.startswith('push.'):
            return None
        if path.startswith('/api/telegram/') or path.startswith('/shop') or path.startswith('/public/'):
            return None
        if path.startswith('/internal/failover-sync'):
            return None
        # Нет session cookie — не classic browser CSRF
        cookie_name = app.config.get('SESSION_COOKIE_NAME', 'session')
        if cookie_name not in request.cookies and not session:
            return None
        host = (request.host or '').split(':')[0].lower()
        if not host:
            return None
        origin = (request.headers.get('Origin') or '').strip()
        referer = (request.headers.get('Referer') or '').strip()
        def _host_ok(url: str) -> bool:
            if not url:
                return False
            try:
                from urllib.parse import urlparse
                h = (urlparse(url).hostname or '').lower()
                return h == host or h.endswith('.' + host)
            except Exception:
                return False
        if origin:
            if not _host_ok(origin):
                abort(403)
            return None
        if referer:
            if not _host_ok(referer):
                abort(403)
            return None
        # Нет Origin/Referer у state-changing с сессией — отклоняем (типичные боты/CSRF)
        if request.method in ('POST', 'PUT', 'PATCH', 'DELETE'):
            abort(403)
        return None

    # Лимит загрузок (по умолчанию 64 MB, можно переопределить env MAX_UPLOAD_MB)
    max_upload_mb = int(os.environ.get('MAX_UPLOAD_MB', '128'))
    app.config['MAX_CONTENT_LENGTH'] = max_upload_mb * 1024 * 1024

    # --- WEB PUSH (VAPID) ---
    app.config['VAPID_PUBLIC_KEY'] = os.environ.get('VAPID_PUBLIC_KEY', '').strip()
    app.config['VAPID_PRIVATE_KEY'] = os.environ.get('VAPID_PRIVATE_KEY', '').strip()
    app.config['VAPID_CLAIM_EMAIL'] = (
        os.environ.get('VAPID_CLAIM_EMAIL', '').strip()
        or 'mailto:admin@floraflowerp.local'
    )

    # --- БАЗА ДАННЫХ ---
    db_url = os.environ.get('DATABASE_URL', '').strip()
    if db_url:
        if db_url.startswith('postgres://'):
            db_url = 'postgresql://' + db_url[len('postgres://'):]
        # Bare postgresql://: SQLAlchemy 2.x may default to psycopg (v3).
        # Pin psycopg2 so shop/ERP boot with psycopg2-binary alone.
        if db_url.startswith('postgresql://'):
            db_url = 'postgresql+psycopg2://' + db_url[len('postgresql://'):]
        app.config['SQLALCHEMY_DATABASE_URI'] = db_url
        # Amvera: /data. Домашний Windows: C:\data (если есть) или app/static.
        # Явный UPLOAD_FOLDER в env перекрывает авто-выбор.
        upload_env = (os.environ.get('UPLOAD_FOLDER') or '').strip()
        if upload_env:
            os.makedirs(upload_env, exist_ok=True)
            app.config['UPLOAD_FOLDER'] = upload_env
        elif os.path.isdir('/data'):
            app.config['UPLOAD_FOLDER'] = '/data'
        else:
            basedir = os.path.abspath(os.path.dirname(__file__))
            static_folder = os.path.join(basedir, 'static')
            os.makedirs(static_folder, exist_ok=True)
            app.config['UPLOAD_FOLDER'] = static_folder
    else:
        upload_env = (os.environ.get('UPLOAD_FOLDER') or '').strip()
        if upload_env:
            os.makedirs(upload_env, exist_ok=True)
            app.config['UPLOAD_FOLDER'] = upload_env
            basedir = os.path.abspath(os.path.dirname(__file__))
            project_dir = os.path.dirname(basedir)
            db_path = os.path.join(project_dir, 'nursery.db')
        elif os.path.isdir('/data'):
            try:
                os.makedirs('/data', exist_ok=True)
            except Exception:
                pass
            db_path = os.path.join('/data', 'nursery.db')
            app.config['UPLOAD_FOLDER'] = '/data'
        else:
            basedir = os.path.abspath(os.path.dirname(__file__))
            project_dir = os.path.dirname(basedir)
            db_path = os.path.join(project_dir, 'nursery.db')
            static_folder = os.path.join(basedir, 'static')
            os.makedirs(static_folder, exist_ok=True)
            app.config['UPLOAD_FOLDER'] = static_folder
        app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:///' + db_path

    app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
    app.config['SQLALCHEMY_ENGINE_OPTIONS'] = {
        'pool_pre_ping': True,
        'pool_recycle': 300,
    }

    db.init_app(app)
    login_manager.init_app(app)

    # --- РЕГИСТРАЦИЯ БЛЮПРИНТОВ ---
    from . import public_client_api

    _shop_only = (os.environ.get('SHOP_ONLY') or os.environ.get('DOOR_SHOP_ONLY') or '').strip().lower() in (
        '1', 'true', 'yes',
    )
    from . import failover_sync_api

    if _shop_only:
        # Amvera kdoor / отдельный shop-процесс: только публичная витрина, без ERP `/`.
        app.register_blueprint(public_client_api.bp)
        app.register_blueprint(failover_sync_api.bp)
        app.logger.info('SHOP_ONLY: registered public_client_api + failover_sync')
    else:
        from . import main, auth, directory, orders, stock, finance, hr, crm

        app.register_blueprint(main.bp)
        app.register_blueprint(auth.bp)
        app.register_blueprint(directory.bp)
        app.register_blueprint(orders.bp)
        app.register_blueprint(stock.bp)
        app.register_blueprint(finance.bp)
        from . import tg_pay
        app.register_blueprint(tg_pay.bp)
        from . import cash_desk
        app.register_blueprint(cash_desk.bp)
        from . import tg_admin
        app.register_blueprint(tg_admin.bp)
        from . import tg_sale
        app.register_blueprint(tg_sale.bp)
        from . import tg_hub
        app.register_blueprint(tg_hub.bp)
        app.register_blueprint(hr.bp)
        app.register_blueprint(crm.bp)
        app.register_blueprint(chat.bp)
        app.register_blueprint(public_client_api.bp)
        app.register_blueprint(failover_sync_api.bp)

        from . import digging
        app.register_blueprint(digging.bp)

        from . import production
        app.register_blueprint(production.bp)

        from . import vium as vium_module
        app.register_blueprint(vium_module.bp)

        from . import shop_admin
        app.register_blueprint(shop_admin.bp)

        from . import push as push_module
        app.register_blueprint(push_module.bp)
        push_module.register_push_hooks(app)

        from . import ai_ops
        app.register_blueprint(ai_ops.bp)

    if not _shop_only:
        # Менеджер сайта: просмотр как у руководителя; запись — только заказы
        # (и связанные sales Mini App / push / auth). Остальное — только GET.
        SHOP_MANAGER_WRITE_PREFIXES = (
            'orders.',
            'tg_sale.',
            'auth.',
            'push.',
            'public_client_api.',
        )
        SHOP_MANAGER_WRITE_EXACT = {
            'static',
            'main.serve_uploaded_file', 'main.manifest', 'main.app_icon',
            'main.service_worker', 'main.offline',
        }

        @app.before_request
        def _restrict_shop_manager_writes():
            from flask import request, redirect, url_for, flash, jsonify
            from flask_login import current_user
            ep = request.endpoint or ''
            path = request.path or ''
            if ep in ('static', 'main.service_worker', 'main.manifest', 'main.app_icon', 'main.offline'):
                return None
            if path.startswith('/static/'):
                return None
            if path.startswith('/tg/'):
                return None
            try:
                if not getattr(current_user, 'is_authenticated', False):
                    return None
            except OperationalError:
                return None
            if (getattr(current_user, 'role', None) or '') != 'shop_manager':
                return None
            # Просмотр всех страниц разрешён; режем только изменения.
            if request.method in ('GET', 'HEAD', 'OPTIONS'):
                return None
            if ep in SHOP_MANAGER_WRITE_EXACT:
                return None
            if any(ep.startswith(p) for p in SHOP_MANAGER_WRITE_PREFIXES):
                return None
            wants_json = (
                request.headers.get('X-Requested-With') == 'XMLHttpRequest'
                or (request.accept_mimetypes.best == 'application/json')
                or path.startswith('/api/')
            )
            if wants_json:
                return jsonify({
                    'ok': False,
                    'error': 'forbidden',
                    'hint': 'Режим просмотра: изменения недоступны для менеджера сайта.',
                }), 403
            flash('Режим просмотра: на этой странице изменения недоступны.', 'warning')
            return redirect(request.referrer or url_for('orders.orders_list'))

    @app.after_request
    def _cache_miniapp_static(response):
        from flask import request
        path = request.path or ''
        if path.endswith('/telegram-web-app.js'):
            response.headers['Cache-Control'] = 'public, max-age=2592000, immutable'
        elif path.startswith('/static/vendor/'):
            # Свои копии Bootstrap/шрифтов/HTMX — браузер не переспрашивает месяц.
            response.headers['Cache-Control'] = 'public, max-age=2592000, immutable'
        elif path.startswith('/static/tg_pay/') or path.startswith('/static/tg_sale/'):
            response.headers['Cache-Control'] = 'no-store, max-age=0'
        elif path.startswith('/static/tg_'):
            response.headers['Cache-Control'] = 'public, max-age=600'
        elif path.startswith('/static/'):
            response.headers.setdefault('Cache-Control', 'public, max-age=86400')
        return response

    # --- ФИЛЬТРЫ ---
    @app.template_filter('money')
    def format_money(value):
        if value is None: return ""
        try: return "{:,.2f} ₽".format(float(value)).replace(',', ' ')
        except (ValueError, TypeError): return str(value)

    @app.template_filter('money_int')
    def format_money_int(value):
        if value is None: return ""
        try: return "{:,.0f} ₽".format(float(value)).replace(',', ' ')
        except (ValueError, TypeError): return str(value)

    @app.template_filter('house_number')
    def house_number_filter(address):
        if not address: return ""
        import re
        m = re.search(r'\bд(?:ом)?\.?\s*(\d[\dа-яА-Яa-zA-Z/]*)', address)
        if m: return m.group(1)
        parts = [p.strip() for p in address.split(',')]
        for part in reversed(parts):
            if re.match(r'^\d{5,6}$', part.strip()):
                continue
            nums = re.findall(r'\d[\dа-яА-Яa-zA-Z/]*', part)
            if nums: return nums[-1]
        return parts[-1].strip() if parts else address

    @app.template_filter('dateru')
    def dateru(value):
        if value is None: return ""
        if isinstance(value, str): return value
        return value.strftime('%d.%m.%Y')

    @app.template_filter('year_class')
    def year_class_filter(year):
        if not year: return "secondary"
        try:
            current = (datetime.utcnow() + timedelta(hours=3)).year
            diff = current - int(year)
            if diff <= 1: return "success"
            if diff <= 3: return "warning"
            return "danger"
        except (ValueError, TypeError): return "secondary"

    @app.template_filter('highlight_menu')
    def highlight_menu_filter(text):
        if not text: return ""
        keywords = {
            'Заказы': 'text-primary fw-bold',
            'CRM': 'text-info fw-bold',
            'Склад': 'text-success fw-bold',
            'Производство': 'text-warning fw-bold',
            'Финансы': 'text-danger fw-bold',
            'Кадры': 'text-secondary fw-bold',
            'Настройки': 'text-dark fw-bold'
        }
        import re
        for word, classes in keywords.items():
            pattern = re.compile(re.escape(word), re.IGNORECASE)
            text = pattern.sub(f'<span class="{classes}">{word}</span>', text)
        return text

    @app.errorhandler(RequestEntityTooLarge)
    def handle_large_upload(_e):
        from flask import request, flash, redirect, url_for
        flash(f'Файл слишком большой. Лимит: {max_upload_mb} MB.')
        return redirect(request.referrer or url_for('directory.directory'))

    @app.errorhandler(OperationalError)
    def handle_db_unavailable(_e):
        app.logger.error('database unavailable: %s', _e)
        return (
            'База данных временно недоступна. Подождите минуту и обновите страницу.',
            503,
            {'Content-Type': 'text/plain; charset=utf-8', 'Retry-After': '30'},
        )

    # --- СОЗДАНИЕ БД ---
    with app.app_context():
        import os as _os
        import tempfile as _tempfile
        _lock_path = _os.path.join(_tempfile.gettempdir(), 'ff_db_create_all.lock')
        _lock_fh = None
        try:
            _lock_fh = open(_lock_path, 'w')
            try:
                import fcntl
                fcntl.flock(_lock_fh, fcntl.LOCK_EX)
            except Exception:
                pass
            try:
                db.create_all()
            except Exception as e:
                app.logger.error(f'db.create_all() упал: {e}')
                try:
                    db.session.rollback()
                except Exception:
                    pass
        finally:
            try:
                if _lock_fh is not None:
                    try:
                        import fcntl
                        fcntl.flock(_lock_fh, fcntl.LOCK_UN)
                    except Exception:
                        pass
                    _lock_fh.close()
            except Exception:
                pass

        def _safe_boot_step(label, fn):
            try:
                return fn()
            except Exception as e:
                app.logger.warning('%s skipped: %s', label, e)
                try:
                    db.session.rollback()
                except Exception:
                    pass
                return None

        _safe_boot_step('legacy schema migration', lambda: __import__(
            'app.db_migrations', fromlist=['ensure_legacy_schema']
        ).ensure_legacy_schema(app.logger))

        def _run_ensure_migrations():
            from app.digging import ensure_digging_table_exists, ensure_payment_file_column
            ensure_digging_table_exists()
            ensure_payment_file_column()
            from app.shop_on_request import ensure_shop_on_request_nullable
            ensure_shop_on_request_nullable()
            from app.order_item_schema import ensure_order_item_batch_nullable
            ensure_order_item_batch_nullable(app.logger)
            from app.services import ensure_numbered_container_yards
            ensure_numbered_container_yards()

        _safe_boot_step('ensure_* migrations', _run_ensure_migrations)

        def _run_sale_backfill():
            from app.tg_sale import backfill_approved_sale_orders
            n = backfill_approved_sale_orders()
            if n:
                app.logger.info('sale invoices converted to orders: %s', n)

        _safe_boot_step('sale invoice order backfill', _run_sale_backfill)

        try:
            if not User.query.filter_by(username='admin').first():
                u = User(username='admin', role='admin')
                u.set_password('admin')
                db.session.add(u)
                if not User.query.filter_by(username='user1').first():
                    u1 = User(username='user1', role='user'); u1.set_password('user1'); db.session.add(u1)
                if not User.query.filter_by(username='user2').first():
                    u2 = User(username='user2', role='user2'); u2.set_password('user2'); db.session.add(u2)
                db.session.commit()
        except Exception as e:
            app.logger.error('admin seed failed: %s', e)
            try:
                db.session.rollback()
            except Exception:
                pass

        def _seed_shop_contacts():
            from app.shop_contacts import seed_default_shop_contacts
            seed_default_shop_contacts(db.session)

        _safe_boot_step('shop contacts seed', _seed_shop_contacts)

        def _seed_shop_pages():
            from app.shop_contacts_page import seed_contacts_page_defaults, ensure_contacts_page_columns
            ensure_contacts_page_columns()
            seed_contacts_page_defaults(db.session)
            from app.shop_landing_page import seed_landing_page_defaults, ensure_landing_page_columns
            ensure_landing_page_columns()
            seed_landing_page_defaults(db.session)

        _safe_boot_step('shop contacts page seed', _seed_shop_pages)

    try:
        from app.scheduler import init_scheduler
        init_scheduler(app)
    except Exception:
        app.logger.exception('init_scheduler failed')

    try:
        from app.telegram import (
            describe_proxy, ensure_webhook, get_webhook_info, redact_secrets,
            set_pay_menu_button,
        )
        from app.tg_poller import start_telegram_poller, _should_poll
        if _should_poll():
            start_telegram_poller(app)
            app.logger.info(
                'Telegram: inbound webhook skipped, using getUpdates polling proxy=%s',
                describe_proxy(),
            )
        else:
            ok, msg = ensure_webhook()
            if ok:
                app.logger.info('Telegram webhook set: %s', msg)
            else:
                app.logger.warning('Telegram webhook skipped: %s', redact_secrets(msg))
            info = get_webhook_info()
            app.logger.info('Telegram getWebhookInfo: %s', redact_secrets(info))
        ok, msg = set_pay_menu_button()
        if ok:
            app.logger.info('Telegram menu button set')
        else:
            app.logger.warning('Telegram menu button skipped: %s', redact_secrets(msg))
    except Exception as e:
        try:
            from app.telegram import redact_secrets
            msg = redact_secrets(e)
        except Exception:
            msg = e
        app.logger.warning('telegram boot hooks failed: %s', msg)

    return app

@login_manager.user_loader
def load_user(user_id):
    try:
        return db.session.get(User, int(user_id))
    except OperationalError:
        return None
