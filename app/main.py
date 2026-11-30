import os
import re
import json
import io
from decimal import Decimal
from calendar import monthrange
from flask import (
    Blueprint, redirect, url_for, send_file, send_from_directory, current_app,
    render_template, jsonify, request, make_response, abort, flash,
)
from flask_login import current_user, login_required
from datetime import timedelta, date, datetime
from sqlalchemy import func, and_, or_, text
from sqlalchemy.orm import undefer
from app.models import (
    db, Order, OrderItem, Payment, PaymentInvoice, Document,
    DiggingTask, DiggingLog, ActionLog, TgTask, Client, Plant, Size, Field,
    Expense, TimeLog, Employee, User, MapSettings, DocumentRow, BankSlip,
    BudgetPlan, CashflowPlan, BudgetItem, AppSetting,
)
from app.utils import msk_today, msk_now, natural_key, MONTH_NAMES

bp = Blueprint('main', __name__)


# =========================================================================
# ====== ХЕЛПЕРЫ ДАШБОРДА И АНАЛИТИКИ =====================================
# =========================================================================
# Обе функции — _collect_kpis и _collect_analytics — собирают агрегированные
# данные для визуализации. Все запросы обёрнуты в try/except, чтобы битая
# запись в одной таблице не ломала дашборд целиком.

_ACTIVE_ORDER_STATUSES = ('reserved', 'in_progress', 'ready', 'shipped')


def _month_bounds(any_day):
    """Возвращает (first_day, last_day) календарного месяца для any_day."""
    first = any_day.replace(day=1)
    last = any_day.replace(day=monthrange(any_day.year, any_day.month)[1])
    return first, last


def _prev_month_bounds(any_day):
    """(first, last) предыдущего календарного месяца."""
    first_this = any_day.replace(day=1)
    last_prev = first_this - timedelta(days=1)
    return _month_bounds(last_prev)


def _safe_float(x):
    try:
        return float(x) if x is not None else 0.0
    except Exception:
        return 0.0


def _pct_delta(cur, prev):
    if not prev:
        return None
    try:
        return round((cur - prev) * 100.0 / prev, 1)
    except Exception:
        return None


def _cash_in_for(first_day, last_day):
    """Поступления денег за период — сумма платежей клиентов по Payment.date.

    Без writeoff: списания долга — корректировки сверки, не живые ДС.
    Минус агентские по отгрузке (заказы с Order.date в периоде).
    Именно это мы считаем «выручкой за месяц» в KPI — по запросу бизнеса
    (факт поступлений, а не зарезервированные заказы).
    """
    from app.models import Order, OrderItem
    from app.finance import _agency_unit_sql
    q = db.session.query(func.coalesce(func.sum(Payment.amount), 0)).filter(
        Payment.date >= first_day,
        Payment.date <= last_day,
        Payment.cash_inflow_filter(),
    )
    pay = _safe_float(q.scalar() or 0)
    agency = _agency_unit_sql()
    aq = db.session.query(
        func.coalesce(func.sum(OrderItem.shipped_quantity * agency), 0)
    ).join(Order, OrderItem.order_id == Order.id).filter(
        Order.date >= first_day,
        Order.date <= last_day,
        Order.status != 'canceled',
        Order.is_deleted == False,
        Order.agency_enabled.is_(True),
    )
    return pay - _safe_float(aq.scalar() or 0)


# Старое имя оставляем как алиас, чтобы не ломать внешние места, если они где-то
# остались после рефакторинга.
def _payments_for(first_day, last_day):
    return _cash_in_for(first_day, last_day)


def _expenses_for(first_day, last_day):
    q = db.session.query(func.coalesce(func.sum(Expense.amount), 0)).filter(
        Expense.date >= first_day,
        Expense.date <= last_day,
    )
    return _safe_float(q.scalar() or 0)


def _order_shipped_sum(order) -> float:
    """Сумма уже отгруженного по прайсу заказа (price × shipped_qty)."""
    total = 0.0
    for item in (order.items or []):
        total += _safe_float(item.price) * int(item.shipped_quantity or 0)
    return total


def _order_debt_parts(order) -> tuple[float, float]:
    """По заказу: (долг за отгрузку, долг/экспозиция резерва).

    Оплаты сначала закрывают отгруженное, остаток — резерв:
      shipped_debt = max(0, shipped_sum − paid)
      reserve_debt = max(0, (total − shipped) − max(0, paid − shipped))
    """
    billed = _safe_float(order.total_sum)
    paid = _safe_float(order.paid_sum)
    shipped = _order_shipped_sum(order)
    if shipped < 0:
        shipped = 0.0
    if shipped > billed:
        shipped = billed
    reserve = billed - shipped
    shipped_debt = shipped - paid
    if shipped_debt < 0:
        shipped_debt = 0.0
    paid_left = paid - shipped
    if paid_left < 0:
        paid_left = 0.0
    reserve_debt = reserve - paid_left
    if reserve_debt < 0:
        reserve_debt = 0.0
    return shipped_debt, reserve_debt


def _client_debt_parts(client) -> tuple[float, float, int, int]:
    """(shipped_debt, reserve_debt, shipped_orders_cnt, reserve_orders_cnt)."""
    orders = Order.query.filter(
        Order.client_id == client.id,
        Order.is_deleted.is_(False),
        Order.status.in_(_ACTIVE_ORDER_STATUSES),
    ).all()
    shipped_debt = 0.0
    reserve_debt = 0.0
    shipped_orders = 0
    reserve_orders = 0
    for o in orders:
        sd, rd = _order_debt_parts(o)
        if sd > 0.5:
            shipped_debt += sd
            shipped_orders += 1
        if rd > 0.5:
            reserve_debt += rd
            reserve_orders += 1
    return shipped_debt, reserve_debt, shipped_orders, reserve_orders


def _client_debt(client):
    """Реальный долг клиента = неоплата уже отгруженного (не резерв)."""
    shipped_debt, _, _, _ = _client_debt_parts(client)
    return shipped_debt


def _all_debtors(*, kind: str = 'shipped'):
    """Клиенты с долгом.

    kind='shipped' — отгрузили, оплата не перекрыла отгрузку.
    kind='reserve' — ещё не отгружено, оплата не закрыла резерв.
    """
    key_debt = 'debt'
    debtors = []
    for client in Client.query.all():
        try:
            shipped_debt, reserve_debt, ship_n, res_n = _client_debt_parts(client)
        except Exception:
            current_app.logger.exception(f'_client_debt_parts failed for client id={client.id}')
            continue
        if kind == 'reserve':
            debt, n = reserve_debt, res_n
        else:
            debt, n = shipped_debt, ship_n
        if debt > 0.5:
            debtors.append({
                'id': client.id,
                'name': client.name,
                key_debt: debt,
                'orders_count': n,
            })
    debtors.sort(key=lambda r: r['debt'], reverse=True)
    return debtors


def _overall_debt():
    return sum(r['debt'] for r in _all_debtors(kind='shipped'))


def _debtors_count(limit_clients=None, kind: str = 'shipped'):
    debtors = _all_debtors(kind=kind)
    if limit_clients:
        return debtors[:limit_clients]
    return debtors


def _ready_orders_stats():
    """Заказы в статусе ready — кол-во и сумма (наша часть, без агентских)."""
    orders = Order.query.filter(Order.status == 'ready', Order.is_deleted.is_(False)).all()
    total_sum = sum(_safe_float(o.net_sum) for o in orders)
    return {'count': len(orders), 'sum': total_sum}


def _drafts_count():
    return Document.query.filter_by(doc_type='client_draft').count()


def _overdue_digging_count(today):
    return DiggingTask.query.filter(
        DiggingTask.status != 'done',
        DiggingTask.planned_date < today,
    ).count()


# Полевые типы задач, относящиеся к работе бригады. Менеджеру (user)
# такие задачи в ленту не падают — даже если AI/ручной ввод по ошибке
# поставил assignee_role='user'. Это защитный фильтр против мисклассификации.
_TG_TASK_FIELD_TYPES = ('digging', 'watering', 'weeding', 'potting_report')

# Допустимые значения scope для админа на дашборде. all/mine — «кто» (видимость),
# sales/finance/field — «что» (тематика). Хранятся в cookie feed_scope.
_ADMIN_DASHBOARD_SCOPES = ('all', 'mine', 'sales', 'finance', 'field')


def _role_match(role):
    """Возвращает SQL-условие «роль входит в TgTask.assignee_role».

    TgTask.assignee_role у нас хранится либо одной строкой ('admin',
    'user', 'executive'…), либо CSV — несколько ролей через запятую
    ('admin,executive,user' для аномалий). Точное сравнение '== role'
    не ловит CSV-форму, поэтому учитываем четыре варианта положения
    роли в строке.
    """
    return or_(
        TgTask.assignee_role == role,
        TgTask.assignee_role.like(f'{role},%'),
        TgTask.assignee_role.like(f'%,{role}'),
        TgTask.assignee_role.like(f'%,{role},%'),
    )


def _tg_task_scope_cond(user, admin_scope='all'):
    """Условие видимости TgTask для пользователя.

    Возвращает SQLAlchemy-выражение для .filter(...) или None, если
    фильтр не нужен (admin, scope=all).

    Правила:
      • admin + scope='all'                   — без фильтра (видит всё);
      • admin + scope='mine'                  — свои (исполнитель/создатель)
                                                ИЛИ адресованные роли admin
                                                (chat_expense, «админские» задачи);
      • admin + scope in {sales,finance,field} — без фильтра по ролям
                                                на SQL-уровне, тематическая
                                                фильтрация делается позже
                                                через _card_topic;
      • executive   — свои + роль executive (строка или CSV) + «ничьи» (NULL);
      • user        — свои + роль user, без полевых типов
                      (копка/полив/прополка — работа бригады,
                       менеджеру не нужна даже при неправильной роли);
      • user2       — свои + роли user2/brigadier + «ничьи» (NULL).
    """
    role = (user.role or '')

    if role == 'admin':
        if admin_scope == 'mine':
            return or_(
                TgTask.assignee_id == user.id,
                TgTask.created_by_id == user.id,
                _role_match('admin'),
            )
        return None  # 'all' и топики фильтруются позже по _card_topic

    if role == 'user':
        return and_(
            or_(
                TgTask.assignee_id == user.id,
                _role_match('user'),
            ),
            TgTask.action_type.notin_(_TG_TASK_FIELD_TYPES),
        )

    if role == 'user2':
        return or_(
            TgTask.assignee_id == user.id,
            _role_match('user2'),
            _role_match('brigadier'),
            TgTask.assignee_role.is_(None),
        )

    if role == 'executive':
        return or_(
            TgTask.assignee_id == user.id,
            _role_match('executive'),
            TgTask.assignee_role.is_(None),
        )

    # Любая иная роль — только явно свои задачи.
    return (TgTask.assignee_id == user.id)


def _card_topic(card):
    """Классифицирует карточку ленты по тематике. Нужно только админу,
    чтобы переключатель Все/Продажи/Финансы/Поле мог отфильтровать
    общий поток дашборда без изменения SQL-запросов.

    Возвращает одну из:
      • 'sales'    — заказы, черновики клиентов, «устаревший резерв/готовность»,
                     «должник с новым заказом»;
      • 'finance'  — chat_expense, счета на оплату, бюджетные аномалии,
                     кассовые разрывы;
      • 'field'    — DiggingTask, TG-задачи типа digging/watering/weeding;
      • 'hr'       — патенты, инфо по сотрудникам;
      • 'admin'    — персональный дайджест, админские задачи;
      • 'other'    — всё остальное (не ломаем поток, просто не попадает
                     в конкретную тему).
    """
    t = card.get('type') if isinstance(card, dict) else None
    if not t:
        return 'other'

    if t == 'task':              # DiggingTask
        return 'field'
    if t == 'draft':             # черновик заказа от клиента
        return 'sales'
    if t == 'chat_expense':
        return 'finance'
    if t == 'invoice':
        return 'finance'
    if t == 'patent':
        return 'hr'
    if t == 'digest':
        return 'admin'
    if t == 'anomaly':
        kind = (card.get('kind') or '')
        if kind.startswith('stale_') or kind.startswith('debtor'):
            return 'sales'
        if kind.startswith('year_'):
            # year_no_batch / year_overcommit / year_no_stock_anywhere
            return 'sales'
        if kind in ('budget_exceeded', 'cashgap', 'wc_low',
                    'overspend_vs_budget', 'budget_overrun'):
            return 'finance'
        if kind.startswith('stock_') or kind.startswith('digging_'):
            # digging_no_invoice — это про продажу/счёт, а не про поле.
            if kind == 'digging_no_invoice':
                return 'sales'
            # stock_no_price — про справочник цен, который ведёт админ.
            # В тематической вкладке «Финансы» (там админ работает с ценами
            # и расходами) карточка релевантнее, чем в «Поле».
            if kind == 'stock_no_price':
                return 'finance'
            return 'field'
        if kind.startswith('recount_'):
            return 'field'
        return 'other'
    if t in ('tg_task', 'ai_ops'):
        at = (card.get('action_type') or '')
        if at in _TG_TASK_FIELD_TYPES:
            return 'field'
        if at in ('create_order', 'shipment', 'order', 'paid_order_change',
                  'shipment_confirm', 'order_create', 'order_qty_change'):
            return 'sales'
        if at in ('expense', 'income', 'payment', 'payment_confirm', 'price_change',
                  'purchase_request'):
            return 'finance'
        return 'other'
    return 'other'


def _tg_tasks_stats(user, today):
    """Агрегаты по TG-задачам: активные / просроченные / закрытые за 7 дней.

    Видимость уважаем через общий helper _tg_task_scope_cond.
    """
    def _scoped(q):
        cond = _tg_task_scope_cond(user)
        return q.filter(cond) if cond is not None else q

    active = _scoped(TgTask.query.filter(TgTask.status == 'new')).count()
    overdue = _scoped(TgTask.query.filter(
        TgTask.status == 'new',
        TgTask.deadline.isnot(None),
        TgTask.deadline < today,
    )).count()
    week_ago = today - timedelta(days=7)
    done_7d = _scoped(TgTask.query.filter(
        TgTask.status == 'done',
        TgTask.created_at >= datetime.combine(week_ago, datetime.min.time()),
    )).count() if hasattr(TgTask, 'created_at') else 0

    return {'active': active, 'overdue': overdue, 'done_7d': done_7d}


def _user1_daily_stats(user, today):
    """Часы табеля и выкопка пользователя за сегодня."""
    hours = 0.0
    try:
        emp = Employee.query.filter(
            db.func.lower(Employee.name) == (user.username or '').lower()
        ).first()
        if emp:
            tl = TimeLog.query.filter_by(employee_id=emp.id, date=today).first()
            if tl:
                hours = _safe_float(
                    (tl.hours_norm or 0) + (tl.hours_norm_over or 0)
                    + (tl.hours_spec or 0) + (tl.hours_spec_over or 0)
                )
    except Exception:
        current_app.logger.exception('kpi: user1 hours failed')

    dig_count = db.session.query(func.coalesce(func.sum(DiggingLog.quantity), 0)).filter(
        DiggingLog.user_id == user.id,
        DiggingLog.date == today,
        DiggingLog.status != 'rejected',
    ).scalar() or 0

    tasks_today = DiggingTask.query.filter(
        DiggingTask.planned_date == today,
        DiggingTask.status != 'done',
    ).count()

    return {
        'hours': hours,
        'dig_qty': int(dig_count),
        'tasks_today': tasks_today,
    }


def _collect_kpis(user, today):
    """Собирает KPI-плитки под текущего пользователя.

    Возвращает список словарей: {id, title, value, sub, icon, color, url, [pct]}.
    Порядок = порядок вывода на дашборде.
    """
    tiles = []
    role = user.role or ''
    if role in ('user2', 'brigadier'):
        return tiles
    is_boss = role in ('admin', 'executive', 'shop_manager')
    is_manager = role == 'user'
    is_prod = role == 'user2'

    first_day, last_day = _month_bounds(today)
    prev_first, prev_last = _prev_month_bounds(today)

    # ----- Поступления денег за месяц (admin/executive/user) -----
    # Payment − агентские (_cash_in_for): агентскую долю на счёте не видим.
    if is_boss or is_manager:
        try:
            cur = _cash_in_for(first_day, last_day)
            prev = _cash_in_for(prev_first, prev_last)
            tiles.append({
                'id': 'revenue_month',
                'title': 'Поступления за месяц',
                'value': cur,
                'value_fmt': f'{cur:,.0f} ₽'.replace(',', ' '),
                'sub': f'{first_day.strftime("%b")} · фактически пришло на счёт',
                'icon': 'fa-wallet',
                'color': 'success',
                'pct': _pct_delta(cur, prev),
                'url': url_for('finance.expenses'),
            })
        except Exception:
            current_app.logger.exception('kpi: cash_in failed')

    # ----- Дебиторка за отгруженное (admin/executive/user) -----
    if is_boss or is_manager:
        try:
            all_debtors = _all_debtors(kind='shipped')
            debt = sum(r['debt'] for r in all_debtors)
            top = all_debtors[:5]
            tiles.append({
                'id': 'debt',
                'title': 'Дебиторка',
                'value': debt,
                'value_fmt': f'{debt:,.0f} ₽'.replace(',', ' '),
                'sub': (f'За отгруженное · клиентов: {len(all_debtors)}'
                        if all_debtors else 'Нет долга за отгрузку'),
                'icon': 'fa-hand-holding-usd',
                'color': 'danger',
                'url': url_for('main.analytics'),
                'top': top,
            })
        except Exception:
            current_app.logger.exception('kpi: debt failed')

    # ----- Готово к отгрузке -----
    if is_boss or is_manager or is_prod:
        try:
            ready = _ready_orders_stats()
            tiles.append({
                'id': 'ready_orders',
                'title': 'Готово к отгрузке',
                'value': ready['count'],
                'value_fmt': f"{ready['count']} зак.",
                'sub': f"на {ready['sum']:,.0f} ₽".replace(',', ' '),
                'icon': 'fa-truck-loading',
                'color': 'primary',
                'url': url_for('orders.orders_list') + '?status=ready',
            })
        except Exception:
            current_app.logger.exception('kpi: ready_orders failed')

    # ----- Новые заявки с сайта -----
    if is_boss or is_manager:
        try:
            cnt = _drafts_count()
            if cnt > 0:
                tiles.append({
                    'id': 'drafts',
                    'title': 'Новые заявки',
                    'value': cnt,
                    'value_fmt': str(cnt),
                    'sub': 'ждут подтверждения',
                    'icon': 'fa-inbox',
                    'color': 'warning',
                    'url': url_for('orders.orders_list'),
                })
        except Exception:
            current_app.logger.exception('kpi: drafts failed')

    # ----- Денежный поток (admin/executive) -----
    if is_boss:
        try:
            inc = _payments_for(first_day, last_day)
            out = _expenses_for(first_day, last_day)
            net = inc - out
            tiles.append({
                'id': 'cashflow',
                'title': 'Кэш-флоу за месяц',
                'value': net,
                'value_fmt': f'{net:,.0f} ₽'.replace(',', ' '),
                'sub': f'приход {inc:,.0f} / расход {out:,.0f}'.replace(',', ' '),
                'icon': 'fa-money-bill-trend-up',
                'color': 'success' if net >= 0 else 'danger',
                'url': url_for('finance.expenses'),
            })
        except Exception:
            current_app.logger.exception('kpi: cashflow failed')

    # Просрочки выкопки на дашборд не выводим — копка только на /digging.

    # ----- Поручения (TG-задачи) -----
    try:
        tg = _tg_tasks_stats(user, today)
        if tg['active'] > 0 or tg['overdue'] > 0 or tg['done_7d'] > 0:
            sub_parts = []
            if tg['overdue']:
                sub_parts.append(f"⚠ {tg['overdue']} просроч.")
            if tg['done_7d']:
                sub_parts.append(f"✓ {tg['done_7d']} за 7 дн.")
            tiles.append({
                'id': 'tg_tasks',
                'title': 'Поручения',
                'value': tg['active'],
                'value_fmt': f"{tg['active']} активн.",
                'sub': ' · '.join(sub_parts) if sub_parts else 'всё спокойно',
                'icon': 'fa-list-check',
                'color': 'danger' if tg['overdue'] > 0 else 'info',
                'url': url_for('main.index') + '#group-today',
            })
    except Exception:
        current_app.logger.exception('kpi: tg_tasks failed')

    # ----- Ежедневка оператора (user1 или user2 по факту работ) -----
    # Показываем, если пользователь роль user/user2 И у него есть хоть часы или выкопка.
    if role in ('user', 'user2'):
        try:
            s = _user1_daily_stats(user, today)
            if s['tasks_today'] > 0 or s['hours'] > 0 or s['dig_qty'] > 0:
                status_ok = s['hours'] >= 1 and s['dig_qty'] >= 1
                tiles.append({
                    'id': 'daily_ops',
                    'title': 'Сегодня',
                    'value': s['tasks_today'],
                    'value_fmt': f"{s['tasks_today']} задач",
                    'sub': f"табель: {s['hours']:.1f} ч · выкопка: {s['dig_qty']} шт.",
                    'icon': 'fa-circle-check' if status_ok else 'fa-clipboard-list',
                    'color': 'success' if status_ok else 'secondary',
                    'url': url_for('digging.mobile_index'),
                })
        except Exception:
            current_app.logger.exception('kpi: daily_ops failed')

    return tiles


def _analytics_period(args, today):
    """Период аналитики.

    period=year|month|months|quarter|half|season (по умолчанию year).
    Весна: 1 янв–31 июл. Осень: 1 июл–31 дек.
    """
    try:
        year = int(args.get('year') or today.year)
    except (TypeError, ValueError):
        year = today.year
    if year < 2000 or year > 2100:
        year = today.year
    mode = (args.get('period') or 'year').strip().lower()
    if mode not in ('year', 'month', 'months', 'quarter', 'half', 'season'):
        mode = 'year'

    cur_q = (today.month - 1) // 3 + 1
    cur_half = 1 if today.month <= 6 else 2
    cur_season = 'autumn' if today.month >= 7 else 'spring'

    def _one_month(raw, fallback):
        try:
            m = int(raw)
        except (TypeError, ValueError):
            m = fallback
        return m if 1 <= m <= 12 else fallback

    months = list(range(1, 13))
    month = today.month if year == today.year else 1
    quarter = cur_q if year == today.year else 1
    half = cur_half if year == today.year else 1
    season = cur_season if year == today.year else 'spring'
    picked = []

    if mode == 'month':
        month = _one_month(args.get('month'), month)
        months = [month]
    elif mode == 'months':
        seen = set()
        for raw in args.getlist('months'):
            if str(raw).isdigit():
                m = int(raw)
                if 1 <= m <= 12 and m not in seen:
                    seen.add(m)
                    picked.append(m)
        picked.sort()
        months = picked or [month]
    elif mode == 'quarter':
        quarter = _one_month(args.get('quarter'), quarter)
        if quarter not in (1, 2, 3, 4):
            quarter = 1
        months = list(range((quarter - 1) * 3 + 1, quarter * 3 + 1))
    elif mode == 'half':
        half = 2 if str(args.get('half') or half) == '2' else 1
        months = list(range(1, 7)) if half == 1 else list(range(7, 13))
    elif mode == 'season':
        season = 'autumn' if (args.get('season') or season) == 'autumn' else 'spring'
        months = list(range(1, 8)) if season == 'spring' else list(range(7, 13))

    short = {
        1: 'янв', 2: 'фев', 3: 'мар', 4: 'апр', 5: 'май', 6: 'июн',
        7: 'июл', 8: 'авг', 9: 'сен', 10: 'окт', 11: 'ноя', 12: 'дек',
    }
    if mode == 'year':
        label = f'{year} · год'
    elif mode == 'month':
        label = f'{MONTH_NAMES.get(months[0], months[0])} {year}'
    elif mode == 'months':
        label = f'{year} · ' + ', '.join(short[m] for m in months)
    elif mode == 'quarter':
        label = f'{year} · {quarter} квартал'
    elif mode == 'half':
        label = f'{year} · {half} полугодие'
    else:
        label = f'{year} · ' + ('весна (1 янв – 31 июл)' if season == 'spring' else 'осень (1 июл – 31 дек)')

    spans = []
    for m in months:
        spans.append((date(year, m, 1), date(year, m, monthrange(year, m)[1])))
    years = list(range(today.year - 2, today.year + 2))
    if year not in years:
        years.append(year)
        years.sort()
    return {
        'mode': mode,
        'year': year,
        'label': label,
        'months': months,
        'month': month if mode != 'month' else months[0],
        'picked': months if mode == 'months' else picked,
        'quarter': quarter,
        'half': half,
        'season': season,
        'spans': spans,
        'years': years,
    }


def _grouped_month_sums(rows):
    out = {m: 0.0 for m in range(1, 13)}
    for month, amount in rows:
        try:
            m = int(month)
        except (TypeError, ValueError):
            continue
        if 1 <= m <= 12:
            out[m] += _safe_float(amount)
    return out


def _plan_fact_for_period(period):
    """План бюджета и план поступлений против факта по выбранным месяцам.

    Факт поступлений = оплаты клиентов − агентские (как Cashflow / _month_payments):
    агентскую долю мы не видим на счёте.
    """
    from app.finance import _month_payments

    year = period['year']
    months = period['months']
    plan_out = _grouped_month_sums(
        db.session.query(BudgetPlan.month, func.sum(BudgetPlan.amount))
        .filter(BudgetPlan.year == year, BudgetPlan.month.in_(months))
        .group_by(BudgetPlan.month)
        .all()
    )
    plan_in = _grouped_month_sums(
        db.session.query(CashflowPlan.month, func.sum(CashflowPlan.amount))
        .filter(CashflowPlan.year == year, CashflowPlan.month.in_(months))
        .group_by(CashflowPlan.month)
        .all()
    )
    actual_month = func.coalesce(Expense.target_month, func.extract('month', Expense.date))
    actual_year = func.coalesce(Expense.target_year, func.extract('year', Expense.date))
    fact_out = _grouped_month_sums(
        db.session.query(actual_month, func.sum(Expense.amount))
        .filter(actual_year == year, actual_month.in_(months))
        .group_by(actual_month)
        .all()
    )
    # Единый источник с финпланом: Payment − агентские по отгрузке
    net_in = _month_payments(year)
    fact_in = {m: _safe_float(net_in.get(m, 0)) for m in range(1, 13)}
    series = []
    for m in months:
        series.append({
            'label': MONTH_NAMES.get(m, str(m))[:3],
            'inc_plan': plan_in[m],
            'inc': fact_in[m],
            'out_plan': plan_out[m],
            'out': fact_out[m],
        })

    def _pack(plan, fact):
        delta = fact - plan
        pct = round(delta * 100.0 / plan, 1) if plan else None
        return plan, fact, delta, pct

    inc_plan = sum(r['inc_plan'] for r in series)
    inc_fact = sum(r['inc'] for r in series)
    out_plan = sum(r['out_plan'] for r in series)
    out_fact = sum(r['out'] for r in series)
    ip, iff, idelta, ipct = _pack(inc_plan, inc_fact)
    op, off, odelta, opct = _pack(out_plan, out_fact)
    return {
        'months': series,
        'inc_plan': ip,
        'inc_fact': iff,
        'inc_delta': idelta,
        'inc_pct': ipct,
        'out_plan': op,
        'out_fact': off,
        'out_delta': odelta,
        'out_pct': opct,
    }


_ANALYTICS_PLANTS_SETTING_KEY = 'analytics_plants'
_ANALYTICS_PLANTS_LIMIT_CHOICES = (5, 10, 15, 20, 30, 50, 0)  # 0 = все


def _parse_plant_id_list(raw_ids):
    cleaned = []
    for x in raw_ids or []:
        try:
            cleaned.append(int(x))
        except (TypeError, ValueError):
            continue
    return sorted(set(cleaned))


def _default_analytics_plants_settings():
    # mode: hide — обычный топ минус скрытые; only — только отмеченные растения.
    return {'limit': 10, 'mode': 'hide', 'hidden_ids': [], 'only_ids': []}


def _analytics_plants_settings():
    """Настройки топа растений: лимит, режим и списки id."""
    cfg = _default_analytics_plants_settings()
    try:
        row = AppSetting.query.get(_ANALYTICS_PLANTS_SETTING_KEY)
        if not row or not (row.value or '').strip():
            return cfg
        raw = json.loads(row.value)
        if not isinstance(raw, dict):
            return cfg
        limit = int(raw.get('limit', 10))
        if limit not in _ANALYTICS_PLANTS_LIMIT_CHOICES:
            limit = 10
        mode = (raw.get('mode') or 'hide').strip().lower()
        if mode not in ('hide', 'only'):
            mode = 'hide'
        cfg['limit'] = limit
        cfg['mode'] = mode
        cfg['hidden_ids'] = _parse_plant_id_list(raw.get('hidden_ids'))
        cfg['only_ids'] = _parse_plant_id_list(raw.get('only_ids'))
    except Exception:
        current_app.logger.exception('analytics: plants settings parse failed')
    return cfg


def _save_analytics_plants_settings(limit, mode, selected_ids):
    limit = int(limit)
    if limit not in _ANALYTICS_PLANTS_LIMIT_CHOICES:
        limit = 10
    mode = (mode or 'hide').strip().lower()
    if mode not in ('hide', 'only'):
        mode = 'hide'
    selected = _parse_plant_id_list(selected_ids)
    payload = {
        'limit': limit,
        'mode': mode,
        'hidden_ids': selected if mode == 'hide' else [],
        'only_ids': selected if mode == 'only' else [],
    }
    row = AppSetting.query.get(_ANALYTICS_PLANTS_SETTING_KEY)
    if row is None:
        row = AppSetting(key=_ANALYTICS_PLANTS_SETTING_KEY, value=json.dumps(payload, ensure_ascii=False))
        db.session.add(row)
    else:
        row.value = json.dumps(payload, ensure_ascii=False)
    db.session.commit()
    return payload


def _top_sold_plants(period, *, only_field_ids=None, exclude_field_ids=None,
                     require_field=False, limit=10, exclude_plant_ids=None,
                     include_plant_ids=None):
    """Топ растений по штукам в заказах периода.

    only_field_ids — оставить только эти поля (контейнерные площадки).
    exclude_field_ids + require_field — все остальные поля, у которых место указано.
    exclude_plant_ids — скрытые растения из настроек.
    include_plant_ids — если задан непустой список, в топ попадают только они.
    limit=0 — без ограничения по числу позиций.
    Пустой only_field_ids означает «таких полей нет» и возвращает пустой список.
    """
    if only_field_ids is not None and not only_field_ids:
        return []
    if include_plant_ids is not None and not include_plant_ids:
        return []

    q = db.session.query(
        Plant.id, Plant.name,
        func.coalesce(func.sum(OrderItem.quantity), 0).label('qty'),
        func.coalesce(func.sum(OrderItem.price * OrderItem.quantity), 0).label('rev'),
    ).join(OrderItem, OrderItem.plant_id == Plant.id
    ).join(Order, OrderItem.order_id == Order.id
    ).filter(
        Order.is_deleted.is_(False),
        Order.status != 'canceled',
        func.extract('year', Order.date) == period['year'],
        func.extract('month', Order.date).in_(period['months']),
    )
    if only_field_ids is not None:
        q = q.filter(OrderItem.field_id.in_(list(only_field_ids)))
    elif require_field:
        q = q.filter(OrderItem.field_id.isnot(None))
        if exclude_field_ids:
            q = q.filter(OrderItem.field_id.notin_(list(exclude_field_ids)))
    if include_plant_ids:
        q = q.filter(Plant.id.in_(list(include_plant_ids)))
    if exclude_plant_ids:
        q = q.filter(Plant.id.notin_(list(exclude_plant_ids)))
    q = q.group_by(Plant.id, Plant.name).order_by(func.sum(OrderItem.quantity).desc())
    if limit and int(limit) > 0:
        q = q.limit(int(limit))
    rows = q.all()
    return [
        {
            'id': int(r.id),
            'name': r.name,
            'qty': int(r.qty or 0),
            'revenue': _safe_float(r.rev),
        }
        for r in rows
    ]


def _analytics_data(user, today, period):
    """Данные для страницы /analytics — графики и таблицы."""
    role = user.role or ''
    is_boss = role in ('admin', 'executive', 'shop_manager')

    data = {
        'period': period,
        'revenue_months': [],
        'cashflow_months': [],
        'plan_fact': None,
        'order_funnel': [],
        'top_clients': [],
        'top_plants': [],
        'top_plants_fields': [],
        'top_plants_containers': [],
        'plants_settings': _default_analytics_plants_settings(),
        'plants_catalog': [],
        'tg_summary': {},
        'debtors': [],
        'reserves': [],
        'show_revenue_chart': is_boss,
    }

    if is_boss:
        try:
            pf = _plan_fact_for_period(period)
            data['plan_fact'] = pf
            data['revenue_months'] = [
                {'label': row['label'], 'value': row['inc'], 'plan': row['inc_plan']}
                for row in pf['months']
            ]
            data['cashflow_months'] = pf['months']
        except Exception:
            current_app.logger.exception('analytics: plan/fact failed')

    # --- Воронка заказов по статусу (без призрачных заказов) ---
    try:
        rows = db.session.query(
            Order.status, func.count(Order.id).label('cnt')
        ).filter(
            Order.is_deleted.is_(False),
            Order.status != 'ghost',
        ).group_by(Order.status).all()
        status_labels = {
            'reserved': 'Зарезервирован',
            'in_progress': 'В работе',
            'ready': 'Готов',
            'shipped': 'Отгружен',
            'canceled': 'Отменён',
        }
        data['order_funnel'] = [
            {'status': status_labels.get(s, s or '—'), 'count': int(cnt)}
            for s, cnt in rows if s
        ]
    except Exception:
        current_app.logger.exception('analytics: order_funnel failed')

    # --- Топ клиентов за выбранный период (по выручке) ---
    try:
        rows = db.session.query(
            Client.id, Client.name,
            func.coalesce(func.sum(OrderItem.price * OrderItem.quantity), 0).label('rev')
        ).join(Order, Order.client_id == Client.id
        ).join(OrderItem, OrderItem.order_id == Order.id
        ).filter(
            Order.is_deleted.is_(False),
            Order.status != 'canceled',
            func.extract('year', Order.date) == period['year'],
            func.extract('month', Order.date).in_(period['months']),
        ).group_by(Client.id, Client.name).order_by(func.sum(OrderItem.price * OrderItem.quantity).desc()).limit(10).all()
        total = sum(_safe_float(r.rev) for r in rows) or 1.0
        data['top_clients'] = [
            {'name': r.name, 'revenue': _safe_float(r.rev), 'share': round(_safe_float(r.rev) * 100 / total, 1)}
            for r in rows
        ]
    except Exception:
        current_app.logger.exception('analytics: top_clients failed')

    # --- Топ растений за выбранный период ---
    # Общий топ и две разбивки по месту: поле или контейнерная площадка.
    # Площадки определяются по имени поля (см. get_container_field_ids).
    # Позиция без поля остаётся только в общем топе.
    # limit / hidden_ids — из настроек (AppSetting analytics_plants).
    try:
        from app.services import get_container_field_ids
        plants_cfg = _analytics_plants_settings()
        data['plants_settings'] = plants_cfg
        container_ids = get_container_field_ids()
        limit = plants_cfg.get('limit', 10)
        mode = plants_cfg.get('mode') or 'hide'
        hidden = plants_cfg.get('hidden_ids') or []
        only_ids = plants_cfg.get('only_ids') or []
        include_ids = only_ids if mode == 'only' else None
        exclude_ids = hidden if mode != 'only' else None
        # Полный список периода — для панели выбора (без фильтров по растениям).
        data['plants_catalog'] = _top_sold_plants(period, limit=0)
        data['top_plants'] = _top_sold_plants(
            period,
            limit=limit,
            exclude_plant_ids=exclude_ids,
            include_plant_ids=include_ids,
        )
        data['top_plants_fields'] = _top_sold_plants(
            period,
            exclude_field_ids=container_ids,
            require_field=True,
            limit=limit,
            exclude_plant_ids=exclude_ids,
            include_plant_ids=include_ids,
        )
        data['top_plants_containers'] = _top_sold_plants(
            period,
            only_field_ids=container_ids,
            limit=limit,
            exclude_plant_ids=exclude_ids,
            include_plant_ids=include_ids,
        )
    except Exception:
        current_app.logger.exception('analytics: top_plants failed')

    # --- Поручения: по статусам и по исполнителям ---
    try:
        active = TgTask.query.filter(TgTask.status == 'new').count()
        overdue = TgTask.query.filter(
            TgTask.status == 'new',
            TgTask.deadline.isnot(None),
            TgTask.deadline < today,
        ).count()
        done_cnt = TgTask.query.filter(TgTask.status == 'done').count()

        by_assignee = []
        try:
            rows = db.session.query(
                User.username, func.count(TgTask.id)
            ).join(TgTask, TgTask.assignee_id == User.id
            ).filter(TgTask.status == 'new'
            ).group_by(User.username
            ).order_by(func.count(TgTask.id).desc()).limit(8).all()
            by_assignee = [{'name': n or '—', 'count': int(c)} for n, c in rows]
        except Exception:
            current_app.logger.exception('analytics: tg by_assignee failed')

        data['tg_summary'] = {
            'active': active,
            'overdue': overdue,
            'done_total': done_cnt,
            'by_assignee': by_assignee,
        }
    except Exception:
        current_app.logger.exception('analytics: tg_summary failed')

    # --- Должники за отгрузку + резервы без оплаты (топ-10) ---
    try:
        data['debtors'] = _debtors_count(limit_clients=10, kind='shipped')
    except Exception:
        current_app.logger.exception('analytics: debtors failed')
    try:
        data['reserves'] = _debtors_count(limit_clients=10, kind='reserve')
    except Exception:
        current_app.logger.exception('analytics: reserves failed')

    return data


@bp.route('/')
def index():
    if not current_user.is_authenticated:
        return redirect(url_for('auth.login'))

    today = msk_today()

    # Для руководителей — при первом заходе в день прогоняем сканер аномалий,
    # а по понедельникам после 10:00 МСК — генерим еженедельный дайджест.
    # Обе операции идемпотентны: второй вызов за день ничего не делает.
    if (current_user.role or '') in ('admin', 'executive', 'shop_manager'):
        try:
            from app.anomaly_engine import ensure_daily_scan
            ensure_daily_scan()
        except Exception:
            current_app.logger.exception('anomaly scan failed')
        try:
            from app.weekly_digest import ensure_weekly_digest
            ensure_weekly_digest()
        except Exception:
            current_app.logger.exception('weekly digest failed')
    
    # Структура папок для дашборда
    # overdue — автоматически свёрнут, перенесён в конец;
    # today — всегда раскрыт по умолчанию.
    groups = {
        'today': {'id': 'today', 'label': '✅ План на сегодня', 'color': 'success', 'icon': 'fa-calendar-day', 'cards': [], 'is_open': True, 'order': 1},
        'tomorrow': {'id': 'tomorrow', 'label': '➡️ В планах на завтра', 'color': 'primary', 'icon': 'fa-arrow-right', 'cards': [], 'is_open': False, 'order': 2},
        'future': {'id': 'future', 'label': '⏳ Предстоящие задачи', 'color': 'secondary', 'icon': 'fa-calendar-alt', 'cards': [], 'is_open': False, 'order': 3},
        'overdue': {'id': 'overdue', 'label': '🔥 Срочно / Просрочено', 'color': 'danger', 'icon': 'fa-exclamation-circle', 'cards': [], 'is_open': False, 'order': 4},
    }
    demo_mode = (os.environ.get('DEMO_MODE') or '').strip().lower() in ('1', 'true', 'yes')
    if demo_mode:
        # Для показа клиенту «Просрочено» раскрыто — ничего не теряется в аккордеоне.
        groups['overdue']['is_open'] = True

    def add_to_group(card, target_date, is_forced_urgent=False):
        # Демо-стенд: ТГ-расходы / AI Ops / дайджесты всегда в «Сегодня».
        if demo_mode:
            ctype = (card.get('type') or '')
            src = (card.get('source') or '')
            at = (card.get('action_type') or '')
            if ctype in ('chat_expense', 'ai_ops', 'invoice', 'expense_unassigned') or src in (
                'tg', 'ai_ops', 'digest',
            ) or at in ('chat_expense', 'digest'):
                groups['today']['cards'].append(card)
                return
        if is_forced_urgent:
            groups['overdue']['cards'].append(card)
            return
        
        diff = (target_date - today).days
        if diff < 0:
            groups['overdue']['cards'].append(card)
        elif diff == 0:
            groups['today']['cards'].append(card)
        elif diff == 1:
            groups['tomorrow']['cards'].append(card)
        else:
            groups['future']['cards'].append(card)

    # Каждую секцию оборачиваем в try/except — одна битая запись не должна ломать весь дашборд.
    import json
    from sqlalchemy import or_

    # Добить зависшие карточки ЗП/ТГ (уже проведены / rejected, а задача ещё new).
    if current_user.role in ('admin', 'executive'):
        try:
            from app.expense_chat import sweep_stale_chat_expense_cards
            sweep_stale_chat_expense_cards(days=60)
        except Exception:
            try:
                db.session.rollback()
            except Exception:
                pass

    # Переключатель для админа между тематическими вкладками дашборда.
    # Значения: 'all' (по умолчанию), 'mine', 'sales', 'finance', 'field'.
    # 'all'/'mine' — «кто» (видимость), 'sales'/'finance'/'field' — «что» (тема).
    # Для остальных ролей переключатель не показываем и всегда используем 'all'
    # (их видимость определяется жёсткими ролевыми фильтрами).
    admin_scope = (
        request.args.get('scope')
        or request.cookies.get('feed_scope')
        or 'all'
    )
    if admin_scope not in _ADMIN_DASHBOARD_SCOPES:
        admin_scope = 'all'
    if current_user.role != 'admin':
        admin_scope = 'all'

    # Для удобства — сокращения «админ смотрит конкретную тему».
    is_admin = (current_user.role == 'admin')
    is_topic_scope = is_admin and admin_scope in ('sales', 'finance', 'field')

    # 1. Счета на оплату
    if current_user.role in ['admin', 'executive', 'shop_manager']:
        try:
            from app.invoice_files import invoice_remaining_amount, invoice_base_amount, UNASSIGNED_BUDGET_CODE
            invoices = PaymentInvoice.query.filter(
                PaymentInvoice.status != 'paid',
                PaymentInvoice.status != 'draft',
                PaymentInvoice.plan_id.is_(None),
            ).all()
            for inv in invoices:
                try:
                    remaining = float(invoice_remaining_amount(inv))
                    if remaining > 0:
                        d = inv.due_date or (inv.week_start if (inv.kind or '') == 'plan' else None) or today
                        is_urgent = (inv.priority == 'high') or ((d - today).days <= 3)
                        kind_lbl = 'План' if (inv.kind or '') == 'plan' else 'Счет'
                        no_item = not inv.item or (inv.item.code == UNASSIGNED_BUDGET_CODE)
                        card = {
                            'id': f'inv_{inv.id}',
                            'type': 'invoice',
                            'title': f'{kind_lbl} на оплату' + (' · без статьи' if no_item else ''),
                            'text': f'{inv.item.name if inv.item else "Без статьи"}: {inv.summary or inv.original_name or ""}',
                            'amount': remaining,
                            'url': url_for('finance.expenses', tab='invoices'),
                            'date_str': d.strftime('%d.%m.%Y'),
                            'raw_date': d,
                        }
                        add_to_group(card, d, is_forced_urgent=is_urgent or no_item)
                except Exception:
                    current_app.logger.exception('feed: invoice card failed')
        except Exception:
            current_app.logger.exception('feed: invoices block failed')

    # 1b. Оплаты без статьи бюджета — только админу
    if current_user.role == 'admin':
        try:
            from app.invoice_files import UNASSIGNED_BUDGET_CODE, ensure_unassigned_budget_item
            ensure_unassigned_budget_item()
            orphans = (
                Expense.query
                .join(BudgetItem, Expense.budget_item_id == BudgetItem.id)
                .filter(BudgetItem.code == UNASSIGNED_BUDGET_CODE)
                .order_by(Expense.date.desc(), Expense.id.desc())
                .limit(30)
                .all()
            )
            for exp in orphans:
                try:
                    d = exp.date or today
                    card = {
                        'id': f'exp_unassigned_{exp.id}',
                        'type': 'expense_unassigned',
                        'title': 'Расход без статьи бюджета',
                        'text': f'{(exp.description or "без описания")[:120]} · {float(exp.amount or 0):,.0f} ₽'.replace(',', ' '),
                        'amount': float(exp.amount or 0),
                        'url': url_for('finance.expenses', tab='expenses') + f'?edit={exp.id}',
                        'date_str': d.strftime('%d.%m.%Y'),
                        'raw_date': d,
                    }
                    add_to_group(card, today, is_forced_urgent=True)
                except Exception:
                    current_app.logger.exception('feed: unassigned expense card failed')
        except Exception:
            current_app.logger.exception('feed: unassigned expenses block failed')

    # 2. Черновики с сайта
    if current_user.role in ['admin', 'user']:
        try:
            drafts = Document.query.filter_by(doc_type='client_draft').all()
            for d in drafts:
                try:
                    card = {
                        'id': f'draft_{d.id}',
                        'type': 'draft',
                        'title': 'Новая заявка с сайта',
                        'text': 'Требует согласования менеджером питомника и менеджером сайта.',
                        'url': url_for('orders.client_draft_detail', doc_id=d.id),
                        'date_str': (d.date or today).strftime('%d.%m.%Y'),
                        'raw_date': today,
                    }
                    add_to_group(card, today)
                except Exception:
                    current_app.logger.exception('feed: draft card failed')
        except Exception:
            current_app.logger.exception('feed: drafts block failed')

    # 2b. Заявки «По запросу» с витрины
    if current_user.role in ['admin', 'user', 'executive']:
        try:
            from app.models import ShopOnRequest
            pending = ShopOnRequest.query.filter_by(status=ShopOnRequest.STATUS_NEW).order_by(
                ShopOnRequest.created_at.desc()
            ).limit(20).all()
            for r in pending:
                try:
                    plant_name = r.plant.name if r.plant else 'Главная страница'
                    size_name = r.size.name if r.size else 'Прайс / консультация'
                    card = {
                        'id': f'shop_on_request_{r.id}',
                        'type': 'shop_on_request',
                        'title': f'По запросу: {plant_name}' if r.plant else 'Заявка с главной: прайс',
                        'text': f'{r.customer_name} · {r.phone or size_name}',
                        'url': url_for('orders.shop_on_request_detail', req_id=r.id),
                        'date_str': (r.created_at.date() if r.created_at else today).strftime('%d.%m.%Y'),
                        'raw_date': r.created_at.date() if r.created_at else today,
                    }
                    add_to_group(card, today)
                except Exception:
                    current_app.logger.exception('feed: shop on-request card failed')
        except Exception:
            current_app.logger.exception('feed: shop on-request block failed')

    # 3. Выкопка (DiggingTask) — в ленту дашборда не кладём никому:
    # план/факт копки ведётся на /digging, карточки «ПЛАН/ФАКТ/ГОТОВО» только засоряют дайджест.

    # 5. Задачи из Telegram (AI)
    try:
        # Системные карточки (аномалии + дайджест) в этот блок не попадают —
        # их показываем отдельно в блоке 6, там у них свой рендер.
        exclude_system = (TgTask.action_type.notin_(['anomaly', 'digest']))

        scope_cond = _tg_task_scope_cond(current_user, admin_scope=admin_scope)
        # snoozed с дедлайном ≤ сегодня снова показываем (и будим в new)
        tg_query = TgTask.query.filter(
            TgTask.status.in_(['new', 'snoozed']),
            exclude_system,
        )
        if scope_cond is not None:
            tg_query = tg_query.filter(scope_cond)

        # AI Ops карточки — только пилоту Vlad
        try:
            from app.ai_ops import is_ai_ops_pilot as _is_ai_ops_pilot
            _ai_ops_ok = _is_ai_ops_pilot(current_user)
        except Exception:
            _ai_ops_ok = False

        for t in tg_query.all():
            try:
                if t.source == 'ai_ops' and not _ai_ops_ok:
                    continue
                if t.status == 'snoozed':
                    # Ещё рано — прячем до дедлайна
                    if t.deadline and t.deadline > today:
                        continue
                    t.status = 'new'
                    t.updated_at = msk_now()

                d = t.deadline or today
                payload_order_id = None
                payload_pl = {}
                if t.action_payload:
                    try:
                        payload_pl = json.loads(t.action_payload) or {}
                        payload_order_id = payload_pl.get('order_id')
                    except Exception:
                        payload_pl = {}

                # «Тянущиеся» задачи (passive):
                #   • если дедлайн прошёл — карточка висит в группе «Просрочено»
                #     с человекочитаемым «просрочено N дн.»;
                #   • иначе — всегда в «Сегодня», независимо от того, когда
                #     дедлайн в будущем. Это обеспечивает правило «висит каждый
                #     день, пока исполнитель не нажмёт Готово».
                days_overdue = (today - d).days if d < today else 0
                if days_overdue > 0:
                    date_str = f'просрочено {days_overdue} дн.'
                elif d == today:
                    date_str = f'до {d.strftime("%d.%m")} (сегодня)'
                elif (d - today).days == 1:
                    date_str = f'до {d.strftime("%d.%m")} (завтра)'
                else:
                    date_str = f'до {d.strftime("%d.%m.%Y")}'

                reassigned_from_name = None
                if t.reassigned_from_id and t.reassigned_from:
                    reassigned_from_name = t.reassigned_from.username

                # Кто создал задачу вручную — покажем на карточке маленьким бейджем.
                created_by_name = None
                if t.created_by_id and t.created_by:
                    created_by_name = t.created_by.username

                # Для карточек «расход из ТГ» подтянем поля из payload,
                # чтобы шаблон мог отрисовать селект статьи + кнопки.
                chat_expense = None
                if t.action_type == 'chat_expense' and payload_pl:
                    try:
                        pl = payload_pl
                        from app.expense_chat import (
                            is_payroll_chat_text,
                            parse_payroll_month_year,
                        )
                        from app.expense_chat import find_employees_mentioned
                        desc_ce = pl.get('description') or ''
                        is_payroll = (
                            (pl.get('classifier_source') or '') == 'payroll'
                            or is_payroll_chat_text(desc_ce)
                        )
                        pay_m, pay_y = (None, None)
                        preferred_emp_ids = []
                        if is_payroll:
                            try:
                                from app.utils import msk_today as _msk_today
                                ref = _msk_today()
                                pay_m, pay_y = parse_payroll_month_year(desc_ce, ref)
                            except Exception:
                                pay_m, pay_y = (None, None)
                            try:
                                preferred_emp_ids = [
                                    e.id for e in find_employees_mentioned(desc_ce)
                                ]
                            except Exception:
                                preferred_emp_ids = []
                        chat_expense = {
                            'id': pl.get('chat_expense_id'),
                            'amount': pl.get('amount'),
                            'description': pl.get('description'),
                            'payment_type': pl.get('payment_type'),
                            'suggested_budget_item_id': pl.get('suggested_budget_item_id'),
                            'classifier_source': pl.get('classifier_source'),
                            'tg_chat_id': pl.get('tg_chat_id'),
                            'tg_message_id': pl.get('tg_message_id'),
                            'sender': pl.get('sender'),
                            'slip_id': pl.get('slip_id'),
                            'file_url': pl.get('file_url') or (
                                f"/api/bank-slips/{pl.get('slip_id')}/file" if pl.get('slip_id') else ''
                            ),
                            'is_payroll': is_payroll,
                            'payroll_month': pay_m,
                            'payroll_year': pay_y,
                            'preferred_employee_ids': preferred_emp_ids,
                        }
                    except Exception:
                        chat_expense = None

                # AI Ops draft для карточки оплаты / фазы 2
                ops_draft = None
                if t.source == 'ai_ops':
                    try:
                        from app.ai_ops import get_draft_for_task, enrich_ops_draft_card
                        dr = get_draft_for_task(t.id)
                        if dr and dr.status == 'pending':
                            ops_draft = enrich_ops_draft_card(dr, payload_order_id)
                    except Exception:
                        ops_draft = None

                card_type = 'tg_task'
                if t.action_type == 'chat_expense':
                    card_type = 'chat_expense'
                elif t.source == 'ai_ops':
                    card_type = 'ai_ops'

                card = {
                    'id': f'tgtask_{t.id}',
                    'type': card_type,
                    'title': t.title,
                    'details': t.details,
                    'task_id': t.id,
                    'action_type': t.action_type,
                    'payload_order_id': payload_order_id,
                    'chat_expense': chat_expense,
                    'ops_draft': ops_draft,
                    'assignee_id': t.assignee_id,
                    'assignee_name': t.assignee.username if t.assignee else None,
                    'assignee_role': t.assignee_role,
                    'reassigned_from_name': reassigned_from_name,
                    'created_by_name': created_by_name,
                    'source': t.source,
                    'date_str': date_str,
                    'raw_date': d,
                    'deadline_iso': d.isoformat(),
                    'days_overdue': days_overdue,
                    'color': 'info',
                }
                # Ставим в «Просрочено» только если дедлайн прошёл; иначе —
                # всегда в «Сегодня» (передаём today, а не d).
                add_to_group(card, d if days_overdue > 0 else today)
            except Exception:
                current_app.logger.exception('feed: tg_task card failed')
        try:
            db.session.commit()
        except Exception:
            db.session.rollback()
    except Exception:
        current_app.logger.exception('feed: tg_tasks block failed (table may be missing)')

    # 6. Аномалии и еженедельный дайджест.
    # Раньше блок был только для admin/executive, но теперь, когда
    # _role_match умеет ловить CSV-формат assignee_role ('admin,executive,user'
    # у аномалий про заказы), мы можем показывать этот блок всем ролям,
    # а реальный набор карточек фильтрует scope_cond. Это даёт менеджеру
    # его stale_reserved, а бригадиру (если появятся полевые аномалии) —
    # профильные. Финансовые аномалии с ролями 'admin,executive' к менеджеру
    # не попадут: _role_match('user') их не ловит.
    if (current_user.role or '') in ('admin', 'executive', 'shop_manager', 'user', 'user2'):
        try:
            # Дайджест — персональный (assignee_id == current_user.id),
            # иначе каждый админ видел бы дайджесты коллег. Аномалии —
            # общие, но фильтруем тем же scope_cond, что и обычные TgTask.
            sys_scope_cond = _tg_task_scope_cond(current_user, admin_scope=admin_scope)
            sys_q = TgTask.query.filter(
                TgTask.status == 'new',
                or_(
                    and_(
                        TgTask.action_type == 'digest',
                        TgTask.assignee_id == current_user.id,
                    ),
                    TgTask.action_type == 'anomaly',
                ),
            )
            if sys_scope_cond is not None:
                sys_q = sys_q.filter(sys_scope_cond)
            sys_tasks = sys_q.order_by(
                # digest всегда вверху, а аномалии — по severity
                TgTask.action_type.desc(),
                TgTask.severity.desc(),
                TgTask.first_seen_at.desc(),
            ).all()
            for t in sys_tasks:
                try:
                    # «Длится N дней» — на основе first_seen_at
                    days_active = 0
                    if t.first_seen_at:
                        delta = (msk_now() - t.first_seen_at)
                        days_active = max(0, delta.days)
                    weeks_active = days_active // 7
                    if t.action_type == 'digest':
                        card = {
                            'id': f'digest_{t.id}',
                            'type': 'digest',
                            'title': t.title,
                            'content_html': t.details,
                            'task_id': t.id,
                            'severity': t.severity or 'info',
                            'date_str': t.first_seen_at.strftime('%d.%m.%Y %H:%M') if t.first_seen_at else '',
                            'raw_date': today,
                        }
                    else:
                        # Достаём url из payload, если правило его туда положило
                        # (удобно для прямого перехода в редактор заказа и т.п.).
                        _anomaly_url = None
                        if t.action_payload:
                            try:
                                _pl = json.loads(t.action_payload)
                                if isinstance(_pl, dict):
                                    _anomaly_url = _pl.get('url') or None
                            except Exception:
                                pass
                        card = {
                            'id': f'anomaly_{t.id}',
                            'type': 'anomaly',
                            'kind': t.dedup_key.split(':')[0] if t.dedup_key else '—',
                            'title': t.title,
                            'details': t.details,
                            'task_id': t.id,
                            'severity': t.severity or 'info',
                            'days_active': days_active,
                            'weeks_active': weeks_active,
                            'date_str': (
                                f'длится {days_active} дн.'
                                if days_active > 0 else 'новая'
                            ),
                            'raw_date': today,
                            'url': _anomaly_url,
                        }
                    add_to_group(card, today, is_forced_urgent=(t.severity == 'danger'))
                except Exception:
                    current_app.logger.exception('feed: anomaly/digest card failed')
        except Exception:
            current_app.logger.exception('feed: system cards block failed')

    # Пост-фильтр по теме для админа. SQL-уровень мы оставили простым
    # (чтобы не усложнять 6 разных запросов), а итоговую ленту режем здесь
    # через _card_topic: админ выбрал «Финансы» — оставляем finance+admin,
    # выбрал «Продажи» — sales. «Все» и «Только мои» без пост-фильтра
    # (в mine всё нужное уже ограничено scope_cond/assignee_id).
    if is_topic_scope:
        for g in groups.values():
            g['cards'] = [c for c in g['cards'] if _card_topic(c) == admin_scope]

    # Сортировка внутри папок по дате и удаление пустых папок
    for g in groups.values():
        g['cards'].sort(key=lambda x: x.get('raw_date', today))

    # Счётчик в лейбле просроченных
    ov = groups.get('overdue')
    if ov and ov['cards']:
        ov['label'] = f"🔥 Срочно / Просрочено ({len(ov['cards'])})"

    feed_groups = [g for g in sorted(groups.values(), key=lambda x: x['order']) if g['cards']]

    # KPI-плитки для шапки дашборда (ролевые).
    try:
        kpi_tiles = _collect_kpis(current_user, today)
    except Exception:
        current_app.logger.exception('feed: _collect_kpis failed')
        kpi_tiles = []

    try:
        from app.ai_ops import is_ai_ops_pilot
        show_ai_ops = is_ai_ops_pilot(current_user)
    except Exception:
        show_ai_ops = False

    resp = make_response(render_template(
        'feed.html',
        feed_groups=feed_groups,
        kpi_tiles=kpi_tiles,
        today=today,
        admin_scope=admin_scope,
        show_ai_ops=show_ai_ops,
    ))
    # Если админ явно передал ?scope=... в URL — запоминаем его выбор в cookie
    # на 30 дней, чтобы переключатель «сохранялся» между заходами.
    req_scope = request.args.get('scope')
    if current_user.role == 'admin' and req_scope in _ADMIN_DASHBOARD_SCOPES:
        resp.set_cookie('feed_scope', req_scope,
                        max_age=60 * 60 * 24 * 30, samesite='Lax')
    return resp


def _tasks_analytics(today, user=None):
    """Аналитика по поручениям (TgTask) для контроля сотрудников.

    Параметр `user` задаёт scope:
      • None или admin/executive — видим все задачи;
      • user / user2 — только свои (assignee_id=user) + своя роль + null.

    Возвращает:
      - summary: общие счётчики
      - by_employee: список исполнителей с метриками (скрыт в user-scope)
      - daily: серия за последние 30 дней (созданные / выполненные в день)
      - age_buckets: распределение активных по возрасту
      - by_source: распределение по источнику (tg / manual / anomaly / digest / fallback)
      - by_action_type: распределение по типу задачи
      - hot: «горячие» задачи — просрочены > 3 дней, top 10 по возрасту
    """
    horizon_days = 30
    start_dt = datetime.combine(today - timedelta(days=horizon_days - 1), datetime.min.time())

    # Пользовательский scope: для executive/user/user2 — видит только своё.
    # Для admin — вся аналитика (без ограничений).
    def _apply_scope(q):
        """Накладываем фильтр доступа через общий helper видимости."""
        if user is None:
            return q
        cond = _tg_task_scope_cond(user)
        return q.filter(cond) if cond is not None else q

    # ----- Общая сводка -----
    active_total = _apply_scope(TgTask.query.filter(TgTask.status == 'new')).count()
    overdue_total = _apply_scope(TgTask.query.filter(
        TgTask.status == 'new',
        TgTask.deadline.isnot(None),
        TgTask.deadline < today,
    )).count()
    done_30d = _apply_scope(TgTask.query.filter(
        TgTask.status == 'done',
        TgTask.completed_at.isnot(None),
        TgTask.completed_at >= start_dt,
    )).count()

    # Среднее и медианное время выполнения (часы, last 90 дней для большей выборки)
    window_start = datetime.combine(today - timedelta(days=90), datetime.min.time())
    completed_times = _apply_scope(
        db.session.query(TgTask.created_at, TgTask.completed_at).filter(
            TgTask.status == 'done',
            TgTask.completed_at.isnot(None),
            TgTask.created_at.isnot(None),
            TgTask.completed_at >= window_start,
        )
    ).all()
    hours_list = []
    for cr, cm in completed_times:
        try:
            dh = (cm - cr).total_seconds() / 3600.0
            if 0 <= dh <= 24 * 60:  # отсечём битые даты (больше 60 дней — маловероятно)
                hours_list.append(dh)
        except Exception:
            pass
    avg_hours = round(sum(hours_list) / len(hours_list), 1) if hours_list else 0
    med_hours = round(sorted(hours_list)[len(hours_list) // 2], 1) if hours_list else 0

    summary = {
        'active': active_total,
        'overdue': overdue_total,
        'done_30d': done_30d,
        'avg_hours': avg_hours,
        'med_hours': med_hours,
        'sample_size': len(hours_list),
        'scope': 'self' if scoped else 'all',
    }

    # ----- По исполнителям (скрыт в user-scope: показывать коллег некорректно) -----
    users = [] if scoped else User.query.all()
    by_employee = []
    for u in users:
        active = TgTask.query.filter(TgTask.assignee_id == u.id, TgTask.status == 'new').count()
        overdue = TgTask.query.filter(
            TgTask.assignee_id == u.id,
            TgTask.status == 'new',
            TgTask.deadline.isnot(None),
            TgTask.deadline < today,
        ).count()
        done = TgTask.query.filter(
            TgTask.assignee_id == u.id,
            TgTask.status == 'done',
            TgTask.completed_at.isnot(None),
            TgTask.completed_at >= start_dt,
        ).count()
        # Среднее время выполнения по сотруднику
        pairs = db.session.query(TgTask.created_at, TgTask.completed_at).filter(
            TgTask.assignee_id == u.id,
            TgTask.status == 'done',
            TgTask.completed_at.isnot(None),
            TgTask.created_at.isnot(None),
            TgTask.completed_at >= window_start,
        ).all()
        emp_hours = []
        for cr, cm in pairs:
            try:
                dh = (cm - cr).total_seconds() / 3600.0
                if 0 <= dh <= 24 * 60:
                    emp_hours.append(dh)
            except Exception:
                pass
        emp_avg = round(sum(emp_hours) / len(emp_hours), 1) if emp_hours else None

        # Скрываем пустые строки, но оставляем тех, у кого есть активные или история
        if active == 0 and overdue == 0 and done == 0:
            continue
        # Score — грубая оценка эффективности (больше = лучше):
        # база = done; штраф за просрочки; бонус за скорость.
        score = done - overdue * 2
        if emp_avg is not None:
            if emp_avg < 24:
                score += 3
            elif emp_avg < 72:
                score += 1
        by_employee.append({
            'username': u.username,
            'role': u.role,
            'active': active,
            'overdue': overdue,
            'done_30d': done,
            'avg_hours': emp_avg,
            'score': score,
        })
    by_employee.sort(key=lambda r: (-r['score'], -r['done_30d']))

    # ----- Ежедневная серия (30 дней): сколько создано и сколько закрыто -----
    created_rows = _apply_scope(
        db.session.query(
            func.date(TgTask.created_at), func.count(TgTask.id)
        ).filter(TgTask.created_at >= start_dt)
    ).group_by(func.date(TgTask.created_at)).all()
    done_rows = _apply_scope(
        db.session.query(
            func.date(TgTask.completed_at), func.count(TgTask.id)
        ).filter(
            TgTask.completed_at.isnot(None),
            TgTask.completed_at >= start_dt,
        )
    ).group_by(func.date(TgTask.completed_at)).all()

    created_map = {}
    for d, c in created_rows:
        if isinstance(d, str):
            try:
                d = datetime.strptime(d, '%Y-%m-%d').date()
            except Exception:
                continue
        created_map[d] = int(c)

    done_map = {}
    for d, c in done_rows:
        if isinstance(d, str):
            try:
                d = datetime.strptime(d, '%Y-%m-%d').date()
            except Exception:
                continue
        done_map[d] = int(c)

    daily = []
    for i in range(horizon_days - 1, -1, -1):
        d = today - timedelta(days=i)
        daily.append({
            'label': d.strftime('%d.%m'),
            'created': created_map.get(d, 0),
            'done': done_map.get(d, 0),
        })

    # ----- Распределение активных задач по возрасту -----
    # Бакеты: <1 дня, 1-3, 3-7, 7-14, >14
    buckets = {
        '< 1 дня': 0, '1-3 дня': 0, '3-7 дней': 0, '1-2 недели': 0, '> 2 недель': 0,
    }
    active_tasks = _apply_scope(TgTask.query.filter(TgTask.status == 'new')).all()
    now = msk_now()
    for t in active_tasks:
        if not t.created_at:
            continue
        age = (now - t.created_at).days
        if age < 1:       buckets['< 1 дня'] += 1
        elif age < 3:     buckets['1-3 дня'] += 1
        elif age < 7:     buckets['3-7 дней'] += 1
        elif age < 14:    buckets['1-2 недели'] += 1
        else:             buckets['> 2 недель'] += 1
    age_buckets = [{'label': k, 'count': v} for k, v in buckets.items()]

    # ----- Распределение по источнику задач -----
    # Старые записи без source трактуем как 'tg' (потоковый AI-парсинг был
    # единственным источником до v2). Так аналитика остаётся честной без
    # ручного ребекфилла.
    source_rows = _apply_scope(
        db.session.query(TgTask.source, func.count(TgTask.id))
    ).group_by(TgTask.source).all()
    source_titles = {
        'tg': 'Из чата (AI)',
        'manual': 'Ручные',
        'anomaly': 'Аномалии',
        'digest': 'Дайджест',
        'fallback': 'Сбой AI',
    }
    by_source = []
    for src, cnt in source_rows:
        key = src or 'tg'
        by_source.append({'key': key, 'label': source_titles.get(key, key), 'count': int(cnt)})
    by_source.sort(key=lambda x: -x['count'])

    # ----- Распределение по action_type — на чём чаще «застревает» команда -----
    action_rows = _apply_scope(
        db.session.query(TgTask.action_type, func.count(TgTask.id)).filter(
            TgTask.action_type.notin_(['anomaly', 'digest'])
        )
    ).group_by(TgTask.action_type).all()
    action_titles = {
        'create_order': 'Создать заказ',
        'shipment': 'Отгрузка',
        'income': 'Поступление',
        'payment': 'Оплата/счёт',
        'digging': 'Копка/поле',
        'info': 'Прочее',
    }
    by_action_type = []
    for at, cnt in action_rows:
        key = at or 'info'
        by_action_type.append({'key': key, 'label': action_titles.get(key, key), 'count': int(cnt)})
    by_action_type.sort(key=lambda x: -x['count'])

    # ----- «Горячие» задачи — давно просрочены и до сих пор открыты -----
    hot_threshold_days = 3
    hot_cutoff = today - timedelta(days=hot_threshold_days)
    hot_query = _apply_scope(TgTask.query.filter(
        TgTask.status == 'new',
        TgTask.deadline.isnot(None),
        TgTask.deadline < hot_cutoff,
    )).order_by(TgTask.deadline.asc()).limit(15).all()
    hot = []
    for t in hot_query:
        days_overdue = (today - t.deadline).days if t.deadline else 0
        hot.append({
            'id': t.id,
            'title': t.title or '(без названия)',
            'assignee': t.assignee.username if t.assignee else None,
            'assignee_role': t.assignee_role,
            'deadline': t.deadline.isoformat() if t.deadline else None,
            'days_overdue': days_overdue,
            'source': t.source or 'tg',
        })

    return {
        'summary': summary,
        'by_employee': by_employee,
        'daily': daily,
        'age_buckets': age_buckets,
        'by_source': by_source,
        'by_action_type': by_action_type,
        'hot': hot,
    }


def _analytics_redirect_args(form_or_args):
    """Сохраняет выбранный период при редиректе после сохранения настроек."""
    args = {}
    for key in ('period', 'year', 'month', 'quarter', 'half', 'season'):
        val = form_or_args.get(key)
        if val not in (None, ''):
            args[key] = val
    months = form_or_args.getlist('months') if hasattr(form_or_args, 'getlist') else []
    if months:
        args['months'] = months
    return args


@bp.route('/analytics')
@login_required
def analytics():
    """Полноценная страница аналитики с графиками и топами."""
    if (current_user.role or '') in ('user2', 'brigadier'):
        return redirect(url_for('main.index'))
    today = msk_today()
    period = _analytics_period(request.args, today)
    try:
        data = _analytics_data(current_user, today, period)
    except Exception:
        current_app.logger.exception('analytics page: _analytics_data failed')
        data = {}
    # Для быстрого превью плиток сверху.
    try:
        kpi_tiles = _collect_kpis(current_user, today)
    except Exception:
        current_app.logger.exception('analytics page: kpi_tiles failed')
        kpi_tiles = []
    return render_template(
        'analytics.html',
        analytics=data,
        kpi_tiles=kpi_tiles,
        today=today,
        plants_limit_choices=_ANALYTICS_PLANTS_LIMIT_CHOICES,
    )


@bp.route('/analytics/plants-settings', methods=['POST'])
@login_required
def analytics_plants_settings():
    """Сохранить лимит и скрытые растения для топ-чартов."""
    if (current_user.role or '') in ('user2', 'brigadier'):
        return redirect(url_for('main.index'))
    try:
        limit = int(request.form.get('plants_limit') or 10)
    except (TypeError, ValueError):
        limit = 10
    mode = (request.form.get('plants_mode') or 'hide').strip().lower()
    # Отмеченные в списке: скрыть ИЛИ оставить только их — зависит от режима.
    selected_ids = request.form.getlist('plant_pick')
    try:
        cfg = _save_analytics_plants_settings(limit, mode, selected_ids)
        if cfg['limit'] == 0:
            limit_lbl = 'все'
        else:
            limit_lbl = str(cfg['limit'])
        if cfg.get('mode') == 'only':
            mode_lbl = f"только выбранные ({len(cfg.get('only_ids') or [])})"
        else:
            mode_lbl = f"скрыто {len(cfg.get('hidden_ids') or [])}"
        flash(
            f'Настройки топа растений сохранены: показывать {limit_lbl}, {mode_lbl}.',
            'success',
        )
    except Exception:
        current_app.logger.exception('analytics: save plants settings failed')
        try:
            db.session.rollback()
        except Exception:
            pass
        flash('Не удалось сохранить настройки топа растений.', 'danger')
    return redirect(url_for('main.analytics', **_analytics_redirect_args(request.form)))


@bp.route('/dashboard/anomalies', methods=['GET', 'POST'])
@login_required
def anomaly_history():
    """Таймлайн аномалий и список дайджестов — для admin/executive."""
    from flask import flash
    from app.weekly_digest import (
        get_anomaly_threshold_pct,
        set_anomaly_threshold_pct,
    )
    if (current_user.role or '') not in ('admin', 'executive', 'shop_manager'):
        flash('Раздел доступен только руководителям.', 'warning')
        return redirect(url_for('main.index'))

    # Сохранение настройки порога — отдельной формой на этой же странице.
    if request.method == 'POST' and request.form.get('action') == 'save_threshold':
        if (current_user.role or '') != 'admin':
            flash('Менять порог аномалии может только админ.', 'warning')
            return redirect(url_for('main.anomaly_history'))
        try:
            v = set_anomaly_threshold_pct(request.form.get('threshold_pct'))
            flash(f'Порог аномалии сохранён: {v:.1f} %', 'success')
        except ValueError as e:
            flash(str(e), 'danger')
        return redirect(url_for('main.anomaly_history'))

    # Активные аномалии
    active = TgTask.query.filter(
        TgTask.action_type == 'anomaly',
        TgTask.status == 'new',
    ).order_by(TgTask.first_seen_at.desc()).all()

    # Закрытые аномалии — последние 60 дней
    horizon = msk_now() - timedelta(days=60)
    resolved = TgTask.query.filter(
        TgTask.action_type == 'anomaly',
        TgTask.status == 'done',
        TgTask.completed_at.isnot(None),
        TgTask.completed_at >= horizon,
    ).order_by(TgTask.completed_at.desc()).all()

    # Список дайджестов (последние 12)
    from app.models import WeeklyDigest
    digests = (WeeklyDigest.query
               .filter_by(user_id=current_user.id)
               .order_by(WeeklyDigest.week_start.desc())
               .limit(12).all())

    def _enrich(card):
        card.days_active = (
            (msk_now() - card.first_seen_at).days if card.first_seen_at else 0
        )
        card.weeks_active = card.days_active // 7
        card.kind = (card.dedup_key.split(':')[0] if card.dedup_key else '—')
        if card.status == 'done' and card.completed_at and card.first_seen_at:
            card.lived_days = (card.completed_at - card.first_seen_at).days
        else:
            card.lived_days = card.days_active
        return card

    active = [_enrich(c) for c in active]
    resolved = [_enrich(c) for c in resolved]

    return render_template(
        'anomaly_history.html',
        active=active,
        resolved=resolved,
        digests=digests,
        today=msk_today(),
        anomaly_threshold_pct=get_anomaly_threshold_pct(),
    )


@bp.route('/analytics/tasks')
@login_required
def analytics_tasks():
    """Аналитика по поручениям.

    • admin/executive — видят все задачи и срез по сотрудникам;
    • user/user2     — видят только свои задачи (свой scope), без таблицы коллег.
    """
    if (current_user.role or '') in ('user2', 'brigadier'):
        return redirect(url_for('main.index'))
    today = msk_today()
    try:
        data = _tasks_analytics(today, user=current_user)
    except Exception:
        current_app.logger.exception('analytics_tasks: _tasks_analytics failed')
        data = {
            'summary': {}, 'by_employee': [], 'daily': [], 'age_buckets': [],
            'by_source': [], 'by_action_type': [], 'hot': [],
        }
    return render_template('analytics_tasks.html', data=data, today=today)

@bp.route('/api/feed/dismiss/<card_id>', methods=['POST'])
def dismiss_card(card_id):
    return ""

@bp.route('/api/feed/complete_task', methods=['POST'])
@login_required
def complete_task():
    task_id = request.form.get('task_id')
    fact_qty = int(request.form.get('fact_qty', 0))
    
    task = DiggingTask.query.get(task_id)
    if task and task.status == 'pending' and fact_qty > 0:
        log = DiggingLog(
            date=msk_today(), order_item_id=task.order_item_id, plant_id=task.item.plant_id,
            size_id=task.item.size_id, field_id=task.item.field_id, year=task.item.year,
            user_id=current_user.id, quantity=fact_qty, status='pending' 
        )
        db.session.add(log)
        task.status = 'done'
        task.item.order.refresh_status_by_dug()
        db.session.commit()
        try:
            from app import vium_techcard
            vium_techcard.apply_planned_consume_for_log(log)
            db.session.commit()
        except Exception:
            db.session.rollback()
            from flask import current_app
            current_app.logger.exception('vium_techcard.apply_planned_consume_for_log (complete_task) failed')
        
        return f"""
        <div class="card border-0 shadow-sm mb-3 bg-success bg-opacity-10 text-center py-3 fade-me-in">
            <h5 class="text-success m-0"><i class="fas fa-check-circle"></i> Принято {fact_qty} шт!</h5>
        </div>
        """
    return "Ошибка ввода", 400


@bp.route('/api/bank-slips/<int:slip_id>/file')
@login_required
def bank_slip_file(slip_id):
    if current_user.role not in ('admin', 'executive', 'shop_manager'):
        abort(403)
    slip = BankSlip.query.options(undefer(BankSlip.file_blob)).get_or_404(slip_id)
    blob = slip.file_blob
    if not blob:
        abort(404)
    name = slip.original_name or 'receipt.jpg'
    ext = (name.rsplit('.', 1)[-1] if '.' in name else 'jpg').lower()
    mime = {
        'jpg': 'image/jpeg', 'jpeg': 'image/jpeg', 'png': 'image/png',
        'webp': 'image/webp', 'pdf': 'application/pdf', 'heic': 'image/heic',
    }.get(ext, 'application/octet-stream')
    return send_file(io.BytesIO(blob), mimetype=mime, download_name=name)


@bp.route('/admin/ai-memory', methods=['GET'])
@login_required
def ai_memory_page():
    if current_user.role not in ('admin', 'executive'):
        abort(403)
    from app.models import AiTaskMemoryNote
    live_notes = AiTaskMemoryNote.query.filter_by(kind='chat_week').count()
    import_notes = AiTaskMemoryNote.query.filter(
        AiTaskMemoryNote.kind.in_(('import_week', 'import_summary'))
    ).count()
    notes = (
        AiTaskMemoryNote.query
        .filter(AiTaskMemoryNote.kind.in_(('chat_week', 'import_week', 'import_summary', 'manual')))
        .order_by(AiTaskMemoryNote.period_start.desc(), AiTaskMemoryNote.id.desc())
        .limit(24)
        .all()
    )
    return render_template(
        'admin_ai_memory.html',
        live_notes=live_notes,
        import_notes=import_notes,
        notes=notes,
        today=msk_today().isoformat(),
    )


@bp.route('/admin/ai-memory/rebuild-live', methods=['POST'])
@login_required
def ai_memory_rebuild_live():
    if current_user.role not in ('admin', 'executive'):
        abort(403)
    from app.ai_task_memory import rebuild_live_week_digests
    raw_day = (request.form.get('week_day') or '').strip()
    week_day = None
    if raw_day:
        try:
            week_day = date.fromisoformat(raw_day)
        except ValueError:
            flash('Некорректная дата недели', 'warning')
            return redirect(url_for('main.ai_memory_page'))
    try:
        stats = rebuild_live_week_digests(
            week=week_day,
            use_llm=bool(request.form.get('use_llm')),
            user_id=current_user.id,
        )
    except Exception as exc:
        current_app.logger.exception('ai memory rebuild live failed')
        flash(f'Не удалось собрать выжимки: {exc}', 'danger')
        return redirect(url_for('main.ai_memory_page'))
    chans = stats.get('channels') or {}
    flash(
        f"Неделя {stats.get('week')}: каналов {len(chans)} — "
        + ', '.join(f"{k}:{v.get('messages', 0)}" for k, v in chans.items())
        if chans else f"Неделя {stats.get('week')}: в логах чатов пусто",
        'success' if chans else 'warning',
    )
    return redirect(url_for('main.ai_memory_page'))


@bp.route('/admin/ai-memory/import', methods=['POST'])
@login_required
def ai_memory_import():
    if current_user.role not in ('admin', 'executive'):
        abort(403)
    from app.ai_task_memory import import_telegram_export
    f = request.files.get('file')
    if not f or not f.filename:
        flash('Выберите result.json из экспорта Telegram', 'warning')
        return redirect(url_for('main.ai_memory_page'))
    try:
        raw = f.read()
        result = import_telegram_export(
            raw,
            user_id=current_user.id,
            replace_chat=bool(request.form.get('replace_chat')),
            use_llm=bool(request.form.get('use_llm')),
        )
    except Exception as exc:
        current_app.logger.exception('ai memory import failed')
        flash(f'Не удалось разобрать файл: {exc}', 'danger')
        return redirect(url_for('main.ai_memory_page'))
    if not result.get('ok'):
        flash(result.get('error') or 'Импорт не удался', 'warning')
    else:
        flash(
            f"Готово: просмотрено {result.get('scanned')}, "
            f"в выжимки {result.get('kept')}, "
            f"недель {result.get('weeks')} "
            f"({result.get('chat_title') or result.get('chat_id') or 'чат'}).",
            'success',
        )
    return redirect(url_for('main.ai_memory_page'))


@bp.route('/api/tg_task/<int:task_id>/reject', methods=['POST'])
@login_required
def reject_tg_task_api(task_id):
    """Админ/executive: «Не та задача» — закрыть и сохранить урок для AI."""
    if current_user.role not in ('admin', 'executive'):
        if request.headers.get('HX-Request'):
            return (
                '<div class="alert alert-danger py-2 small mb-0">Недостаточно прав</div>',
                403,
            )
        return jsonify({'ok': False, 'error': 'forbidden'}), 403
    task = TgTask.query.get_or_404(task_id)
    comment = (request.form.get('comment') or '').strip()
    if not comment:
        comment = ((request.get_json(silent=True) or {}).get('comment') or '').strip()
    from app.ai_task_memory import reject_tg_task
    result = reject_tg_task(task, comment=comment, user_id=current_user.id)
    done_html = """
    <div class="card border-0 shadow-sm mb-3 bg-danger bg-opacity-10 text-center py-3 fade-me-in">
        <h6 class="text-danger m-0"><i class="fas fa-flag"></i> Зафиксировано: задача не та</h6>
    </div>
    """
    if request.headers.get('HX-Request'):
        if result.get('ok'):
            return done_html
        return (
            f'<div class="alert alert-warning py-2 small mb-0">{result.get("error") or "Ошибка"}</div>',
            400,
        )
    return jsonify(result), (200 if result.get('ok') else 400)


@bp.route('/api/feed/complete_tg_task', methods=['POST'])
@login_required
def complete_tg_task():
    # Идемпотентная операция: любой повторный/«уже выполненный»/даже пустой
    # запрос всё равно убирает карточку с фронта, чтобы пользователь не упёрся
    # в 400 и висящую плитку. 400 ломает HTMX swap — карточка остаётся на
    # экране, и кнопка «Сделано» выглядит неработающей.
    task_id_raw = request.form.get('task_id')
    done_html = """
    <div class="card border-0 shadow-sm mb-3 bg-primary bg-opacity-10 text-center py-3 fade-me-in">
        <h6 class="text-primary m-0"><i class="fas fa-check-double"></i> Задача выполнена!</h6>
    </div>
    """
    try:
        task_id = int(task_id_raw) if task_id_raw not in (None, '') else None
    except (TypeError, ValueError):
        task_id = None

    if task_id is None:
        current_app.logger.warning(
            'complete_tg_task: missing/invalid task_id (raw=%r, user=%s)',
            task_id_raw, getattr(current_user, 'id', None),
        )
        return done_html

    task = TgTask.query.get(task_id)
    if task is None:
        # Карточку уже удалили/завершили — просто говорим «ок», чтобы фронт скрыл плитку
        return done_html

    if task.status in ('new', 'snoozed'):
        task.status = 'done'
        task.completed_at = msk_now()
        task.completed_by_id = current_user.id
        # Расход из ТГ: «Сделано» без импорта раньше оставляло ChatExpenseMessage
        # в pending — карточка пропадала с дашборда, а в inbox висела вечно.
        # Сначала коммитим закрытие задачи, затем синхронизируем ChatExpenseMessage.
        try:
            db.session.commit()
        except Exception:
            db.session.rollback()
            current_app.logger.exception('complete_tg_task commit failed')
            return done_html
        if (task.action_type or '') == 'chat_expense':
            try:
                from app.expense_chat import reject_chat_expense
                from app.models import ChatExpenseMessage
                msg = ChatExpenseMessage.query.filter_by(task_id=task.id).first()
                if msg is None:
                    try:
                        pl = json.loads(task.action_payload or '{}')
                        cid = pl.get('chat_expense_id')
                        if cid:
                            msg = ChatExpenseMessage.query.get(int(cid))
                    except Exception:
                        msg = None
                if msg is not None and (msg.status or '') in (
                    'pending', 'invoice_match', 'payroll',
                ):
                    reject_chat_expense(msg.id, current_user)
            except Exception:
                current_app.logger.exception('complete_tg_task: sync chat_expense reject')
        return done_html
    return done_html


# --- Кнопки для аномалии "stale_reserved" (заказ висит в резерве 14+ дней) ---
#
# Обе операции идемпотентны: повторный клик по уже закрытой карточке просто
# возвращает HTML-пустышку, чтобы HTMX удалил карточку с фронта.
# Отдельные эндпоинты нужны, чтобы:
#   - /ack: обнулить таймер через Order.reserve_ack_at = now (детектор на
#     следующем run_daily_scan не возьмёт этот заказ),
#   - /cancel: мягко удалить заказ (is_deleted=True + status='canceled'),
#     освободив резервы (все выборки фильтруют по is_deleted и status!=canceled).

def _extract_order_id_from_task(task):
    """Вытаскивает order_id из action_payload TgTask (JSON), возвращает int|None."""
    if not task or not task.action_payload:
        return None
    try:
        payload = json.loads(task.action_payload)
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    val = payload.get('order_id')
    try:
        return int(val) if val is not None else None
    except (TypeError, ValueError):
        return None


def _close_stale_reserved_task(task):
    """Закрыть TgTask с kind=stale_reserved (помечаем done + updated_at)."""
    if task is None:
        return
    if task.status == 'new':
        task.status = 'done'
        task.completed_at = msk_now()
        task.completed_by_id = current_user.id
        task.updated_at = msk_now()


@bp.route('/api/feed/stale_reserved/<int:task_id>/ack', methods=['POST'])
@login_required
def stale_reserved_ack(task_id):
    """Менеджер подтвердил актуальность резерва — обнуляем таймер детектора
    и закрываем карточку."""
    done_html = (
        '<div class="card border-0 shadow-sm mb-3 bg-success bg-opacity-10 text-center py-3 fade-me-in">'
        '<h6 class="text-success m-0"><i class="fas fa-check-circle"></i> Подтверждено. Таймер сброшен.</h6>'
        '</div>'
    )
    task = TgTask.query.get(task_id)
    if task is None:
        return done_html
    order_id = _extract_order_id_from_task(task)
    order = Order.query.get(order_id) if order_id else None
    try:
        if order is not None:
            order.reserve_ack_at = msk_now()
        _close_stale_reserved_task(task)
        db.session.commit()
        if order is not None:
            try:
                _log_action_safe(f'Подтвердил актуальность заказа #{order.id} (резерв)')
            except Exception:
                pass
    except Exception:
        db.session.rollback()
        current_app.logger.exception('stale_reserved_ack commit failed')
    return done_html


@bp.route('/api/feed/stale_reserved/<int:task_id>/cancel', methods=['POST'])
@login_required
def stale_reserved_cancel(task_id):
    """Клиент не актуален — отменяем заказ (soft-delete), освобождая резервы."""
    done_html = (
        '<div class="card border-0 shadow-sm mb-3 bg-secondary bg-opacity-10 text-center py-3 fade-me-in">'
        '<h6 class="text-secondary m-0"><i class="fas fa-box-archive"></i> Заказ удалён, резервы освобождены.</h6>'
        '</div>'
    )
    task = TgTask.query.get(task_id)
    if task is None:
        return done_html
    order_id = _extract_order_id_from_task(task)
    order = Order.query.get(order_id) if order_id else None
    try:
        if order is not None and not order.is_deleted:
            order.status = 'canceled'
            order.canceled_at = msk_now()
            order.is_deleted = True
        _close_stale_reserved_task(task)
        db.session.commit()
        if order is not None:
            try:
                _log_action_safe(f'Удалил заказ #{order.id} как неактуальный (резерв освобождён)')
            except Exception:
                pass
    except Exception:
        db.session.rollback()
        current_app.logger.exception('stale_reserved_cancel commit failed')
    return done_html


def _log_action_safe(text):
    """Тонкая обёртка над utils.log_action — чтобы в случае ошибки не
    валить основной запрос."""
    try:
        from app.utils import log_action
        log_action(text)
    except Exception:
        pass


# --- Подтверждение / отклонение / смена статьи в карточках «расход из ТГ» ---
# Эти роуты вызываются HTMX-формами в feed.html для карточек chat_expense.
# Возвращают HTML-свап с результатом (похоже на stale_reserved ack/cancel).
def _chat_expense_role_ok():
    return (current_user.role or '') in ('admin', 'executive')


def _chat_expense_done_html(title, icon='fa-check-circle', cls='success'):
    return (
        f'<div class="card border-0 shadow-sm mb-3 bg-{cls} bg-opacity-10 '
        f'text-center py-3 fade-me-in">'
        f'<h6 class="text-{cls} m-0"><i class="fas {icon}"></i> {title}</h6>'
        f'</div>'
    )


@bp.route('/api/expenses/chat/<int:msg_id>/import', methods=['POST'])
@login_required
def chat_expense_import(msg_id):
    if not _chat_expense_role_ok():
        return _chat_expense_done_html('Доступ запрещён', 'fa-ban', 'danger'), 403
    budget_item_id = request.form.get('budget_item_id', type=int)
    try:
        from app.expense_chat import confirm_chat_expense
        from app.expense_splits import parse_split_lines_from_form
        split_lines = parse_split_lines_from_form(request.form)
        ok, msg = confirm_chat_expense(
            msg_id, current_user,
            budget_item_id=budget_item_id,
            split_lines=split_lines or None,
        )
    except Exception:
        current_app.logger.exception('chat_expense_import failed')
        return _chat_expense_done_html('Ошибка: см. логи', 'fa-triangle-exclamation', 'danger'), 500
    if not ok:
        if msg == 'budget_item_required':
            return _chat_expense_done_html(
                'Выберите статью бюджета перед подтверждением.',
                'fa-triangle-exclamation', 'warning',
            ), 400
        return _chat_expense_done_html(
            f'Не удалось: {msg}', 'fa-triangle-exclamation', 'warning',
        ), 400
    try:
        _log_action_safe(f'Импортировал расход из ТГ #{msg_id}')
    except Exception:
        pass
    return _chat_expense_done_html('Проведено в расходы. Спасибо!')


@bp.route('/api/expenses/chat/<int:msg_id>/payroll', methods=['POST'])
@login_required
def chat_expense_payroll(msg_id):
    """Раскладка ЗП/аванса из ТГ по сотрудникам (дашборд)."""
    if not _chat_expense_role_ok():
        return _chat_expense_done_html('Доступ запрещён', 'fa-ban', 'danger'), 403

    budget_item_id = request.form.get('budget_item_id', type=int)
    target_month = request.form.get('target_month', type=int)
    target_year = request.form.get('target_year', type=int)
    payment_type = (request.form.get('payment_type') or '').strip() or None
    payment_date_raw = (request.form.get('payment_date') or '').strip()
    payment_date = None
    if payment_date_raw:
        try:
            payment_date = datetime.strptime(payment_date_raw, '%Y-%m-%d').date()
        except ValueError:
            payment_date = None

    eids = request.form.getlist('employee_id[]')
    amts = request.form.getlist('amount[]')
    allocations = []
    for idx, eid_raw in enumerate(eids):
        allocations.append({
            'employee_id': eid_raw,
            'amount': amts[idx] if idx < len(amts) else 0,
        })

    extra_ids = request.form.getlist('extra_split_item_id')
    extra_amts = request.form.getlist('extra_split_amount')
    extra_lines = []
    for idx, raw_id in enumerate(extra_ids):
        if raw_id in (None, ''):
            continue
        extra_lines.append({
            'budget_item_id': raw_id,
            'amount': extra_amts[idx] if idx < len(extra_amts) else 0,
        })

    try:
        from app.expense_chat import confirm_chat_expense_payroll
        ok, msg = confirm_chat_expense_payroll(
            msg_id,
            current_user,
            allocations=allocations,
            target_month=target_month,
            target_year=target_year,
            budget_item_id=budget_item_id,
            payment_date=payment_date,
            payment_type=payment_type,
            extra_lines=extra_lines or None,
        )
    except Exception:
        current_app.logger.exception('chat_expense_payroll failed')
        return _chat_expense_done_html('Ошибка: см. логи', 'fa-triangle-exclamation', 'danger'), 500

    if not ok:
        human = {
            'budget_item_not_found': 'Выберите статью бюджета (неофиц. ЗП).',
            'empty_allocations': 'Укажите суммы хотя бы по одному сотруднику.',
            'bad_period': 'Некорректный месяц выплаты.',
            'bad_params': 'Не хватает параметров раскладки.',
            'extra_budget_item_not_found': 'В доп. статьях выберите существующую статью бюджета.',
            'extra_same_as_payroll': 'Доп. статья не должна совпадать со статьёй ЗП — вынесите ГСМ отдельно.',
            'extra_over_total': 'Сумма доп. статей больше суммы из чата.',
        }.get(msg)
        if not human and msg.startswith('sum_mismatch:'):
            human = 'Сумма по сотрудникам + доп. статьи должна совпасть с суммой из чата.'
        elif not human and msg.startswith('over_debt:'):
            human = 'Нельзя выдать больше долга сотрудника.'
        elif not human and msg.startswith('extra_invalid:'):
            human = 'Проверьте доп. статьи: ' + msg.split(':', 1)[-1]
        elif not human:
            human = f'Не удалось: {msg}'
        return _chat_expense_done_html(human, 'fa-triangle-exclamation', 'warning'), 400

    n = sum(1 for a in allocations if float(a.get('amount') or 0) > 0)
    try:
        _log_action_safe(f'Раскидал ЗП из ТГ #{msg_id} на {n} сотр.')
    except Exception:
        pass
    return _chat_expense_done_html(f'ЗП проведена по {n} сотрудникам.')


@bp.route('/api/expenses/chat/<int:msg_id>/reject', methods=['POST'])
@login_required
def chat_expense_reject(msg_id):
    if not _chat_expense_role_ok():
        return _chat_expense_done_html('Доступ запрещён', 'fa-ban', 'danger'), 403
    try:
        from app.expense_chat import reject_chat_expense
        ok, msg = reject_chat_expense(msg_id, current_user)
    except Exception:
        current_app.logger.exception('chat_expense_reject failed')
        return _chat_expense_done_html('Ошибка: см. логи', 'fa-triangle-exclamation', 'danger'), 500
    if not ok:
        # already_rejected / already_imported — карточку всё равно убираем
        if msg.startswith('already_'):
            return _chat_expense_done_html(
                'Уже закрыто.', 'fa-eye-slash', 'secondary',
            )
        return _chat_expense_done_html(
            f'Не удалось: {msg}', 'fa-triangle-exclamation', 'warning',
        ), 400
    try:
        _log_action_safe(f'Отклонил расход из ТГ #{msg_id}')
    except Exception:
        pass
    return _chat_expense_done_html(
        'Скрыто из задач.', 'fa-eye-slash', 'secondary',
    )


@bp.route('/api/expenses/chat/<int:msg_id>/reclassify', methods=['POST'])
@login_required
def chat_expense_reclassify(msg_id):
    if not _chat_expense_role_ok():
        return jsonify({'ok': False, 'error': 'forbidden'}), 403
    budget_item_id = request.form.get('budget_item_id', type=int)
    if not budget_item_id:
        return jsonify({'ok': False, 'error': 'budget_item_required'}), 400
    try:
        from app.expense_chat import reclassify_chat_expense
        ok, msg = reclassify_chat_expense(msg_id, current_user, budget_item_id)
    except Exception:
        current_app.logger.exception('chat_expense_reclassify failed')
        return jsonify({'ok': False, 'error': 'internal'}), 500
    if not ok:
        return jsonify({'ok': False, 'error': msg}), 400
    return jsonify({'ok': True})


# --- Админский форс-скан аномалий (в обход дневного щита ensure_daily_scan) ---
# Зачем: на проде `ensure_daily_scan` пропускает повторные запуски в течение
# суток. После деплоя нового детектора или при отладке нужно дернуть руками.
# Возвращает сводку в JSON + список упавших детекторов с текстом ошибки —
# удобно диагностировать, если какой-то детектор свалился молча.
@bp.route('/api/anomaly/rescan', methods=['POST'])
@login_required
def anomaly_force_rescan():
    if (current_user.role or '') not in ('admin', 'executive', 'shop_manager'):
        return jsonify({'ok': False, 'error': 'forbidden'}), 403
    try:
        from app.anomaly_engine import run_daily_scan
        result = run_daily_scan()
    except Exception as e:
        current_app.logger.exception('anomaly_force_rescan failed')
        return jsonify({'ok': False, 'error': str(e)}), 500
    return jsonify(result)


# ========================================================
# WEBHOOK ТЕЛЕГРАМ БОТА ДЛЯ ПОСТАНОВКИ ЗАДАЧ ОТ РУКОВОДИТЕЛЯ
# ========================================================

# Кольцевой буфер последних входящих апдейтов для админского /api/telegram/_debug.
# Живёт в памяти процесса — у каждого gunicorn-воркера свой. Для диагностики
# этого достаточно; на 1 реплике (как у тебя в Amvera) видно всё подряд.
from collections import deque as _tg_deque
_TG_DEBUG_LOG = _tg_deque(maxlen=100)


def _tg_env_csv(name):
    """Читает env-переменную со списком значений через запятую/пробел/; и чистит пустые."""
    raw = os.environ.get(name, '') or ''
    parts = [p.strip() for p in re.split(r'[,;\s]+', raw) if p.strip()]
    return parts


def _tg_allowed_chat_ids():
    """Whitelist chat_id. Разрешены: явный TG_ALLOWED_CHAT_IDS + все TG_CHAT_ID*."""
    from app.telegram import _resolve_chat_id

    ids = set()
    for v in _tg_env_csv('TG_ALLOWED_CHAT_IDS'):
        ids.add(str(v))
    for key in (
        'TG_CHAT_ID',
        'TG_CHAT_ID_HR',
        'TG_CHAT_ID_PRODUCTION',
        'TG_CHAT_ID_ORDERS',
        'TG_CHAT_ID_PATENTS',
        'TG_CHAT_ID_EXPENSES',
        'TG_CHAT_ID_ITR',
    ):
        v = _resolve_chat_id(key)
        if v:
            ids.add(str(v))
    return ids


def _tg_allowed_senders():
    """Whitelist отправителей по username (без @), в нижнем регистре.
    Если переменная пустая — вернём None (значит «разрешено всем», удобно для дебага).
    """
    parts = _tg_env_csv('TG_ALLOWED_SENDERS')
    if not parts:
        return None
    cleaned = set()
    for p in parts:
        cleaned.add(p.lstrip('@').lower())
    return cleaned


def _tg_bot_username():
    """Имя бота без @ (по умолчанию FloraFlovvBot). Можно переопределить TG_BOT_USERNAME."""
    name = (os.environ.get('TG_BOT_USERNAME') or 'FloraFlovvBot').strip()
    return name.lstrip('@')


def _tg_mentions_bot(text, bot_username):
    """@упоминание бота в ЛЮБОМ месте текста, регистронезависимо."""
    if not text or not bot_username:
        return False
    pattern = r'(?<!\w)@' + re.escape(bot_username) + r'(?!\w)'
    return re.search(pattern, text, flags=re.IGNORECASE) is not None


def _tg_audit(entry):
    """Складываем запись в ring-буфер + пишем в лог приложения."""
    try:
        _TG_DEBUG_LOG.appendleft(entry)
        current_app.logger.info('tg webhook %s', entry)
    except Exception:
        pass


# Кольцевой буфер последних увиденных "живых" Telegram-людей (id + first_name + username).
# Его смысл — дать админу быстро подсмотреть user_id сотрудников без username
# (Бехруз, Алексей) и занести их в TG_USER_ID_MAP без лишних движений.
_TG_SEEN_PEOPLE = _tg_deque(maxlen=50)


def _tg_user_id_map():
    """Читает env TG_USER_ID_MAP вида '123456:aleksei,987654:behruz'.

    Используется для двух вещей:
      • подстановка @<canonical> вместо text_mention (когда у человека нет username);
      • любая будущая расстановка assignee_id по Telegram ID.

    Возвращает dict: {telegram_user_id(str) -> canonical_username(str)}.
    """
    mapping = {}
    for part in _tg_env_csv('TG_USER_ID_MAP'):
        if ':' not in part:
            continue
        tg_id, canonical = part.split(':', 1)
        tg_id = tg_id.strip()
        canonical = canonical.strip().lstrip('@')
        if tg_id and canonical:
            mapping[tg_id] = canonical
    return mapping


def _tg_remember_person(person, source):
    """Запоминаем, кого мы «видели» в чате — поможет админу узнать их user_id.

    `source` — откуда пришла запись: 'sender' | 'text_mention' | 'mention_entity'.
    """
    if not isinstance(person, dict):
        return
    uid = person.get('id')
    if not uid:
        return
    try:
        _TG_SEEN_PEOPLE.appendleft({
            'ts': datetime.utcnow().isoformat(),
            'user_id': uid,
            'first_name': person.get('first_name') or '',
            'last_name': person.get('last_name') or '',
            'username': (person.get('username') or '').lstrip('@'),
            'source': source,
        })
    except Exception:
        pass


def _tg_extract_mentions(msg):
    """Достаём из сообщения все упоминания людей.

    Возвращает список dict: {'user_id', 'first_name', 'username', 'type'}.
    Телеграм хранит упоминания в message.entities (если текст) или caption_entities
    (если картинка/видео). Нам интересны два типа:
      • 'mention'       — @username в тексте (у отправителя есть @);
      • 'text_mention'  — кликабельное имя без @ (у человека нет username) — тут
                          Telegram приносит user.id и first_name.
    """
    out = []
    text = msg.get('text') or msg.get('caption') or ''
    entities = msg.get('entities') or msg.get('caption_entities') or []
    for ent in entities:
        etype = ent.get('type')
        if etype == 'text_mention':
            u = ent.get('user') or {}
            out.append({
                'type': 'text_mention',
                'user_id': u.get('id'),
                'first_name': u.get('first_name') or '',
                'username': (u.get('username') or '').lstrip('@'),
                'mention_text': text[ent.get('offset', 0): ent.get('offset', 0) + ent.get('length', 0)],
            })
        elif etype == 'mention':
            raw = text[ent.get('offset', 0): ent.get('offset', 0) + ent.get('length', 0)]
            out.append({
                'type': 'mention',
                'user_id': None,
                'first_name': '',
                'username': raw.lstrip('@'),
                'mention_text': raw,
            })
    return out


def _tg_resolve_mentions(text, mentions, id_map):
    """Подставляем в тексте @<canonical_username> вместо text_mention.

    Пример: текст «Бехруз, копаем» с entity text_mention (user_id=777)
    и TG_USER_ID_MAP="777:behruz" превращается в «@behruz, копаем».
    AI-агенту это гораздо проще распарсить и сматчить через find_user.
    """
    if not text or not mentions or not id_map:
        return text
    # Идём по text_mention, заменяем вхождение mention_text на '@canonical'.
    # Используем обычный str.replace — допустимо, т.к. дубликаты имён в коротком
    # сообщении маловероятны, а результат всё равно проверит AI через find_user.
    new_text = text
    for m in mentions:
        if m.get('type') != 'text_mention':
            continue
        uid = str(m.get('user_id') or '')
        canonical = id_map.get(uid)
        if not canonical:
            continue
        mention_text = m.get('mention_text') or m.get('first_name') or ''
        if not mention_text:
            continue
        new_text = new_text.replace(mention_text, f"@{canonical}")
    return new_text


@bp.route('/api/telegram/webhook', methods=['POST'])
def telegram_webhook():
    secret = (os.environ.get('TG_WEBHOOK_SECRET') or '').strip()
    if secret:
        got = (request.headers.get('X-Telegram-Bot-Api-Secret-Token') or '').strip()
        if not got or got != secret:
            return jsonify({'error': 'unauthorized'}), 401
    elif (os.environ.get('FLASK_ENV') or '').lower() == 'production' or os.environ.get('BEHIND_PROXY'):
        current_app.logger.warning(
            'TG_WEBHOOK_SECRET не задан — webhook принимает любой POST. Задайте секрет и перерегистрируйте webhook.'
        )
    data = request.get_json(silent=True) or {}
    return jsonify(process_telegram_update(data))


def process_telegram_update(data):
    """Один update: webhook POST или getUpdates. Возвращает dict."""
    data = data or {}

    cb = data.get('callback_query')
    if cb and str(cb.get('data') or '').startswith('dp:'):
        try:
            from app.dig_plan_chat import handle_callback
            handle_callback(cb)
        except Exception:
            current_app.logger.exception('dig plan callback')
        return {'status': 'ok'}
    if cb and str(cb.get('data') or '').startswith('idea:'):
        try:
            from app.tg_idea_inbox import handle_callback as idea_handle_callback
            idea_handle_callback(cb)
        except Exception:
            current_app.logger.exception('idea inbox callback')
        return {'status': 'ok'}

    # 1) Извлекаем «сообщение» из любого типа апдейта (обычные, правки, каналы).
    msg = (
        data.get('message')
        or data.get('edited_message')
        or data.get('channel_post')
        or data.get('edited_channel_post')
    )
    if not msg:
        _tg_audit({'ts': datetime.utcnow().isoformat(), 'stage': 'no_message',
                   'update_keys': list(data.keys())})
        return {'status': 'ok'}

    text = msg.get('text') or msg.get('caption') or ''
    chat = msg.get('chat') or {}
    sender_obj = msg.get('from') or {}
    chat_id = str(chat.get('id') or '')
    chat_title = chat.get('title') or chat.get('username') or chat.get('type') or ''
    sender_username = (sender_obj.get('username') or '').lstrip('@')
    sender_first = sender_obj.get('first_name') or ''
    sender_label = f"{sender_first}" + (f" (@{sender_username})" if sender_username else '')
    is_private = chat.get('type') == 'private'

    # Сразу запоминаем отправителя (в т.ч. его user_id). Это помогает
    # администратору увидеть tg-id сотрудников без username в /_debug.
    _tg_remember_person(sender_obj, source='sender')

    # Разбираем упоминания людей (в т.ч. text_mention — когда нет @username).
    mentions = _tg_extract_mentions(msg)
    for m in mentions:
        _tg_remember_person(
            {
                'id': m.get('user_id'),
                'first_name': m.get('first_name'),
                'username': m.get('username'),
            },
            source=m.get('type') or 'mention',
        )

    # Подменяем text_mention на @<canonical_username> — так AI-агент надёжнее
    # увидит получателя задачи (актуально для Бехруза/Алексея без @).
    id_map = _tg_user_id_map()
    text_for_ai = _tg_resolve_mentions(text, mentions, id_map)

    base_audit = {
        'ts': datetime.utcnow().isoformat(),
        'chat_id': chat_id,
        'chat_title': chat_title,
        'chat_type': chat.get('type'),
        'sender': sender_label or 'unknown',
        'sender_username': sender_username,
        'sender_id': sender_obj.get('id'),
        'text_preview': (text or '')[:200],
        'mentions': mentions,
        'text_for_ai_preview': (text_for_ai or '')[:200] if text_for_ai != text else None,
    }

    # 2) Whitelist чатов. В личке — пропускаем (удобно для ручного теста бота).
    allowed_chats = _tg_allowed_chat_ids()
    if not is_private and allowed_chats and chat_id not in allowed_chats:
        _tg_audit({**base_audit, 'stage': 'chat_not_allowed', 'allowed_chats': sorted(allowed_chats)})
        return {'status': 'ok', 'reason': 'chat_not_allowed'}

    # 2.2) Mini App счетов: /start и PDF в личке — не в AI-агента.
    if is_private:
        try:
            from app.tg_pay import handle_private_update, note_telegram_update
            note_telegram_update('message', sender_obj.get('id'))
            if handle_private_update(msg):
                _tg_audit({**base_audit, 'stage': 'tg_pay'})
                return {'status': 'ok'}
        except Exception as exc:
            current_app.logger.exception('tg_pay.handle_private_update failed')
            _tg_audit({**base_audit, 'stage': 'tg_pay_error', 'error': str(exc)})

    # 2.3) Inbox идей админа: голос/текст → выжимка → flush в промпт.
    if is_private:
        try:
            from app.tg_idea_inbox import handle_private_message as idea_handle_private
            if idea_handle_private(msg):
                _tg_audit({**base_audit, 'stage': 'tg_idea_inbox'})
                return {'status': 'ok'}
        except Exception as exc:
            current_app.logger.exception('tg_idea_inbox.handle_private_message failed')
            _tg_audit({**base_audit, 'stage': 'tg_idea_inbox_error', 'error': str(exc)})

    # 2.5) «Расходы Жемчужниково»: сообщения из этого чата не требуют упоминания
    # бота и идут НЕ в AI-агента, а в специализированный монитор расходов.
    # Это до шагов 3-5, потому что там фильтр на @FloraFlovvBot и на белый
    # список отправителей (в чате расходов пишут разные сотрудники).
    from app.telegram import _resolve_chat_id
    expenses_chat_id = _resolve_chat_id('TG_CHAT_ID_EXPENSES') or ''
    if expenses_chat_id and chat_id == expenses_chat_id:
        try:
            from app.expense_chat import ingest_message
            result = ingest_message(msg)
            _tg_audit({**base_audit, 'stage': 'expense_chat', 'result': result})
        except Exception as exc:
            current_app.logger.exception('expense_chat.ingest_message failed')
            _tg_audit({**base_audit, 'stage': 'expense_chat_error', 'error': str(exc)})
        return {'status': 'ok'}

    # 2.6) Чат продаж: логируем ВСЕ сообщения (без @бота) для вечернего LLM-саммари.
    # Не return — если есть @бот, ниже уйдёт в AI-агента как раньше.
    try:
        from app.sales_chat_digest import orders_chat_id, ingest_message as sales_ingest
        orders_id = orders_chat_id()
        if orders_id and chat_id == orders_id:
            sales_result = sales_ingest(msg)
            _tg_audit({**base_audit, 'stage': 'sales_chat_log', 'result': sales_result})
    except Exception as exc:
        current_app.logger.exception('sales_chat_digest.ingest_message failed')
        _tg_audit({**base_audit, 'stage': 'sales_chat_log_error', 'error': str(exc)})

    # 2.7) AI Ops: сырой лог sales/hr/production/itr → OpsChatMessage
    try:
        from app.ai_ops import ingest_ops_message, channel_for_chat_id
        if channel_for_chat_id(chat_id):
            ops_result = ingest_ops_message(msg)
            _tg_audit({**base_audit, 'stage': 'ops_chat_log', 'result': ops_result})
    except Exception as exc:
        current_app.logger.exception('ai_ops.ingest_ops_message failed')
        _tg_audit({**base_audit, 'stage': 'ops_chat_log_error', 'error': str(exc)})

    # 3) Whitelist отправителей (по username).
    allowed_senders = _tg_allowed_senders()
    if not is_private and allowed_senders is not None:
        if not sender_username or sender_username.lower() not in allowed_senders:
            _tg_audit({**base_audit, 'stage': 'sender_not_allowed',
                       'allowed_senders': sorted(allowed_senders)})
            return {'status': 'ok', 'reason': 'sender_not_allowed'}

    # 4) Триггер: упоминание бота в тексте (либо личка).
    bot_username = _tg_bot_username()
    mentioned = _tg_mentions_bot(text, bot_username)
    if not (is_private or mentioned):
        _tg_audit({**base_audit, 'stage': 'bot_not_mentioned', 'bot_username': bot_username})
        return {'status': 'ok', 'reason': 'bot_not_mentioned'}

    # 5) Всё ок — отдаём AI-агенту. Текст с подменой text_mention -> @<canonical>.
    sender_for_ai = sender_label or 'Руководитель'
    try:
        from ai_tools_agent import process_telegram_message_with_ai
        result_msg = process_telegram_message_with_ai(
            text_for_ai,
            sender_for_ai,
            chat_id=chat_id,
            tg_message_id=msg.get('message_id'),
        )
        _tg_audit({**base_audit, 'stage': 'ai_ok', 'result': str(result_msg)})
    except Exception as exc:
        current_app.logger.exception('telegram webhook AI failed')
        try:
            db.session.add(TgTask(
                raw_text=text,
                title="Сообщение из чата (Сбой AI)",
                details=text,
                assignee_role='user',
                sender_name=sender_for_ai,
                deadline=msk_today() + timedelta(days=1),
                source='fallback',
                action_type='info',
                tg_chat_id=chat_id or None,
            ))
            db.session.commit()
        except Exception:
            db.session.rollback()
        _tg_audit({**base_audit, 'stage': 'ai_error', 'error': str(exc)})

    return {'status': 'ok'}


@bp.route('/api/telegram/sales_digest', methods=['POST', 'GET'])
@login_required
def telegram_sales_digest_now():
    """Ручной запуск саммари чата продаж в личку (admin).

    Query: ?force=1 — повторно за сегодня; ?date=YYYY-MM-DD — за день.
    """
    if current_user.role != 'admin':
        return jsonify({'error': 'forbidden'}), 403
    from app.sales_chat_digest import run_sales_chat_digest
    from app.utils import parse_iso_date
    force = (request.args.get('force') or request.form.get('force') or '').lower() in (
        '1', 'true', 'yes',
    )
    day = parse_iso_date(request.args.get('date') or request.form.get('date'))
    result = run_sales_chat_digest(day=day, force=force, send=True)
    return jsonify(result)


@bp.route('/api/telegram/ops_digest', methods=['POST', 'GET'])
@login_required
def telegram_ops_digest_now():
    """Ручной запуск AI Ops мульти-сводки (пилот / admin)."""
    from app.ai_ops import is_ai_ops_pilot, run_ops_digest
    if current_user.role != 'admin' and not is_ai_ops_pilot(current_user):
        return jsonify({'error': 'forbidden'}), 403
    from app.utils import parse_iso_date
    force = (request.args.get('force') or request.form.get('force') or '').lower() in (
        '1', 'true', 'yes',
    )
    day = parse_iso_date(request.args.get('date') or request.form.get('date'))
    result = run_ops_digest(day=day, force=force, send=True)
    return jsonify(result)


@bp.route('/api/telegram/_debug', methods=['GET'])
@login_required
def telegram_debug():
    """Админский эндпоинт: последние 100 входящих апдейтов Telegram (этого воркера).

    Удобно, чтобы глазами увидеть, почему сообщение не превратилось в задачу:
      • stage=no_message            — Telegram прислал апдейт без текста
      • stage=chat_not_allowed      — чат не в whitelist
      • stage=sender_not_allowed    — отправитель не в whitelist
      • stage=bot_not_mentioned     — нет @FloraFlovvBot в тексте
      • stage=sales_chat_log        — сообщение чата продаж записано в лог саммари
      • stage=ai_ok                 — AI отработал, смотри result
      • stage=ai_error              — внутренняя ошибка AI, см. error

    В поле seen_people — все "живые" Telegram-люди, которых мы видели
    (отправители + упоминания). Отсюда удобно подсмотреть user_id Бехруза
    и Алексея, чтобы занести их в TG_USER_ID_MAP.
    """
    if current_user.role != 'admin':
        return jsonify({'error': 'forbidden'}), 403

    # Уникальные «увиденные люди» — свежая запись перекрывает старую по user_id.
    seen_by_id = {}
    for p in _TG_SEEN_PEOPLE:
        uid = p.get('user_id')
        if uid is None:
            continue
        seen_by_id[str(uid)] = p

    id_map = _tg_user_id_map()
    seen_list = []
    for uid, p in seen_by_id.items():
        seen_list.append({**p, 'mapped_to': id_map.get(uid)})
    seen_list.sort(key=lambda x: x.get('ts') or '', reverse=True)

    return jsonify({
        'bot_username': _tg_bot_username(),
        'allowed_chats': sorted(_tg_allowed_chat_ids()),
        'allowed_senders': sorted(_tg_allowed_senders() or []),
        'user_id_map': id_map,
        'seen_people': seen_list,
        'recent': list(_TG_DEBUG_LOG),
    })


@bp.route('/api/telegram/webhook_info', methods=['GET'])
@login_required
def telegram_webhook_info():
    """Спросить у Telegram: 'куда ты сейчас шлёшь апдейты и были ли ошибки?'.

    Под капотом — getWebhookInfo (Bot API). Самый быстрый способ понять,
    почему recent=[] в /_debug: обычно либо url пустой, либо last_error_message
    говорит конкретную причину (ssl/404/timeout/blocked by Telegram).
    """
    if current_user.role != 'admin':
        return jsonify({'error': 'forbidden'}), 403
    token = (os.environ.get('TG_BOT_TOKEN') or '').strip()
    if not token:
        return jsonify({'error': 'TG_BOT_TOKEN not set'}), 500
    try:
        import requests as _rq
        r = _rq.get(f"https://api.telegram.org/bot{token}/getWebhookInfo", timeout=10)
        return jsonify({'http_status': r.status_code, 'data': r.json()})
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500


@bp.route('/api/telegram/set_webhook', methods=['POST', 'GET'])
@login_required
def telegram_set_webhook():
    """Зарегистрировать/сбросить webhook у Telegram.

    URL берётся (в порядке приоритета):
      • ?url=... в query-string (или form-field),
      • env TG_WEBHOOK_URL,
      • иначе — текущий host приложения + /api/telegram/webhook.

    Telegram принимает webhook ТОЛЬКО на https.

    Особые режимы:
      • ?drop=1     — удалить webhook (delete_webhook);
      • ?secret=... — Telegram будет присылать токен в заголовке
                      X-Telegram-Bot-Api-Secret-Token (удобно для верификации).
    """
    if current_user.role != 'admin':
        return jsonify({'error': 'forbidden'}), 403
    token = (os.environ.get('TG_BOT_TOKEN') or '').strip()
    if not token:
        return jsonify({'error': 'TG_BOT_TOKEN not set'}), 500

    # Сначала — поддержка удаления.
    drop = (request.values.get('drop') or '').strip().lower() in ('1', 'true', 'yes')
    import requests as _rq
    if drop:
        try:
            r = _rq.post(f"https://api.telegram.org/bot{token}/deleteWebhook",
                         json={'drop_pending_updates': True}, timeout=10)
            return jsonify({'action': 'deleteWebhook', 'http_status': r.status_code, 'data': r.json()})
        except Exception as exc:
            return jsonify({'error': str(exc)}), 500

    # Вычисляем URL вебхука.
    url = (
        (request.values.get('url') or '').strip()
        or (os.environ.get('TG_WEBHOOK_URL') or '').strip()
        or (request.host_url.rstrip('/') + url_for('main.telegram_webhook'))
    )
    if not url.startswith('https://'):
        return jsonify({
            'error': 'webhook url must start with https://',
            'got_url': url,
            'hint': 'передай ?url=https://<your-domain>/api/telegram/webhook или выставь TG_WEBHOOK_URL',
        }), 400

    payload = {
        'url': url,
        'allowed_updates': [
            'message', 'edited_message', 'channel_post', 'edited_channel_post',
            'callback_query',
        ],
        'drop_pending_updates': False,
    }
    secret = (
        (request.values.get('secret') or '').strip()
        or (os.environ.get('TG_WEBHOOK_SECRET') or '').strip()
    )
    if secret:
        payload['secret_token'] = secret
    try:
        r = _rq.post(f"https://api.telegram.org/bot{token}/setWebhook", json=payload, timeout=10)
        menu_ok, menu_msg = False, ''
        try:
            from app.telegram import set_pay_menu_button
            mini = url.rsplit('/api/telegram/webhook', 1)[0] + '/tg'
            menu_ok, menu_msg = set_pay_menu_button(mini, text='Меню')
        except Exception as menu_exc:
            menu_msg = str(menu_exc)
        return jsonify({
            'action': 'setWebhook',
            'url': url,
            'http_status': r.status_code,
            'data': r.json(),
            'menu_button': {'ok': menu_ok, 'detail': menu_msg},
        })
    except Exception as exc:
        return jsonify({'error': str(exc), 'url': url}), 500


# =====================================================================
# ЗАДАЧИ-ПОРУЧЕНИЯ: РУЧНОЕ СОЗДАНИЕ И ПЕРЕНАЗНАЧЕНИЕ (TgTask v2)
# =====================================================================
#
# Политика доступа:
#   • создавать вручную могут admin / executive / user (менеджеры) — им рисуем
#     кнопку «+ Новая задача»;
#   • переназначать (и «отправлять дальше по цепочке») — любой залогиненный,
#     чтобы исполнитель мог передать задачу коллеге;
#   • закрывать (кнопка «Сделано») — как сейчас, через /api/feed/complete_tg_task.

# Что можно ставить в action_type при ручном создании. 'manual' добавлен
# на всякий случай — если менеджер не хочет привязываться к конкретной
# операции (чаще всего будет 'info').
_TG_TASK_MANUAL_ACTION_TYPES = {
    'info', 'create_order', 'digging', 'shipment', 'income', 'payment',
}
_TG_TASK_ROLES = {'admin', 'executive', 'shop_manager', 'user', 'user2'}


def _tg_task_can_create(user):
    """Кто имеет право нажать «+ Новая задача»."""
    return getattr(user, 'role', None) in {'admin', 'executive', 'user'}


def _tg_task_user_options_query():
    """Список пользователей для селекта «Исполнитель».

    Не исключаем никого — у бизнеса всего несколько аккаунтов, лишние
    фильтры только прячут живых людей. Сортировка: сначала роль (admin сверху),
    потом username.
    """
    return User.query.order_by(User.role.asc(), User.username.asc())


def _tg_task_parse_date(raw):
    """Пытаемся распарсить дату из формы. Возвращаем (date|None, error_msg|None)."""
    raw = (raw or '').strip()
    if not raw:
        return None, None
    for fmt in ('%Y-%m-%d', '%d.%m.%Y'):
        try:
            return datetime.strptime(raw, fmt).date(), None
        except ValueError:
            continue
    return None, f'Неверный формат даты: {raw!r}. Используй YYYY-MM-DD или DD.MM.YYYY.'


@bp.route('/api/tg_task/create', methods=['POST'])
@login_required
def api_tg_task_create():
    """Ручное создание задачи-поручения через UI.

    Поля формы (multipart/form-urlencoded):
      • title        — обязательно, до 200 символов;
      • details      — свободный текст;
      • assignee_id  — id конкретного пользователя (опционально);
      • assignee_role — роль-отдел, если конкретного исполнителя нет (опционально);
      • deadline     — YYYY-MM-DD или DD.MM.YYYY; если пусто — завтра;
      • action_type  — из _TG_TASK_MANUAL_ACTION_TYPES (default 'info').
    """
    if not _tg_task_can_create(current_user):
        return jsonify({'error': 'forbidden'}), 403

    form = request.form
    title = (form.get('title') or '').strip()[:200]
    if not title:
        return jsonify({'error': 'title required'}), 400

    details = (form.get('details') or '').strip()
    action_type = (form.get('action_type') or 'info').strip()
    if action_type not in _TG_TASK_MANUAL_ACTION_TYPES:
        action_type = 'info'

    # Исполнитель: либо конкретный пользователь, либо роль-отдел. Одно из двух
    # обязательно — иначе карточка «зависнет» (assignee_role IS NULL видна всем).
    assignee_id = None
    raw_assignee = (form.get('assignee_id') or '').strip()
    if raw_assignee:
        try:
            assignee_id = int(raw_assignee)
            if not User.query.get(assignee_id):
                assignee_id = None
        except ValueError:
            assignee_id = None

    assignee_role = (form.get('assignee_role') or '').strip() or None
    if assignee_role and assignee_role not in _TG_TASK_ROLES:
        assignee_role = None

    # Если явный исполнитель задан — роль заберём из его профиля (чтобы KPI
    # по отделу считался корректно, когда задача уходит в конкретного человека).
    if assignee_id and not assignee_role:
        u = User.query.get(assignee_id)
        if u and u.role:
            assignee_role = u.role

    dead, err = _tg_task_parse_date(form.get('deadline'))
    if err:
        return jsonify({'error': err}), 400
    if not dead:
        dead = msk_today() + timedelta(days=1)

    task = TgTask(
        raw_text=f'[manual] {title}',
        title=title,
        details=details,
        assignee_role=assignee_role,
        assignee_id=assignee_id,
        deadline=dead,
        action_type=action_type,
        action_payload='{}',
        status='new',
        sender_name=current_user.username,
        source='manual',
        created_by_id=current_user.id,
        updated_at=msk_now(),
    )
    db.session.add(task)
    try:
        db.session.commit()
    except Exception:
        db.session.rollback()
        current_app.logger.exception('tg_task create failed')
        return jsonify({'error': 'db error'}), 500

    current_app.logger.info(
        'tg_task create_ok id=%s by=%s assignee_id=%s assignee_role=%s deadline=%s',
        task.id, current_user.username, assignee_id, assignee_role, dead.isoformat(),
    )

    # HX-запрос ожидает HTMX-friendly ответ: просим клиента перезагрузить
    # страницу — лента перестроится и задача встанет в нужную группу.
    if request.headers.get('HX-Request'):
        resp = jsonify({'status': 'ok', 'id': task.id})
        resp.headers['HX-Trigger'] = 'tg-task-changed'
        resp.headers['HX-Refresh'] = 'true'
        return resp
    return jsonify({'status': 'ok', 'id': task.id})


@bp.route('/api/tg_task/_recent', methods=['GET'])
@login_required
def api_tg_task_recent():
    """Диагностика: последние 30 задач TgTask с реальными полями.

    Нужен, чтобы быстро увидеть, как именно AI/ручной ввод заполнил задачу:
    кто назначен (assignee_id + assignee_role), какой action_type,
    какой source и кем создано. Именно от этих полей зависит, кому
    задача покажется в ленте. Доступ — только admin/executive.
    """
    if current_user.role not in ('admin', 'executive', 'shop_manager'):
        return jsonify({'error': 'forbidden'}), 403

    rows = TgTask.query.order_by(TgTask.id.desc()).limit(30).all()
    # Подтянем юзеров одним запросом (исполнитель, создатель, «передал кто»).
    ids = set()
    for t in rows:
        for v in (t.assignee_id, getattr(t, 'created_by_id', None),
                  getattr(t, 'reassigned_from_id', None)):
            if v:
                ids.add(v)
    users = {u.id: u for u in User.query.filter(User.id.in_(ids)).all()} if ids else {}

    def _u(uid):
        if not uid:
            return None
        u = users.get(uid)
        if not u:
            return {'id': uid, 'name': f'#{uid}'}
        return {'id': u.id, 'username': u.username, 'role': u.role}

    out = []
    for t in rows:
        out.append({
            'id': t.id,
            'title': t.title,
            'action_type': t.action_type,
            'status': t.status,
            'source': getattr(t, 'source', None),
            'assignee_id': t.assignee_id,
            'assignee_role': t.assignee_role,
            'assignee': _u(t.assignee_id),
            'created_by': _u(getattr(t, 'created_by_id', None)),
            'reassigned_from': _u(getattr(t, 'reassigned_from_id', None)),
            'deadline': t.deadline.isoformat() if t.deadline else None,
            'created_at': t.created_at.isoformat() if t.created_at else None,
            'raw_text': (t.raw_text or '')[:200],
        })
    return jsonify({
        'count': len(out),
        'tasks': out,
    })


@bp.route('/api/tg_task/new_form', methods=['GET'])
@login_required
def api_tg_task_new_form():
    """HTML-фрагмент формы «+ Новая задача» для HTMX-модалки."""
    if not _tg_task_can_create(current_user):
        return jsonify({'error': 'forbidden'}), 403
    users = _tg_task_user_options_query().all()
    default_deadline = (msk_today() + timedelta(days=1)).isoformat()
    return render_template(
        'partials/tg_task_new_form.html',
        users=users,
        action_types=sorted(_TG_TASK_MANUAL_ACTION_TYPES),
        roles=sorted(_TG_TASK_ROLES),
        default_deadline=default_deadline,
    )


@bp.route('/api/tg_task/<int:task_id>/reassign_form', methods=['GET'])
@login_required
def api_tg_task_reassign_form(task_id):
    """HTML-фрагмент формы «Передать задачу» для HTMX-модалки.

    Доступ — любой залогиненный (исполнитель тоже может передать дальше).
    """
    task = TgTask.query.get_or_404(task_id)
    if task.status != 'new':
        return '<div class="alert alert-warning m-3">Задача уже закрыта.</div>'
    users = _tg_task_user_options_query().all()
    return render_template(
        'partials/tg_task_reassign_form.html',
        task=task,
        users=users,
        roles=sorted(_TG_TASK_ROLES),
    )


@bp.route('/api/tg_task/<int:task_id>/reassign', methods=['POST'])
@login_required
def api_tg_task_reassign(task_id):
    """Переназначение задачи другому сотруднику / в другой отдел.

    Поля:
      • assignee_id  — новый конкретный исполнитель (опционально);
      • assignee_role — новая роль-отдел (опционально).
    Должно быть хотя бы одно, иначе задача «зависнет» без получателя.
    """
    task = TgTask.query.get_or_404(task_id)
    if task.status != 'new':
        return jsonify({'error': 'task already closed'}), 400

    form = request.form
    new_assignee_id = None
    raw_assignee = (form.get('assignee_id') or '').strip()
    if raw_assignee:
        try:
            candidate = int(raw_assignee)
            if User.query.get(candidate):
                new_assignee_id = candidate
        except ValueError:
            pass
    new_assignee_role = (form.get('assignee_role') or '').strip() or None
    if new_assignee_role and new_assignee_role not in _TG_TASK_ROLES:
        new_assignee_role = None

    # Если ставим конкретного исполнителя и роль явно не задали — возьмём его роль.
    if new_assignee_id and not new_assignee_role:
        u = User.query.get(new_assignee_id)
        if u and u.role:
            new_assignee_role = u.role

    if not new_assignee_id and not new_assignee_role:
        return jsonify({'error': 'assignee_id or assignee_role is required'}), 400

    # Сценарий «передаю ту же самую задачу себе же» — бессмысленный.
    if (new_assignee_id and new_assignee_id == task.assignee_id
            and new_assignee_role == task.assignee_role):
        return jsonify({'error': 'no changes'}), 400

    prev_assignee_id = task.assignee_id
    task.reassigned_from_id = prev_assignee_id or current_user.id
    task.reassigned_at = msk_now()
    task.assignee_id = new_assignee_id
    task.assignee_role = new_assignee_role
    task.updated_at = msk_now()
    try:
        db.session.commit()
    except Exception:
        db.session.rollback()
        current_app.logger.exception('tg_task reassign failed')
        return jsonify({'error': 'db error'}), 500

    current_app.logger.info(
        'tg_task reassign_ok id=%s by=%s from_assignee=%s to_assignee=%s to_role=%s',
        task.id, current_user.username, prev_assignee_id, new_assignee_id, new_assignee_role,
    )

    if request.headers.get('HX-Request'):
        resp = jsonify({'status': 'ok', 'id': task.id})
        resp.headers['HX-Trigger'] = 'tg-task-changed'
        resp.headers['HX-Refresh'] = 'true'
        return resp
    return jsonify({'status': 'ok', 'id': task.id})


# Чувствительные загрузки — только для залогиненных (счета, чеки, сканы).
_PROTECTED_UPLOAD_PREFIXES = (
    'invoices/', 'payments/', 'receipts/', 'ai_ops/', 'expense',
    'passport', 'scans/', 'bank_', 'salary', 'hr_',
)


@bp.route('/uploads/<path:filename>')
def serve_uploaded_file(filename):
    from flask_login import current_user
    # Нормализуем путь, режем path traversal
    norm = (filename or '').replace('\\', '/').lstrip('/')
    if '..' in norm.split('/'):
        return "", 404
    lower = norm.lower()
    needs_auth = any(lower.startswith(p) or f'/{p}' in f'/{lower}' for p in _PROTECTED_UPLOAD_PREFIXES)
    if needs_auth and not current_user.is_authenticated:
        return "", 401
    try:
        response = send_from_directory(
            current_app.config['UPLOAD_FOLDER'],
            norm,
            max_age=60 * 60 * 24 * 30,
        )
        if needs_auth:
            response.headers['Cache-Control'] = 'private, no-store'
        else:
            response.headers['Cache-Control'] = 'public, max-age=2592000, immutable'
        return response
    except (OSError, FileNotFoundError):
        return "", 404

@bp.route('/admin/backup_db')
@login_required
def backup_db():
    if current_user.role != 'admin': 
        return redirect(url_for('main.index'))
    
    db_path = current_app.config['SQLALCHEMY_DATABASE_URI'].replace('sqlite:///', '')
    return send_file(db_path, as_attachment=True, download_name="backup.db")


@bp.route('/admin/db-health')
@login_required
def db_health():
    """Диагностика места в БД: топ таблиц, «толстые» TEXT-поля, подсказки по очистке.

    Нужна, когда Amvera показывает диск БД ~100% и нет встроенной SQL-консоли.
    Только admin. Работает на PostgreSQL (Amvera) и SQLite (локально).
    """
    if current_user.role != 'admin':
        return redirect(url_for('main.index'))

    uri = (current_app.config.get('SQLALCHEMY_DATABASE_URI') or '')
    is_pg = uri.startswith('postgresql') or uri.startswith('postgres')
    error = None
    db_total = None
    db_total_bytes = None
    tables = []
    fat_columns = []
    row_counts = []
    tips = []
    pg_extra = {
        'all_dbs': [],
        'wal_pretty': None,
        'wal_bytes': None,
        'wal_files': None,
        'slots': [],
        'settings': {},
        'archiver': None,
    }

    # Кандидаты на «раздувание» — большие TEXT/JSON, которые копятся со временем
    # и обычно не нужны для операционной работы.
    fat_specs = [
        ('competitor_snapshot', 'raw_ai_response', 'Сырой ответ ИИ по мониторингу конкурентов'),
        ('competitor_row', 'source_excerpt', 'Цитаты со сайтов конкурентов'),
        ('competitor_row', 'reject_reasons', 'Причины отбраковки строк мониторинга'),
        ('chat_log', 'ai_response', 'История ответов AI-чата'),
        ('tg_task', 'raw_text', 'Сырые тексты задач из Telegram'),
        ('tg_task', 'details', 'Детали задач (AI)'),
        ('tg_task', 'action_payload', 'JSON-параметры задач/аномалий'),
        ('weekly_digest', 'content_html', 'HTML еженедельных дайджестов'),
        ('weekly_digest', 'summary_json', 'JSON метрик дайджестов'),
        ('order_item_history', 'snapshot_payload', 'Снимки позиций заказа при правках'),
        ('chat_expense_message', 'raw_text', 'Сообщения чата расходов'),
        ('vium_invoice_queue', 'parsed_payload', 'Распознанные счета ВиУМ'),
        ('action_log', 'action', 'Журнал действий пользователей'),
    ]
    count_tables = [
        'action_log', 'tg_task', 'chat_log', 'competitor_snapshot', 'competitor_row',
        'order_item_history', 'weekly_digest', 'chat_expense_message',
        'order', 'order_item', 'document', 'document_row', 'expense',
    ]

    try:
        if is_pg:
            size_row = db.session.execute(text(
                'SELECT pg_database_size(current_database()) AS bytes, '
                'pg_size_pretty(pg_database_size(current_database())) AS pretty'
            )).mappings().first()
            db_total = size_row['pretty'] if size_row else None
            db_total_bytes = int(size_row['bytes'] or 0) if size_row else 0

            try:
                pg_extra['all_dbs'] = [
                    dict(r) for r in db.session.execute(text("""
                        SELECT datname AS name,
                               pg_size_pretty(pg_database_size(oid)) AS pretty,
                               pg_database_size(oid) AS bytes
                        FROM pg_database
                        WHERE datallowconn
                        ORDER BY pg_database_size(oid) DESC
                    """)).mappings()
                ]
            except Exception:
                db.session.rollback()

            # WAL на диске Amvera часто больше логической БД в сотни раз
            try:
                wal = db.session.execute(text("""
                    SELECT COUNT(*) AS files,
                           COALESCE(SUM(size), 0) AS bytes,
                           pg_size_pretty(COALESCE(SUM(size), 0)) AS pretty
                    FROM pg_ls_waldir()
                """)).mappings().first()
                if wal:
                    pg_extra['wal_files'] = int(wal['files'] or 0)
                    pg_extra['wal_bytes'] = int(wal['bytes'] or 0)
                    pg_extra['wal_pretty'] = wal['pretty']
            except Exception:
                db.session.rollback()
                tips.append(
                    'Нет прав на pg_ls_waldir() — размер WAL не видно из приложения. '
                    'Напишите в поддержку Amvera: «проверьте размер pg_wal и replication slots».'
                )

            try:
                pg_extra['slots'] = [
                    dict(r) for r in db.session.execute(text("""
                        SELECT slot_name,
                               slot_type,
                               active,
                               wal_status,
                               pg_size_pretty(
                                   pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)
                               ) AS retained,
                               pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes
                        FROM pg_replication_slots
                        ORDER BY retained_bytes DESC NULLS LAST
                    """)).mappings()
                ]
            except Exception:
                db.session.rollback()
                try:
                    pg_extra['slots'] = [
                        dict(r) for r in db.session.execute(text("""
                            SELECT slot_name, slot_type, active,
                                   pg_size_pretty(
                                       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)
                                   ) AS retained,
                                   pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes
                            FROM pg_replication_slots
                            ORDER BY retained_bytes DESC NULLS LAST
                        """)).mappings()
                    ]
                except Exception:
                    db.session.rollback()

            try:
                settings = db.session.execute(text("""
                    SELECT name, setting, unit
                    FROM pg_settings
                    WHERE name IN (
                        'max_wal_size', 'min_wal_size', 'wal_keep_size',
                        'max_slot_wal_keep_size', 'archive_mode', 'archive_command'
                    )
                """)).mappings()
                for s in settings:
                    pg_extra['settings'][s['name']] = (
                        f"{s['setting']}{(' ' + s['unit']) if s['unit'] else ''}"
                    ).strip()
            except Exception:
                db.session.rollback()

            try:
                pg_extra['archiver'] = dict(db.session.execute(text("""
                    SELECT archived_count, failed_count,
                           last_archived_time, last_failed_time,
                           last_failed_wal
                    FROM pg_stat_archiver
                """)).mappings().first() or {})
            except Exception:
                db.session.rollback()

            tables = [
                dict(r) for r in db.session.execute(text("""
                    SELECT c.relname AS name,
                           pg_size_pretty(pg_total_relation_size(c.oid)) AS total,
                           pg_total_relation_size(c.oid) AS bytes,
                           pg_size_pretty(pg_relation_size(c.oid)) AS heap,
                           pg_size_pretty(pg_indexes_size(c.oid)) AS indexes,
                           COALESCE(c.reltuples, 0)::bigint AS approx_rows
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relkind = 'r'
                    ORDER BY pg_total_relation_size(c.oid) DESC
                    LIMIT 30
                """)).mappings()
            ]

            for table, col, note in fat_specs:
                try:
                    row = db.session.execute(text(f"""
                        SELECT
                            COUNT(*) FILTER (WHERE "{col}" IS NOT NULL AND "{col}" <> '') AS filled,
                            COALESCE(SUM(pg_column_size("{col}")), 0) AS bytes,
                            pg_size_pretty(COALESCE(SUM(pg_column_size("{col}")), 0)) AS pretty
                        FROM "{table}"
                    """)).mappings().first()
                    if row and (row['bytes'] or 0) > 0:
                        fat_columns.append({
                            'table': table, 'column': col, 'note': note,
                            'filled': row['filled'], 'bytes': row['bytes'],
                            'pretty': row['pretty'],
                        })
                except Exception:
                    db.session.rollback()
                    continue
            fat_columns.sort(key=lambda x: x['bytes'], reverse=True)

            for tname in count_tables:
                try:
                    n = db.session.execute(
                        text(f'SELECT COUNT(*) FROM "{tname}"')
                    ).scalar()
                    row_counts.append({'name': tname, 'count': int(n or 0)})
                except Exception:
                    db.session.rollback()

            # Главный вывод при «Amvera 10 ГБ, а таблицы 16 МБ»
            wal_b = pg_extra.get('wal_bytes') or 0
            if db_total_bytes and db_total_bytes < 100 * 1024 * 1024:
                tips.insert(0,
                    f'Логическая БД маленькая ({db_total}). Чистить заказы/логи ERP почти бесполезно '
                    f'для диска Amvera: там ~10 ГБ занимают служебные файлы PostgreSQL '
                    f'(WAL / слоты / бэкапы), а не ваши таблицы.'
                )
            if wal_b and wal_b > 500 * 1024 * 1024:
                tips.insert(0,
                    f'WAL = {pg_extra.get("wal_pretty")} ({pg_extra.get("wal_files")} файлов) — '
                    f'это и есть основной потребитель диска. Обычный DELETE таблиц его не уменьшит.'
                )
            stuck_slots = [
                s for s in (pg_extra.get('slots') or [])
                if (s.get('retained_bytes') or 0) > 200 * 1024 * 1024
                or s.get('active') is False
            ]
            if stuck_slots:
                names = ', '.join(s.get('slot_name') or '?' for s in stuck_slots[:5])
                tips.insert(0,
                    f'Подозрительные replication slots: {names}. '
                    f'Они удерживают WAL. Это чинит поддержка Amvera (или drop слота), не удаление строк ERP.'
                )

            arch = pg_extra.get('archiver') or {}
            if arch.get('failed_count') and int(arch.get('failed_count') or 0) > 0:
                tips.insert(0,
                    f'Архивация WAL падала (failed_count={arch.get("failed_count")}). '
                    f'Из‑за этого pg_wal раздувается. Напишите в Amvera про archive failures.'
                )

            tips.append(
                '39% от 25 ГБ ≈ ~10 ГБ — это почти весь старый «полный» диск 10 ГБ. '
                'После увеличения тарифа данные не исчезли: просто стало больше свободного места.'
            )
            tips.append(
                'Чистка action_log/tg_task освободит килобайты–мегабайты. '
                'Чтобы освободить гигабайты — нужен разбор WAL/слотов у Amvera, не VACUUM таблиц ERP.'
            )
        else:
            # SQLite (локальная разработка)
            try:
                page_count = db.session.execute(text('PRAGMA page_count')).scalar()
                page_size = db.session.execute(text('PRAGMA page_size')).scalar()
                total_bytes = int(page_count or 0) * int(page_size or 0)
                db_total = f'{total_bytes / (1024 * 1024):.1f} MB'
            except Exception:
                db_total = 'неизвестно'

            try:
                tables = [
                    dict(r) for r in db.session.execute(text("""
                        SELECT name,
                               CAST(SUM(pgsize) AS INTEGER) AS bytes
                        FROM dbstat
                        WHERE name NOT LIKE 'sqlite_%'
                        GROUP BY name
                        ORDER BY bytes DESC
                        LIMIT 30
                    """)).mappings()
                ]
                for t in tables:
                    t['total'] = f"{(t['bytes'] or 0) / (1024 * 1024):.2f} MB"
                    t['heap'] = t['total']
                    t['indexes'] = '—'
                    t['approx_rows'] = '—'
            except Exception:
                db.session.rollback()
                tables = []
                tips.append('SQLite dbstat недоступен — смотрите только COUNT строк ниже.')

            for tname in count_tables:
                try:
                    n = db.session.execute(text(f'SELECT COUNT(*) FROM "{tname}"')).scalar()
                    row_counts.append({'name': tname, 'count': int(n or 0)})
                except Exception:
                    db.session.rollback()

            tips.append('Локально SQLite: на Amvera картина будет по PostgreSQL — откройте эту же страницу после деплоя.')
    except Exception as exc:
        db.session.rollback()
        error = str(exc)

    return render_template(
        'admin_db_health.html',
        is_pg=is_pg,
        db_total=db_total,
        db_total_bytes=db_total_bytes,
        tables=tables,
        fat_columns=fat_columns,
        row_counts=row_counts,
        tips=tips,
        pg_extra=pg_extra,
        error=error,
    )


@bp.route('/sw.js')
def service_worker():
    response = send_file('static/sw.js', mimetype='application/javascript')
    response.headers['Cache-Control'] = 'no-cache'
    return response

@bp.route('/manifest.json')
def manifest():
    return send_file('static/manifest.json', mimetype='application/json')

@bp.route('/static/icon-192.png')
def app_icon():
    try:
        return send_file('static/icon-192.png')
    except (OSError, FileNotFoundError):
        return "", 404


@bp.route('/favicon.ico')
def favicon_legacy():
    """Legacy favicon path used by search crawlers."""
    try:
        return send_file('static/icon-192.png', mimetype='image/png')
    except (OSError, FileNotFoundError):
        try:
            return send_file('static/img/favicon-knyajestvo.svg', mimetype='image/svg+xml')
        except (OSError, FileNotFoundError):
            return "", 404

@bp.route('/guide')
@login_required
def guide():
    return render_template('guide.html')

@bp.route('/offline')
def offline():
    return render_template('offline.html')

@bp.route('/api/cache-manifest')
@login_required
def cache_manifest():
    # Версию кэша намеренно загрубляем: меняется раз в ~15 минут,
    # а не после каждой записи в ActionLog. Иначе любой POST любого
    # пользователя заставлял всех клиентов синхронно перекачивать
    # десятки тяжёлых страниц и блокировал SQLite write-lock.
    bucket = int(datetime.now().timestamp()) // 900  # 15 минут
    data_version = f"u{current_user.id}_b{bucket}"

    # Прогреваем только лёгкую "оболочку" + ближайшие заказы.
    # Тяжёлые отчёты (expenses/budget/reports/*, cost, crm/*, logs)
    # пользователь открывает редко — незачем грузить их фоном у всех.
    urls = [
        url_for('orders.orders_list'),
        url_for('orders.order_create'),
        url_for('stock.stock_report'),
        url_for('directory.directory'),
        url_for('main.guide')
    ]

    last_orders = (Order.query
                   .filter(Order.is_deleted == False)
                   .order_by(Order.date.desc())
                   .limit(5)
                   .all())
    for o in last_orders:
        urls.append(url_for('orders.order_detail', order_id=o.id))

    response = jsonify({'version': data_version, 'urls': urls})
    response.headers['Cache-Control'] = 'private, max-age=60'
    return response

# ==========================================================
# API ДЛЯ ВИЗУАЛЬНОГО СКЛАДА (КАРТЫ)
# ==========================================================
from app.models import Field, StockBalance, DocumentRow

# Глобальный проброс полей во все HTML шаблоны
@bp.app_context_processor
def inject_global_vars():
    data = {}
    try:
        fields = Field.query.all()
        data['all_nursery_fields'] = sorted(fields, key=natural_key)
    except Exception:
        data['all_nursery_fields'] = []

    # Список статей бюджета — нужен в feed.html для селекта в карточке
    # «расход из ТГ». Считаем лениво (и с try/except), ошибка не должна
    # ломать рендер всего приложения.
    try:
        from app.models import BudgetItem as _BI
        data['all_budget_items'] = _BI.query.order_by(_BI.name).all()
    except Exception:
        data['all_budget_items'] = []

    # Счётчики для плашки-бейджа на вкладке «Дашборд». Логика должна точно
    # совпадать с раскладкой групп на самом дашборде (см. функцию index()),
    # иначе у пользователя «4 в просрочке, а 1 на сегодня» при пустой группе
    # «План на сегодня». Поэтому мы воспроизводим те же три источника:
    #   1) обычные TgTask (без action_type 'anomaly'/'digest'):
    #        deadline < today           → overdue
    #        остальные (NULL / сегодня / будущее) → today  ← см. main.py:843
    #   2) аномалии (только admin/executive):
    #        severity == 'danger'       → overdue  (is_forced_urgent)
    #        остальные                  → today
    #   3) дайджест (только admin/executive, свой): → today
    counts = {'today': 0, 'overdue': 0}
    try:
        # Вне HTTP (TG poller / render_template без request) current_user может быть None.
        if current_user and getattr(current_user, 'is_authenticated', False):
            today = msk_today()
            role = (current_user.role or '')

            # --- 1) Обычные TgTask (уважаем scope видимости как в фиде) ---
            scope = _tg_task_scope_cond(current_user)
            base_tgt = TgTask.query.filter(
                TgTask.status == 'new',
                TgTask.action_type.notin_(['anomaly', 'digest']),
            )
            if scope is not None:
                base_tgt = base_tgt.filter(scope)

            overdue_tgt = base_tgt.filter(
                TgTask.deadline.isnot(None),
                TgTask.deadline < today,
            ).count()
            total_tgt = base_tgt.count()
            today_tgt = max(0, total_tgt - overdue_tgt)
            counts['overdue'] += overdue_tgt
            counts['today'] += today_tgt

            # --- 2) Аномалии: раньше считали только admin/executive; теперь
            # CSV-роли разруливает _role_match, и в ленте блок 6 рендерится
            # для всех ролей. Чтобы бейдж сходился с содержимым ленты,
            # применяем тот же scope_cond к подсчёту. Менеджер увидит в бейдже
            # только те аномалии, которые реально попадают в его ленту
            # (stale_reserved и т.п.), финансовые к нему в подсчёт не попадут.
            anomalies_q = TgTask.query.filter(
                TgTask.status == 'new',
                TgTask.action_type == 'anomaly',
            )
            if scope is not None:
                anomalies_q = anomalies_q.filter(scope)
            anom_danger = anomalies_q.filter(TgTask.severity == 'danger').count()
            anom_total = anomalies_q.count()
            counts['overdue'] += anom_danger
            counts['today'] += max(0, anom_total - anom_danger)

            # --- 3) Персональный дайджест — только для admin/executive ---
            if role in ('admin', 'executive', 'shop_manager'):
                digest_count = TgTask.query.filter(
                    TgTask.status == 'new',
                    TgTask.action_type == 'digest',
                    TgTask.assignee_id == current_user.id,
                ).count()
                counts['today'] += digest_count

            # --- 4) Заявки с витрины (КП + «По запросу» + форма главной) ---
            if role in ('admin', 'user', 'executive'):
                from app.shop_on_request import count_dashboard_site_alerts
                counts['today'] += count_dashboard_site_alerts(role)
    except Exception:
        current_app.logger.exception('dashboard badge counts failed')
    data['dashboard_counts'] = counts
    return data

@bp.route('/api/visual_stock/field/<int:field_id>')
@login_required
def api_field_stock(field_id):
    """Возвращает всё, что реально растет на конкретном поле + резерв/свободно"""
    from app.stock_helpers import get_reserved_map
    rmap = get_reserved_map()
    stocks = StockBalance.query.filter(StockBalance.field_id == field_id, StockBalance.quantity > 0).all()
    items = []
    for s in stocks:
        reserved = int(rmap.get((s.plant_id, s.size_id, s.field_id, s.year), 0) or 0)
        qty = int(s.quantity or 0)
        free = max(0, qty - reserved)
        items.append({
            'plant_id': s.plant_id,
            'plant_name': s.plant.name if s.plant else 'Неизвестно',
            'size_id': s.size_id,
            'size_name': s.size.name if s.size else '-',
            'year': s.year,
            'qty': qty,
            'reserved': reserved,
            'free': free,
        })
    return jsonify({'status': 'ok', 'items': items})


@bp.route('/api/visual_stock/fields_summary')
@login_required
def api_fields_summary():
    """Сводка по всем полям для подписей на карте:
    {field_id: {total, top: [...], last_recount_date, recount_overdue}}

    Поле считается «просроченным по пересчёту», если последний документ
    `field_recount` по нему старше 4 месяцев (≈120 дней) или отсутствует вовсе.
    """
    stocks = (StockBalance.query
              .filter(StockBalance.quantity > 0)
              .all())
    by_field = {}
    for s in stocks:
        if not s.field_id:
            continue
        d = by_field.setdefault(s.field_id, {'total': 0, 'rows': []})
        d['total'] += int(s.quantity or 0)
        d['rows'].append({
            'plant': s.plant.name if s.plant else '—',
            'size': s.size.name if s.size else '',
            'qty': int(s.quantity or 0),
        })

    # Последний пересчёт по каждому полю: max(Document.date) среди строк field_recount
    last_recount = {}
    try:
        rows = (db.session.query(
                    DocumentRow.field_to_id,
                    func.max(Document.date)
                )
                .join(Document, DocumentRow.document_id == Document.id)
                .filter(Document.doc_type == 'field_recount',
                        DocumentRow.field_to_id.isnot(None))
                .group_by(DocumentRow.field_to_id)
                .all())
        for fid, dt in rows:
            last_recount[fid] = dt
    except Exception:
        last_recount = {}

    today = msk_today()
    overdue_cutoff = today - timedelta(days=120)  # ≈ 4 месяца

    # Учитываем все поля из БД, не только те, где есть остатки
    all_fields = Field.query.all()

    result = {}
    for f in all_fields:
        d = by_field.get(f.id, {'total': 0, 'rows': []})
        d['rows'].sort(key=lambda r: r['qty'], reverse=True)
        last_dt = last_recount.get(f.id)
        last_date = None
        overdue = True
        if last_dt is not None:
            try:
                last_date = last_dt.date() if hasattr(last_dt, 'date') else last_dt
                overdue = last_date < overdue_cutoff
            except Exception:
                last_date = None
                overdue = True
        result[f.id] = {
            'total': d['total'],
            'top': d['rows'][:3],
            'last_recount_date': last_date.isoformat() if last_date else None,
            'recount_overdue': bool(overdue),
        }

    return jsonify({'status': 'ok', 'fields': result})

@bp.route('/api/visual_stock/move', methods=['POST'])
@login_required
def api_visual_move():
    """Создает документ перемещения с визуальной карты"""
    from app.utils import get_or_create_stock
    data = request.json
    try:
        qty = int(data.get('qty', 0))
        if qty <= 0:
            return jsonify({'status': 'error', 'message': 'Количество должно быть больше нуля'})

        # 1. Создаем документ
        doc = Document(doc_type='move', user_id=current_user.id, comment="Визуальное перемещение (карта)")
        db.session.add(doc)
        db.session.flush()
        
        # 2. Добавляем строку документа
        row = DocumentRow(
            document_id=doc.id,
            plant_id=data['plant_id'],
            size_id=data['size_id'],
            year=data['year'],
            field_from_id=data['field_from'],
            field_to_id=data['field_to'],
            quantity=qty
        )
        db.session.add(row)
        
        # 3. Меняем остатки физически
        src_stock = get_or_create_stock(data['plant_id'], data['size_id'], data['field_from'], data['year'])
        dest_stock = get_or_create_stock(data['plant_id'], data['size_id'], data['field_to'], data['year'])
        
        # Учитываем резерв: нельзя унести больше, чем свободно (даже если
        # физически на поле столько есть — часть может быть забронирована).
        from app.stock_helpers import compute_reserved
        reserved_src = compute_reserved(int(data['plant_id']), int(data['size_id']),
                                        int(data['field_from']), int(data['year']))
        free_src = max(0, int(src_stock.quantity or 0) - reserved_src)
        if qty > free_src:
            return jsonify({
                'status': 'error',
                'message': f'На исходном поле свободно {free_src} шт '
                           f'(всего {src_stock.quantity}, в резерве {reserved_src}).'
            })

        src_stock.quantity -= qty
        dest_stock.quantity += qty
        # Переносим цены партии в новое поле, если там пусто.
        try:
            if (not dest_stock.purchase_price) and src_stock.purchase_price:
                dest_stock.purchase_price = src_stock.purchase_price
            if (not dest_stock.price) and src_stock.price:
                dest_stock.price = src_stock.price
        except Exception:
            pass
        
        db.session.commit()
        from app.utils import log_action
        log_action(f"Перемещение (Карта): {qty} шт.")
        
        return jsonify({'status': 'ok'})
        
    except Exception as e:
        db.session.rollback()
        return jsonify({'status': 'error', 'message': str(e)})


@bp.route('/api/visual_stock/plants_catalog')
@login_required
def api_visual_plants_catalog():
    """Каталог (растение+размер) для боковой панели карты — источник drag-карточек"""
    from app.models import Plant, Size
    plants = Plant.query.order_by(Plant.name).all()
    sizes = Size.query.order_by(Size.name).all()
    return jsonify({
        'status': 'ok',
        'plants': [{'id': p.id, 'name': p.name} for p in plants],
        'sizes': [{'id': s.id, 'name': s.name} for s in sizes],
    })


@bp.route('/api/visual_stock/income', methods=['POST'])
@login_required
def api_visual_income():
    """Визуальное поступление: drop карточки растения на поле"""
    from app.utils import get_or_create_stock, log_action
    data = request.json or {}
    try:
        qty = int(data.get('qty', 0))
        year = int(data.get('year') or msk_now().year)
        plant_id = int(data['plant_id'])
        size_id = int(data['size_id'])
        field_to = int(data['field_to'])
        if qty <= 0:
            return jsonify({'status': 'error', 'message': 'Количество должно быть больше нуля'})

        doc = Document(doc_type='income', user_id=current_user.id,
                       comment=data.get('comment') or 'Визуальное поступление (карта)')
        db.session.add(doc)
        db.session.flush()

        st = get_or_create_stock(plant_id, size_id, field_to, year)
        st.quantity += qty
        try:
            in_purchase = float(data.get('purchase_price') or 0)
        except (ValueError, TypeError):
            in_purchase = 0
        try:
            in_sell = float(data.get('price') or 0)
        except (ValueError, TypeError):
            in_sell = 0
        try:
            supplier_id = int(data.get('supplier_id') or 0) or None
        except (ValueError, TypeError):
            supplier_id = None
        if supplier_id:
            doc.supplier_id = supplier_id
        if in_sell > 0:
            st.price = in_sell
        row = DocumentRow(
            document_id=doc.id,
            plant_id=plant_id,
            size_id=size_id,
            field_to_id=field_to,
            year=year,
            quantity=qty,
            purchase_price=in_purchase or None,
        )
        db.session.add(row)
        db.session.flush()
        from app.purchase_lots import apply_purchase_lot
        apply_purchase_lot(
            plant_id=plant_id, size_id=size_id, field_id=field_to, year=year,
            quantity=qty, purchase_price=in_purchase, supplier_id=supplier_id,
            document_id=doc.id, document_row_id=row.id, stock=st,
        )

        db.session.commit()
        log_action(f"Поступление (Карта): {qty} шт.")
        return jsonify({'status': 'ok', 'doc_id': doc.id})
    except Exception as e:
        db.session.rollback()
        return jsonify({'status': 'error', 'message': str(e)})


@bp.route('/api/visual_stock/writeoff', methods=['POST'])
@login_required
def api_visual_writeoff():
    """Визуальное списание: клик по позиции на поле -> подтверждение кол-ва"""
    from app.utils import get_or_create_stock, log_action
    if current_user.role not in ('admin', 'user'):
        return jsonify({'status': 'error', 'message': 'Недостаточно прав для списания'})
    data = request.json or {}
    try:
        qty = int(data.get('qty', 0))
        year = int(data['year'])
        plant_id = int(data['plant_id'])
        size_id = int(data['size_id'])
        field_from = int(data['field_from'])
        if qty <= 0:
            return jsonify({'status': 'error', 'message': 'Количество должно быть больше нуля'})

        src_stock = get_or_create_stock(plant_id, size_id, field_from, year)
        if (src_stock.quantity or 0) < qty:
            return jsonify({'status': 'error', 'message': f'На поле осталось всего {src_stock.quantity or 0} шт.'})

        from app.stock_helpers import get_reserved_map
        rmap = get_reserved_map(plant_id=plant_id, size_id=size_id)
        reserved = int(rmap.get((plant_id, size_id, field_from, year), 0) or 0)
        free = max(0, int(src_stock.quantity or 0) - reserved)
        if qty > free:
            return jsonify({'status': 'error', 'message': f'Списание {qty} шт превышает свободный остаток ({free} шт). Резерв по позиции: {reserved} шт.'})

        doc = Document(doc_type='writeoff', user_id=current_user.id,
                       comment=data.get('comment') or 'Визуальное списание (карта)')
        db.session.add(doc)
        db.session.flush()
        db.session.add(DocumentRow(
            document_id=doc.id,
            plant_id=plant_id,
            size_id=size_id,
            field_from_id=field_from,
            year=year,
            quantity=qty,
        ))
        src_stock.quantity -= qty

        db.session.commit()
        log_action(f"Списание (Карта): {qty} шт.")
        return jsonify({'status': 'ok', 'doc_id': doc.id})
    except Exception as e:
        db.session.rollback()
        return jsonify({'status': 'error', 'message': str(e)})


@bp.route('/api/visual_stock/field_recount', methods=['POST'])
@login_required
def api_visual_field_recount():
    """Визуальный пересчёт (изменение остатков) — аналог field_recount из stock.documents"""
    from app.utils import get_or_create_stock, log_action
    if current_user.role == 'user2':
        return jsonify({'status': 'error', 'message': 'Только для менеджера/админа'})
    data = request.json or {}
    try:
        field_id = int(data['field_id'])
        rows = data.get('rows') or []

        # Агрегируем по ключу
        fact_map = {}
        for r in rows:
            try:
                pid = int(r['plant_id'])
                sid = int(r['size_id'])
                yr = int(r['year'])
                fact = int(r['fact_qty'])
            except Exception:
                continue
            if fact < 0:
                return jsonify({'status': 'error', 'message': 'Фактическое количество не может быть отрицательным'})
            fact_map[(pid, sid, yr)] = fact

        if not fact_map:
            return jsonify({'status': 'error', 'message': 'Нет данных для пересчета'})

        from app.models import Field
        field_obj = Field.query.get(field_id)
        doc_comment = f'Пересчет по полю: {field_obj.name if field_obj else field_id} (карта)'

        from app.stock_helpers import get_reserved_map
        rmap = get_reserved_map()

        # Сначала валидируем: пересчёт не должен уводить свободный остаток в минус (fact < reserved)
        for (pid, sid, yr), fact_qty in fact_map.items():
            reserved = int(rmap.get((pid, sid, field_id, yr), 0) or 0)
            if int(fact_qty) < reserved:
                from app.models import Plant as _P, Size as _S
                pl = _P.query.get(pid); sz = _S.query.get(sid)
                name = (pl.name if pl else '') + ((' · ' + sz.name) if sz else '')
                return jsonify({'status': 'error', 'message': f'Пересчёт {fact_qty} шт по позиции «{name}» меньше резерва {reserved} шт.'}), 409

        doc = Document(doc_type='field_recount', user_id=current_user.id, comment=doc_comment)
        db.session.add(doc)
        db.session.flush()

        changed_rows = 0
        for (pid, sid, yr), fact_qty in fact_map.items():
            stock = get_or_create_stock(pid, sid, field_id, yr)
            current_qty = int(stock.quantity or 0)
            delta = int(fact_qty) - current_qty
            if delta == 0:
                continue
            stock.quantity += delta
            db.session.add(DocumentRow(
                document_id=doc.id,
                plant_id=pid,
                size_id=sid,
                field_to_id=field_id,
                year=yr,
                quantity=delta,
                qty_before=current_qty,
            ))
            changed_rows += 1

        if changed_rows == 0:
            db.session.delete(doc)
            db.session.commit()
            return jsonify({'status': 'ok', 'changed': 0, 'message': 'Изменений нет'})

        db.session.commit()
        log_action(f"Карточка пересчета (Карта) #{doc.id} по полю {field_id}")
        # Анализ карточки на расхождения +/- (триггер для админов).
        # Сбой здесь не должен ломать ответ пользователю.
        try:
            from app.anomaly_engine import sync_recount_anomaly_for_doc
            sync_recount_anomaly_for_doc(doc.id)
        except Exception:
            try:
                current_app.logger.exception(
                    'sync_recount_anomaly_for_doc(%s) failed (visual)', doc.id
                )
            except Exception:
                pass
        return jsonify({'status': 'ok', 'doc_id': doc.id, 'changed': changed_rows})
    except Exception as e:
        db.session.rollback()
        return jsonify({'status': 'error', 'message': str(e)})


# =========================================================================
# ====== РЕДАКТОР ВИЗУАЛЬНОЙ КАРТЫ ПОЛЕЙ ==================================
# =========================================================================
# Админ может настроить вид карты: загрузить фоновое фото, переставить и
# изменить размер/форму полей. Координаты храним в процентах от канваса,
# чтобы карта корректно масштабировалась под любое окно.

_MAP_BG_DIR = 'map_backgrounds'
_MAP_BG_ALLOWED = {'.jpg', '.jpeg', '.png', '.webp'}


def _safe_shape(shape_raw):
    """Нормализуем полигон: массив пар чисел [[x,y],...], клампим к 0..100.
    Возвращаем JSON-строку или None (=> фронт нарисует прямоугольник)."""
    if shape_raw in (None, '', [], {}):
        return None
    try:
        points = shape_raw if isinstance(shape_raw, list) else json.loads(shape_raw)
    except Exception:
        return None
    cleaned = []
    for pt in points or []:
        try:
            x = float(pt[0]); y = float(pt[1])
        except (TypeError, ValueError, IndexError):
            continue
        x = max(0.0, min(100.0, x))
        y = max(0.0, min(100.0, y))
        cleaned.append([round(x, 2), round(y, 2)])
    if len(cleaned) < 3:
        return None
    return json.dumps(cleaned)


def _field_to_map_dict(f):
    """Сериализуем поле для карты. Клиент сам подставит авто-сетку, если координат нет."""
    shape = None
    if f.map_shape:
        try:
            shape = json.loads(f.map_shape)
        except Exception:
            shape = None
    return {
        'id': f.id,
        'name': f.name,
        'x': f.map_x,
        'y': f.map_y,
        'w': f.map_w,
        'h': f.map_h,
        'shape': shape,
        'color': f.map_color,
        'z': f.map_z,
        'layout': f.map_layout or None,
    }


_MAP_BG_FIT_ALLOWED = {'contain', 'cover', 'stretch', 'custom'}
_MAP_CANVAS_ASPECTS = {'auto', '16/9', '4/3', '1/1', '21/9', '3/1', '2/1'}
# Координаты полей в процентах канваса. Разрешаем выходить «чуть-чуть» за край —
# это даёт дополнительную рабочую зону без глобального рескейла канваса.
_MAP_FIELD_COORD_MIN = -20.0
_MAP_FIELD_COORD_MAX = 200.0


def _map_settings_payload():
    s = MapSettings.get()
    bg_url = None
    if s.background_path:
        # Важно: сам файл раздаётся через /uploads/<path:filename>
        bg_url = url_for('main.serve_uploaded_file', filename=s.background_path)
    return {
        'background_url': bg_url,
        'bg_width': s.bg_width,
        'bg_height': s.bg_height,
        'bg_opacity': float(s.bg_opacity) if s.bg_opacity is not None else 1.0,
        'bg_fit': (s.bg_fit or 'cover'),
        'bg_offset_x': float(s.bg_offset_x) if s.bg_offset_x is not None else 0.0,
        'bg_offset_y': float(s.bg_offset_y) if s.bg_offset_y is not None else 0.0,
        'bg_scale': float(s.bg_scale) if s.bg_scale is not None else 1.0,
        'bg_rotation': float(s.bg_rotation) if s.bg_rotation is not None else 0.0,
        'canvas_width': int(s.canvas_width) if s.canvas_width else 1600,
        'canvas_aspect': (s.canvas_aspect or 'auto'),
    }


@bp.route('/api/visual_stock/map_config')
@login_required
def api_map_config():
    """Полный снимок карты: фон + layout всех полей."""
    fields = Field.query.all()
    return jsonify({
        'status': 'ok',
        'settings': _map_settings_payload(),
        'fields': [_field_to_map_dict(f) for f in sorted(fields, key=natural_key)],
    })


@bp.route('/api/visual_stock/map_layout', methods=['POST'])
@login_required
def api_map_layout_save():
    """Сохраняем новые координаты/форму/цвет полей. Только админ."""
    if current_user.role != 'admin':
        return jsonify({'status': 'error', 'message': 'Только для администратора'}), 403
    data = request.get_json(silent=True) or {}
    items = data.get('fields') or []
    if not isinstance(items, list):
        return jsonify({'status': 'error', 'message': 'Ожидается массив fields'}), 400

    updated = 0
    try:
        for it in items:
            try:
                fid = int(it.get('id'))
            except (TypeError, ValueError):
                continue
            f = Field.query.get(fid)
            if f is None:
                continue
            # Координаты тоже клампим к канвасу, чтобы клиент не уехал за границы.
            def _num(v, lo, hi, default=None):
                try:
                    x = float(v)
                except (TypeError, ValueError):
                    return default
                return max(lo, min(hi, x))
            f.map_x = _num(it.get('x'), _MAP_FIELD_COORD_MIN, _MAP_FIELD_COORD_MAX, f.map_x)
            f.map_y = _num(it.get('y'), _MAP_FIELD_COORD_MIN, _MAP_FIELD_COORD_MAX, f.map_y)
            f.map_w = _num(it.get('w'), 0.5, _MAP_FIELD_COORD_MAX, f.map_w)
            f.map_h = _num(it.get('h'), 0.5, _MAP_FIELD_COORD_MAX, f.map_h)
            f.map_shape = _safe_shape(it.get('shape'))
            color = it.get('color')
            if isinstance(color, str) and len(color) <= 20:
                f.map_color = color or None
            try:
                f.map_z = int(it.get('z')) if it.get('z') is not None else f.map_z
            except (TypeError, ValueError):
                pass
            # Раскладка карточки — админ выбирает её в редакторе.
            layout = it.get('layout')
            if layout in (None, '', 'auto', 'stack', 'row', 'compact', 'number-only'):
                f.map_layout = layout or None
            updated += 1

        db.session.commit()
        return jsonify({'status': 'ok', 'updated': updated})
    except Exception as e:
        db.session.rollback()
        current_app.logger.exception('map_layout save failed')
        return jsonify({'status': 'error', 'message': str(e)}), 500


@bp.route('/api/visual_stock/map_background', methods=['POST'])
@login_required
def api_map_background_upload():
    """Загрузка фоновой картинки карты. Только админ."""
    if current_user.role != 'admin':
        return jsonify({'status': 'error', 'message': 'Только для администратора'}), 403
    f = request.files.get('file')
    if not f or not f.filename:
        return jsonify({'status': 'error', 'message': 'Файл не передан'}), 400
    ext = os.path.splitext(f.filename)[1].lower()
    if ext not in _MAP_BG_ALLOWED:
        return jsonify({'status': 'error', 'message': f'Недопустимый формат. Разрешены: {", ".join(sorted(_MAP_BG_ALLOWED))}'}), 400

    upload_root = current_app.config['UPLOAD_FOLDER']
    bg_dir = os.path.join(upload_root, _MAP_BG_DIR)
    try:
        os.makedirs(bg_dir, exist_ok=True)
    except Exception as e:
        return jsonify({'status': 'error', 'message': f'Не удалось создать каталог: {e}'}), 500

    # Используем timestamp в имени, чтобы сбить браузерный кэш у клиентов.
    from werkzeug.utils import secure_filename
    base = secure_filename(os.path.splitext(f.filename)[0]) or 'bg'
    fname = f"{base}_{int(datetime.utcnow().timestamp())}{ext}"
    rel_path = f"{_MAP_BG_DIR}/{fname}"
    abs_path = os.path.join(bg_dir, fname)
    try:
        f.save(abs_path)
    except Exception as e:
        return jsonify({'status': 'error', 'message': f'Ошибка сохранения: {e}'}), 500

    # Пытаемся определить натуральные размеры — нужны для корректного aspect-ratio канваса.
    width = height = None
    try:
        from PIL import Image
        with Image.open(abs_path) as im:
            width, height = im.size
    except Exception:
        # Pillow может быть не установлен — фронт в этом случае использует дефолтный aspect 16:9.
        pass

    s = MapSettings.get()
    old_path = s.background_path
    s.background_path = rel_path
    if width and height:
        s.bg_width = int(width)
        s.bg_height = int(height)
    try:
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        return jsonify({'status': 'error', 'message': str(e)}), 500

    # Старый файл больше не нужен — удаляем, чтобы не копить мусор.
    if old_path and old_path != rel_path:
        try:
            old_abs = os.path.join(upload_root, old_path)
            if os.path.isfile(old_abs):
                os.remove(old_abs)
        except Exception:
            pass

    return jsonify({'status': 'ok', 'settings': _map_settings_payload()})


@bp.route('/api/visual_stock/map_background/clear', methods=['POST'])
@login_required
def api_map_background_clear():
    if current_user.role != 'admin':
        return jsonify({'status': 'error', 'message': 'Только для администратора'}), 403
    s = MapSettings.get()
    old_path = s.background_path
    s.background_path = None
    s.bg_width = None
    s.bg_height = None
    try:
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        return jsonify({'status': 'error', 'message': str(e)}), 500
    if old_path:
        try:
            old_abs = os.path.join(current_app.config['UPLOAD_FOLDER'], old_path)
            if os.path.isfile(old_abs):
                os.remove(old_abs)
        except Exception:
            pass
    return jsonify({'status': 'ok', 'settings': _map_settings_payload()})


@bp.route('/api/visual_stock/map_background/transform', methods=['POST'])
@login_required
def api_map_background_transform():
    """Сохраняем параметры отображения фона: fit/offset/scale/rotation/opacity.

    Фото при этом не меняется — меняется только то, как оно показывается внутри канваса.
    Принимает любое подмножество полей; отсутствующие остаются как есть.
    """
    if current_user.role != 'admin':
        return jsonify({'status': 'error', 'message': 'Только для администратора'}), 403
    data = request.get_json(silent=True) or {}

    def _num(v, lo, hi, default):
        try:
            x = float(v)
        except (TypeError, ValueError):
            return default
        if x != x:  # NaN
            return default
        return max(lo, min(hi, x))

    s = MapSettings.get()
    if 'fit' in data:
        fit = str(data.get('fit') or '').strip().lower()
        if fit not in _MAP_BG_FIT_ALLOWED:
            return jsonify({'status': 'error', 'message': f'fit должен быть одним из: {", ".join(sorted(_MAP_BG_FIT_ALLOWED))}'}), 400
        s.bg_fit = fit
    if 'offset_x' in data:
        s.bg_offset_x = _num(data.get('offset_x'), -200.0, 200.0, s.bg_offset_x or 0.0)
    if 'offset_y' in data:
        s.bg_offset_y = _num(data.get('offset_y'), -200.0, 200.0, s.bg_offset_y or 0.0)
    if 'scale' in data:
        s.bg_scale = _num(data.get('scale'), 0.1, 5.0, s.bg_scale or 1.0)
    if 'rotation' in data:
        s.bg_rotation = _num(data.get('rotation'), -180.0, 180.0, s.bg_rotation or 0.0)
    if 'opacity' in data:
        s.bg_opacity = _num(data.get('opacity'), 0.0, 1.0, s.bg_opacity or 1.0)

    try:
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        current_app.logger.exception('map_background transform save failed')
        return jsonify({'status': 'error', 'message': str(e)}), 500
    return jsonify({'status': 'ok', 'settings': _map_settings_payload()})


@bp.route('/api/visual_stock/map_canvas', methods=['POST'])
@login_required
def api_map_canvas_save():
    """Параметры рабочей зоны карты: ширина канваса + соотношение сторон.
    Поля хранятся в процентах от канваса, поэтому при изменении его размеров
    их относительное положение не меняется — меняется только видимый масштаб.
    """
    if current_user.role != 'admin':
        return jsonify({'status': 'error', 'message': 'Только для администратора'}), 403
    data = request.get_json(silent=True) or {}
    s = MapSettings.get()
    if 'width' in data:
        try:
            w = int(float(data.get('width')))
        except (TypeError, ValueError):
            return jsonify({'status': 'error', 'message': 'width должно быть числом'}), 400
        # 600..6000 px — разумный диапазон для рабочей зоны.
        s.canvas_width = max(600, min(6000, w))
    if 'aspect' in data:
        asp = str(data.get('aspect') or '').strip().lower()
        if asp not in _MAP_CANVAS_ASPECTS:
            return jsonify({'status': 'error', 'message': f'aspect должен быть одним из: {", ".join(sorted(_MAP_CANVAS_ASPECTS))}'}), 400
        s.canvas_aspect = asp
    try:
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        current_app.logger.exception('map_canvas save failed')
        return jsonify({'status': 'error', 'message': str(e)}), 500
    return jsonify({'status': 'ok', 'settings': _map_settings_payload()})