from datetime import datetime, timedelta
from flask import Blueprint, render_template, request, redirect, url_for, flash, make_response, current_app
from flask_login import login_required, current_user
from collections import defaultdict
from sqlalchemy import func, inspect, text, or_
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import joinedload
from app.models import (
    db, Order, OrderItem, DiggingLog, Client, Plant, Size, Field, TimeLog, ActionLog,
    DiggingTask, ShipmentPlan, DiggingCalendarMark,
)

# Теги заказов, которые не показываем в «Ждут плана» (сезонный резерв и т.п.).
_LEFT_COLUMN_EXCLUDED_TAGS = frozenset({'весна 2027'})
from app.utils import msk_now, msk_today, log_action, natural_key
import requests # <--- ДОБАВИЛИ ИМПОРТ
import os       # <--- ДОБАВЛЯЕМ ДЛЯ РАБОТЫ С СЕКРЕТАМИ

from app.telegram import send_message as _tg_send

# План выкопки: производство — admin/руководитель/менеджер (user1) / бригадир (user2).
_PLANNING_ROLES = ('admin', 'user', 'user2', 'brigadier', 'executive', 'shop_manager')
# Отгрузки и выходные на календаре — те же роли производства.
_CALENDAR_EDIT_ROLES = ('admin', 'executive', 'user', 'user2', 'brigadier', 'shop_manager')

_MARK_KIND_LABELS = {
    DiggingCalendarMark.KIND_CREW_OFF: 'Выходной рабочей бригады',
    DiggingCalendarMark.KIND_BRIGADIER_OFF: 'Выходной бригадира',
}


def _can_plan_digging(user) -> bool:
    return (getattr(user, 'role', None) or '') in _PLANNING_ROLES


def _can_edit_shipment(user) -> bool:
    return (getattr(user, 'role', None) or '') in _CALENDAR_EDIT_ROLES


def _can_edit_calendar_marks(user) -> bool:
    return _can_edit_shipment(user)


def _item_awaits_shipment(item) -> bool:
    """Позиция ещё не полностью отгружена (есть что везти)."""
    if item is None:
        return False
    qty = int(item.quantity or 0)
    if qty <= 0:
        return False
    return int(item.shipped_quantity or 0) < qty


def _dig_tasks_on_calendar_for_range(first_day, last_day):
    """На сетке календаря — только pending (ещё копать).

    Выкопанные без даты отгрузки — слева в «Ждут плана»;
    с датой отгрузки — красная метка ShipmentPlan, не дублируем слева.
    """
    return (
        DiggingTask.query
        .options(
            joinedload(DiggingTask.item).joinedload(OrderItem.plant),
            joinedload(DiggingTask.item).joinedload(OrderItem.size),
            joinedload(DiggingTask.item).joinedload(OrderItem.field),
            joinedload(DiggingTask.item).joinedload(OrderItem.order).joinedload(Order.client),
        )
        .filter(
            DiggingTask.planned_date >= first_day,
            DiggingTask.planned_date <= last_day,
            DiggingTask.status == 'pending',
        )
        .all()
    )


def _toggle_calendar_mark(planned_date, kind: str, user_id: int | None) -> tuple[bool, str]:
    """Включает/выключает метку дня. True = поставлена, False = снята."""
    if kind not in DiggingCalendarMark.KINDS:
        raise ValueError('bad_kind')
    existing = DiggingCalendarMark.query.filter_by(planned_date=planned_date, kind=kind).first()
    label = _MARK_KIND_LABELS.get(kind, kind)
    if existing:
        db.session.delete(existing)
        return False, label
    db.session.add(DiggingCalendarMark(
        planned_date=planned_date,
        kind=kind,
        created_by_user_id=user_id,
    ))
    return True, label


def _orders_for_shipment_select():
    """Активные заказы для выбора даты отгрузки."""
    rows = (
        Order.query
        .filter(
            Order.is_deleted.is_(False),
            Order.status.in_(['reserved', 'in_progress', 'ready']),
        )
        .order_by(Order.id.desc())
        .limit(300)
        .all()
    )
    return [
        {
            'id': o.id,
            'label': f'#{o.id} — {(o.client.name if o.client else "—")}',
            'client': o.client.name if o.client else '—',
        }
        for o in rows
    ]


def _upsert_shipment_plan(order_id: int, planned_date, comment: str | None, user_id: int | None) -> ShipmentPlan:
    """Одна дата отгрузки на заказ: если уже есть — переносим на новый день."""
    plan = ShipmentPlan.query.filter_by(order_id=order_id).first()
    if plan:
        plan.planned_date = planned_date
        if comment is not None:
            plan.comment = (comment or '')[:500] or None
        plan.created_by_user_id = user_id or plan.created_by_user_id
        return plan
    plan = ShipmentPlan(
        order_id=order_id,
        planned_date=planned_date,
        comment=(comment or '')[:500] or None,
        created_by_user_id=user_id,
    )
    db.session.add(plan)
    return plan


def clear_plan_after_ship(order) -> None:
    """После отгрузки по системе: закрыть план выкопки по полностью
    отгруженным позициям; если заказ целиком отгружен — снять дату
    отгрузки из календаря. Без отдельного commit (в той же транзакции).

    Выкопанные (done) без плана отгрузки — слева в «Ждут плана»;
    с планом отгрузки — только красная метка в календаре.
    """
    if not order:
        return
    fully_shipped_item_ids = [
        it.id for it in (order.items or [])
        if int(it.quantity or 0) > 0
        and int(it.shipped_quantity or 0) >= int(it.quantity or 0)
    ]
    if fully_shipped_item_ids:
        DiggingTask.query.filter(
            DiggingTask.order_item_id.in_(fully_shipped_item_ids),
            DiggingTask.status == 'pending',
        ).update({'status': 'done'}, synchronize_session=False)

    if (order.status or '') == 'shipped':
        for plan in list(ShipmentPlan.query.filter_by(order_id=order.id).all()):
            db.session.delete(plan)


def _is_sqlite_engine() -> bool:
    return db.engine.dialect.name == 'sqlite'


def _table_columns(table_name: str) -> dict:
    """Имя столбца -> метаданные (SQLite и PostgreSQL)."""
    insp = inspect(db.engine)
    if not insp.has_table(table_name):
        return {}
    return {c['name']: c for c in insp.get_columns(table_name)}


def ensure_digging_table_exists():
    """Создает таблицу digging_log или дополняет её столбцами, если схема устарела."""
    insp = inspect(db.engine)
    if not insp.has_table('digging_log'):
        DiggingLog.__table__.create(db.engine)
        return

    existing_cols = _table_columns('digging_log')

    # Только SQLite: в старой схеме order_item_id мог быть NOT NULL
    if _is_sqlite_engine():
        rows = db.session.execute(text("PRAGMA table_info('digging_log')")).fetchall()
        sqlite_cols = {row[1]: row for row in rows}
        if 'order_item_id' in sqlite_cols and sqlite_cols['order_item_id'][3] == 1:
            db.session.execute(text("PRAGMA foreign_keys=OFF"))
            db.session.execute(text("ALTER TABLE digging_log RENAME TO digging_log_old"))
            db.session.execute(text(
                """
                CREATE TABLE digging_log (
                    id INTEGER PRIMARY KEY,
                    date DATE,
                    created_at DATETIME,
                    order_item_id INTEGER,
                    plant_id INTEGER,
                    size_id INTEGER,
                    field_id INTEGER,
                    year INTEGER,
                    user_id INTEGER,
                    quantity INTEGER,
                    status TEXT DEFAULT 'pending'
                )
                """
            ))
            db.session.execute(text(
                "INSERT INTO digging_log (id, date, created_at, order_item_id, plant_id, size_id, field_id, year, user_id, quantity, status) "
                "SELECT id, date, created_at, order_item_id, plant_id, size_id, field_id, year, user_id, quantity, status "
                "FROM digging_log_old"
            ))
            db.session.execute(text("DROP TABLE digging_log_old"))
            db.session.execute(text("PRAGMA foreign_keys=ON"))
            db.session.commit()
            existing_cols = _table_columns('digging_log')

    needed_columns = {
        'plant_id': 'INTEGER',
        'size_id': 'INTEGER',
        'field_id': 'INTEGER',
        'year': 'INTEGER',
    }
    added = False
    for col, col_type in needed_columns.items():
        if col not in existing_cols:
            db.session.execute(text(f"ALTER TABLE digging_log ADD COLUMN {col} {col_type}"))
            added = True
    if added:
        db.session.commit()


def ensure_payment_file_column():
    """Добавляет колонку file_path в таблицу payment, если её там нет."""
    if not inspect(db.engine).has_table('payment'):
        return
    existing_cols = _table_columns('payment')
    if 'file_path' not in existing_cols:
        db.session.execute(text("ALTER TABLE payment ADD COLUMN file_path VARCHAR(255)"))
        db.session.commit()

bp = Blueprint('digging', __name__)

@bp.route('/digging', methods=['GET', 'POST'])
@login_required
def mobile_index():
    # Главная страница бригадира: ввод выкопки по всем активным заказам (без выбора заказа)
    # Собираем суммарный план по каждой комбинации (растение/размер/поле/год)
    ensure_digging_table_exists()

    today_date = msk_today()

    if request.method == 'POST':
        # --- ЗАЩИТА ОТ ДУБЛИКАТОВ ВЫКОПКИ (2 минуты) ---
        cutoff_time = msk_now() - timedelta(minutes=2)
        recent_log = ActionLog.query.filter(
            ActionLog.user_id == current_user.id,
            ActionLog.action.like("Бригадир внес выкопку%"),
            ActionLog.date >= cutoff_time
        ).first()

        if recent_log:
            flash('Вы уже сохраняли выкопку только что. Подождите пару минут, чтобы случайно не задвоить данные.', 'warning')
            return redirect(url_for('digging.mobile_index'))
        # -----------------------------------------------

        # Обработка формы выкопки — теперь по конкретным заданиям диспетчерской на сегодня
        try:
            count_saved = 0
            tg_total_qty = 0
            orders_just_ready = set()
            affected_items = {}  # {item_id: OrderItem}
            tasks_to_check = set()
            # Для Telegram-отчёта: агрегируем по (order_id, plant_id, size_id) — поля в отчёт не попадают.
            tg_added_by_pos = {}  # {(order_id, plant_id, size_id): qty_added_in_submit}
            tg_order_ids = set()
            # Список созданных DiggingLog — нужен для хука apply_planned_consume_for_log
            new_logs = []

            for key, val in request.form.items():
                if not key.startswith('qty_task_'):
                    continue
                if not val or not str(val).strip():
                    continue
                try:
                    task_id = int(key.replace('qty_task_', ''))
                    qty_dig = int(val)
                except (ValueError, TypeError):
                    continue
                if qty_dig <= 0:
                    continue

                task = DiggingTask.query.get(task_id)
                # Разрешаем вносить факт по задачам на сегодня ИЛИ просроченным (planned_date < today).
                # Будущие (завтра и позже) бригадиру трогать нельзя — их в форме быть не должно вовсе.
                if not task or task.status == 'done' or task.planned_date > today_date:
                    continue
                item = task.item
                if not item or item.order.is_deleted:
                    continue

                ordered_total = item.quantity or 0
                dug_before = item.dug_total or 0
                left_to_dig = ordered_total - dug_before
                if qty_dig > left_to_dig:
                    flash(
                        f'❌ Нельзя выкопать {qty_dig} шт. для {item.plant.name} · {item.size.name} '
                        f'(осталось {left_to_dig} шт.). Строка пропущена.',
                        'danger'
                    )
                    continue

                log = DiggingLog(
                    date=today_date,
                    order_item_id=item.id,
                    plant_id=item.plant_id,
                    size_id=item.size_id,
                    field_id=item.field_id,
                    year=item.year,
                    user_id=current_user.id,
                    quantity=qty_dig,
                    status='approved'
                )
                db.session.add(log)
                new_logs.append(log)
                count_saved += 1
                tg_total_qty += qty_dig

                pos_key = (item.order_id, item.plant_id, item.size_id)
                tg_added_by_pos[pos_key] = tg_added_by_pos.get(pos_key, 0) + qty_dig
                tg_order_ids.add(item.order_id)

                affected_items[item.id] = item
                tasks_to_check.add(task.id)

            # Пересчет dug_quantity по затронутым позициям
            if affected_items:
                item_ids = list(affected_items.keys())
                dug_agg = db.session.query(
                    DiggingLog.order_item_id, func.sum(DiggingLog.quantity)
                ).filter(
                    DiggingLog.order_item_id.in_(item_ids),
                    DiggingLog.status != 'rejected'
                ).group_by(DiggingLog.order_item_id).all()
                dug_map = {r[0]: int(r[1] or 0) for r in dug_agg}

                for item in affected_items.values():
                    item.dug_quantity = dug_map.get(item.id, 0)
                    old_status = item.order.status
                    item.order.refresh_status_by_dug()
                    if old_status != 'ready' and item.order.status == 'ready':
                        orders_just_ready.add(item.order)

            # Автозакрытие заданий: задание done, если по позиции выкопано >= planned_qty
            for tid in tasks_to_check:
                t = DiggingTask.query.get(tid)
                if not t:
                    continue
                dug_for_item = (t.item.dug_total or 0) if t.item else 0
                if dug_for_item >= (t.planned_qty or 0):
                    t.status = 'done'

            if count_saved > 0:
                db.session.commit()
                flash(f'Записано позиций: {count_saved}. Спасибо за работу!', 'success')
                log_action(f"Бригадир внес выкопку ({count_saved} строк)")

                # Хук: для каждой новой выкопки создаём плановое списание
                # ВиУМ по тех.карте (plant, size). Если карты нет — просто
                # пропускаем; выкопка не должна падать из-за ВиУМ.
                try:
                    from app import vium_techcard
                    planned_total = 0
                    for nlog in new_logs:
                        planned_total += vium_techcard.apply_planned_consume_for_log(nlog)
                    if planned_total:
                        db.session.commit()
                except Exception:
                    db.session.rollback()
                    try:
                        current_app.logger.exception(
                            'vium_techcard.apply_planned_consume_for_log failed'
                        )
                    except Exception:
                        pass

                # Триггер: «начали копать заказ без счёта». Шлём один раз
                # на заказ (dedup_key=order). Менеджеру (по created_by_user_id)
                # и админам/исполнителям (по роли).
                try:
                    from app.anomaly_engine import check_digging_started_without_invoice
                    for oid in tg_order_ids:
                        check_digging_started_without_invoice(oid)
                except Exception:
                    try:
                        current_app.logger.exception(
                            'check_digging_started_without_invoice failed'
                        )
                    except Exception:
                        pass

                # --- Telegram-отчёт по выкопке (формат E.3) ---
                if tg_order_ids:
                    def _pct(a, b):
                        return int(round((a or 0) * 100 / b)) if b else 0

                    def _icon(dug, ordered):
                        if ordered and dug >= ordered:
                            return "✅"
                        if dug and dug > 0:
                            return "⏳"
                        return "❌"

                    # Telegram на мобиле использует пропорциональный шрифт — выравнивание
                    # пробелами не работает. Поэтому форматируем «человеческим» образом:
                    # короткие разделители, жирные числа, без «дырок» слева.
                    divider = "━━━━━━━━━━━━━"
                    msg_lines = [
                        f"🚜 <b>{current_user.username}</b> · выкопка {today_date.strftime('%d.%m')}",
                    ]

                    for order_id in sorted(tg_order_ids):
                        order = Order.query.get(order_id)
                        if not order:
                            continue
                        client_name = order.client.name if order.client else "—"

                        # Все позиции заказа — нужны для итога по заказу целиком.
                        order_items = OrderItem.query.filter_by(order_id=order_id).all()

                        # Агрегация по (plant_id, size_id): одна строка на позицию в отчёте.
                        pos_map = {}
                        for oi in order_items:
                            key = (oi.plant_id, oi.size_id)
                            if key not in pos_map:
                                pos_map[key] = {
                                    'plant_name': oi.plant.name if oi.plant else '—',
                                    'size_name': oi.size.name if oi.size else '—',
                                    'ordered': 0,
                                    'dug': 0,
                                }
                            pos_map[key]['ordered'] += oi.quantity or 0
                            pos_map[key]['dug'] += oi.dug_quantity or 0

                        order_total_ordered = sum(p['ordered'] for p in pos_map.values())
                        order_total_dug = sum(p['dug'] for p in pos_map.values())

                        # В отчёт пишем ВСЕ позиции заказа: для тронутых — с пометкой «+N»,
                        # для остальных — текущий прогресс, чтобы было видно общий расклад по заказу.
                        rows = []
                        for (p_id, s_id), pos in pos_map.items():
                            added = tg_added_by_pos.get((order_id, p_id, s_id), 0)
                            rows.append({**pos, 'added': added})

                        # Нужно хоть одно тронутое по заказу, иначе заказ в отчёт не идёт вовсе.
                        if not any(r['added'] > 0 for r in rows):
                            continue

                        rows.sort(key=lambda r: (
                            0 if r['added'] > 0 else 1,  # тронутые сверху
                            (r['plant_name'] or '').lower(),
                            natural_key(r['size_name'] or '')
                        ))

                        msg_lines.append("")
                        msg_lines.append(f"🏷 <b>{client_name}</b> · #Заказ-{order_id}")
                        msg_lines.append(divider)
                        for p in rows:
                            icon = _icon(p['dug'], p['ordered'])
                            pct = _pct(p['dug'], p['ordered'])
                            title = f"🌳 <b>{p['plant_name']} {p['size_name']}</b>"
                            if p['added'] > 0:
                                # Тронутая позиция: сверху — «Выкопано N», снизу — общий прогресс.
                                msg_lines.append(f"{title}  <b>Выкопано {p['added']}</b>")
                                msg_lines.append(
                                    f"   └ {p['dug']}/{p['ordered']} ({pct}%) {icon}"
                                )
                            else:
                                # Нетронутая: одна строка, светлее — чтобы не тянула внимание.
                                msg_lines.append(
                                    f"{title}  <i>{p['dug']}/{p['ordered']} ({pct}%) {icon}</i>"
                                )
                        msg_lines.append(divider)
                        opct = _pct(order_total_dug, order_total_ordered)
                        msg_lines.append(
                            f"📦 По заказу: <b>{order_total_dug}/{order_total_ordered}</b> ({opct}%)"
                        )

                    msg_lines.append("")
                    msg_lines.append(f"📊 <b>Итого сегодня: {tg_total_qty} шт.</b>")
                    _tg_send("\n".join(msg_lines), chat_type="orders")

                # Заказ готов к отгрузке
                for r_order in orders_just_ready:
                    ready_msg = f"✅ <b>Заказ № {r_order.id} готов к отгрузке!</b> Клиент {r_order.client.name}"
                    _tg_send(ready_msg, chat_type="orders")

            else:
                flash('Вы ничего не ввели.', 'warning')
        except Exception as e:
            db.session.rollback()
            flash(f'Ошибка: {e}', 'danger')

        return redirect(url_for('digging.mobile_index'))

    # GET: показываем задания диспетчерской на сегодня + просроченные (которые ещё не закрыты).
    # Завтрашние и более поздние задания бригадиру не показываем — чтобы не копал вперёд плана.
    today_tasks = (
        DiggingTask.query.options(
            joinedload(DiggingTask.item).joinedload(OrderItem.plant),
            joinedload(DiggingTask.item).joinedload(OrderItem.size),
            joinedload(DiggingTask.item).joinedload(OrderItem.field),
            joinedload(DiggingTask.item).joinedload(OrderItem.order).joinedload(Order.client),
        )
        .filter(
            DiggingTask.planned_date <= today_date,
            DiggingTask.status != 'done',
            DiggingTask.item.has(OrderItem.order.has(Order.is_deleted == False)),
        )
        .all()
    )

    item_ids = list({t.order_item_id for t in today_tasks if t.item})
    dug_by_item = {}
    today_by_item = {}
    if item_ids:
        dug_rows = (
            db.session.query(
                DiggingLog.order_item_id,
                func.coalesce(func.sum(DiggingLog.quantity), 0),
            )
            .filter(
                DiggingLog.order_item_id.in_(item_ids),
                DiggingLog.status != 'rejected',
            )
            .group_by(DiggingLog.order_item_id)
            .all()
        )
        dug_by_item = {iid: int(qty or 0) for iid, qty in dug_rows}
        today_rows = (
            db.session.query(
                DiggingLog.order_item_id,
                func.coalesce(func.sum(DiggingLog.quantity), 0),
            )
            .filter(
                DiggingLog.order_item_id.in_(item_ids),
                DiggingLog.date == today_date,
                DiggingLog.status != 'rejected',
            )
            .group_by(DiggingLog.order_item_id)
            .all()
        )
        today_by_item = {iid: int(qty or 0) for iid, qty in today_rows}

    tasks_view = []
    for t in today_tasks:
        item = t.item
        if not item:
            continue
        # Если позиция уже выкопана полностью — нет смысла держать её в форме.
        ordered = item.quantity or 0
        # Как OrderItem.dug_total: заполненное поле важнее суммы лога.
        if item.dug_quantity and int(item.dug_quantity) > 0:
            dug_total = int(item.dug_quantity)
        else:
            dug_total = dug_by_item.get(item.id, 0)
        if ordered and dug_total >= ordered:
            continue
        fact_today = today_by_item.get(item.id, 0)
        is_overdue = t.planned_date < today_date
        days_overdue = (today_date - t.planned_date).days if is_overdue else 0
        tasks_view.append({
            'id': t.id,
            'planned_date': t.planned_date,
            'planned_qty': t.planned_qty,
            'comment': t.comment,
            'plant_name': item.plant.name if item.plant else '—',
            'size_name': item.size.name if item.size else '—',
            'field_name': item.field.name if item.field else '—',
            'year': item.year,
            'order_id': item.order_id,
            'client_name': item.order.client.name if item.order and item.order.client else '—',
            'ordered': ordered,
            'dug_total': dug_total,
            'fact_today': int(fact_today),
            'already_before_today': max(0, dug_total - int(fact_today)),
            'left_to_dig': max(0, ordered - dug_total),
            'is_overdue': is_overdue,
            'days_overdue': days_overdue,
        })

    # Сортировка: сначала просроченные (самые старые сверху), затем сегодняшние.
    # Внутри одинакового статуса — натуральная сортировка по растению/размеру/полю/году.
    tasks_view.sort(key=lambda r: (
        0 if r['is_overdue'] else 1,
        r['planned_date'],
        r['plant_name'].lower(),
        natural_key(r['size_name']),
        natural_key(r['field_name']),
        r['year'] or 0,
    ))

    overdue_count = sum(1 for r in tasks_view if r['is_overdue'])

    return render_template('digging/digging_form.html',
                           tasks=tasks_view,
                           today=today_date,
                           overdue_count=overdue_count)


@bp.route('/digging/order/<int:order_id>', methods=['GET', 'POST'])
@login_required
def mobile_order(order_id):
    # Оставлен для совместимости (но не используется в новом UI)
    return redirect(url_for('digging.mobile_index'))

def _digging_report_log_options():
    """Eager-load для строк отчёта — без N+1 в шаблоне."""
    return (
        joinedload(DiggingLog.user),
        joinedload(DiggingLog.plant),
        joinedload(DiggingLog.size),
        joinedload(DiggingLog.field),
        joinedload(DiggingLog.item).joinedload(OrderItem.plant),
        joinedload(DiggingLog.item).joinedload(OrderItem.size),
        joinedload(DiggingLog.item).joinedload(OrderItem.field),
        joinedload(DiggingLog.item).joinedload(OrderItem.order).joinedload(Order.client),
    )


def _load_digging_report_logs(target_date):
    return (
        DiggingLog.query.options(*_digging_report_log_options())
        .filter(
            or_(
                DiggingLog.date == target_date,
                (DiggingLog.date < target_date) & (DiggingLog.order_item_id == None),
            )
        )
        .order_by(DiggingLog.order_item_id.nullsfirst(), DiggingLog.created_at.desc())
        .all()
    )


@bp.route('/digging/report', methods=['GET', 'POST'])
@login_required
def manager_report():
    # Отчет для менеджера: Просмотр и правка выкопки за дату
    # По умолчанию сегодня
    date_str = request.args.get('date')
    if date_str:
        target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
    else:
        target_date = msk_now().date()

    # Обработка правок (POST)
    if request.method == 'POST':
        try:
            action = (request.form.get('action') or '').strip()
            changed_count = 0

            orders_just_ready = set() # Создаем множество для отлова готовых заказов

            def recalc_affected(p_id, s_id, f_id, y, oi_id=None):
                """Вспомогательная функция для пересчета выкопанного по затронутым товарам"""
                items =[]
                if oi_id:
                    it = OrderItem.query.get(oi_id)
                    if it: items.append(it)
                else:
                    items = OrderItem.query.join(Order).filter(
                        Order.status.in_(['reserved', 'in_progress', 'ready']),
                        Order.is_deleted == False,
                        OrderItem.plant_id == p_id,
                        OrderItem.size_id == s_id,
                        OrderItem.field_id == f_id,
                        OrderItem.year == y
                    ).all()
                
                for it in items:
                    total_dug = db.session.query(func.sum(DiggingLog.quantity))\
                        .filter(
                            DiggingLog.order_item_id == it.id,
                            DiggingLog.status != 'rejected'
                        ).scalar() or 0
                    it.dug_quantity = total_dug
                    
                    # Отслеживаем изменение статуса именно при привязке
                    old_status = it.order.status
                    it.order.refresh_status_by_dug()
                    new_status = it.order.status
                    
                    if old_status != 'ready' and new_status == 'ready':
                        orders_just_ready.add(it.order)

            # 0) Добавление строки админом (без отправки в Telegram)
            if action == 'add_log_admin':
                if current_user.role != 'admin':
                    flash('Доступ запрещен', 'danger')
                    return redirect(url_for('digging.manager_report', date=target_date))

                try:
                    add_item_id = int(request.form.get('add_order_item_id') or 0)
                    add_qty = int(request.form.get('add_quantity') or 0)
                except (TypeError, ValueError):
                    flash('Проверьте позицию и количество.', 'warning')
                    return redirect(url_for('digging.manager_report', date=target_date))

                if add_item_id <= 0 or add_qty <= 0:
                    flash('Количество должно быть больше 0.', 'warning')
                    return redirect(url_for('digging.manager_report', date=target_date))

                item = OrderItem.query.get(add_item_id)
                if not item or not item.order or item.order.is_deleted:
                    flash('Позиция заказа не найдена.', 'warning')
                    return redirect(url_for('digging.manager_report', date=target_date))

                max_left = (item.quantity or 0) - (item.dug_total or 0)
                if add_qty > max_left:
                    flash(
                        f'Нельзя добавить {add_qty} шт. (осталось {max_left} шт. по позиции).',
                        'danger'
                    )
                    return redirect(url_for('digging.manager_report', date=target_date))

                add_log = DiggingLog(
                    date=target_date,
                    order_item_id=item.id,
                    plant_id=item.plant_id,
                    size_id=item.size_id,
                    field_id=item.field_id,
                    year=item.year,
                    user_id=current_user.id,
                    quantity=add_qty,
                    status='approved'
                )
                db.session.add(add_log)
                db.session.flush()
                recalc_affected(item.plant_id, item.size_id, item.field_id, item.year, item.id)
                try:
                    from app import vium_techcard
                    vium_techcard.apply_planned_consume_for_log(add_log)
                except Exception:
                    current_app.logger.exception('vium_techcard.apply_planned_consume_for_log (admin add) failed')
                db.session.commit()
                flash('Строка добавлена администратором.', 'success')
                log_action(
                    f"Админ добавил строку выкопки: заказ #{item.order_id}, "
                    f"{item.plant.name if item.plant else 'позиция'} {add_qty} шт. за {target_date}"
                )
                return redirect(url_for('digging.manager_report', date=target_date))

            # 1) Удаление строк
            for key in request.form.keys():
                if not key.startswith('delete_'): continue
                log_id = int(key.split('_')[1])
                log_entry = DiggingLog.query.get(log_id)
                if log_entry and (log_entry.status == 'pending' or current_user.role == 'admin'):
                    p_id, s_id, f_id, y = log_entry.plant_id, log_entry.size_id, log_entry.field_id, log_entry.year
                    oi_id = log_entry.order_item_id

                    # Снимаем плановое списание ВиУМ ДО удаления лога,
                    # чтобы не потерять каскад по FK.
                    try:
                        from app import vium_techcard
                        vium_techcard.delete_planned_for_log(log_entry.id)
                    except Exception:
                        current_app.logger.exception('vium_techcard.delete_planned_for_log failed')

                    db.session.delete(log_entry)
                    db.session.flush() # Применяем удаление для честного пересчета сумм
                    
                    # Пересчитываем все позиции, которые могли использовать этот лог
                    recalc_affected(p_id, s_id, f_id, y, oi_id)
                    changed_count += 1

            # 2) Редактирование количества
            for key, val in request.form.items():
                if not key.startswith('log_qty_'): continue
                log_id = int(key.split('_')[2])
                new_qty = int(val)

                log_entry = DiggingLog.query.get(log_id)
                # Только в статусе pending или админ может править запись
                if log_entry and (log_entry.status == 'pending' or current_user.role == 'admin') and log_entry.quantity != new_qty:
                    log_entry.quantity = new_qty
                    log_entry.status = 'approved'
                    db.session.flush() # Применяем изменение перед пересчетом

                    recalc_affected(log_entry.plant_id, log_entry.size_id, log_entry.field_id, log_entry.year, log_entry.order_item_id)
                    # Перерасчёт плановых ВиУМ-расходов под новое qty
                    try:
                        from app import vium_techcard
                        vium_techcard.replace_planned_for_log(log_entry)
                    except Exception:
                        current_app.logger.exception('vium_techcard.replace_planned_for_log failed')
                    changed_count += 1

            # 3) Привязка незакрепленных записей к заказам (распределение)
            for key, val in request.form.items():
                if not key.startswith('assign_'): continue
                log_id = int(key.split('_')[1])
                try:
                    target_item_id = int(val)
                except (TypeError, ValueError):
                    continue

                log_entry = DiggingLog.query.get(log_id)
                if log_entry and log_entry.order_item_id != target_item_id:
                    p_id, s_id, f_id, y = log_entry.plant_id, log_entry.size_id, log_entry.field_id, log_entry.year
                    
                    log_entry.order_item_id = target_item_id
                    log_entry.status = 'approved'
                    db.session.flush()
                    
                    # Пересчитываем обе "стороны" (Откуда ушло нераспределенное и куда пришло распределенное)
                    recalc_affected(p_id, s_id, f_id, y, None) 
                    recalc_affected(p_id, s_id, f_id, y, target_item_id) 

                    changed_count += 1

            db.session.commit()
            if changed_count > 0:
                flash(f'Обновлено записей: {changed_count}', 'success')
                log_action(f"Менеджер обновил {changed_count} запись(ей) выкопки за {target_date}")
                
                # --- ОТПРАВКА В ТЕЛЕГРАМ ГОТОВЫХ ЗАКАЗОВ ---
                for r_order in orders_just_ready:
                    ready_msg = f"✅ <b>Заказ № {r_order.id} готов к отгрузке!</b>\n👤 Клиент: {r_order.client.name}\n\n📦 <b>Состав заказа:</b>\n"
                    
                    # Проходимся по всем позициям в готовом заказе
                    for item in r_order.items:
                        p_name = item.plant.name if item.plant else "Неизвестно"
                        s_name = item.size.name if item.size else "-"
                        ready_msg += f"— {p_name} ({s_name}): {item.quantity} шт.\n"
                        
                    _tg_send(ready_msg, chat_type="orders")
                # ------------------------------------------
                
            else:
                flash('Изменений не найдено', 'info')
                log_action(f"Менеджер открыл отчет по выкопке за {target_date}, но изменений не было")

        except Exception as e:
            db.session.rollback()
            flash(f'Ошибка сохранения: {e}', 'danger')

        return redirect(url_for('digging.manager_report', date=target_date))

    # GET: логи за дату + прошлые нераспределённые (без ensure schema на каждый запрос)
    try:
        logs = _load_digging_report_logs(target_date)
    except OperationalError as oe:
        if 'digging_log.plant_id' in str(oe) or 'digging_log.size_id' in str(oe) or 'digging_log.field_id' in str(oe) or 'digging_log.year' in str(oe):
            ensure_digging_table_exists()
            logs = _load_digging_report_logs(target_date)
        else:
            raise

    # Кандидаты для незакреплённых: один запрос вместо N+1
    candidates = {}
    unassigned_logs = []
    key_set = set()
    for log in logs:
        if log.order_item_id:
            continue
        if not (log.plant_id and log.size_id and log.field_id and log.year):
            continue
        unassigned_logs.append(log)
        key_set.add((log.plant_id, log.size_id, log.field_id, log.year))

    if key_set:
        plant_ids = {k[0] for k in key_set}
        size_ids = {k[1] for k in key_set}
        field_ids = {k[2] for k in key_set}
        years = {k[3] for k in key_set}
        items = (
            OrderItem.query
            .options(joinedload(OrderItem.order).joinedload(Order.client))
            .join(Order)
            .filter(
                Order.status.in_(['reserved', 'in_progress', 'ready']),
                Order.is_deleted == False,
                OrderItem.plant_id.in_(plant_ids),
                OrderItem.size_id.in_(size_ids),
                OrderItem.field_id.in_(field_ids),
                OrderItem.year.in_(years),
            )
            .all()
        )
        by_key = defaultdict(list)
        for it in items:
            key = (it.plant_id, it.size_id, it.field_id, it.year)
            if key in key_set:
                by_key[key].append(it)
        for log in unassigned_logs:
            candidates[log.id] = by_key.get(
                (log.plant_id, log.size_id, log.field_id, log.year), []
            )

    admin_add_items = []
    if current_user.role == 'admin':
        open_items = (
            OrderItem.query
            .options(
                joinedload(OrderItem.plant),
                joinedload(OrderItem.size),
                joinedload(OrderItem.field),
                joinedload(OrderItem.order).joinedload(Order.client),
            )
            .join(Order)
            .filter(
                Order.status.in_(['reserved', 'in_progress', 'ready']),
                Order.is_deleted == False,
            )
            .order_by(Order.id.desc(), OrderItem.id.desc())
            .all()
        )
        for it in open_items:
            # dug_quantity — колонка; dug_total иначе делает отдельный SUM-запрос
            dug = int(it.dug_quantity or 0)
            left_qty = int((it.quantity or 0) - dug)
            if left_qty <= 0:
                continue
            admin_add_items.append({
                'id': it.id,
                'order_id': it.order_id,
                'client_name': it.order.client.name if it.order and it.order.client else '—',
                'plant_name': it.plant.name if it.plant else '—',
                'size_name': it.size.name if it.size else '—',
                'field_name': it.field.name if it.field else '—',
                'year': it.year,
                'left_qty': left_qty,
            })

    return render_template(
        'digging/digging_report.html',
        logs=logs,
        target_date=target_date,
        candidates=candidates,
        admin_add_items=admin_add_items
    )


@bp.route('/digging/analytics', methods=['GET'])
@login_required
def analytics():
    # Аналитика по выкопке и рабочим часам
    end_date = msk_now().date()
    start_date = end_date - timedelta(days=30)

    date_from = request.args.get('from')
    date_to = request.args.get('to')
    if date_from:
        try: start_date = datetime.strptime(date_from, '%Y-%m-%d').date()
        except ValueError: pass
    if date_to:
        try: end_date = datetime.strptime(date_to, '%Y-%m-%d').date()
        except ValueError: pass

    # 1) Копавшие и часы «коп» из табеля (только hours_spec / hours_spec_over)
    from app.utils import timesheet_digging_stats_by_date, timelog_date_str
    dig_stats = timesheet_digging_stats_by_date(start_date, end_date)

    # 2) Суммы выкопки по дням (нужны до списка дней на оси X)
    dug = db.session.query(
        DiggingLog.date,
        func.sum(DiggingLog.quantity).label('qty')
    ).filter(
        DiggingLog.date >= start_date,
        DiggingLog.date <= end_date,
        DiggingLog.status != 'rejected'
    ).group_by(DiggingLog.date).all()

    dug_map = { (r.date.strftime('%Y-%m-%d') if hasattr(r.date, 'strftime') else str(r.date)): int(r.qty or 0) for r in dug }

    # 3) Список дней на графике: были часы копки ИЛИ есть выкопка.
    days = []
    cur = start_date
    while cur <= end_date:
        cur_str = cur.strftime('%Y-%m-%d')
        day_stats = dig_stats.get(cur_str) or {}
        has_diggers = bool(day_stats.get('diggers'))
        if has_diggers or cur_str in dug_map:
            days.append(cur)
        cur += timedelta(days=1)

    labels = [d.strftime('%d.%m') for d in days]
    diggers_per_day = []
    dig_hours_per_day = []
    for d in days:
        st = dig_stats.get(timelog_date_str(d)) or {}
        diggers_per_day.append(len(st.get('diggers') or ()))
        dig_hours_per_day.append(round(float(st.get('dig_hours') or 0), 1))
    dug_per_day = [dug_map.get(d.strftime('%Y-%m-%d'), 0) for d in days]

    # КПД: шт на 1 копавшего и шт на 1 час копки.
    # Нет копавших / часов копки — None, чтобы линия на графике прервалась.
    efficiency_per_day = []
    efficiency_per_hour = []
    for d_qty, diggers_n, dig_h in zip(dug_per_day, diggers_per_day, dig_hours_per_day):
        if diggers_n > 0:
            efficiency_per_day.append(round(d_qty / diggers_n, 1))
        else:
            efficiency_per_day.append(None)
        if dig_h > 0:
            efficiency_per_hour.append(round(d_qty / dig_h, 1))
        else:
            efficiency_per_hour.append(None)

    # 4) Разбивка по видам растений (без размеров)
    plant_rows = db.session.query(
        DiggingLog.date,
        Plant.name,
        func.sum(DiggingLog.quantity).label('qty')
    ).join(Plant, DiggingLog.plant_id == Plant.id)
    plant_rows = plant_rows.filter(
        DiggingLog.date >= start_date,
        DiggingLog.date <= end_date,
        DiggingLog.status != 'rejected'
    ).group_by(DiggingLog.date, Plant.name).all()

    # Группируем данные в словарь { 'YYYY-MM-DD': { 'Растение': кол-во } }
    plant_data_map = {}
    for r in plant_rows:
        d_str = r.date.strftime('%Y-%m-%d') if hasattr(r.date, 'strftime') else str(r.date)
        if d_str not in plant_data_map:
            plant_data_map[d_str] = {}
        plant_data_map[d_str][r.name] = int(r.qty or 0)

    plant_names = sorted({r.name for r in plant_rows})[:10]
    palette =['#3366CC','#DC3912','#FF9900','#109618','#990099','#0099C6','#DD4477','#66AA00','#B82E2E','#316395']
    plant_series =[]
    plant_totals = {}
    
    for idx, plant in enumerate(plant_names):
        data =[]
        total = 0
        for d in days:
            d_str = d.strftime('%Y-%m-%d')
            qty = plant_data_map.get(d_str, {}).get(plant, 0)
            data.append(qty)
            total += qty
            
        plant_series.append({
            'label': plant,
            'data': data,
            'borderColor': palette[idx % len(palette)],
            'backgroundColor': palette[idx % len(palette)],
            'fill': False,
            'hidden': True,
            'yAxisID': 'y1',
        })
        plant_totals[plant] = total

    plant_totals_list = sorted([{'plant': k, 'total': v} for k, v in plant_totals.items()],
        key=lambda x: x['total'],
        reverse=True
    )

    # Итоги: дни на графике — с часами копки или выкопкой; среднее по выкопке — только где выкопано > 0
    active_days_count = len(days)
    days_with_digging = sum(1 for q in dug_per_day if q > 0)
    total_dug = sum(dug_per_day)
    total_digger_days = sum(diggers_per_day)
    total_dig_hours = round(sum(dig_hours_per_day), 1)

    # Средний КПД шт/чел по дням, где были копавшие и КПД > 0
    eff_valid = [e for e in efficiency_per_day if e is not None and e > 0]
    avg_efficiency_by_day = round(sum(eff_valid) / len(eff_valid), 1) if eff_valid else 0
    peak_efficiency = max(eff_valid) if eff_valid else 0

    summary = {
        'days': active_days_count,
        'days_with_digging': days_with_digging,
        'total_workers': total_digger_days,
        'total_dig_hours': total_dig_hours,
        'total_dug': total_dug,
        'avg_dug_per_day': int(round(total_dug / days_with_digging)) if days_with_digging > 0 else 0,
        'avg_dug_per_worker': round(total_dug / total_digger_days, 1) if total_digger_days > 0 else 0,
        'avg_dug_per_dig_hour': round(total_dug / total_dig_hours, 1) if total_dig_hours > 0 else 0,
        'avg_efficiency_by_day': avg_efficiency_by_day,
        'peak_efficiency': peak_efficiency,
    }

    chart_data = {
        'labels': labels,
        'workers': diggers_per_day,
        'digHours': dig_hours_per_day,
        'dug': dug_per_day,
        'efficiency': efficiency_per_day,
        'efficiencyPerHour': efficiency_per_hour,
        'plantSeries': plant_series,
    }

    return render_template('digging/digging_analytics.html',
                           chart_data=chart_data,
                           plant_totals=plant_totals_list,
                           start_date=start_date,
                           end_date=end_date,
                           summary=summary)

from app.models import DiggingTask # Убедись, что импортировал новую модель в начале файла

from datetime import timedelta # Убедись, что это импортировано

import calendar
from datetime import timedelta
from sqlalchemy import func
from app.models import DiggingTask, Order, OrderItem
from app.utils import msk_today, MONTH_NAMES

def _can_send_dig_plan(user) -> bool:
    from app.dig_plan_chat import _can_send
    return _can_send(user)


@bp.route('/digging/plan-chat', methods=['GET', 'POST'])
@login_required
def dig_plan_chat_preview():
    """Прогон сообщения в чат продаж: те же текст и кнопки, без мини-приложения."""
    if not _can_send_dig_plan(current_user):
        return redirect(url_for('main.index'))
    from app.dig_plan_chat import send_week
    notice = ''
    if request.method == 'POST':
        try:
            ok, err = send_week()
        except Exception as exc:
            ok, err = False, str(exc)
        if ok:
            notice = 'Снимок ушёл в группу продаж (TG_CHAT_ID_ORDERS).'
        else:
            notice = f'В чат не отправилось: {err}'
    return render_template('digging/plan_chat_preview.html', notice=notice)


@bp.route('/digging/plan-chat.png')
@login_required
def dig_plan_chat_image():
    if not _can_send_dig_plan(current_user):
        return redirect(url_for('main.index'))
    from flask import Response
    from app.dig_plan_chat import render_plan_shot
    try:
        png = render_plan_shot()
    except Exception as exc:
        return Response(str(exc), status=500, mimetype='text/plain; charset=utf-8')
    resp = Response(png, mimetype='image/png')
    resp.headers['Cache-Control'] = 'no-store'
    return resp


def build_planning_weeks(center_monday, weeks_before=8, weeks_after=8):
    """Те же недели, что рисует экран «План выкопки»."""
    today = msk_today()
    first_monday = center_monday - timedelta(weeks=weeks_before)
    last_sunday = center_monday + timedelta(weeks=weeks_after, days=6)
    tasks = _dig_tasks_on_calendar_for_range(first_monday, last_sunday)
    ship_plans = (
        ShipmentPlan.query
        .options(joinedload(ShipmentPlan.order).joinedload(Order.items))
        .filter(
            ShipmentPlan.planned_date >= first_monday,
            ShipmentPlan.planned_date <= last_sunday,
        )
        .all()
    )
    ships_by_date = {}
    for sp in ship_plans:
        o = sp.order
        if not o or o.is_deleted:
            continue
        if (o.status or '') in ('shipped', 'canceled', 'ghost'):
            continue
        plant_qty = sum(int(it.quantity or 0) for it in (o.items or []))
        ships_by_date.setdefault(sp.planned_date, []).append({
            'id': sp.id,
            'order_id': o.id,
            'client': o.client.name if o.client else '—',
            'qty': plant_qty,
            'comment': sp.comment or '',
        })
    for dkey in ships_by_date:
        ships_by_date[dkey].sort(key=lambda g: (g['client'].lower(), g['order_id']))
    day_marks = (
        DiggingCalendarMark.query
        .filter(
            DiggingCalendarMark.planned_date >= first_monday,
            DiggingCalendarMark.planned_date <= last_sunday,
        )
        .all()
    )
    marks_by_date = {}
    for mk in day_marks:
        marks_by_date.setdefault(mk.planned_date, set()).add(mk.kind)

    weeks_data = []
    prev_month_label = None
    total_weeks = weeks_before + 1 + weeks_after
    for w in range(total_weeks):
        week_start = first_monday + timedelta(weeks=w)
        week_end = week_start + timedelta(days=6)
        days_arr = []
        for offset in range(7):
            d = week_start + timedelta(days=offset)
            day_tasks = [t for t in tasks if t.planned_date == d]
            orders_map = {}
            for t in day_tasks:
                oi = t.item
                o = oi.order if oi else None
                if not o:
                    continue
                grp = orders_map.setdefault(o.id, {
                    'order_id': o.id,
                    'client': o.client.name if o.client else '—',
                    'total_qty': 0,
                    'tasks_count': 0,
                    'items': [],
                })
                grp['total_qty'] += t.planned_qty or 0
                grp['tasks_count'] += 1
                grp['items'].append({
                    'plant': oi.plant.name if oi.plant else '—',
                    'size': oi.size.name if oi.size else '—',
                    'field': oi.field.name if oi.field else '—',
                    'qty': t.planned_qty or 0,
                    'comment': t.comment or '',
                })
            orders_groups = sorted(orders_map.values(), key=lambda g: (-g['total_qty'], g['client']))
            clients_summary = [
                {'client': g['client'], 'qty': g['total_qty'], 'order_id': g['order_id']}
                for g in orders_groups
            ]
            day_ships = ships_by_date.get(d, [])
            kinds = marks_by_date.get(d, set())
            days_arr.append({
                'date_obj': d,
                'date_str': d.strftime('%Y-%m-%d'),
                'day': d.day,
                'is_today': d == today,
                'is_weekend': d.weekday() >= 5,
                'tasks_count': len(day_tasks),
                'total_plants': sum((t.planned_qty or 0) for t in day_tasks),
                'orders_groups': orders_groups,
                'clients_summary': clients_summary,
                'shipments': day_ships,
                'shipments_count': len(day_ships),
                'crew_off': DiggingCalendarMark.KIND_CREW_OFF in kinds,
                'brigadier_off': DiggingCalendarMark.KIND_BRIGADIER_OFF in kinds,
            })
        month_changed = False
        month_label = None
        m_key = (week_start.year, week_start.month)
        if prev_month_label != m_key:
            month_changed = True
            month_label = f'{MONTH_NAMES.get(week_start.month, "")} {week_start.year}'
            prev_month_label = m_key
        weeks_data.append({
            'index': w,
            'start': week_start,
            'end': week_end,
            'iso_year': week_start.isocalendar()[0],
            'iso_week': week_start.isocalendar()[1],
            'days': days_arr,
            'month_changed': month_changed,
            'month_label': month_label,
            'is_current_week': week_start == (today - timedelta(days=today.weekday())),
            'contains_today': week_start <= today <= week_end,
        })
    return weeks_data


@bp.route('/digging/planning', methods=['GET', 'POST'])
@login_required
def digging_planning():
    if not _can_plan_digging(current_user):
        return redirect(url_for('main.index'))

    can_ship = _can_edit_shipment(current_user)

    if request.method == 'POST':
        action = request.form.get('action')
        
        # Перетаскивание заказа на календарь
        if action == 'create_order_tasks':
            item_ids = request.form.getlist('item_id[]')
            qtys = request.form.getlist('qty[]')
            date_str = request.form.get('planned_date')
            comment = request.form.get('comment')
            
            target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
            added_count = 0
            
            for i_id, q_str in zip(item_ids, qtys):
                q = int(q_str) if q_str.isdigit() else 0
                if q > 0:
                    task = DiggingTask(
                        order_item_id=int(i_id),
                        planned_date=target_date,
                        planned_qty=q,
                        comment=comment,
                        created_by_user_id=current_user.id
                    )
                    db.session.add(task)
                    added_count += 1
            
            if added_count > 0:
                db.session.commit()
                flash(f'Задания на {target_date.strftime("%d.%m.%Y")} успешно добавлены!', 'success')
            
        elif action == 'delete_task':
            task = DiggingTask.query.get(request.form.get('task_id'))
            if task:
                db.session.delete(task)
                db.session.commit()
                flash('Задание отменено, объем вернулся в заказ.', 'info')

        elif action == 'create_shipment':
            if not can_ship:
                flash('Добавлять дату отгрузки могут админ, руководитель и user.', 'danger')
                return redirect(url_for('digging.digging_planning'))
            try:
                order_id = int(request.form.get('order_id') or 0)
                date_str = (request.form.get('planned_date') or '').strip()
                target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
            except (TypeError, ValueError):
                flash('Укажите заказ и дату отгрузки.', 'danger')
                return redirect(url_for('digging.digging_planning'))
            order = Order.query.get(order_id)
            if not order or order.is_deleted or (order.status or '') in ('canceled', 'ghost'):
                flash('Заказ не найден или закрыт.', 'danger')
                return redirect(url_for('digging.digging_planning'))
            comment = (request.form.get('comment') or '').strip()
            _upsert_shipment_plan(order.id, target_date, comment, current_user.id)
            db.session.commit()
            flash(
                f'Отгрузка заказа #{order.id} ({order.client.name if order.client else "—"}) '
                f'на {target_date.strftime("%d.%m.%Y")}.',
                'success',
            )
            return redirect(url_for('digging.digging_planning'))

        elif action == 'delete_shipment':
            if not can_ship:
                flash('Недостаточно прав', 'danger')
                return redirect(url_for('digging.digging_planning'))
            plan = ShipmentPlan.query.get(request.form.get('shipment_id'))
            if plan:
                oid = plan.order_id
                db.session.delete(plan)
                db.session.commit()
                flash(f'Дата отгрузки заказа #{oid} снята.', 'info')
            return redirect(url_for('digging.digging_planning'))

        elif action == 'toggle_day_mark':
            if not _can_edit_calendar_marks(current_user):
                flash('Менять выходные могут админ, руководитель и user.', 'danger')
                return redirect(url_for('digging.digging_planning'))
            kind = (request.form.get('kind') or '').strip()
            date_str = (request.form.get('planned_date') or '').strip()
            try:
                target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
            except ValueError:
                flash('Укажите дату.', 'danger')
                return redirect(url_for('digging.digging_planning'))
            try:
                enabled, label = _toggle_calendar_mark(target_date, kind, current_user.id)
            except ValueError:
                flash('Неизвестный тип метки.', 'danger')
                return redirect(url_for('digging.digging_planning'))
            db.session.commit()
            flash(
                f'{label}: {"отмечен" if enabled else "снят"} {target_date.strftime("%d.%m.%Y")}.',
                'success' if enabled else 'info',
            )
            return redirect(url_for('digging.digging_planning'))
                
        return redirect(url_for('digging.digging_planning'))

    # 1. СОБИРАЕМ ЗАКАЗЫ ДЛЯ ЛЕВОЙ КОЛОНКИ (Ждут распределения)
    # ready тоже: если после полной выкопки в заказ добавили объём, статус
    # мог остаться «Готов», а копать ещё есть.
    # Не слева: тег «Весна 2027»; объём уже в плане выкопки; дата отгрузки уже в плане.
    active_orders = (
        Order.query
        .options(
            joinedload(Order.tag),
            joinedload(Order.shipment_plans),
            joinedload(Order.items).joinedload(OrderItem.digging_tasks),
            joinedload(Order.items).joinedload(OrderItem.plant),
            joinedload(Order.items).joinedload(OrderItem.size),
            joinedload(Order.items).joinedload(OrderItem.field),
            joinedload(Order.client),
        )
        .filter(
            Order.status.in_(['reserved', 'in_progress', 'ready']),
            Order.is_deleted == False,
            Order.archived_at.is_(None),
        )
        .order_by(Order.date)
        .all()
    )
    orders_to_plan = []

    for o in active_orders:
        tag_name = ((o.tag.name if o.tag else '') or '').strip().lower()
        if tag_name in _LEFT_COLUMN_EXCLUDED_TAGS:
            continue

        has_ship_plan = bool(o.shipment_plans)
        left_for_order = 0
        awaiting_ship = 0  # выкопано, отгрузка ещё не в плане — только слева
        items_preview = []
        for i in o.items:
            planned_qty = sum((t.planned_qty or 0) for t in i.digging_tasks if t.status == 'pending')
            qty = int(i.quantity or 0)
            dug = int(i.dug_total or 0)
            shipped = int(i.shipped_quantity or 0)
            left_to_plan = qty - dug - planned_qty
            unshipped = max(0, qty - shipped)
            if left_to_plan > 0:
                # Ещё не стоит в плане выкопки → слева.
                left_for_order += left_to_plan
                items_preview.append({
                    'plant': i.plant.name if i.plant else '—',
                    'size': i.size.name if i.size else '—',
                    'field': i.field.name if i.field else '—',
                    'left': left_to_plan,
                    'total': qty,
                    'dug': dug,
                    'planned': planned_qty,
                    'awaiting_ship': False,
                })
            elif dug > 0 and unshipped > 0 and not has_ship_plan:
                # Выкопано, даты отгрузки в плане ещё нет → слева.
                # Если отгрузка уже в календаре — карточку не рисуем.
                awaiting_ship += unshipped
                items_preview.append({
                    'plant': i.plant.name if i.plant else '—',
                    'size': i.size.name if i.size else '—',
                    'field': i.field.name if i.field else '—',
                    'left': unshipped,
                    'total': qty,
                    'dug': dug,
                    'planned': planned_qty,
                    'awaiting_ship': True,
                })

        if left_for_order > 0 or awaiting_ship > 0:
            o.left_to_plan = left_for_order if left_for_order > 0 else awaiting_ship
            o.awaiting_ship_only = left_for_order == 0 and awaiting_ship > 0
            o.items_preview = items_preview
            orders_to_plan.append(o)

    # 2. ГЕНЕРИРУЕМ СКРОЛЛ-ЛЕНТУ КАЛЕНДАРЯ ПО НЕДЕЛЯМ
    # Центральная неделя — параметр ?center=YYYY-MM-DD (понедельник). Если
    # параметра нет — берём текущую неделю. Лента из 17 недель (8 до + центр
    # + 8 после) — этого с запасом хватает на видимые ±2 недели и ещё на
    # прокрутку без релоадов.
    today = msk_today()
    weeks_before = 8
    weeks_after = 8

    center_str = request.args.get('center')
    center_monday = None
    if center_str:
        try:
            d = datetime.strptime(center_str, '%Y-%m-%d').date()
            center_monday = d - timedelta(days=d.weekday())
        except Exception:
            center_monday = None
    if center_monday is None:
        center_monday = today - timedelta(days=today.weekday())

    weeks_data = build_planning_weeks(center_monday, weeks_before=weeks_before, weeks_after=weeks_after)

    center_index = weeks_before  # позиция центральной недели

    resp = make_response(render_template('digging/planning.html',
                           orders_to_plan=orders_to_plan,
                           weeks=weeks_data,
                           center_index=center_index,
                           today=today,
                           today_iso=today.strftime('%Y-%m-%d'),
                           center_monday_iso=center_monday.strftime('%Y-%m-%d'),
                           prev_center_iso=(center_monday - timedelta(weeks=weeks_before)).strftime('%Y-%m-%d'),
                           next_center_iso=(center_monday + timedelta(weeks=weeks_after)).strftime('%Y-%m-%d'),
                           current_year=center_monday.year,
                           month_name=MONTH_NAMES.get(center_monday.month, ''),
                           can_edit_shipment=can_ship,
                           ship_orders=_orders_for_shipment_select() if can_ship else []))
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    return resp

# API: Форма ПРИ ПЕРЕТАСКИВАНИИ заказа на календарь
@bp.route('/api/digging/order_plan_form/<int:order_id>/<date_str>')
@login_required
def get_order_plan_form(order_id, date_str):
    order = Order.query.get_or_404(order_id)
    items_html = ""
    
    for i in order.items:
        planned_qty = sum((t.planned_qty or 0) for t in i.digging_tasks if t.status == 'pending')
        left_to_plan = int(i.quantity or 0) - int(i.dug_total or 0) - planned_qty
        
        if left_to_plan > 0:
            items_html += f"""
            <div class="d-flex justify-content-between align-items-center mb-2 p-2 border rounded bg-light">
                <div style="line-height: 1.2;">
                    <input type="hidden" name="item_id[]" value="{i.id}">
                    <strong class="text-dark">{i.plant.name}</strong><br>
                    <small class="text-muted">{i.size.name if i.size else '—'} | Поле {i.field.name if i.field else '—'}</small>
                </div>
                <div style="width: 100px;">
                    <label class="small text-muted text-center w-100 mb-0">Осталось: {left_to_plan}</label>
                    <input type="number" name="qty[]" class="form-control form-control-sm text-center fw-bold border-success text-success" value="{left_to_plan}" min="0" max="{left_to_plan}">
                </div>
            </div>
            """
            
    if not items_html:
        return "<div class='alert alert-success'>Весь объем по этому заказу уже распределен!</div>"
        
    date_formatted = datetime.strptime(date_str, "%Y-%m-%d").strftime("%d.%m.%Y")
    
    form_html = f"""
    <form method="POST" action="/digging/planning" hx-boost="false">
        <input type="hidden" name="action" value="create_order_tasks">
        <input type="hidden" name="planned_date" value="{date_str}">
        <div class="mb-3 text-center">
            <h5 class="fw-bold text-primary mb-1">Заказ #{order.id} ({order.client.name})</h5>
            <span class="badge bg-success fs-6">Назначаем выкопку на: {date_formatted}</span>
        </div>
        <div class="mb-3" style="max-height: 300px; overflow-y: auto;">
            {items_html}
        </div>
        <div class="mb-3">
            <input type="text" name="comment" class="form-control" placeholder="Комментарий бригадиру (напр: копать первыми)...">
        </div>
        <button type="submit" class="btn btn-success w-100 fw-bold py-2"><i class="fas fa-save me-2"></i> Сохранить в план</button>
    </form>
    """
    return form_html

def _render_day_details_html(target_date):
    """Рендерит HTML для модалки «план на день». Вынесено, чтобы один и
    тот же рендер использовать и при первичной загрузке, и при массовом
    удалении (свап в ту же модалку без её закрытия)."""
    tasks = DiggingTask.query.filter_by(planned_date=target_date, status='pending').all()
    ships = (
        ShipmentPlan.query
        .filter_by(planned_date=target_date)
        .order_by(ShipmentPlan.id.asc())
        .all()
    )
    mark_kinds = {
        m.kind
        for m in DiggingCalendarMark.query.filter_by(planned_date=target_date).all()
    }
    crew_off = DiggingCalendarMark.KIND_CREW_OFF in mark_kinds
    brigadier_off = DiggingCalendarMark.KIND_BRIGADIER_OFF in mark_kinds
    date_formatted = target_date.strftime("%d.%m.%Y")
    date_str = target_date.strftime("%Y-%m-%d")
    can_ship = _can_edit_shipment(current_user)
    can_marks = _can_edit_calendar_marks(current_user)

    marks_html = ""
    if crew_off or brigadier_off or can_marks:
        chips = []
        if crew_off:
            chips.append(
                '<span class="badge rounded-pill px-3 py-2" style="background:#f472b6;color:#fff;">'
                'Выходной бригады</span>'
            )
        if brigadier_off:
            chips.append(
                '<span class="badge rounded-pill px-3 py-2" style="background:#facc15;color:#713f12;">'
                'Выходной бригадира</span>'
            )
        chips_html = ' '.join(chips) if chips else '<span class="text-muted small">Выходных нет</span>'
        toggles = ''
        if can_marks:
            def _toggle_btn(kind, active, label, color):
                action_label = 'Снять' if active else 'Отметить'
                return f"""
                <form method="POST" action="/digging/planning" hx-boost="false" class="m-0">
                    <input type="hidden" name="action" value="toggle_day_mark">
                    <input type="hidden" name="kind" value="{kind}">
                    <input type="hidden" name="planned_date" value="{date_str}">
                    <button type="submit" class="btn btn-sm {'btn-outline-secondary' if active else 'btn-outline-dark'}"
                            style="border-color:{color};color:{color};">
                        {action_label}: {label}
                    </button>
                </form>
                """
            toggles = f"""
            <div class="d-flex flex-wrap gap-2 mt-2">
                {_toggle_btn(DiggingCalendarMark.KIND_CREW_OFF, crew_off, 'бригада', '#db2777')}
                {_toggle_btn(DiggingCalendarMark.KIND_BRIGADIER_OFF, brigadier_off, 'бригадир', '#a16207')}
            </div>
            """
        marks_html = f"""
        <div class="mb-3 p-3 rounded border" style="background:#fafafa;">
            <div class="small text-muted text-uppercase fw-bold mb-2">Выходные</div>
            <div class="d-flex flex-wrap gap-2 align-items-center">{chips_html}</div>
            {toggles}
        </div>
        """

    ships_html = ""
    if ships:
        cards = ""
        for sp in ships:
            o = sp.order
            if not o or o.is_deleted or (o.status or '') in ('shipped', 'canceled', 'ghost'):
                continue
            client = o.client.name if o.client else '—'
            comment_html = (
                f'<div class="small text-muted mt-1"><i class="fas fa-comment-dots me-1"></i>{sp.comment}</div>'
            ) if sp.comment else ''
            del_btn = ''
            if can_ship:
                del_btn = f"""
                <form method="POST" action="/digging/planning" hx-boost="false" class="m-0"
                      onsubmit="return confirm('Снять дату отгрузки заказа #{o.id}?');">
                    <input type="hidden" name="action" value="delete_shipment">
                    <input type="hidden" name="shipment_id" value="{sp.id}">
                    <button type="submit" class="btn btn-link text-danger p-0" title="Снять дату отгрузки">
                        <i class="fas fa-trash-alt"></i>
                    </button>
                </form>
                """
            cards += f"""
            <div class="card mb-2 border-0 shadow-sm border-start border-4 border-danger">
                <div class="card-body p-3 d-flex justify-content-between align-items-start gap-2">
                    <div>
                        <div class="small text-danger text-uppercase fw-bold mb-1">
                            <i class="fas fa-truck me-1"></i>Отгрузка
                        </div>
                        <div class="fw-bold text-dark">Заказ #{o.id} · {client}</div>
                        {comment_html}
                    </div>
                    {del_btn}
                </div>
            </div>
            """
        ships_html = f"""
        <div class="mb-3">
            <div class="d-flex justify-content-between align-items-center mb-2">
                <h6 class="fw-bold text-danger m-0"><i class="fas fa-truck me-1"></i>Отгрузки на этот день</h6>
                <span class="badge bg-danger">{len(ships)}</span>
            </div>
            {cards}
        </div>
        """

    add_ship_btn = ''
    if can_ship:
        add_ship_btn = f"""
        <button type="button" class="btn btn-outline-danger btn-sm fw-bold js-open-shipment-form"
                data-date="{date_str}">
            <i class="fas fa-truck me-1"></i>Добавить отгрузку
        </button>
        """

    if not tasks and not ships and not crew_off and not brigadier_off and not can_marks:
        return (
            f"<div id='dayDetailsBody' data-date='{date_str}'>"
            f"<div class='text-center p-4 text-muted'>"
            f"<h5 class='fw-bold'>{date_formatted}</h5>"
            f"<p class='mb-3'>На этот день заданий нет. Перетащите сюда заказ.</p>"
            f"{add_ship_btn}"
            f"</div></div>"
        )

    if not tasks and not ships:
        return (
            f"<div id='dayDetailsBody' data-date='{date_str}'>"
            f"<div class='mb-2'><h5 class='fw-bold text-dark m-0'>{date_formatted}</h5></div>"
            f"{marks_html}"
            f"<div class='d-flex justify-content-end'>{add_ship_btn}</div>"
            f"</div>"
        )

    total_qty = sum(t.planned_qty or 0 for t in tasks)

    cards_html = ""
    for t in tasks:
        comment_html = (
            f'<div class="mt-3 bg-warning bg-opacity-10 border border-warning p-2 rounded small text-dark">'
            f'<i class="fas fa-comment-dots text-warning me-1"></i> {t.comment}</div>'
        ) if t.comment else ''

        cards_html += f"""
        <div class="card mb-3 border-0 shadow-sm border-start border-4 border-success js-task-card" data-task-id="{t.id}">
            <div class="card-body p-3">
                <div class="d-flex justify-content-between align-items-start mb-2 pb-2 border-bottom gap-2">
                    <label class="d-flex align-items-center gap-2 flex-grow-1" style="cursor:pointer;">
                        <input type="checkbox"
                               class="form-check-input js-task-check"
                               name="task_ids[]"
                               value="{t.id}"
                               style="width:18px;height:18px;margin:0;">
                        <span class="small text-muted text-uppercase fw-bold">
                            Заказ #{t.item.order_id} <span class="mx-1">&bull;</span> {t.item.order.client.name}
                        </span>
                    </label>
                    <button type="button"
                            class="btn btn-link text-danger p-0 m-0 js-task-delete-one"
                            data-task-id="{t.id}"
                            title="Снять это задание">
                        <i class="fas fa-trash-alt"></i>
                    </button>
                </div>

                <div class="d-flex justify-content-between align-items-start mt-2">
                    <div>
                        <div class="fw-bold text-dark lh-1 mb-2" style="font-size: 1.15rem;">
                            {t.item.plant.name} <span class="badge bg-light text-dark border ms-1" style="font-size: 0.9rem; vertical-align: middle;">{t.item.size.name}</span>
                        </div>
                        <div class="badge bg-secondary px-2 py-1 shadow-sm fw-normal">
                            <i class="fas fa-map-marker-alt opacity-75 me-1"></i>Поле {t.item.field.name if t.item.field else '—'}
                        </div>
                    </div>
                    <div class="text-end">
                        <div class="small text-muted text-uppercase fw-bold mb-1">План:</div>
                        <h4 class="fw-bold text-success mb-0">{t.planned_qty} <span class="fs-6 text-muted fw-normal">шт</span></h4>
                    </div>
                </div>

                {comment_html}
            </div>
        </div>
        """

    dig_block = ""
    if tasks:
        dig_block = f"""
        <div class="d-flex justify-content-between align-items-center mb-3 flex-wrap gap-2">
          <div>
            <h5 class="fw-bold text-dark m-0">План выкопки на {date_formatted}</h5>
            <div class="small text-muted">{len(tasks)} задан. · {total_qty} шт</div>
          </div>
          <div class="d-flex align-items-center gap-2 flex-wrap">
            {add_ship_btn}
            <label class="d-flex align-items-center gap-2 small text-muted" style="cursor:pointer;">
              <input type="checkbox" class="form-check-input js-task-check-all" style="width:16px;height:16px;margin:0;">
              Выбрать все
            </label>
            <button type="button" class="btn btn-danger btn-sm fw-bold js-task-delete-bulk" disabled>
              <i class="fas fa-trash-alt me-1"></i>Удалить выбранные (<span class="js-selected-count">0</span>)
            </button>
          </div>
        </div>
        {cards_html}
        """
    else:
        dig_block = f"""
        <div class="d-flex justify-content-between align-items-center mb-3 flex-wrap gap-2">
          <div>
            <h5 class="fw-bold text-dark m-0">{date_formatted}</h5>
            <div class="small text-muted">Плана выкопки нет</div>
          </div>
          {add_ship_btn}
        </div>
        """

    header_html = f"""
    <div id='dayDetailsBody' data-date='{date_str}'>
      {marks_html}
      {ships_html}
      {dig_block}
    </div>
    """
    return header_html


# API: Детализация при КЛИКЕ на ячейку календаря
@bp.route('/api/digging/day_details/<date_str>')
@login_required
def get_day_details(date_str):
    target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
    return _render_day_details_html(target_date)


# API: массовое удаление задач за один день. Принимает task_ids[] + date.
# В ответ отдаёт свежий HTML детализации дня, чтобы модалка НЕ закрывалась,
# а просто обновилась на месте.
@bp.route('/api/digging/day_tasks_bulk_delete', methods=['POST'])
@login_required
def digging_day_tasks_bulk_delete():
    if not _can_plan_digging(current_user):
        return ("forbidden", 403)

    date_str = request.form.get('date_str') or ''
    raw_ids = request.form.getlist('task_ids[]') or request.form.getlist('task_ids')
    try:
        target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
    except Exception:
        return ("bad date", 400)

    task_ids = []
    for raw in raw_ids:
        try:
            task_ids.append(int(raw))
        except (TypeError, ValueError):
            continue

    deleted = 0
    if task_ids:
        tasks = DiggingTask.query.filter(
            DiggingTask.id.in_(task_ids),
            DiggingTask.planned_date == target_date,
            DiggingTask.status == 'pending'
        ).all()
        for t in tasks:
            db.session.delete(t)
            deleted += 1
        if deleted:
            db.session.commit()

    return _render_day_details_html(target_date)


# API: перенос всего плана с одной даты на другую (drag ячейки календаря).
# Возвращает JSON; клиент после успеха перезагружает страницу, чтобы
# перерисовать сетку с новыми позициями.
@bp.route('/api/digging/day_move', methods=['POST'])
@login_required
def digging_day_move():
    if not _can_plan_digging(current_user):
        return ({"ok": False, "error": "forbidden"}, 403)

    from_str = (request.form.get('from_date') or '').strip()
    to_str = (request.form.get('to_date') or '').strip()
    try:
        from_date = datetime.strptime(from_str, '%Y-%m-%d').date()
        to_date = datetime.strptime(to_str, '%Y-%m-%d').date()
    except Exception:
        return ({"ok": False, "error": "bad_date"}, 400)

    if from_date == to_date:
        return {"ok": True, "moved": 0, "skipped": "same_date"}

    tasks = DiggingTask.query.filter_by(planned_date=from_date, status='pending').all()
    moved = 0
    for t in tasks:
        t.planned_date = to_date
        moved += 1
    if moved:
        db.session.commit()

    return {
        "ok": True,
        "moved": moved,
        "from": from_str,
        "to": to_str,
    }

@bp.route('/api/digging/unplan_order', methods=['POST'])
@login_required
def digging_unplan_order():
    """Снять с плана все pending-задания одного заказа на дату."""
    if not _can_plan_digging(current_user):
        return ({"ok": False, "error": "forbidden"}, 403)

    date_str = (request.form.get('date_str') or request.form.get('from_date') or '').strip()
    try:
        order_id = int(request.form.get('order_id') or 0)
        target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
    except (TypeError, ValueError):
        return ({"ok": False, "error": "bad_params"}, 400)

    if order_id <= 0:
        return ({"ok": False, "error": "bad_order"}, 400)

    tasks = (
        DiggingTask.query
        .join(OrderItem, DiggingTask.order_item_id == OrderItem.id)
        .filter(
            OrderItem.order_id == order_id,
            DiggingTask.planned_date == target_date,
            DiggingTask.status == 'pending',
        )
        .all()
    )
    deleted = 0
    for t in tasks:
        db.session.delete(t)
        deleted += 1
    if deleted:
        db.session.commit()

    return {
        "ok": True,
        "deleted": deleted,
        "order_id": order_id,
        "date": date_str,
    }

