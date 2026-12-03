import io
import re
import os
import calendar
from datetime import datetime, date, timedelta
from decimal import Decimal
from werkzeug.utils import secure_filename
from flask import Blueprint, render_template, request, redirect, url_for, flash, send_file, current_app, jsonify, send_from_directory
from flask_login import login_required, current_user
from sqlalchemy import func, or_, and_, cast, String
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side 
from openpyxl.utils import get_column_letter

from app.models import (
    db, Expense, ExpenseBudgetLine, BudgetItem, BudgetPlan, CashflowPlan, Employee, UnitCostOverride,
    Plant, StockBalance, Order, OrderItem, Field, Payment, Document, DocumentRow, Size,
    Client, PaymentInvoice, Project, ProjectItem, ProjectPottingLog, ProjectPottingDayMeta,
    ProjectPottingRecountLine, ProjectBudget, ChatExpenseMessage, AppSetting,
)
from app.utils import (
    msk_now, msk_today, log_action, natural_key, create_pdf_response, MONTH_NAMES,
    timelog_date_str, timesheet_workers_count_by_date, timesheet_workers_count_on_date,
    get_or_create_stock,
)
from app.services import (
    calculate_cost_data, calculate_container_cost_data, calculate_investor_debt,
    get_detailed_stock_at_year_end, get_bed_field_ids, get_container_field_ids,
    get_cost_container_project_ids, save_cost_container_project_ids,
    build_container_cost_table_rows,
    container_code_from_size_name, container_rate_for,
)

bp = Blueprint('finance', __name__)


def _expenses_list_args_from_request() -> dict:
    """Фильтры реестра расходов для redirect после POST (из return_* или URL)."""
    args = {'tab': 'expenses'}

    def _pick(*names):
        for n in names:
            v = request.form.get(n)
            if v not in (None, ''):
                return v
            v = request.args.get(n)
            if v not in (None, ''):
                return v
        return None

    start = _pick('return_start_date', 'start_date')
    end = _pick('return_end_date', 'end_date')
    item = _pick('return_filter_item', 'filter_item')
    typ = _pick('return_filter_type', 'filter_type')
    split = _pick('return_filter_split', 'filter_split')
    q = _pick('return_q', 'q')
    if start:
        args['start_date'] = start
    if end:
        args['end_date'] = end
    if item:
        args['filter_item'] = item
    if typ:
        args['filter_type'] = typ
    if split:
        args['filter_split'] = split
    if q:
        args['q'] = q
    return args


def _redirect_expenses_list(**extra):
    args = _expenses_list_args_from_request()
    args.update({k: v for k, v in extra.items() if v is not None})
    return redirect(url_for('finance.expenses', **args))


def _shared_project_economics_caches(projects):
    """Общие кэши для списка проектов: склад и себестоимость считаются один раз."""
    from collections import defaultdict
    from sqlalchemy.orm import selectinload

    stock_prices = {
        (sb.plant_id, sb.size_id, sb.field_id, sb.year): sb.purchase_price
        for sb in StockBalance.query.all()
    }
    costs_cache = {}
    yard_rows_by_field = {}

    field_ids = set()
    for p in projects:
        fid = _project_potting_stock_field_id(p)
        if fid:
            field_ids.add(fid)
    if field_ids:
        rows = (
            db.session.query(OrderItem)
            .options(selectinload(OrderItem.order))
            .join(Order, OrderItem.order_id == Order.id)
            .filter(
                OrderItem.field_id.in_(field_ids),
                Order.status != 'canceled',
                Order.is_deleted == False,
                OrderItem.shipped_quantity > 0,
            )
            .all()
        )
        by_field = defaultdict(list)
        for item in rows:
            by_field[item.field_id].append(item)
        yard_rows_by_field.update(by_field)

    return stock_prices, costs_cache, yard_rows_by_field


def _project_list_load_options():
    from sqlalchemy.orm import selectinload
    return (
        selectinload(Project.orders).selectinload(Order.items),
        selectinload(Project.expenses),
        selectinload(Project.budget_items),
    )


@bp.route('/expenses', methods=['GET', 'POST'])
@login_required
def expenses():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: 
        return redirect(url_for('orders.orders_list'))
    
    # Текущий таб (расходы / счета)
    tab = request.args.get('tab', 'expenses')

    # Общие фильтры (для вкладки расходов)
    start_date = request.args.get('start_date')
    end_date = request.args.get('end_date')
    f_item = request.args.get('filter_item')
    f_type = request.args.get('filter_type')
    f_split = (request.args.get('filter_split') or '').strip().lower()
    if f_split not in ('split', 'single'):
        f_split = ''
    f_q = (request.args.get('q') or '').strip()
    export = request.args.get('export')
    page = max(1, request.args.get('page', 1, type=int) or 1)
    per_page = 150
    # Без дат в URL — последние 90 дней (полный архив через all_dates=1)
    default_period_applied = False
    dates_in_query = (
        'start_date' in request.args
        or 'end_date' in request.args
        or 'all_dates' in request.args
    )
    if (
        tab == 'expenses'
        and request.method == 'GET'
        and not export
        and not dates_in_query
    ):
        end_date = msk_today().isoformat()
        start_date = (msk_today() - timedelta(days=90)).isoformat()
        default_period_applied = True

    # Подготовка данных из счета для быстрого создания расхода
    invoice_id = request.args.get('invoice_id')
    prefill_invoice = None
    if invoice_id:
        prefill_invoice = PaymentInvoice.query.get(invoice_id)

    # Если открыли вкладку "Счета" — подготавливаем список счетов
    invoices = []
    invoice_summary = None
    if tab == 'invoices':
        from app.invoice_files import (
            invoice_base_amount, invoice_remaining_amount, invoice_paid_amount,
            UNASSIGNED_BUDGET_CODE,
        )
        from app.utils import msk_today as _msk_today
        today_d = _msk_today()
        week_start = today_d - timedelta(days=today_d.weekday())
        week_end = week_start + timedelta(days=6)

        from sqlalchemy.orm import joinedload as _jl
        invoices = (
            PaymentInvoice.query
            .options(_jl(PaymentInvoice.item), _jl(PaymentInvoice.fact_invoices))
            .filter(
                PaymentInvoice.status != 'paid',
                PaymentInvoice.status != 'draft',
                # Дочерние факты плана не дублируем — показываем сам план
                PaymentInvoice.plan_id.is_(None),
            )
            .order_by(
                PaymentInvoice.due_date.asc(),
                PaymentInvoice.priority.desc()
            )
            .all()
        )
        invoice_summary = {
            'high': 0, 'normal': 0, 'low': 0, 'total': 0,
            'count_high': 0, 'count_normal': 0, 'count_low': 0, 'count_total': 0,
            'week_start': week_start,
            'week_end': week_end,
            'week_cash': Decimal(0),
            'week_cashless': Decimal(0),
            'week_total': Decimal(0),
            'week_count': 0,
        }

        for inv in invoices:
            if isinstance(inv.due_date, str):
                try:
                    inv.due_date = datetime.strptime(inv.due_date, '%Y-%m-%d').date()
                except Exception:
                    pass
            elif isinstance(inv.due_date, datetime):
                inv.due_date = inv.due_date.date()

            base = invoice_base_amount(inv)
            paid = invoice_paid_amount(inv)
            rem = invoice_remaining_amount(inv)
            inv.display_amount = float(base)
            inv.paid_sum = float(paid)
            inv.remaining = float(rem)
            inv.is_plan = (inv.kind or '') == 'plan'

            p = inv.priority if inv.priority in ('high', 'normal', 'low') else 'normal'
            invoice_summary[p] += float(rem)
            invoice_summary[f'count_{p}'] += 1
            invoice_summary['total'] += float(rem)
            invoice_summary['count_total'] += 1

            # Остаток «на этой неделе»: планы текущей недели + счета с due на этой неделе
            on_week = False
            if inv.is_plan and inv.week_start == week_start:
                on_week = True
            elif inv.due_date and week_start <= inv.due_date <= week_end:
                on_week = True
            elif inv.is_plan and inv.week_start is None:
                # план без недели — считаем текущей
                on_week = True
            if on_week and rem > 0:
                if (inv.payment_type or '') == 'cash':
                    invoice_summary['week_cash'] += rem
                else:
                    invoice_summary['week_cashless'] += rem
                invoice_summary['week_total'] += rem
                invoice_summary['week_count'] += 1

        invoice_summary['week_cash'] = float(invoice_summary['week_cash'])
        invoice_summary['week_cashless'] = float(invoice_summary['week_cashless'])
        invoice_summary['week_total'] = float(invoice_summary['week_total'])

    # Если открыта вкладка "Расходы" — подготавливаем журнал расходов
    expenses_list = []
    if tab == 'expenses':
        query = Expense.query
        if start_date:
            query = query.filter(func.date(Expense.date) >= start_date)
        if end_date:
            query = query.filter(func.date(Expense.date) <= end_date)
        if f_item:
            fid = int(f_item)
            query = query.filter(
                or_(
                    Expense.budget_item_id == fid,
                    Expense.id.in_(
                        db.session.query(ExpenseBudgetLine.expense_id).filter(
                            ExpenseBudgetLine.budget_item_id == fid
                        )
                    ),
                )
            )
        if f_type:
            query = query.filter(Expense.payment_type == f_type)
        if f_q:
            like = f"%{f_q.replace('%', r'\%').replace('_', r'\_')}%"
            query = query.filter(Expense.description.ilike(like, escape='\\'))
        if f_split:
            from app.expense_splits import multi_split_expense_ids_subquery
            multi_ids = multi_split_expense_ids_subquery()
            if f_split == 'split':
                query = query.filter(Expense.id.in_(multi_ids))
            elif f_split == 'single':
                query = query.filter(~Expense.id.in_(multi_ids))

        from sqlalchemy.orm import joinedload, selectinload
        q_opts = (
            query.options(
                joinedload(Expense.item),
                joinedload(Expense.employee),
                joinedload(Expense.project_link),
                selectinload(Expense.budget_lines).joinedload(ExpenseBudgetLine.item),
            )
            .order_by(Expense.date.desc())
        )
        if export:
            expenses_list = q_opts.all()
            expenses_total = len(expenses_list)
            expenses_pages = 1
        else:
            expenses_total = query.count()
            expenses_pages = max(1, (expenses_total + per_page - 1) // per_page)
            if page > expenses_pages:
                page = expenses_pages
            expenses_list = q_opts.offset((page - 1) * per_page).limit(per_page).all()
    else:
        expenses_total = 0
        expenses_pages = 1
    
    if export == 'pdf' and tab == 'expenses':
        font_path = os.path.join(current_app.root_path, 'static', 'DejaVuSans.ttf').replace('\\', '/')
        rendered = render_template('expenses_pdf.html', expenses=expenses_list, font_path=font_path)
        return create_pdf_response(rendered, "expenses.pdf")
        
    if request.method == 'POST':
        if current_user.role in ('executive', 'shop_manager'):
            flash('У вас права только на просмотр')
            return redirect(url_for('finance.expenses', tab='expenses'))
        
        # 1. Удаление обычного расхода
        if 'delete_expense' in request.form:
            try:
                exp_id = int(request.form.get('expense_id') or 0)
            except (TypeError, ValueError):
                exp_id = 0
            exp = Expense.query.get(exp_id) if exp_id else None
            if exp is None:
                flash('Расход не найден')
            else:
                try:
                    # Если расход был импортирован из ТГ-чата, на него ссылается
                    # ChatExpenseMessage.expense_id (FK). Отвязываем такие карточки
                    # и возвращаем их в очередь админа (status='pending'), чтобы
                    # их можно было повторно проимпортировать или отклонить.
                    linked = ChatExpenseMessage.query.filter_by(expense_id=exp.id).all()
                    for row in linked:
                        row.expense_id = None
                        if row.status == 'imported':
                            row.status = 'pending'
                    db.session.delete(exp)
                    db.session.commit()
                    flash('Расход удален')
                    log_action(f"Удалил расход #{exp.id}")
                except Exception as e:
                    db.session.rollback()
                    current_app.logger.exception('expenses: delete failed')
                    flash(f'Не удалось удалить расход: {e}')
            return _redirect_expenses_list()
            
        # 2. НОВЫЙ БЛОК: Удаление или пометка счета как "Оплачен"
        elif request.form.get('action') in ['delete', 'mark_paid']:
            inv_id = request.form.get('id')
            inv = PaymentInvoice.query.get(inv_id)
            if inv:
                action = request.form.get('action')
                pin_week = None
                delete_err = None
                try:
                    from app.tg_pay import plan_week_for_pin
                    pin_week = plan_week_for_pin(inv)
                except Exception:
                    current_app.logger.exception('plan week for pin')
                if action == 'delete':
                    from app.invoice_files import discard_pay_invoice, plan_has_execution
                    name = inv.original_name
                    was_plan_clear = (
                        (getattr(inv, 'kind', None) or '') == 'plan'
                        and (plan_has_execution(inv) or (inv.status or '') == 'paid')
                    )
                    err = discard_pay_invoice(inv)
                    delete_err = err
                    if err:
                        flash(err)
                    elif was_plan_clear:
                        flash('Убрано из плана и ТГ-оплат (расходы в базе сохранены)')
                        log_action(f"Убрал план из ТГ-оплат: {name}")
                    else:
                        flash('Счет полностью удален')
                        log_action(f"Удалил счет: {name}")
                else:
                    inv.status = 'paid'
                    flash('Счет помечен как оплаченный')
                    log_action(f"Пометил счет как оплаченный: {inv.original_name}")
                    exp = None
                    try:
                        from app.invoice_files import ensure_expense_for_paid_invoice
                        exp = ensure_expense_for_paid_invoice(inv)
                    except Exception:
                        current_app.logger.exception('expense from mark_paid')
                    try:
                        from app.vium_inbox import maybe_enqueue as _vium_enqueue
                        _vium_enqueue(inv, expense=exp)
                    except Exception:
                        current_app.logger.exception('vium_inbox.maybe_enqueue (mark_paid) failed')
                db.session.commit()
                if inv and request.form.get('action') == 'mark_paid':
                    try:
                        from app.invoice_files import notify_invoice_paid_chat
                        notify_invoice_paid_chat(inv)
                    except Exception:
                        current_app.logger.exception('notify invoice paid chat')
                if pin_week and not delete_err:
                    try:
                        from app.tg_pay import refresh_week_plan_pin
                        refresh_week_plan_pin(pin_week)
                    except Exception:
                        current_app.logger.exception('refresh week plan pin')
            return redirect(url_for('finance.expenses', tab='invoices'))

        elif 'due_date' in request.form or 'add_invoice' in request.form:
            # === ЭТО ЛОГИКА ЗАГРУЗКИ СЧЕТА НА ОПЛАТУ ===
            try:
                file = request.files.get('file')
                if not file or not file.filename:
                    flash('Ошибка: Файл счета не выбран')
                    return redirect(url_for('finance.expenses', tab='invoices'))

                filename = secure_filename(file.filename)
                save_name = f"inv_{int(msk_now().timestamp())}_{filename}"
                data = file.read()
                if not data:
                    flash('Ошибка: пустой файл')
                    return redirect(url_for('finance.expenses', tab='invoices'))
                
                due_date_str = request.form.get('due_date')
                d_val = datetime.strptime(due_date_str, '%Y-%m-%d').date() if due_date_str else None
                
                b_id = request.form.get('budget_item_id') or request.form.get('budget_item')
                
                vim = (request.form.get('vium_intake_mode') or 'auto').strip().lower()
                if vim not in ('auto', 'force', 'skip'):
                    vim = 'auto'
                inv = PaymentInvoice(
                    filename=save_name,
                    original_name=file.filename,
                    budget_item_id=int(b_id) if b_id else None,
                    amount=float(request.form.get('amount') or 0),
                    due_date=d_val,
                    priority=request.form.get('priority', 'normal'),
                    comment=request.form.get('comment', ''),
                    vium_intake_mode=(vim if vim != 'auto' else None),
                )
                from app.invoice_files import attach_file
                attach_file(inv, data, save_name)
                db.session.add(inv)
                db.session.commit()
                flash('Счет успешно загружен')
                log_action('Загрузил новый счет на оплату')
            except Exception as e:
                db.session.rollback()
                flash(f'Ошибка при загрузке счета: {e}')
            return redirect(url_for('finance.expenses', tab='invoices'))
            
        elif 'edit_expense' in request.form:
            # === РЕДАКТИРОВАНИЕ СУЩЕСТВУЮЩЕГО РАСХОДА (только admin) ===
            wants_ajax = (
                request.form.get('ajax') == '1'
                or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
            )

            def _edit_fail(msg, code=400):
                if wants_ajax:
                    return jsonify({'ok': False, 'error': msg}), code
                flash(msg)
                return _redirect_expenses_list()

            if current_user.role != 'admin':
                return _edit_fail('Редактирование расходов доступно только администратору', 403)

            try:
                exp_id = int(request.form.get('expense_id') or 0)
            except (TypeError, ValueError):
                exp_id = 0
            exp = Expense.query.get(exp_id) if exp_id else None
            if exp is None:
                return _edit_fail('Расход не найден', 404)

            try:
                date_str = (request.form.get('date') or '').strip()
                if not date_str:
                    return _edit_fail('Ошибка: Укажите дату расхода!')
                exp.date = datetime.strptime(date_str, '%Y-%m-%d')

                exp.description = request.form.get('description') or exp.description
                amount_raw = request.form.get('amount')
                if amount_raw not in (None, ''):
                    exp.amount = float(amount_raw)
                ptype = request.form.get('payment_type')
                if ptype:
                    exp.payment_type = ptype

                def _opt_int(name):
                    v = request.form.get(name)
                    if v in (None, ''):
                        return None
                    try:
                        return int(v)
                    except (TypeError, ValueError):
                        return None

                exp.employee_id = _opt_int('employee_id')
                exp.order_id = _opt_int('order_id')
                exp.project_id = _opt_int('project_id')
                exp.project_budget_id = _opt_int('project_budget_id')
                exp.barter_order_id = _opt_int('barter_order_id')
                exp.target_month = _opt_int('target_month')
                exp.target_year = _opt_int('target_year')

                from app.expense_splits import apply_budget_lines, parse_split_lines_from_form
                split_lines = parse_split_lines_from_form(request.form)
                if not split_lines:
                    return _edit_fail('Укажите хотя бы одну статью бюджета с суммой')
                try:
                    apply_budget_lines(exp, split_lines)
                except ValueError as ve:
                    return _edit_fail(str(ve))

                inv_id_raw = request.form.get('invoice_id')
                old_invoice_id = exp.invoice_id
                if inv_id_raw in (None, ''):
                    exp.invoice_id = None
                else:
                    try:
                        exp.invoice_id = int(inv_id_raw)
                    except (TypeError, ValueError):
                        exp.invoice_id = None

                db.session.commit()

                # Пересчёт статуса связанных счетов (старый и новый, если менялся)
                touched_invoice_ids = {iid for iid in (old_invoice_id, exp.invoice_id) if iid}
                paid_invoices = []
                touched_for_pin = []
                for iid in touched_invoice_ids:
                    inv = PaymentInvoice.query.get(iid)
                    if not inv:
                        continue
                    touched_for_pin.append(inv)
                    paid_sum = db.session.query(func.sum(Expense.amount)).filter(
                        Expense.invoice_id == inv.id
                    ).scalar() or Decimal(0)
                    if paid_sum >= inv.amount:
                        inv.status = 'paid'
                        paid_invoices.append(inv)
                    elif paid_sum > 0:
                        inv.status = 'partial'
                        paid_invoices.append(inv)
                    else:
                        inv.status = 'new'
                if touched_invoice_ids:
                    try:
                        from app.vium_inbox import maybe_enqueue as _vium_enqueue
                        for inv in paid_invoices:
                            _vium_enqueue(inv, exp)
                    except Exception:
                        current_app.logger.exception('vium_inbox.maybe_enqueue (edit) failed')
                    db.session.commit()
                    try:
                        from app.tg_pay import refresh_week_plan_pins
                        refresh_week_plan_pins(touched_for_pin)
                    except Exception:
                        current_app.logger.exception('refresh week plan pin after expense edit')

                log_action(f"Отредактировал расход #{exp.id}")
                if wants_ajax:
                    # Список на клиенте перезагружаем с теми же фильтрами (без сброса).
                    return jsonify({
                        'ok': True,
                        'message': 'Расход обновлен',
                        'redirect': url_for('finance.expenses', **_expenses_list_args_from_request()),
                    })
                flash('Расход обновлен')
            except Exception as e:
                db.session.rollback()
                current_app.logger.exception('expenses: edit failed')
                return _edit_fail(f'Ошибка при сохранении расхода: {e}', 500)
            return _redirect_expenses_list()

        else:
            # === ЭТО ЛОГИКА СОЗДАНИЯ ОБЫЧНОГО РАСХОДА ===
            try:
                date_str = request.form.get('date')
                if not date_str:
                    flash('Ошибка: Укажите дату расхода!')
                    return redirect(url_for('finance.expenses', tab='expenses'))
                    
                date_val = datetime.strptime(date_str, '%Y-%m-%d')
                
                # Получаем ID (если пустая строка, будет None)
                oid = request.form.get('order_id')
                pid = request.form.get('project_id')
                pbid = request.form.get('project_budget_id') # Плановая статья проекта
                inv_id = request.form.get('invoice_id')
                barter_oid = request.form.get('barter_order_id')
                
                t_month = request.form.get('target_month')
                t_year = request.form.get('target_year')

                from app.expense_splits import apply_budget_lines, parse_split_lines_from_form
                amount_val = float(request.form.get('amount') or 0)
                split_lines = parse_split_lines_from_form(request.form)
                if not split_lines:
                    flash('Укажите хотя бы одну статью бюджета с суммой')
                    return redirect(url_for('finance.expenses', tab='expenses'))

                # budget_item_id временно из первой строки — apply_budget_lines подтвердит
                exp = Expense(
                    date=date_val,
                    budget_item_id=int(split_lines[0]['budget_item_id']),
                    description=request.form.get('description'),
                    amount=amount_val,
                    payment_type=request.form.get('payment_type'),
                    employee_id=(int(request.form.get('employee_id')) if request.form.get('employee_id') else None),
                    order_id=(int(oid) if oid else None),
                    project_id=(int(pid) if pid else None),
                    project_budget_id=(int(pbid) if pbid else None),
                    barter_order_id=(int(barter_oid) if barter_oid else None),
                    target_month=(int(t_month) if t_month else None),
                    target_year=(int(t_year) if t_year else None)
                )

                if inv_id:
                    inv = PaymentInvoice.query.get(int(inv_id))
                    if inv:
                        exp.invoice_id = inv.id

                db.session.add(exp)
                db.session.flush()
                try:
                    apply_budget_lines(exp, split_lines)
                except ValueError as ve:
                    db.session.rollback()
                    flash(str(ve))
                    return redirect(url_for('finance.expenses', tab='expenses'))
                db.session.commit()
                try:
                    from app.expense_chat import reconcile_chat_expenses_period
                    d = exp.date.date() if hasattr(exp.date, 'date') else exp.date
                    reconcile_chat_expenses_period(d, d)
                except Exception:
                    current_app.logger.exception('reconcile chat after expense create')

                # Обновляем статус счета (paid/partial/new) в зависимости от суммы созданных расходов
                if inv_id:
                    inv = PaymentInvoice.query.get(int(inv_id))
                    if inv:
                        paid_sum = db.session.query(func.sum(Expense.amount)).filter(Expense.invoice_id == inv.id).scalar() or Decimal(0)
                        if paid_sum >= inv.amount:
                            inv.status = 'paid'
                        elif paid_sum > 0:
                            inv.status = 'partial'
                        else:
                            inv.status = 'new'
                        try:
                            if inv.status in ('paid', 'partial'):
                                from app.vium_inbox import maybe_enqueue as _vium_enqueue
                                _vium_enqueue(inv, exp)
                        except Exception:
                            current_app.logger.exception('vium_inbox.maybe_enqueue (create) failed')
                        db.session.commit()
                        try:
                            from app.tg_pay import refresh_week_plan_pins
                            refresh_week_plan_pins([inv])
                        except Exception:
                            current_app.logger.exception('refresh week plan pin after expense create')

                flash('Добавлен')
                log_action("Добавил расход")
            except Exception as e: 
                flash(f'Ошибка: {e}')
        return redirect(url_for('finance.expenses', tab='expenses'))
        
    active_orders = Order.query.filter(
        Order.status != 'canceled', Order.is_deleted == False, Order.archived_at.is_(None),
    ).order_by(Order.id.desc()).limit(50).all()
    barter_orders = Order.query.filter(
        Order.is_barter == True, Order.status != 'canceled',
        Order.is_deleted == False, Order.archived_at.is_(None),
    ).order_by(Order.id.desc()).all()
    # Загружаем проекты и их бюджетные статьи (для JS)
    active_projects = Project.query.filter_by(status='active').order_by(Project.name).all()

    from app.expense_splits import expand_expenses_for_list
    expense_rows = expand_expenses_for_list(expenses_list) if tab == 'expenses' else []

    return render_template('finance/expenses.html', 
                           active_tab=tab,
                           expenses=expenses_list,
                           expense_rows=expense_rows,
                           invoices=invoices,
                           invoice_summary=invoice_summary,
                           budget_items=sorted(BudgetItem.query.all(), key=natural_key),
                           employees=sorted(Employee.query.filter_by(is_active=True).all(), key=lambda x: x.name),
                           active_orders=active_orders,
                           barter_orders=barter_orders,
                           active_projects=active_projects, 
                           today=msk_today(), 
                           prefill_invoice=prefill_invoice,
                           default_period_applied=default_period_applied,
                           page=page,
                           per_page=per_page,
                           expenses_total=expenses_total,
                           expenses_pages=expenses_pages,
                           filters={
                               'start': start_date, 'end': end_date,
                               'item': f_item, 'type': f_type, 'split': f_split,
                               'q': f_q,
                           })


def _parse_gap_date(raw, fallback: date) -> date:
    if not raw:
        return fallback
    try:
        return datetime.strptime(str(raw)[:10], '%Y-%m-%d').date()
    except ValueError:
        return fallback


@bp.route('/expenses/tg-chat')
@login_required
def tg_chat_gap():
    if current_user.role not in ['admin', 'executive', 'shop_manager']:
        return redirect(url_for('orders.orders_list'))
    today = msk_today()
    start = _parse_gap_date(request.args.get('start_date'), date(today.year, today.month, 1))
    end = _parse_gap_date(request.args.get('end_date'), today)
    from app.expense_chat import analyze_unrecorded_chat_expenses
    report = analyze_unrecorded_chat_expenses(start, end)
    return render_template(
        'finance/tg_chat_gap.html',
        report=report,
        budget_items=sorted(BudgetItem.query.all(), key=natural_key),
        can_import=current_user.role == 'admin',
    )


@bp.route('/expenses/tg-chat/<int:msg_id>/import', methods=['POST'])
@login_required
def tg_chat_gap_import(msg_id):
    if current_user.role != 'admin':
        flash('Только админ может провести расход')
        return redirect(request.referrer or url_for('finance.tg_chat_gap'))
    start_date = request.form.get('start_date') or request.args.get('start_date')
    end_date = request.form.get('end_date') or request.args.get('end_date')
    bid = request.form.get('budget_item_id', type=int)
    from app.expense_chat import confirm_chat_expense
    ok, msg = confirm_chat_expense(msg_id, current_user, budget_item_id=bid)
    if ok:
        flash('Расход из чата проведён в базу')
        log_action(f'Импортировал расход из ТГ #{msg_id} (анализ чата)')
    else:
        flash(f'Не удалось провести: {msg}')
    return redirect(url_for('finance.tg_chat_gap', start_date=start_date, end_date=end_date))


@bp.route('/expenses/download_template')
@login_required
def expenses_download_template():
    wb = Workbook()
    ws = wb.active
    ws.append(["Дата", "Код", "Описание", "Сумма", "Тип"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return send_file(buf, download_name='expenses_template.xlsx', as_attachment=True)

@bp.route('/expenses/import', methods=['POST'])
@login_required
def expenses_import():
    if current_user.role != 'admin':
        return redirect(url_for('finance.expenses'))
    
    file = request.files.get('file')
    if not file:
        return redirect(url_for('finance.expenses'))
    
    try:
        wb = load_workbook(file)
        ws = wb.active
        budget_map = {str(b.code).strip(): b.id for b in BudgetItem.query.all()}
        count = 0
        for row in ws.iter_rows(min_row=2, values_only=True):
            raw_date = row[0]
            code_val = str(row[1]).strip() if row[1] else None
            desc = row[2]
            amount = row[3]
            type_val = row[4]
            
            if not raw_date or not amount or not code_val:
                continue
            
            final_date = msk_today()
            if isinstance(raw_date, datetime):
                final_date = raw_date.date()
            elif isinstance(raw_date, str):
                try:
                    final_date = datetime.strptime(raw_date, '%d.%m.%Y').date()
                except:
                    pass
            
            b_item_id = budget_map.get(code_val)
            if not b_item_id and code_val.isdigit():
                 check_id = int(code_val)
                 if BudgetItem.query.get(check_id):
                     b_item_id = check_id
            
            if not b_item_id:
                continue
            
            p_type = 'cashless'
            tv_str = str(type_val).strip()
            if tv_str == '1' or tv_str.lower() == 'нал':
                p_type = 'cash'
            elif tv_str == '2' or tv_str.lower() == 'безнал':
                p_type = 'cashless'
            
            from app.expense_splits import apply_budget_lines, money2
            amt = float(amount)
            exp = Expense(date=final_date, budget_item_id=b_item_id, description=desc, amount=amt, payment_type=p_type, employee_id=None)
            db.session.add(exp)
            db.session.flush()
            apply_budget_lines(exp, [{'budget_item_id': b_item_id, 'amount': money2(amt)}])
            count += 1
            
        db.session.commit()
        log_action(f'Импорт {count} расходов')
        flash(f'Успешно загружено {count} расходов')
    except Exception as e: 
        db.session.rollback()
        flash(f'Ошибка: {e}')
    return redirect(url_for('finance.expenses'))

@bp.route('/expenses/export')
@login_required
def expenses_export():
    if current_user.role not in ['admin', 'executive', 'shop_manager']:
        return redirect(url_for('main.index'))

    # Получаем те же фильтры, что и при просмотре
    start_date = request.args.get('start_date')
    end_date = request.args.get('end_date')
    f_item = request.args.get('filter_item')
    f_type = request.args.get('filter_type')
    f_q = (request.args.get('q') or '').strip()

    query = Expense.query
    if start_date: query = query.filter(func.date(Expense.date) >= start_date)
    if end_date: query = query.filter(func.date(Expense.date) <= end_date)
    if f_item:
        fid = int(f_item)
        query = query.filter(
            or_(
                Expense.budget_item_id == fid,
                Expense.id.in_(
                    db.session.query(ExpenseBudgetLine.expense_id).filter(
                        ExpenseBudgetLine.budget_item_id == fid
                    )
                ),
            )
        )
    if f_type: query = query.filter(Expense.payment_type == f_type)
    if f_q:
        like = f"%{f_q.replace('%', r'\%').replace('_', r'\_')}%"
        query = query.filter(Expense.description.ilike(like, escape='\\'))
    
    from sqlalchemy.orm import selectinload, joinedload
    expenses = (
        query.options(
            selectinload(Expense.budget_lines).joinedload(ExpenseBudgetLine.item),
            joinedload(Expense.item),
            joinedload(Expense.employee),
        )
        .order_by(Expense.date.desc())
        .all()
    )

    wb = Workbook()
    ws = wb.active
    ws.title = "Расходы"

    # Шапка
    headers = [
        "Дата", "Статья бюджета", "Код", "Сумма", "Тип",
        "Сотрудник", "Проект", "Заказ", "Описание", "Расход №", "Часть",
    ]
    ws.append(headers)
    
    # Стили шапки
    header_fill = PatternFill(start_color="E0F2F1", end_color="E0F2F1", fill_type="solid")
    for cell in ws[1]:
        cell.fill = header_fill
        cell.font = Font(bold=True)

    from app.expense_splits import expand_expenses_for_list
    for row in expand_expenses_for_list(expenses):
        e = row['expense']
        item = row.get('line_item') or e.item
        emp_name = e.employee.name if e.employee else ""
        proj_name = e.project_link.name if e.project_id else ""
        ord_name = str(e.order_id) if e.order_id else ""
        part = f"{row['part']}/{row['parts']}" if row.get('is_split') else ""
        ws.append([
            e.date.strftime('%d.%m.%Y'),
            item.name if item else "",
            item.code if item else "",
            float(row['line_amount'] or 0),
            'Нал' if e.payment_type == 'cash' else ('Взаимозачет' if e.payment_type == 'barter' else 'Безнал'),
            emp_name,
            proj_name,
            ord_name,
            e.description if row.get('show_actions') else "",
            e.id,
            part,
        ])

    # Ширина колонок
    ws.column_dimensions['A'].width = 12
    ws.column_dimensions['B'].width = 30
    ws.column_dimensions['I'].width = 40

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)

    return send_file(
        buf, 
        download_name=f'expenses_{msk_now().strftime("%Y%m%d")}.xlsx', 
        as_attachment=True,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
    )

def _budget_period_to_months(tm):
    """Преобразует параметр месяца/периода в список месяцев и подпись."""
    if tm == 'all':
        return list(range(1, 13)), 'За год'
    if tm == 'q1':
        return [1, 2, 3], '1 кв.'
    if tm == 'q2':
        return [4, 5, 6], '2 кв.'
    if tm == 'q3':
        return [7, 8, 9], '3 кв.'
    if tm == 'q4':
        return [10, 11, 12], '4 кв.'
    if tm == 'spring':
        return [1, 2, 3, 4, 5, 6], 'Весна (янв–июн)'
    if tm == 'autumn':
        return [7, 8, 9, 10, 11, 12], 'Осень (июл–дек)'
    try:
        m = int(tm)
        if 1 <= m <= 12:
            return [m], MONTH_NAMES.get(m, f"Месяц {m}")
    except Exception:
        pass
    return list(range(1, 13)), 'За год'


def _agency_unit_sql():
    """Агентские/шт в SQL: только при Order.agency_enabled, иначе 0."""
    from sqlalchemy import case, literal
    return case(
        (Order.agency_enabled.is_(True), func.coalesce(OrderItem.agency_per_unit, 0)),
        else_=literal(0),
    )


def _year_agency_recognized(y):
    """Агентские по отгрузке за год (Order.date) — вычитаются из прихода/выручки."""
    agency = _agency_unit_sql()
    total = db.session.query(
        func.coalesce(func.sum(OrderItem.shipped_quantity * agency), 0)
    ).join(Order, OrderItem.order_id == Order.id).filter(
        func.extract('year', Order.date) == y,
        Order.status != 'canceled',
        Order.is_deleted == False,
        Order.agency_enabled.is_(True),
    ).scalar()
    return Decimal(total or 0)


def _month_agency_recognized(y):
    """Агентские по отгрузке по месяцам Order.date."""
    result = {m: Decimal(0) for m in range(1, 13)}
    agency = _agency_unit_sql()
    rows = db.session.query(
        func.extract('month', Order.date).label('month'),
        func.coalesce(func.sum(OrderItem.shipped_quantity * agency), 0),
    ).join(Order, OrderItem.order_id == Order.id).filter(
        func.extract('year', Order.date) == y,
        Order.status != 'canceled',
        Order.is_deleted == False,
        Order.agency_enabled.is_(True),
    ).group_by('month').all()
    for month, amt in rows:
        result[int(month)] = Decimal(amt or 0)
    return result


def _year_realized_revenue(y):
    """Реализованная выручка года = Σ shipped×price − агентские по отгрузке."""
    agency = _agency_unit_sql()
    total = db.session.query(
        func.coalesce(
            func.sum(OrderItem.shipped_quantity * (OrderItem.price - agency)),
            0,
        )
    ).join(Order, OrderItem.order_id == Order.id).filter(
        func.extract('year', Order.date) == y,
        Order.status != 'canceled',
        Order.is_deleted == False,
    ).scalar()
    return Decimal(total or 0)


def _year_payments(y):
    """Реальные приходы ДС за год (Payment без writeoff) минус агентские по отгрузке."""
    pay = db.session.query(func.coalesce(func.sum(Payment.amount), 0)).filter(
        func.extract('year', Payment.date) == y,
        Payment.cash_inflow_filter(),
    ).scalar() or 0
    return Decimal(pay) - _year_agency_recognized(y)


def _year_partner_debt(y):
    """Выплаты партнёрам за год (как на вкладке «Результат»). Кэш на запрос."""
    from flask import g
    cache = g.setdefault('_cf_partner_debt_cache', {})
    if y in cache:
        return cache[y]
    cd_prev = calculate_cost_data(y - 1)
    debt, _ = calculate_investor_debt(y, cd_prev['accumulated_costs_map'])
    cache[y] = Decimal(debt or 0)
    return cache[y]


def _year_expenses_fin(y):
    """Расходы года: нал + безнал + прочее + 15% от нал (без партнёров)."""
    actual_year = func.coalesce(Expense.target_year, func.extract('year', Expense.date))
    rows = db.session.query(Expense.payment_type, func.sum(Expense.amount)).filter(
        actual_year == y
    ).group_by(Expense.payment_type).all()
    ec = next((x[1] for x in rows if x[0] == 'cash'), Decimal(0)) or Decimal(0)
    ecl = next((x[1] for x in rows if x[0] == 'cashless'), Decimal(0)) or Decimal(0)
    other = Decimal(0)
    for ptype, amt in rows:
        if ptype in ('cash', 'cashless'):
            continue
        other += (amt or Decimal(0))
    tax15 = Decimal(ec) * Decimal('0.15')
    base = Decimal(ec) + Decimal(ecl) + Decimal(other)
    return {
        'cash': Decimal(ec),
        'cashless': Decimal(ecl),
        'other': other,
        'tax_cash_15': tax15,
        'total': base + tax15,
        'posted': base,
        'no_cash': Decimal(ecl) + other,
    }


def _month_realized_revenue(y):
    """Реализованная выручка по месяцам — shipped×price минус агентские по отгрузке."""
    result = {m: Decimal(0) for m in range(1, 13)}
    agency = _agency_unit_sql()
    rows = db.session.query(
        func.extract('month', Order.date).label('month'),
        func.coalesce(
            func.sum(OrderItem.shipped_quantity * (OrderItem.price - agency)),
            0,
        ),
    ).join(Order, OrderItem.order_id == Order.id).filter(
        func.extract('year', Order.date) == y,
        Order.status != 'canceled',
        Order.is_deleted == False,
    ).group_by('month').all()
    for month, amt in rows:
        result[int(month)] = Decimal(amt or 0)
    return result


def _month_payments(y):
    """Приход ДС по месяцам — без writeoff, минус агентские (по дате заказа/отгрузке)."""
    result = {m: Decimal(0) for m in range(1, 13)}
    rows = db.session.query(
        func.extract('month', Payment.date).label('month'),
        func.sum(Payment.amount),
    ).filter(
        func.extract('year', Payment.date) == y,
        Payment.cash_inflow_filter(),
    ).group_by('month').all()
    for month, amt in rows:
        result[int(month)] = Decimal(amt or 0)
    agency = _month_agency_recognized(y)
    for m in range(1, 13):
        result[m] = result[m] - agency[m]
    return result


def _month_expenses_fin(y, include_cash=True, include_tax15=True):
    """Расходы по месяцам. include_cash=False → только безнал/прочее, без 15%.

    Месяц/год — как в бюджете: target_month/target_year, иначе дата расхода.
    """
    result = {m: Decimal(0) for m in range(1, 13)}
    cash_m = {m: Decimal(0) for m in range(1, 13)}
    actual_month = func.coalesce(Expense.target_month, func.extract('month', Expense.date))
    actual_year = func.coalesce(Expense.target_year, func.extract('year', Expense.date))
    rows = db.session.query(
        actual_month.label('month'),
        Expense.payment_type,
        func.sum(Expense.amount),
    ).filter(actual_year == y).group_by(actual_month, Expense.payment_type).all()
    for month, ptype, amt in rows:
        if month is None:
            continue
        m = int(month)
        if m < 1 or m > 12:
            continue
        amt = Decimal(amt or 0)
        if ptype == 'cash':
            cash_m[m] += amt
            if include_cash:
                result[m] += amt
        else:
            result[m] += amt
    if include_tax15 and include_cash:
        for m in range(1, 13):
            result[m] += cash_m[m] * Decimal('0.15')
    return result


def _payments_totals_by_year():
    """{year: Decimal} — приходы ДС по годам минус агентские по отгрузке (Order.date)."""
    rows = db.session.query(
        func.extract('year', Payment.date).label('y'),
        func.coalesce(func.sum(Payment.amount), 0),
    ).filter(Payment.cash_inflow_filter()).group_by('y').all()
    pay = {int(y): Decimal(amt or 0) for y, amt in rows if y is not None}
    agency = _agency_unit_sql()
    arows = db.session.query(
        func.extract('year', Order.date).label('y'),
        func.coalesce(func.sum(OrderItem.shipped_quantity * agency), 0),
    ).join(Order, OrderItem.order_id == Order.id).filter(
        Order.status != 'canceled',
        Order.is_deleted == False,
        Order.agency_enabled.is_(True),
    ).group_by('y').all()
    for y, amt in arows:
        if y is None:
            continue
        y = int(y)
        pay[y] = pay.get(y, Decimal(0)) - Decimal(amt or 0)
    return pay


def _expenses_fin_totals_by_year():
    """{year: {'total', 'no_cash'}} — расходы с 15% нал / без нал (один запрос)."""
    actual_year = func.coalesce(Expense.target_year, func.extract('year', Expense.date))
    rows = db.session.query(
        actual_year.label('y'),
        Expense.payment_type,
        func.coalesce(func.sum(Expense.amount), 0),
    ).group_by(actual_year, Expense.payment_type).all()
    by_year = {}
    for y, ptype, amt in rows:
        if y is None:
            continue
        y = int(y)
        bucket = by_year.setdefault(y, {'cash': Decimal(0), 'cashless': Decimal(0), 'other': Decimal(0)})
        amt = Decimal(amt or 0)
        if ptype == 'cash':
            bucket['cash'] += amt
        elif ptype == 'cashless':
            bucket['cashless'] += amt
        else:
            bucket['other'] += amt
    out = {}
    for y, b in by_year.items():
        tax15 = b['cash'] * Decimal('0.15')
        base = b['cash'] + b['cashless'] + b['other']
        out[y] = {
            'total': base + tax15,
            'no_cash': b['cashless'] + b['other'],
        }
    return out


def _realized_revenue_by_year():
    """{year: Decimal} — отгрузки × (цена − агентские) по годам."""
    agency = _agency_unit_sql()
    rows = db.session.query(
        func.extract('year', Order.date).label('y'),
        func.coalesce(
            func.sum(OrderItem.shipped_quantity * (OrderItem.price - agency)),
            0,
        ),
    ).join(Order, OrderItem.order_id == Order.id).filter(
        Order.status != 'canceled',
        Order.is_deleted == False,
    ).group_by('y').all()
    return {int(y): Decimal(amt or 0) for y, amt in rows if y is not None}


def _cashflow_year_nets_map(mode='money', through_year=None):
    """
    Net по годам за 2–3 SQL вместо 2×N.
    money   — Payment − (Expense+15%)
    accrual — отгрузки − Expense без нал
    """
    exp_map = _expenses_fin_totals_by_year()
    if mode == 'accrual':
        rev_map = _realized_revenue_by_year()
        years = set(exp_map) | set(rev_map)
        nets = {}
        for y in years:
            if through_year is not None and y > through_year:
                continue
            nets[y] = rev_map.get(y, Decimal(0)) - exp_map.get(y, {}).get('no_cash', Decimal(0))
        return nets

    pay_map = _payments_totals_by_year()
    years = set(exp_map) | set(pay_map)
    nets = {}
    for y in years:
        if through_year is not None and y > through_year:
            continue
        nets[y] = pay_map.get(y, Decimal(0)) - exp_map.get(y, {}).get('total', Decimal(0))
    return nets


def _cashflow_year_net_fact(y, mode='money'):
    """
    Net года:
      money   — Payment − (Expense+15%)  [партнёры не в накоплении по годам —
                иначе calculate_cost_data на каждый прошлый год вешает воркеры]
      accrual — отгрузки − Expense без нал
    """
    if mode == 'accrual':
        exp = _year_expenses_fin(y)['no_cash']
        return _year_realized_revenue(y) - exp
    exp = _year_expenses_fin(y)['total']
    return _year_payments(y) - exp


def _cashflow_opening_balance_before_year(year, mode='money'):
    """Входящий остаток на 1 янв = Σ net всех лет < year (в выбранном режиме)."""
    nets = _cashflow_year_nets_map(mode=mode, through_year=year - 1)
    return sum((nets[y] for y in nets if y < year), Decimal(0))


def _years_with_fin_activity():
    years = set()
    for q in (
        db.session.query(func.extract('year', Payment.date)).distinct().all(),
        db.session.query(func.extract('year', Order.date)).distinct().all(),
        db.session.query(func.extract('year', Expense.date)).distinct().all(),
    ):
        for (y,) in q:
            if y is not None:
                years.add(int(y))
    return years


def _cashflow_yearly_series(through_year, lookback=4, mode='money'):
    """Накопительный остаток по годам в выбранном режиме."""
    nets = _cashflow_year_nets_map(mode=mode, through_year=through_year)
    if not nets:
        return [{'year': through_year, 'net_fact': Decimal(0), 'cum_fact': Decimal(0)}]

    start_y = through_year - lookback
    min_y = min(nets)
    start_y = min(start_y, min_y)

    running = Decimal(0)
    series = []
    for y in sorted(nets):
        if y > through_year:
            break
        net = nets[y]
        running += net
        if y >= start_y:
            series.append({'year': y, 'net_fact': net, 'cum_fact': running})
    if not series:
        series.append({'year': through_year, 'net_fact': Decimal(0), 'cum_fact': Decimal(0)})
    return series


# С 01.01.2026 финрез считает приход по оплатам ДС; до 2026 — по отгрузкам.
FIN_RESULT_CASH_FROM_YEAR = 2026


def _fin_result_revenue(y):
    """Приход года для финреза (наша часть, без партнёров).

    · годы < 2026 — отгрузки;
    · годы ≥ 2026 — оплаты ДС.
    """
    y = int(y)
    if y < FIN_RESULT_CASH_FROM_YEAR:
        return _year_realized_revenue(y)
    return _year_payments(y)


def _fin_result_revenue_label(y):
    y = int(y)
    if y < FIN_RESULT_CASH_FROM_YEAR:
        return 'Реализованная выручка (отгрузки)'
    return 'Выручка в финрезе (оплаты ДС)'


def _fin_result_year_net(y):
    """Чистая прибыль года как на финрезе, но без партнёров."""
    return _fin_result_revenue(y) - _year_expenses_fin(y)['total']


def _year_shipped_client_debt(y):
    """Долг клиентов за уже отгруженное по заказам года (наша часть).

    По каждому заказу: max(0, Σ отгружено×(цена−агентские) − оплаты включая writeoff).
    Аванс сверх отгрузки в долг не идёт (получается 0).
    """
    from sqlalchemy.orm import joinedload
    orders = (
        Order.query.options(
            joinedload(Order.items),
            joinedload(Order.payments),
        )
        .filter(
            func.extract('year', Order.date) == y,
            Order.status != 'canceled',
            Order.is_deleted == False,
        )
        .all()
    )
    total = Decimal(0)
    for o in orders:
        shipped_net = Decimal(0)
        for item in o.items or []:
            unit = Decimal(str(item.price or 0))
            if o.agency_enabled:
                unit -= Decimal(str(item.agency_per_unit or 0))
            shipped_net += Decimal(int(item.shipped_quantity or 0)) * unit
        if shipped_net <= 0:
            continue
        paid = sum(
            (Decimal(str(p.amount or 0)) for p in (o.payments or [])),
            Decimal(0),
        )
        debt = shipped_net - paid
        if debt > 0:
            total += debt
    return total


def _fin_result_yearly_series(through_year):
    """Накопительный финрез по годам: Σ (приход финреза − расходы − 15%). Без партнёров."""
    exp_map = _expenses_fin_totals_by_year()
    ship_map = _realized_revenue_by_year()
    pay_map = _payments_totals_by_year()
    # Отсекаем мусор вроде target_year=6 из кривых расходов.
    years = {
        y for y in (set(exp_map) | set(ship_map) | set(pay_map) | {through_year})
        if 2010 <= int(y) <= 2100
    }
    running = Decimal(0)
    series = []
    for y in sorted(years):
        if y > through_year:
            break
        net = _fin_result_revenue(y) - exp_map.get(y, {}).get('total', Decimal(0))
        running += net
        series.append({'year': y, 'net': net, 'cum': running})
    if not series:
        series.append({'year': through_year, 'net': Decimal(0), 'cum': Decimal(0)})
    return series


def _rollback_archive_align_year(year):
    """Удаляет ghost ALIGN-{year} и расходы ARCH.ADJ за год. Возвращает краткий отчёт."""
    removed = {'orders': 0, 'expenses': 0}
    for o in Order.query.filter(Order.invoice_number == f'ALIGN-{year}').all():
        db.session.delete(o)  # cascade: items + payments
        removed['orders'] += 1

    filters = [Expense.description.like(f'Выравнивание расходов {year}%')]
    arch_item = BudgetItem.query.filter_by(code='ARCH.ADJ').first()
    if arch_item:
        filters.append(and_(
            Expense.budget_item_id == arch_item.id,
            or_(
                Expense.target_year == year,
                and_(
                    func.extract('year', Expense.date) == year,
                    Expense.description.like('%Выравнивание%'),
                ),
            ),
        ))
    for e in Expense.query.filter(or_(*filters)).all():
        db.session.delete(e)
        removed['expenses'] += 1
    return removed


EXCEL_FIN_TARGETS = {
    2017: {'revenue': Decimal('0'), 'expenses': Decimal('770000')},
    2018: {'revenue': Decimal('0'), 'expenses': Decimal('961000')},
    2019: {'revenue': Decimal('0'), 'expenses': Decimal('1206000')},
    2020: {'revenue': Decimal('0'), 'expenses': Decimal('1804636')},
    2021: {'revenue': Decimal('2371800'), 'expenses': Decimal('3866527')},
    2022: {'revenue': Decimal('12936500'), 'expenses': Decimal('8298348.85')},
    2023: {'revenue': Decimal('25378300'), 'expenses': Decimal('11238166.47')},
    2024: {'revenue': Decimal('11459100'), 'expenses': Decimal('12399370.67')},
    # 2025: «Финансы_Питомника___.xlsm» → лист «Свод»
    # выручка = сумма по отгрузкам; расходы = «грязные» (нал+безнал, без 15%)
    2025: {'revenue': Decimal('17607998.60'), 'expenses': Decimal('14938377.28')},
}


def _resolve_selected_months(args, fallback_target_month='all'):
    """Извлекает выбранные месяцы из request.args.

    Поддерживает два механизма:
      • multi-select `?months=2&months=3&months=4` — приоритетный, нужен
        для нового фильтра «несколько месяцев».
      • старый `?month=q1|spring|all|<число>` — fallback, чтобы сохранить
        совместимость со старыми ссылками и кнопками-периодами.

    Возвращает кортеж (selected_months: List[int], period_label: str).
    Список всегда отсортирован по возрастанию, без дублей.
    """
    raw_list = args.getlist('months') or []
    cleaned = []
    seen = set()
    for v in raw_list:
        v = (v or '').strip()
        if not v.isdigit():
            continue
        m = int(v)
        if 1 <= m <= 12 and m not in seen:
            cleaned.append(m)
            seen.add(m)

    if cleaned:
        cleaned.sort()
        if cleaned == list(range(1, 13)):
            label = 'За год'
        elif len(cleaned) == 1:
            label = MONTH_NAMES.get(cleaned[0], f"Месяц {cleaned[0]}")
        elif len(cleaned) <= 3:
            # «Фев · Март · Апр» — короткая подпись, влезает в шапку
            label = ' · '.join(
                MONTH_NAMES.get(m, str(m))[:3] for m in cleaned
            )
        else:
            label = f"{len(cleaned)} мес. ({MONTH_NAMES.get(cleaned[0], '')[:3]}–{MONTH_NAMES.get(cleaned[-1], '')[:3]})"
        return cleaned, label

    target_month = args.get('month', fallback_target_month)
    return _budget_period_to_months(target_month)


@bp.route('/budget', methods=['GET', 'POST'])
@login_required
def budget():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: 
        return redirect(url_for('orders.orders_list'))
    
    # Параметры фильтрации
    year = int(request.args.get('year', msk_now().year))
    # По умолчанию берем "all" (весь год) или конкретный месяц/период
    default_month = 'all'  # Или str(msk_now().month) для фокуса на текущем
    target_month = request.args.get('month', default_month)
    tab = request.args.get('tab', 'budget')
    cf_mode = (request.args.get('cf_mode') or request.form.get('cf_mode') or 'money').strip().lower()
    if cf_mode not in ('money', 'accrual'):
        cf_mode = 'money'
    if tab not in ('budget', 'cashflow', 'cf_compare'):
        tab = 'budget'

    export = request.args.get('export')
    # Партнёры в кешфлоу — только по явному слайдеру admin/executive; в PDF/Excel никогда.
    _cf_partners_raw = (request.args.get('cf_partners') or request.form.get('cf_partners') or '0')
    cf_partners = (
        export != 'pdf'
        and current_user.role in ('admin', 'executive')
        and str(_cf_partners_raw).strip().lower() in ('1', 'true', 'on', 'yes')
        and cf_mode == 'money'
    )

    def _budget_redirect(**extra):
        kw = dict(year=year, month=target_month, tab=tab, cf_mode=cf_mode)
        if cf_partners:
            kw['cf_partners'] = 1
        kw.update(extra)
        return redirect(url_for('finance.budget', **kw))

    # POST — сразу сохраняем и редиректим, без тяжёлых агрегатов
    if request.method == 'POST':
        if current_user.role in ('executive', 'shop_manager'):
            flash('Только просмотр')
            return _budget_redirect()

        act = request.form.get('action')
        if act == 'add_item':
            db.session.add(BudgetItem(
                code=request.form.get('code'),
                name=request.form.get('name'),
                is_amortization=bool(request.form.get('is_amortization')),
                is_vium_source=bool(request.form.get('is_vium_source')),
                is_container_purchase=bool(request.form.get('is_container_purchase')),
            ))
            db.session.commit()
            flash('Статья добавлена')
        elif act == 'edit_item':
            item = BudgetItem.query.get(request.form.get('id'))
            if item:
                item.code = request.form.get('code')
                item.name = request.form.get('name')
                item.is_amortization = bool(request.form.get('is_amortization'))
                item.is_vium_source = bool(request.form.get('is_vium_source'))
                item.is_container_purchase = bool(request.form.get('is_container_purchase'))
                db.session.commit()
                flash('Статья обновлена')
        elif act == 'delete_item':
            item_id = request.form.get('id')
            if not Expense.query.filter_by(budget_item_id=item_id).first():
                BudgetItem.query.filter_by(id=item_id).delete()
                db.session.commit()
                flash('Статья удалена')
            else:
                flash('Нельзя удалить статью с расходами')
        elif 'save_plan' in request.form:
            for k, v in request.form.items():
                if k.startswith('plan['):
                    match = re.findall(r'\[(\d+)\]\[(\d+)\]', k)
                    if match:
                        iid, m = int(match[0][0]), int(match[0][1])
                        p = BudgetPlan.query.filter_by(year=year, budget_item_id=iid, month=m).first()
                        if not p:
                            p = BudgetPlan(year=year, budget_item_id=iid, month=m)
                            db.session.add(p)
                        try:
                            p.amount = float(v.replace(' ', '').replace(',', '.') or 0)
                        except Exception:
                            pass
            db.session.commit()
            flash('План сохранен')
        elif 'save_cashflow' in request.form:
            for k, v in request.form.items():
                if k.startswith('cashflow['):
                    match = re.findall(r'\[(\d+)\]', k)
                    if match:
                        m = int(match[0])
                        p = CashflowPlan.query.filter_by(year=year, month=m).first()
                        if not p:
                            p = CashflowPlan(year=year, month=m)
                            db.session.add(p)
                        try:
                            val_str = re.sub(r'[^\d.,-]', '', str(v)).replace(',', '.')
                            p.amount = float(val_str or 0)
                        except Exception as e:
                            print(f"Error parsing cashflow value: {v} -> {e}")
            db.session.commit()
            flash('План поступлений сохранен')

        return _budget_redirect()

    # Поддерживаем два механизма выбора периода:
    #   • multi-select «месяцы» (?months=2&months=3) — приоритетный,
    #   • старые быстрые кнопки (Год / Q1-Q4 / Весна / Осень) через ?month=…
    selected_months, period_label = _resolve_selected_months(
        request.args, fallback_target_month=target_month
    )
    period_end_month = max(selected_months)
    # Чтобы шаблон мог отметить выбранные option-ы в multiselect.
    selected_months_set = set(selected_months)
    is_custom_months = bool(request.args.getlist('months'))
    
    # Загрузка данных
    items = sorted(BudgetItem.query.all(), key=natural_key)
    plans = BudgetPlan.query.filter_by(year=year).all()
    
    # Умное определение периода: берем target_month, если он есть, иначе берем месяц из даты
    actual_month = func.coalesce(Expense.target_month, func.extract('month', Expense.date))
    actual_year = func.coalesce(Expense.target_year, func.extract('year', Expense.date))
    
    from app.expense_splits import budget_fact_rows_for_year
    expenses_q = budget_fact_rows_for_year(year)

    # Структура данных
    # data = { item_id: { item: Obj, months: {1:..., 2:...}, total: {...} } }
    data = {i.id: {'item': i, 'months': {m: {'plan': Decimal(0), 'fact': Decimal(0), 'diff': Decimal(0)} for m in range(1, 13)}, 'total': {'plan':Decimal(0), 'fact':Decimal(0), 'diff':Decimal(0), 'percent': 0}} for i in items}
    
    for p in plans: 
        if p.budget_item_id in data:
            data[p.budget_item_id]['months'][p.month]['plan'] = p.amount
    for e in expenses_q: 
        if e[0] in data:
            data[e[0]]['months'][e[1]]['fact'] = e[2]
        
    grand_totals = {m: {'plan':Decimal(0), 'fact':Decimal(0), 'diff':Decimal(0)} for m in range(1, 14)} # 13 - это год
    
    # Расчет итогов
    for row in data.values():
        tp, tf = Decimal(0), Decimal(0)
        for m in range(1, 13):
            d = row['months'][m]
            d['diff'] = d['plan'] - d['fact']
            tp += d['plan']
            tf += d['fact']
            
            # Глобальные итоги по месяцам
            grand_totals[m]['plan'] += d['plan']
            grand_totals[m]['fact'] += d['fact']
            grand_totals[m]['diff'] += d['diff']
            
        row['total'] = {'plan': tp, 'fact': tf, 'diff': tp - tf}

        # Итог за выбранный период (месяц/кв/сезон/multi-select).
        period_plan = Decimal(0)
        period_fact = Decimal(0)
        for m in selected_months:
            period_plan += row['months'][m]['plan']
            period_fact += row['months'][m]['fact']
        if period_plan > 0:
            period_pct = (period_fact / period_plan) * 100
        else:
            period_pct = Decimal(0)
        row['period'] = {
            'plan': period_plan,
            'fact': period_fact,
            'diff': period_plan - period_fact,
            'percent': min(period_pct, Decimal(100)),
            'percent_raw': period_pct,
        }
        
        # Процент выполнения (для прогресс-бара)
        if tp > 0:
            pct = (tf / tp) * 100
            row['total']['percent'] = min(pct, 100) # Ограничиваем для визуализации
            row['total']['percent_raw'] = pct
        else:
            row['total']['percent'] = 0
            row['total']['percent_raw'] = 0

        grand_totals[13]['plan'] += tp
        grand_totals[13]['fact'] += tf
        grand_totals[13]['diff'] += (tp - tf)

    # Итоги для выбранного периода (месяц/кв./сезон/год)
    period_totals = {'plan': Decimal(0), 'fact': Decimal(0), 'diff': Decimal(0), 'pct': 0}
    for m in selected_months:
        period_totals['plan'] += grand_totals[m]['plan']
        period_totals['fact'] += grand_totals[m]['fact']
        period_totals['diff'] += grand_totals[m]['diff']
    if period_totals['plan'] > 0:
        period_totals['pct'] = float((period_totals['fact'] / period_totals['plan']) * 100)

    # CASHFLOW — только на вкладках Cashflow / План vs Факт (не на «Бюджет»).
    need_cf = tab in ('cashflow', 'cf_compare')

    cashflow_data = {m: {'plan': Decimal(0), 'fact': Decimal(0)} for m in range(1, 13)}
    cashflow_out = {m: {'plan': grand_totals[m]['plan'], 'fact': Decimal(0)} for m in range(1, 13)}
    partner_year = Decimal(0)
    in_label = 'Оплаты клиентов'
    out_label = 'Расходы + 15% от нал'
    cf_tax15_period = Decimal(0)
    opening_balance = Decimal(0)
    cumulative = {m: {'plan_balance': Decimal(0), 'fact_balance': Decimal(0)} for m in range(1, 13)}
    yearly_cashflow = []
    cashflow_chart = {
        'labels': [MONTH_NAMES.get(m, str(m)) for m in range(1, 13)],
        'in_fact': [0.0] * 12,
        'out_fact': [0.0] * 12,
        'in_plan': [0.0] * 12,
        'out_plan': [0.0] * 12,
        'cum_fact': [0.0] * 12,
        'cum_plan': [0.0] * 12,
        'selected_months': list(selected_months),
        'mode': cf_mode,
    }
    yearly_chart = {'labels': [], 'cum_fact': [], 'net_fact': []}
    cashflow_total_plan = cashflow_total_fact = Decimal(0)
    cashflow_out_total_plan = cashflow_out_total_fact = Decimal(0)
    cashflow_period_plan = cashflow_period_fact = Decimal(0)
    cashflow_period_out_plan = cashflow_period_out_fact = Decimal(0)

    if need_cf:
        # mode=money: приход = Payment; расход = Expense+15%;
        #   партнёры (год → в декабрь) — только если админ включил cf_partners
        # mode=accrual: приход = отгрузки; расход = Expense без нал; без партнёров
        cashflow_records = CashflowPlan.query.filter_by(year=year).all()
        for r in cashflow_records:
            if r.month in cashflow_data:
                cashflow_data[r.month]['plan'] = r.amount

        partner_year = _year_partner_debt(year) if cf_partners else Decimal(0)

        if cf_mode == 'accrual':
            in_by_month = _month_realized_revenue(year)
            out_by_month = _month_expenses_fin(year, include_cash=False, include_tax15=False)
            in_label = 'Отгрузки (начисление)'
            out_label = 'Расходы без наличных'
            cf_tax15_period = Decimal(0)
        else:
            in_by_month = _month_payments(year)
            out_by_month = _month_expenses_fin(year, include_cash=True, include_tax15=True)
            out_no_tax15 = _month_expenses_fin(year, include_cash=True, include_tax15=False)
            cf_tax15_period = sum(
                ((out_by_month[m] - out_no_tax15[m]) for m in selected_months),
                Decimal(0),
            )
            if cf_partners and partner_year:
                out_by_month[12] = out_by_month[12] + partner_year
            in_label = 'Оплаты клиентов'
            out_label = (
                'Расходы + 15% от нал + партнёры' if cf_partners else 'Расходы + 15% от нал'
            )

        for m in range(1, 13):
            cashflow_data[m]['fact'] = in_by_month[m]

        cashflow_out = {
            m: {'plan': grand_totals[m]['plan'], 'fact': out_by_month[m]} for m in range(1, 13)
        }

        cashflow_total_plan = sum(cashflow_data[m]['plan'] for m in range(1, 13))
        cashflow_total_fact = sum(cashflow_data[m]['fact'] for m in range(1, 13))
        cashflow_out_total_plan = sum(cashflow_out[m]['plan'] for m in range(1, 13))
        cashflow_out_total_fact = sum(cashflow_out[m]['fact'] for m in range(1, 13))

        cashflow_period_plan = sum(cashflow_data[m]['plan'] for m in selected_months)
        cashflow_period_fact = sum(cashflow_data[m]['fact'] for m in selected_months)
        cashflow_period_out_plan = sum(cashflow_out[m]['plan'] for m in selected_months)
        cashflow_period_out_fact = sum(cashflow_out[m]['fact'] for m in selected_months)

        # Один проход по годам (2–3 SQL) вместо десятков запросов на каждый прошлый год
        nets_map = _cashflow_year_nets_map(mode=cf_mode, through_year=year)
        opening_balance = sum((nets_map[y] for y in nets_map if y < year), Decimal(0))

        start_y = year - 4
        if nets_map:
            start_y = min(start_y, min(nets_map))
        running = Decimal(0)
        yearly_cashflow = []
        for y in sorted(nets_map):
            if y > year:
                break
            net = nets_map[y]
            running += net
            if y >= start_y:
                yearly_cashflow.append({'year': y, 'net_fact': net, 'cum_fact': running})
        if not yearly_cashflow:
            yearly_cashflow = [{'year': year, 'net_fact': Decimal(0), 'cum_fact': Decimal(0)}]

        cum_in_plan = cum_in_fact = cum_out_plan = cum_out_fact = Decimal(0)
        for m in range(1, 13):
            cum_in_plan += cashflow_data[m]['plan']
            cum_in_fact += cashflow_data[m]['fact']
            cum_out_plan += cashflow_out[m]['plan']
            cum_out_fact += cashflow_out[m]['fact']
            cumulative[m]['plan_balance'] = opening_balance + cum_in_plan - cum_out_plan
            cumulative[m]['fact_balance'] = opening_balance + cum_in_fact - cum_out_fact

        cashflow_chart = {
            'labels': [MONTH_NAMES.get(m, str(m)) for m in range(1, 13)],
            'in_fact': [float(cashflow_data[m]['fact'] or 0) for m in range(1, 13)],
            'out_fact': [float(cashflow_out[m]['fact'] or 0) for m in range(1, 13)],
            'in_plan': [float(cashflow_data[m]['plan'] or 0) for m in range(1, 13)],
            'out_plan': [float(cashflow_out[m]['plan'] or 0) for m in range(1, 13)],
            'cum_fact': [float(cumulative[m]['fact_balance'] or 0) for m in range(1, 13)],
            'cum_plan': [float(cumulative[m]['plan_balance'] or 0) for m in range(1, 13)],
            'selected_months': list(selected_months),
            'mode': cf_mode,
        }
        yearly_chart = {
            'labels': [str(y['year']) for y in yearly_cashflow],
            'cum_fact': [float(y['cum_fact'] or 0) for y in yearly_cashflow],
            'net_fact': [float(y['net_fact'] or 0) for y in yearly_cashflow],
        }

    # Экспорт PDF — учитывает текущий период (multi-select или target_month)
    # и активный таб (бюджет / кешфлоу).
    if export == 'pdf':
        rendered = render_template(
            'finance/budget_pdf.html',
            year=year,
            tab=tab,
            data=data,
            grand_totals=grand_totals,
            items=items,
            month_names=MONTH_NAMES,
            selected_months=selected_months,
            period_label=period_label,
            period_totals=period_totals,
            cashflow_data=cashflow_data,
            cashflow_period_plan=cashflow_period_plan,
            cashflow_period_fact=cashflow_period_fact,
            generated_at=msk_now(),
        )
        period_safe = (period_label or 'period').replace(' ', '_').replace('/', '-').replace('·', '')
        suffix = 'Cashflow' if tab == 'cashflow' else 'Budget'
        return create_pdf_response(rendered, f"{suffix}_{year}_{period_safe}.pdf")

    return render_template('finance/budget.html',
                           year=year,
                           now_year=msk_now().year,
                           data=data,
                           grand_totals=grand_totals,
                           items=items,
                           month_names=MONTH_NAMES,
                           target_month=target_month,
                           period_label=period_label,
                           selected_months=selected_months,
                           selected_months_set=selected_months_set,
                           is_custom_months=is_custom_months,
                           period_end_month=period_end_month,
                           period_totals=period_totals,
                           active_tab=tab,
                           cf_mode=cf_mode,
                           cf_partners=cf_partners,
                           cf_in_label=in_label,
                           cf_out_label=out_label,
                           cf_tax15_period=cf_tax15_period,
                           cf_partner_year=partner_year,
                           cashflow_data=cashflow_data,
                           cashflow_total_plan=cashflow_total_plan,
                           cashflow_total_fact=cashflow_total_fact,
                           cashflow_period_plan=cashflow_period_plan,
                           cashflow_period_fact=cashflow_period_fact,
                           cashflow_period_out_plan=cashflow_period_out_plan,
                           cashflow_period_out_fact=cashflow_period_out_fact,
                           cashflow_out=cashflow_out,
                           cashflow_out_total_plan=cashflow_out_total_plan,
                           cashflow_out_total_fact=cashflow_out_total_fact,
                           cumulative=cumulative,
                           opening_balance=opening_balance,
                           yearly_cashflow=yearly_cashflow,
                           cashflow_chart=cashflow_chart,
                           yearly_chart=yearly_chart)

@bp.route('/budget/export')
@login_required
def budget_export():
    """Excel-выгрузка таблицы бюджета или кешфлоу.

    Учитывает выбор пользователя на странице:
      • активный таб `tab` (`budget` / `cashflow`),
      • период через `?months=2&months=3` (multi-select) или старое
        `?month=all|q1|spring|<число>`.

    Партнёрский долг в выгрузку не входит (ни бюджет, ни кешфлоу) —
    только оплаты / статьи Expense без начисления партнёров в декабрь.

    Дизайн новый — компактный, читаемый, с цветной подсветкой отклонений
    и итогами за период. На пустом всё ещё корректно отдаёт пустой шаблон.
    """
    if current_user.role not in ['admin', 'executive', 'shop_manager']:
        return redirect(url_for('orders.orders_list'))

    year = int(request.args.get('year', msk_now().year))
    tab = request.args.get('tab', 'budget')
    target_month = request.args.get('month', 'all')
    selected_months, period_label = _resolve_selected_months(
        request.args, fallback_target_month=target_month
    )

    # --- Загрузка данных бюджета ------------------------------------------
    items = sorted(BudgetItem.query.all(), key=natural_key)
    plans = BudgetPlan.query.filter_by(year=year).all()

    from app.expense_splits import budget_fact_rows_for_year
    expenses_q = budget_fact_rows_for_year(year)

    data = {
        i.id: {
            'item': i,
            'months': {m: {'plan': 0.0, 'fact': 0.0} for m in range(1, 13)},
        }
        for i in items
    }
    for p in plans:
        if p.budget_item_id in data:
            data[p.budget_item_id]['months'][p.month]['plan'] = float(p.amount or 0)
    for e in expenses_q:
        if e[0] in data:
            data[e[0]]['months'][int(e[1])]['fact'] = float(e[2] or 0)

    # --- Загрузка кешфлоу --------------------------------------------------
    cashflow_data = {m: {'plan': 0.0, 'fact': 0.0} for m in range(1, 13)}
    for r in CashflowPlan.query.filter_by(year=year).all():
        if r.month in cashflow_data:
            cashflow_data[r.month]['plan'] = float(r.amount or 0)
    payments_q = (
        db.session.query(
            func.extract('month', Payment.date).label('month'),
            func.sum(Payment.amount),
        )
        .filter(
            func.extract('year', Payment.date) == year,
            Payment.cash_inflow_filter(),
        )
        .group_by('month')
        .all()
    )
    for m, total in payments_q:
        if int(m) in cashflow_data:
            cashflow_data[int(m)]['fact'] = float(total or 0)

    # --- Стили (общие) ----------------------------------------------------
    style_title = PatternFill(start_color="2E7D32", end_color="2E7D32", fill_type="solid")
    style_subtitle = PatternFill(start_color="E8F5E9", end_color="E8F5E9", fill_type="solid")
    style_table_header = PatternFill(start_color="C8E6C9", end_color="C8E6C9", fill_type="solid")
    style_total = PatternFill(start_color="FFF59D", end_color="FFF59D", fill_type="solid")
    fill_red = PatternFill(start_color="FFCDD2", end_color="FFCDD2", fill_type="solid")
    fill_green = PatternFill(start_color="DCEDC8", end_color="DCEDC8", fill_type="solid")
    fill_zebra = PatternFill(start_color="F1F8E9", end_color="F1F8E9", fill_type="solid")

    # Цветовая схема План / Факт.
    # План — холодный синий («лимит»), Факт — тёплый янтарный («израсходовано»).
    # У каждой палитры есть оттенки для обычной / зебра-строк / шапки / итога.
    fill_plan = PatternFill(start_color="EAF4FB", end_color="EAF4FB", fill_type="solid")
    fill_plan_alt = PatternFill(start_color="D6E9F6", end_color="D6E9F6", fill_type="solid")
    fill_plan_head = PatternFill(start_color="BBDEFB", end_color="BBDEFB", fill_type="solid")
    fill_plan_total = PatternFill(start_color="90CAF9", end_color="90CAF9", fill_type="solid")
    fill_fact = PatternFill(start_color="FFF7E6", end_color="FFF7E6", fill_type="solid")
    fill_fact_alt = PatternFill(start_color="FFE9C2", end_color="FFE9C2", fill_type="solid")
    fill_fact_head = PatternFill(start_color="FFE0B2", end_color="FFE0B2", fill_type="solid")
    fill_fact_total = PatternFill(start_color="FFCC80", end_color="FFCC80", fill_type="solid")

    font_title = Font(bold=True, color="FFFFFF", size=14)
    font_subtitle = Font(bold=True, color="1B5E20", size=11)
    font_th = Font(bold=True, color="000000")
    font_total = Font(bold=True, size=11)
    font_plan = Font(color="0D47A1")
    font_plan_head = Font(bold=True, color="0D47A1")
    font_plan_total = Font(bold=True, color="0D47A1", size=11)
    font_fact = Font(color="E65100")
    font_fact_head = Font(bold=True, color="E65100")
    font_fact_total = Font(bold=True, color="E65100", size=11)
    thin = Border(
        left=Side(style='thin'), right=Side(style='thin'),
        top=Side(style='thin'), bottom=Side(style='thin'),
    )
    align_center = Alignment(horizontal="center", vertical="center")
    align_right = Alignment(horizontal="right", vertical="center")
    money_fmt = '#,##0 "₽"'

    def excel_pct_text(points):
        """% исп. текстом «67,1%» — мобильные Excel/Telegram не делают ×100."""
        if points is None:
            return '—'
        return f'{float(points):.1f}'.replace('.', ',') + '%'

    def paint_plan_cell(cell, zebra=False):
        cell.fill = fill_plan_alt if zebra else fill_plan
        cell.font = font_plan

    def paint_fact_cell(cell, zebra=False):
        cell.fill = fill_fact_alt if zebra else fill_fact
        cell.font = font_fact

    wb = Workbook()
    ws = wb.active

    def write_title(row, span, text):
        ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=span)
        c = ws.cell(row=row, column=1, value=text)
        c.fill = style_title
        c.font = font_title
        c.alignment = align_center
        ws.row_dimensions[row].height = 26

    def write_subtitle(row, span, text):
        ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=span)
        c = ws.cell(row=row, column=1, value=text)
        c.fill = style_subtitle
        c.font = font_subtitle
        c.alignment = align_center
        ws.row_dimensions[row].height = 22

    if tab == 'cashflow':
        # =================================================================
        # CASHFLOW: «Месяц · План · Факт · Δ · % исп.»
        # =================================================================
        ws.title = f"Cashflow {year}"

        # Колонки:
        ws.column_dimensions['A'].width = 4   # №
        ws.column_dimensions['B'].width = 22  # Месяц
        ws.column_dimensions['C'].width = 18  # План
        ws.column_dimensions['D'].width = 18  # Факт
        ws.column_dimensions['E'].width = 18  # Δ
        ws.column_dimensions['F'].width = 12  # % исп.

        write_title(1, 6, f"Cashflow {year} · {period_label}")
        write_subtitle(2, 6, f"Дата выгрузки: {msk_now().strftime('%d.%m.%Y %H:%M')}")
        row_idx = 4

        headers = ["№", "Месяц", "План, ₽", "Факт, ₽", "Δ (Факт − План)", "% исп."]
        for i, h in enumerate(headers, 1):
            c = ws.cell(row=row_idx, column=i, value=h)
            c.fill = style_table_header
            c.font = font_th
            c.border = thin
            c.alignment = align_center
        # Подкрашиваем шапку «План»/«Факт» в свои цвета — для быстрой читаемости.
        plan_h = ws.cell(row=row_idx, column=3)
        plan_h.fill = fill_plan_head
        plan_h.font = font_plan_head
        fact_h = ws.cell(row=row_idx, column=4)
        fact_h.fill = fill_fact_head
        fact_h.font = font_fact_head
        row_idx += 1

        period_plan = 0.0
        period_fact = 0.0
        for n, m in enumerate(selected_months, 1):
            plan_v = float(cashflow_data[m]['plan'] or 0)
            fact_v = float(cashflow_data[m]['fact'] or 0)
            delta = fact_v - plan_v
            pct = (fact_v / plan_v * 100) if plan_v else 0
            period_plan += plan_v
            period_fact += fact_v
            zebra = fill_zebra if n % 2 == 0 else None

            cells = [
                (1, n, align_center),
                (2, MONTH_NAMES.get(m, str(m)), Alignment(horizontal="left", vertical="center")),
                (3, plan_v, align_right),
                (4, fact_v, align_right),
                (5, delta, align_right),
                (6, excel_pct_text(pct) if plan_v else '—', align_center),
            ]
            for col, val, alg in cells:
                c = ws.cell(row=row_idx, column=col, value=val)
                c.border = thin
                c.alignment = alg
                if zebra:
                    c.fill = zebra
                if col in (3, 4, 5):
                    c.number_format = money_fmt
            # Цветовое разделение колонок План/Факт.
            paint_plan_cell(ws.cell(row=row_idx, column=3), zebra=bool(zebra))
            paint_fact_cell(ws.cell(row=row_idx, column=4), zebra=bool(zebra))
            # Подсветка дельты: положительная — зелёная, отрицательная — красная.
            delta_cell = ws.cell(row=row_idx, column=5)
            if delta < 0:
                delta_cell.fill = fill_red
                delta_cell.font = Font(bold=True, color="B71C1C")
            elif delta > 0:
                delta_cell.fill = fill_green
                delta_cell.font = Font(bold=True, color="1B5E20")
            row_idx += 1

        # ИТОГО за период
        delta_total = period_fact - period_plan
        pct_total = (period_fact / period_plan * 100) if period_plan else 0
        ws.merge_cells(start_row=row_idx, start_column=1, end_row=row_idx, end_column=2)
        c = ws.cell(row=row_idx, column=1, value=f"ИТОГО за период ({period_label})")
        c.fill = style_total
        c.font = font_total
        c.alignment = align_right
        c.border = thin
        for col, val in [(3, period_plan), (4, period_fact), (5, delta_total)]:
            c = ws.cell(row=row_idx, column=col, value=val)
            c.fill = style_total
            c.font = font_total
            c.alignment = align_right
            c.border = thin
            c.number_format = money_fmt
        # Итоговые «План»/«Факт» — насыщенные синий/янтарный для контраста.
        plan_total_cell = ws.cell(row=row_idx, column=3)
        plan_total_cell.fill = fill_plan_total
        plan_total_cell.font = font_plan_total
        fact_total_cell = ws.cell(row=row_idx, column=4)
        fact_total_cell.fill = fill_fact_total
        fact_total_cell.font = font_fact_total
        c = ws.cell(row=row_idx, column=6, value=excel_pct_text(pct_total) if period_plan else '—')
        c.fill = style_total
        c.font = font_total
        c.alignment = align_center
        c.border = thin

    else:
        # =================================================================
        # БЮДЖЕТ РАСХОДОВ
        # Если выбран 1 месяц — компактная таблица «Статья · План · Факт · Откл · %».
        # Если несколько месяцев — добавляем колонки разбивки по месяцам.
        # =================================================================
        ws.title = f"Бюджет {year}"

        n_months = len(selected_months)
        # Колонки:
        # 1: Код, 2: Статья, 3: План, 4: Факт, 5: Откл, 6: %
        # 7+: для каждого месяца — П/Ф (2 колонки)
        cols_total = 6 + (n_months * 2 if n_months > 1 else 0)

        ws.column_dimensions['A'].width = 8   # Код
        ws.column_dimensions['B'].width = 36  # Статья
        for i in range(3, 7):
            ws.column_dimensions[get_column_letter(i)].width = 14
        for i in range(7, cols_total + 1):
            ws.column_dimensions[get_column_letter(i)].width = 12

        write_title(1, cols_total, f"Бюджет расходов {year} · {period_label}")
        write_subtitle(2, cols_total, f"Дата выгрузки: {msk_now().strftime('%d.%m.%Y %H:%M')}")
        row_idx = 4

        # Шапка: верхняя строка с группами + нижняя с подзаголовками.
        # Делаем merge для группы «Итого за период» и для каждого месяца.
        ws.merge_cells(start_row=row_idx, start_column=1, end_row=row_idx + 1, end_column=1)
        c = ws.cell(row=row_idx, column=1, value="Код")
        c.fill = style_table_header
        c.font = font_th
        c.border = thin
        c.alignment = align_center

        ws.merge_cells(start_row=row_idx, start_column=2, end_row=row_idx + 1, end_column=2)
        c = ws.cell(row=row_idx, column=2, value="Статья")
        c.fill = style_table_header
        c.font = font_th
        c.border = thin
        c.alignment = align_center

        ws.merge_cells(start_row=row_idx, start_column=3, end_row=row_idx, end_column=6)
        c = ws.cell(row=row_idx, column=3, value=f"ИТОГО ЗА ПЕРИОД ({period_label})")
        c.fill = style_total
        c.font = font_th
        c.border = thin
        c.alignment = align_center

        if n_months > 1:
            for idx, m in enumerate(selected_months):
                col = 7 + idx * 2
                ws.merge_cells(start_row=row_idx, start_column=col, end_row=row_idx, end_column=col + 1)
                c = ws.cell(row=row_idx, column=col, value=MONTH_NAMES.get(m, str(m)))
                c.fill = style_table_header
                c.font = font_th
                c.border = thin
                c.alignment = align_center

        row_idx += 1
        sub_headers = [
            ("План", fill_plan_head, font_plan_head),
            ("Факт", fill_fact_head, font_fact_head),
            ("Откл", style_total, font_th),
            ("% исп.", style_total, font_th),
        ]
        for i, (h, fill, fnt) in enumerate(sub_headers, 1):
            c = ws.cell(row=row_idx, column=2 + i, value=h)
            c.fill = fill
            c.font = fnt
            c.border = thin
            c.alignment = align_center
        if n_months > 1:
            for idx, m in enumerate(selected_months):
                col = 7 + idx * 2
                # «План» — синий, «Факт» — янтарный, чтобы взгляд сразу делил пары.
                month_subs = [
                    ("План", fill_plan_head, font_plan_head),
                    ("Факт", fill_fact_head, font_fact_head),
                ]
                for j, (h, fill, fnt) in enumerate(month_subs):
                    c = ws.cell(row=row_idx, column=col + j, value=h)
                    c.fill = fill
                    c.font = fnt
                    c.border = thin
                    c.alignment = align_center

        row_idx += 1

        # --- Строки статей ----
        period_plan_total = 0.0
        period_fact_total = 0.0
        n_row = 0
        for item in items:
            row_data = data.get(item.id)
            if not row_data:
                continue

            row_plan = sum(row_data['months'][m]['plan'] for m in selected_months)
            row_fact = sum(row_data['months'][m]['fact'] for m in selected_months)
            # Пустые строки скрываем — не нужны в выгрузке.
            if row_plan == 0 and row_fact == 0:
                continue
            n_row += 1
            row_diff = row_plan - row_fact
            row_pct = (row_fact / row_plan * 100) if row_plan else 0
            period_plan_total += row_plan
            period_fact_total += row_fact

            zebra = fill_zebra if n_row % 2 == 0 else None

            cells = [
                (1, item.code, align_center),
                (2, item.name, Alignment(horizontal="left", vertical="center", wrap_text=True)),
                (3, row_plan, align_right),
                (4, row_fact, align_right),
                (5, row_diff, align_right),
                (6, excel_pct_text(row_pct) if row_plan else '—', align_center),
            ]
            for col, val, alg in cells:
                c = ws.cell(row=row_idx, column=col, value=val)
                c.border = thin
                c.alignment = alg
                if zebra:
                    c.fill = zebra
                if col in (3, 4, 5):
                    c.number_format = money_fmt

            # Цветовое разделение колонок «План» и «Факт».
            paint_plan_cell(ws.cell(row=row_idx, column=3), zebra=bool(zebra))
            paint_fact_cell(ws.cell(row=row_idx, column=4), zebra=bool(zebra))

            # Подсветка отклонения: отрицательное всегда красное,
            # в том числе при План=0 и Факт>0.
            if row_diff < 0:
                c = ws.cell(row=row_idx, column=5)
                c.fill = fill_red
                c.font = Font(bold=True, color="B71C1C")
            elif row_diff > 0:
                c = ws.cell(row=row_idx, column=5)
                c.fill = fill_green

            # Месячная разбивка
            if n_months > 1:
                for idx, m in enumerate(selected_months):
                    col = 7 + idx * 2
                    plan_v = float(row_data['months'][m]['plan'] or 0)
                    fact_v = float(row_data['months'][m]['fact'] or 0)
                    for j, val in enumerate([plan_v, fact_v]):
                        c = ws.cell(row=row_idx, column=col + j, value=val)
                        c.border = thin
                        c.alignment = align_right
                        c.number_format = money_fmt
                        if zebra:
                            c.fill = zebra
                        # Внутри пары: левая — план, правая — факт.
                        if j == 0:
                            paint_plan_cell(c, zebra=bool(zebra))
                        else:
                            paint_fact_cell(c, zebra=bool(zebra))

            row_idx += 1

        # --- ИТОГО за период
        period_diff = period_plan_total - period_fact_total
        period_pct = (period_fact_total / period_plan_total * 100) if period_plan_total else 0

        ws.merge_cells(start_row=row_idx, start_column=1, end_row=row_idx, end_column=2)
        c = ws.cell(row=row_idx, column=1, value=f"ИТОГО за период ({period_label})")
        c.fill = style_total
        c.font = font_total
        c.alignment = align_right
        c.border = thin
        for col, val in [(3, period_plan_total), (4, period_fact_total), (5, period_diff)]:
            c = ws.cell(row=row_idx, column=col, value=val)
            c.fill = style_total
            c.font = font_total
            c.alignment = align_right
            c.border = thin
            c.number_format = money_fmt
        # Итоговые «План»/«Факт» — насыщенные синий/янтарный.
        plan_total_cell = ws.cell(row=row_idx, column=3)
        plan_total_cell.fill = fill_plan_total
        plan_total_cell.font = font_plan_total
        fact_total_cell = ws.cell(row=row_idx, column=4)
        fact_total_cell.fill = fill_fact_total
        fact_total_cell.font = font_fact_total
        c = ws.cell(row=row_idx, column=6, value=excel_pct_text(period_pct) if period_plan_total else '—')
        c.fill = style_total
        c.font = font_total
        c.alignment = align_center
        c.border = thin

        if n_months > 1:
            for idx, m in enumerate(selected_months):
                col = 7 + idx * 2
                m_plan = sum(row_data['months'][m]['plan']
                             for row_data in data.values()
                             if any((row_data['months'][mm]['plan'] or row_data['months'][mm]['fact'])
                                    for mm in selected_months))
                m_fact = sum(row_data['months'][m]['fact']
                             for row_data in data.values()
                             if any((row_data['months'][mm]['plan'] or row_data['months'][mm]['fact'])
                                    for mm in selected_months))
                for j, val in enumerate([m_plan, m_fact]):
                    c = ws.cell(row=row_idx, column=col + j, value=val)
                    c.alignment = align_right
                    c.border = thin
                    c.number_format = money_fmt
                    # «План» — синий total, «Факт» — янтарный total.
                    if j == 0:
                        c.fill = fill_plan_total
                        c.font = font_plan_total
                    else:
                        c.fill = fill_fact_total
                        c.font = font_fact_total

        # Замораживаем шапку и колонку «Статья»
        ws.freeze_panes = 'C5'

    # --- Отдача файла ------------------------------------------------------
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)

    period_safe = period_label.replace(' ', '_').replace('/', '-').replace('·', '')
    name_prefix = 'Cashflow' if tab == 'cashflow' else 'Budget'
    filename = f'{name_prefix}_{year}_{period_safe}.xlsx'
    return send_file(
        buf,
        download_name=filename,
        as_attachment=True,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    )

_COST_PERIOD_LABELS = {
    '': 'Весь год',
    'q1': '1 квартал (янв–мар)',
    'q2': '2 квартал (апр–июн)',
    'q3': '3 квартал (июл–сен)',
    'q4': '4 квартал (окт–дек)',
    'spring': 'Весна (янв–июн)',
    'autumn': 'Осень (июл–дек)',
}


def _build_cost_report_xlsx(
    *,
    visible_years,
    op_rows,
    amort_rows,
    cd,
    impact_rows,
    impact_total_qty,
    impact_table_total,
    selected_year,
    selected_period,
):
    """Формирует xlsx: свод себестоимости + детализация партий (без грядок)."""
    period_label = _COST_PERIOD_LABELS.get(selected_period or '', selected_period or 'Весь год')
    exported_at = msk_now().strftime('%d.%m.%Y %H:%M')

    fill_title = PatternFill(start_color='2E7D32', end_color='2E7D32', fill_type='solid')
    fill_subtitle = PatternFill(start_color='E8F5E9', end_color='E8F5E9', fill_type='solid')
    fill_header = PatternFill(start_color='C8E6C9', end_color='C8E6C9', fill_type='solid')
    fill_section = PatternFill(start_color='F1F8E9', end_color='F1F8E9', fill_type='solid')
    fill_total = PatternFill(start_color='FFF59D', end_color='FFF59D', fill_type='solid')
    fill_zebra = PatternFill(start_color='FAFAFA', end_color='FAFAFA', fill_type='solid')
    fill_impact_hdr = PatternFill(start_color='E3F2FD', end_color='E3F2FD', fill_type='solid')
    fill_impact_total = PatternFill(start_color='FFECB3', end_color='FFECB3', fill_type='solid')

    font_title = Font(bold=True, color='FFFFFF', size=14)
    font_subtitle = Font(bold=True, color='1B5E20', size=11)
    font_th = Font(bold=True, color='000000', size=10)
    font_section = Font(bold=True, color='1B5E20', size=10)
    font_total = Font(bold=True, size=11)
    thin = Border(
        left=Side(style='thin', color='D0D0D0'),
        right=Side(style='thin', color='D0D0D0'),
        top=Side(style='thin', color='D0D0D0'),
        bottom=Side(style='thin', color='D0D0D0'),
    )
    align_center = Alignment(horizontal='center', vertical='center', wrap_text=True)
    align_left = Alignment(horizontal='left', vertical='center', wrap_text=True)
    align_right = Alignment(horizontal='right', vertical='center')
    money_fmt = '#,##0.00 "₽"'
    money_int_fmt = '#,##0 "₽"'
    qty_fmt = '#,##0'

    def paint_row(ws, row_idx, ncol, *, fill=None, font=None, number_cols=None, qty_cols=None):
        for col in range(1, ncol + 1):
            c = ws.cell(row=row_idx, column=col)
            c.border = thin
            if fill:
                c.fill = fill
            if font:
                c.font = font
            if number_cols and col in number_cols:
                c.alignment = align_right
                c.number_format = money_fmt
            elif qty_cols and col in qty_cols:
                c.alignment = align_right
                c.number_format = qty_fmt
            elif col == 1:
                c.alignment = align_left
            else:
                c.alignment = align_right

    def autosize(ws, max_col, min_w=10, max_w=42):
        for col_idx in range(1, max_col + 1):
            letter = get_column_letter(col_idx)
            best = min_w
            for row in ws.iter_rows(min_col=col_idx, max_col=col_idx):
                for cell in row:
                    if cell.value is not None:
                        best = max(best, min(len(str(cell.value)) + 2, max_w))
            ws.column_dimensions[letter].width = best

    wb = Workbook()
    cols_total = 1 + len(visible_years) * 2

    # --- Лист 1: Свод ---
    ws = wb.active
    ws.title = 'Свод себестоимости'

    def write_banner(ws, row_title, row_sub, title_text, subtitle_text):
        ws.merge_cells(start_row=row_title, start_column=1, end_row=row_title, end_column=cols_total)
        c = ws.cell(row=row_title, column=1, value=title_text)
        c.fill = fill_title
        c.font = font_title
        c.alignment = align_center
        ws.row_dimensions[row_title].height = 28
        ws.merge_cells(start_row=row_sub, start_column=1, end_row=row_sub, end_column=cols_total)
        c2 = ws.cell(row=row_sub, column=1, value=subtitle_text)
        c2.fill = fill_subtitle
        c2.font = font_subtitle
        c2.alignment = align_center
        ws.row_dimensions[row_sub].height = 22

    write_banner(
        ws, 1, 2,
        'Себестоимость — свод по годам',
        f'Год отчёта: {selected_year} · Период расходов: {period_label} · Выгрузка: {exported_at}',
    )

    header_row = 4
    ws.cell(row=header_row, column=1, value='Статья / показатель')
    col = 2
    for y in visible_years:
        qty_y = cd['qty_by_year'].get(y) or 0
        ws.cell(row=header_row, column=col, value=f'{y} — сумма')
        ws.cell(row=header_row, column=col + 1, value=f'{y} — на ед. ({qty_y} шт)')
        col += 2
    paint_row(ws, header_row, cols_total, fill=fill_header, font=font_th)
    ws.freeze_panes = ws.cell(row=header_row + 1, column=2)

    row_idx = header_row + 1

    def append_section_title(text):
        nonlocal row_idx
        ws.merge_cells(start_row=row_idx, start_column=1, end_row=row_idx, end_column=cols_total)
        c = ws.cell(row=row_idx, column=1, value=text)
        c.fill = fill_section
        c.font = font_section
        c.alignment = align_left
        ws.row_dimensions[row_idx].height = 20
        row_idx += 1

    def append_data_row(name, data_getter, *, is_total=False):
        nonlocal row_idx
        line = [name]
        for y in visible_years:
            d = data_getter(y)
            line.extend([float(d.get('sum', 0)), float(d.get('per_unit', 0))])
        for col_idx, val in enumerate(line, 1):
            ws.cell(row=row_idx, column=col_idx, value=val)
        paint_row(
            ws, row_idx, cols_total,
            fill=fill_total if is_total else (fill_zebra if row_idx % 2 == 0 else None),
            font=font_total if is_total else None,
            number_cols=set(range(2, cols_total + 1)),
        )
        row_idx += 1

    append_section_title('Операционные расходы')
    for row in op_rows:
        append_data_row(row['name'], lambda y, r=row: r['data'].get(y, {'sum': 0, 'per_unit': 0}))
    append_data_row(
        'ИТОГО операционные',
        lambda y: {'sum': float(cd['summary_totals'][y]['op']), 'per_unit': float(cd['summary_totals'][y]['op_unit'])},
        is_total=True,
    )
    row_idx += 1

    append_section_title('Амортизация')
    for row in amort_rows:
        append_data_row(row['name'], lambda y, r=row: r['data'].get(y, {'sum': 0, 'per_unit': 0}))
    append_data_row(
        'ИТОГО амортизация',
        lambda y: {'sum': float(cd['summary_totals'][y]['amort']), 'per_unit': float(cd['summary_totals'][y]['amort_unit'])},
        is_total=True,
    )
    row_idx += 1

    append_section_title('Итоговая себестоимость')
    grand_line = ['ВСЕГО себестоимость (на 1 шт.)']
    for y in visible_years:
        grand_line.extend(['', float(cd['summary_totals'][y]['total_unit'])])
    for col_idx, val in enumerate(grand_line, 1):
        ws.cell(row=row_idx, column=col_idx, value=val)
    paint_row(ws, row_idx, cols_total, fill=fill_total, font=font_total, number_cols=set(range(2, cols_total + 1)))
    autosize(ws, cols_total)

    # --- Лист 2: Детализация партий ---
    ws2 = wb.create_sheet('Влияние на цену')
    impact_cols = 9
    write_banner(
        ws2, 1, 2,
        f'Влияние на цену — партии на {selected_year} год',
        f'Период расходов: {period_label} · Поля «Грядки» исключены · Выгрузка: {exported_at}',
    )
    ws2.merge_cells(start_row=3, start_column=1, end_row=3, end_column=impact_cols)
    note = ws2.cell(
        row=3, column=1,
        value=(
            f'Строк: {len(impact_rows)} · Кол-во (без грядок): {impact_total_qty} шт · '
            f'Сумма себестоимости партий: {float(impact_table_total):,.2f} ₽'
        ),
    )
    note.fill = fill_subtitle
    note.font = Font(size=10, color='1B5E20')
    note.alignment = align_left

    hdr_row = 5
    impact_headers = [
        'Растение', 'Поле', 'Год партии', 'Кол-во, шт',
        'Цена закупки', 'Накоп. опер.', 'Накоп. аморт.',
        'Итого за ед.', 'Итого сумма',
    ]
    for i, h in enumerate(impact_headers, 1):
        ws2.cell(row=hdr_row, column=i, value=h)
    paint_row(ws2, hdr_row, impact_cols, fill=fill_impact_hdr, font=font_th)
    ws2.freeze_panes = ws2.cell(row=hdr_row + 1, column=1)

    money_cols = {5, 6, 7, 8, 9}
    row_idx = hdr_row + 1
    for n, r in enumerate(impact_rows):
        line = [
            r['name'], r['field'], r['year'], r['quantity'],
            float(r['purchase_price']), float(r['accum_opex']), float(r['accum_amort']),
            float(r['total_unit_cost']), float(r['total_cost']),
        ]
        for col_idx, val in enumerate(line, 1):
            ws2.cell(row=row_idx, column=col_idx, value=val)
        paint_row(
            ws2, row_idx, impact_cols,
            fill=fill_zebra if n % 2 else None,
            number_cols=money_cols,
            qty_cols={4},
        )
        row_idx += 1

    for col_idx, val in enumerate(
        ['ИТОГО', '', '', impact_total_qty, '', '', '', '', float(impact_table_total)],
        1,
    ):
        ws2.cell(row=row_idx, column=col_idx, value=val if val != '' else None)
    paint_row(
        ws2, row_idx, impact_cols,
        fill=fill_impact_total, font=font_total,
        number_cols={9}, qty_cols={4},
    )
    autosize(ws2, impact_cols)

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf


@bp.route('/reports/refresh-cache')
@login_required
def refresh_report_cache():
    """Принудительный сброс + прогрев кэша отчётов. Доступно всем ролям."""
    from app.report_cache import clear_report_cache, warm_heavy_reports
    clear_report_cache()
    try:
        stats = warm_heavy_reports()
        flash(
            f'Кэш отчётов обновлён (себестоимость: {stats.get("cost")}, '
            f'остатки YE: {stats.get("stock_ye")})',
            'success',
        )
        log_action('Принудительно обновил кэш финансовых отчётов')
    except Exception as e:
        flash(f'Кэш сброшен, прогрев с ошибкой: {e}', 'warning')
    nxt = request.args.get('next') or request.referrer or url_for('main.index')
    # Только относительный путь — защита от open redirect
    if not isinstance(nxt, str) or not nxt.startswith('/') or nxt.startswith('//'):
        nxt = url_for('main.index')
    return redirect(nxt)


@bp.route('/cost', methods=['GET', 'POST'])
@login_required
def cost_report():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: 
        return redirect(url_for('orders.orders_list'))
    
    current_year = msk_now().year
    years = list(range(2017, current_year + 1))
    
    if request.method == 'POST':
        if current_user.role in ('executive', 'shop_manager'):
            flash('Только просмотр')
            return redirect(url_for('finance.cost_report'))

    if request.method == 'POST' and (
        'update_purchase_price' in request.form
        or (request.is_json and (request.get_json(silent=True) or {}).get('action') == 'bulk_update_purchase_price')
    ):
        # Партия: растение + поле + год. На вкладке «Влияние» — все размеры.
        # На «Контейнерная площадка» можно уточнить size_id / lot_id.
        from app.models import StockPurchaseLot

        def _apply_one_purchase_price(item: dict) -> int:
            p_id = int(item.get('plant_id') or 0) or None
            f_id = int(item.get('field_id') or 0) or None
            batch_year = int(item.get('year') or 0) or None
            size_id = int(item['size_id']) if item.get('size_id') not in (None, '', 0, '0') else None
            lot_id = int(item['lot_id']) if item.get('lot_id') not in (None, '', 0, '0') else None
            raw_price = str(item.get('purchase_price') or '').replace(',', '.').replace(' ', '').replace('\xa0', '').strip()
            val = float(raw_price) if raw_price else 0.0
            updated = 0

            if lot_id:
                lot = StockPurchaseLot.query.get(lot_id)
                if lot:
                    lot.purchase_price = val
                    updated += 1
                    sb = StockBalance.query.filter_by(
                        plant_id=lot.plant_id,
                        size_id=lot.size_id,
                        field_id=lot.field_id,
                        year=lot.year,
                    ).first()
                    if sb:
                        sb.purchase_price = val
                        updated += 1
                return updated

            sb_q = StockBalance.query.filter_by(
                plant_id=p_id, field_id=f_id, year=batch_year
            )
            if size_id:
                sb_q = sb_q.filter_by(size_id=size_id)
            sbs = sb_q.all()
            for sb in sbs:
                sb.purchase_price = val
                updated += 1

            lot_q = StockPurchaseLot.query.filter_by(
                plant_id=p_id, field_id=f_id, year=batch_year
            )
            if size_id:
                lot_q = lot_q.filter_by(size_id=size_id)
            for lot in lot_q.all():
                lot.purchase_price = val
                updated += 1

            if updated == 0 and size_id and p_id and f_id and batch_year:
                qty = int(item.get('quantity') or 0)
                sb = StockBalance.query.filter_by(
                    plant_id=p_id, size_id=size_id, field_id=f_id, year=batch_year
                ).first()
                if sb:
                    sb.purchase_price = val
                    qty = max(qty, int(sb.quantity or 0))
                    updated += 1
                lot = StockPurchaseLot(
                    plant_id=p_id,
                    size_id=size_id,
                    field_id=f_id,
                    year=batch_year,
                    purchase_price=val,
                    quantity=max(qty, 1),
                )
                db.session.add(lot)
                updated += 1
            return updated

        payload = request.get_json(silent=True) if request.is_json else None
        if payload and payload.get('action') == 'bulk_update_purchase_price':
            ok_n = 0
            err_n = 0
            for it in payload.get('items') or []:
                try:
                    if _apply_one_purchase_price(it) > 0:
                        ok_n += 1
                    else:
                        err_n += 1
                except (TypeError, ValueError):
                    err_n += 1
            if ok_n:
                db.session.commit()
                try:
                    from app.report_cache import clear_report_cache
                    clear_report_cache('stock_ye')
                    clear_report_cache('cost_data')
                    clear_report_cache('stock_report')
                except Exception:
                    pass
            else:
                db.session.rollback()
            return jsonify({
                'status': 'ok' if ok_n else 'error',
                'updated': ok_n,
                'errors': err_n,
            })

        p_id = request.form.get('plant_id', type=int)
        f_id = request.form.get('field_id', type=int)
        batch_year = request.form.get('year', type=int)
        size_id = request.form.get('size_id', type=int)
        lot_id = request.form.get('lot_id', type=int)
        raw_price = (request.form.get('purchase_price') or '').replace(',', '.').replace(' ', '').replace('\xa0', '').strip()
        try:
            updated = _apply_one_purchase_price({
                'plant_id': p_id,
                'field_id': f_id,
                'year': batch_year,
                'size_id': size_id,
                'lot_id': lot_id,
                'purchase_price': raw_price,
                'quantity': request.form.get('quantity', type=int) or 0,
            })
            if updated:
                db.session.commit()
                try:
                    from app.report_cache import clear_report_cache
                    clear_report_cache('stock_ye')
                    clear_report_cache('cost_data')
                    clear_report_cache('stock_report')
                except Exception:
                    pass
                flash(f'Цена закупки обновлена', 'success')
            else:
                flash('Не нашли позиции этой партии в остатках — цена не записана.', 'warning')
        except (TypeError, ValueError):
            flash('Не удалось разобрать цену закупки.', 'danger')
        if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
            return jsonify({'status': 'ok'})
        return redirect(request.referrer or url_for('finance.cost_report', tab='impact'))
    
    selected_year = int(request.args.get('filter_year', current_year))
    active_tab = request.args.get('tab', 'summary')
    selected_period = request.args.get('period', '')

    cd = calculate_cost_data(selected_year, period=selected_period)
    
    years_with_data = [y for y in years if cd['summary_totals'][y]['total'] > 0]
    visible_years = sorted(list(set(years_with_data) | {current_year, selected_year}))
    if 'hide_year' in request.args: 
        visible_years = [y for y in visible_years if y not in [int(x) for x in request.args.getlist('hide_year')]]
    
    active_amort_years = [y for y in years if cd['raw_amort_source'].get(y, Decimal(0)) > 0]
    
    f_plants = [int(x) for x in request.args.getlist('filter_plant')]
    f_fields = [int(x) for x in request.args.getlist('filter_field')]
    need_impact_data = (active_tab == 'impact') or (request.args.get('export') == 'excel')
    need_container_data = (active_tab == 'container')
    bed_field_ids = get_bed_field_ids()
    container_field_ids = get_container_field_ids()
    excluded_impact_field_ids = bed_field_ids | container_field_ids

    impact_rows = []
    impact_total_qty = 0
    impact_table_total = Decimal(0)
    if need_impact_data:
        raw_rows = get_detailed_stock_at_year_end(selected_year)
        # «Влияние на цену»: грядки и контейнерная площадка не участвуют.
        impact_rows_source = [r for r in raw_rows if r['field_id'] not in excluded_impact_field_ids]
        if f_plants:
            impact_rows_source = [r for r in impact_rows_source if r['plant_id'] in f_plants]
        if f_fields:
            impact_rows_source = [r for r in impact_rows_source if r['field_id'] in f_fields]

        from app.models import StockPurchaseLot, Supplier
        from decimal import Decimal as _D
        suppliers_map = {s.id: s.name for s in Supplier.query.all()}
        lot_q = StockPurchaseLot.query.filter(StockPurchaseLot.quantity > 0)
        if f_plants:
            lot_q = lot_q.filter(StockPurchaseLot.plant_id.in_(f_plants))
        if f_fields:
            lot_q = lot_q.filter(StockPurchaseLot.field_id.in_(f_fields))
        else:
            lot_q = lot_q.filter(~StockPurchaseLot.field_id.in_(list(excluded_impact_field_ids) or [-1]))
        lots = lot_q.all()

        # Ключ партии себестоимости: растение + поле + год + поставщик + цена
        grouped_map = {}
        covered_sb_keys = set()  # (plant, field, year) закрытые лотами

        for lot in lots:
            if lot.field_id in excluded_impact_field_ids:
                continue
            pp = _D(str(lot.purchase_price or 0))
            key = (lot.plant_id, lot.field_id, lot.year, lot.supplier_id or 0, f'{pp:.2f}')
            if key not in grouped_map:
                plant_name = next((r['name'] for r in impact_rows_source if r['plant_id'] == lot.plant_id), None)
                field_name = next((r['field'] for r in impact_rows_source if r['field_id'] == lot.field_id), None)
                if plant_name is None:
                    from app.models import Plant as _Plant, Field as _Field
                    pl = _Plant.query.get(lot.plant_id)
                    plant_name = pl.name if pl else f'#{lot.plant_id}'
                if field_name is None:
                    from app.models import Field as _Field
                    fld = _Field.query.get(lot.field_id)
                    field_name = fld.name if fld else f'#{lot.field_id}'
                grouped_map[key] = {
                    'plant_id': lot.plant_id, 'field_id': lot.field_id, 'year': lot.year,
                    'name': plant_name, 'field': field_name,
                    'supplier_id': lot.supplier_id,
                    'supplier_name': suppliers_map.get(lot.supplier_id, '') if lot.supplier_id else '',
                    'total_qty': 0, 'total_purchase_val': _D(0),
                    'sample_size_id': lot.size_id,
                    'lot_price': pp,
                }
            grouped_map[key]['total_qty'] += int(lot.quantity or 0)
            grouped_map[key]['total_purchase_val'] += pp * _D(int(lot.quantity or 0))
            covered_sb_keys.add((lot.plant_id, lot.field_id, lot.year))

        # Остатки без лотов — как раньше (средняя по SB)
        for r in impact_rows_source:
            sb_key = (r['plant_id'], r['field_id'], r['year'])
            if sb_key in covered_sb_keys:
                continue
            key = (r['plant_id'], r['field_id'], r['year'], 0, 'sb')
            if key not in grouped_map:
                grouped_map[key] = {
                    'plant_id': r['plant_id'], 'field_id': r['field_id'], 'year': r['year'],
                    'name': r['name'], 'field': r['field'],
                    'supplier_id': None, 'supplier_name': '',
                    'total_qty': 0, 'total_purchase_val': Decimal(0),
                    'sample_size_id': r['size_id'],
                    'lot_price': None,
                }
            grouped_map[key]['total_qty'] += r['quantity']
            grouped_map[key]['total_purchase_val'] += r['purchase_price'] * Decimal(r['quantity'])

        for v in grouped_map.values():
            qty = v['total_qty']
            if qty == 0:
                continue
            avg_purchase_price = v['total_purchase_val'] / Decimal(qty)
            batch_year = v['year']
            ac_opex = cd['accum_opex_map'].get(batch_year, Decimal(0))
            ac_amort = cd['accum_amort_map'].get(batch_year, Decimal(0))
            total_unit_cost = avg_purchase_price + ac_opex + ac_amort
            total_cost_batch = total_unit_cost * Decimal(qty)

            label_name = v['name']
            if v.get('supplier_name'):
                label_name = f"{v['name']} · {v['supplier_name']}"

            impact_rows.append({
                'plant_id': v['plant_id'],
                'field_id': v['field_id'],
                'year': batch_year,
                'name': label_name,
                'field': v['field'],
                'quantity': qty,
                'purchase_price': avg_purchase_price,
                'accum_opex': ac_opex,
                'accum_amort': ac_amort,
                'total_unit_cost': total_unit_cost,
                'total_cost': total_cost_batch,
                'supplier_name': v.get('supplier_name') or '',
                'sample_size_id': v.get('sample_size_id'),
            })
            impact_total_qty += qty
            impact_table_total += total_cost_batch

        impact_rows.sort(key=lambda x: (x['name'], x['field'], x['year']))
    impact_summary_card = {'total_qty': impact_total_qty, 'year_cost': cd['summary_totals'][selected_year]['total'], 'unit_cost': cd['unit_cost_by_year'].get(selected_year, Decimal(0))}

    container_project_ids = get_cost_container_project_ids()
    container_cd = {
        'budget_items': {},
        'all_expenses': [],
        'qty_by_year': {},
        'summary_totals': {selected_year: {'total': Decimal(0), 'qty': 0, 'total_unit': Decimal(0)}},
        'unit_cost_by_year': {},
        'cumulative_cost': Decimal(0),
        'container_field_id': None,
        'container_field_label': None,
        'stock_as_of': None,
    }
    container_rows, container_total_qty, container_table_total = [], 0, Decimal(0)
    container_op_rows = []
    container_projects = []
    container_project_map = {}
    container_summary_card = {
        'total_qty': 0,
        'year_cost': Decimal(0),
        'unit_cost': Decimal(0),
    }
    if need_container_data:
        container_cd = calculate_container_cost_data(
            project_ids=container_project_ids,
            selected_year=selected_year,
            period=selected_period,
        )
        container_rows, container_total_qty, container_table_total = build_container_cost_table_rows(
            container_cd, plant_ids=f_plants or None,
        )

        for item in sorted(container_cd['budget_items'].values(), key=lambda x: natural_key(x.name)):
            row = {'name': item.name, 'data': {}}
            for y in visible_years:
                fact = Decimal(0)
                for yr, iid, amt in container_cd['all_expenses']:
                    if int(yr) == y and iid == item.id:
                        fact += amt
                qty = container_cd['qty_by_year'].get(y) or 0
                row['data'][y] = {
                    'sum': fact,
                    'per_unit': fact / Decimal(qty) if qty else Decimal(0),
                }
            if any(row['data'][y]['sum'] > 0 for y in visible_years):
                container_op_rows.append(row)

        container_projects = Project.query.order_by(Project.name.asc()).all()
        container_project_map = {p.id: p.name for p in container_projects}
        container_summary_card = {
            'total_qty': container_total_qty,
            'year_cost': container_cd['summary_totals'][selected_year]['total'],
            'unit_cost': container_cd['unit_cost_by_year'].get(selected_year, Decimal(0)),
        }
    
    all_plants = sorted(Plant.query.all(), key=lambda x: x.name) if need_impact_data else []
    all_items = sorted(cd['budget_items'].values(), key=lambda x: natural_key(x.name))
    
    op_rows, amort_rows = [], []
    for item in all_items:
        row = {'name': item.name, 'data': {}}
        for y in visible_years:
            fact = Decimal(0)
            for yr, iid, amt in cd['all_expenses']: 
                if int(yr) == y and iid == item.id: fact = amt
            qty = cd['qty_by_year'].get(y) or 1
            row['data'][y] = {'sum': fact, 'per_unit': fact / Decimal(qty) if cd['qty_by_year'].get(y) else Decimal(0)}
        (amort_rows if item.is_amortization else op_rows).append(row)
        
    if request.args.get('export') == 'excel':
        buf = _build_cost_report_xlsx(
            visible_years=visible_years,
            op_rows=op_rows,
            amort_rows=amort_rows,
            cd=cd,
            impact_rows=impact_rows,
            impact_total_qty=impact_total_qty,
            impact_table_total=impact_table_total,
            selected_year=selected_year,
            selected_period=selected_period,
        )
        period_suffix = f"_{selected_period}" if selected_period else ""
        return send_file(
            buf,
            download_name=f'cost_report_{selected_year}{period_suffix}.xlsx',
            as_attachment=True,
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        )

    return render_template('finance/cost.html', 
                           years=years, visible_years=visible_years, hidden_years=[], hidden_items=[], 
                           all_items=all_items, op_rows=op_rows, amort_rows=amort_rows,
                           summary_totals=cd['summary_totals'], waterfall=cd['amort_waterfall'], 
                           raw_source=cd['raw_amort_source'], active_amort_years=active_amort_years, 
                           impact_rows=impact_rows, cumulative_cost=cd['cumulative_cost'], 
                           selected_year=selected_year, selected_period=selected_period, current_year=current_year,
                           impact_summary_card=impact_summary_card, impact_table_total=impact_table_total, active_tab=active_tab, 
                           all_plants=all_plants, selected_plants=f_plants,
                           all_fields=Field.query.all() if need_impact_data else [], selected_fields=f_fields,
                           container_rows=container_rows,
                           container_total_qty=container_total_qty,
                           container_table_total=container_table_total,
                           container_summary_card=container_summary_card,
                           container_cd=container_cd,
                           container_op_rows=container_op_rows,
                           container_project_ids=container_project_ids,
                           container_projects=container_projects,
                           container_project_map=container_project_map,
                           container_field_ids=container_field_ids,
                           container_field_label=container_cd.get('container_field_label'))

@bp.route('/cost/save_container_projects', methods=['POST'])
@login_required
def save_cost_container_projects():
    if current_user.role != 'admin':
        flash('Только администратор может менять проекты для контейнерной себестоимости')
        return redirect(url_for('finance.cost_report', tab='container'))

    raw_ids = request.form.getlist('container_project_id')
    try:
        ids = save_cost_container_project_ids(raw_ids)
        flash(f'Проекты для контейнерной себестоимости сохранены ({len(ids)} шт.)', 'success')
        log_action(f'Обновил проекты контейнерной себестоимости: {ids}')
    except Exception as e:
        db.session.rollback()
        flash(f'Ошибка: {e}', 'danger')
    return redirect(url_for(
        'finance.cost_report',
        tab='container',
        filter_year=request.form.get('return_year', msk_now().year),
        period=request.form.get('return_period', ''),
    ))


@bp.route('/cost/save_override', methods=['POST'])
@login_required
def save_cost_override():
    if current_user.role != 'admin': return jsonify({'status': 'error'})
    try:
        year = int(request.form.get('year'))
        val_total = float(request.form.get('amount')) if request.form.get('amount') else None
        val_amort = float(request.form.get('amortization')) if request.form.get('amortization') else None

        override = UnitCostOverride.query.filter_by(year=year).first()
        if not override:
            override = UnitCostOverride(year=year)
            db.session.add(override)
        
        override.amount = val_total
        override.amortization = val_amort

        if override.amount is None and override.amortization is None:
            db.session.delete(override)
        
        db.session.commit()
        try:
            from app.report_cache import clear_report_cache
            clear_report_cache('cost_data')
        except Exception:
            pass
        log_action(f"Обновил ручную себестоимость для {year} года")
        flash(f'Данные за {year} год обновлены')
    except Exception as e:
        db.session.rollback()
        flash(f'Ошибка: {e}')
    
    return redirect(url_for('finance.cost_report', tab='summary', filter_year=request.form.get('return_year', msk_now().year)))

# --- ВСПОМОГАТЕЛЬНАЯ ФУНКЦИЯ ДЛЯ СВЕРКИ ---
def get_reconciliation_data(c_id, f_start, f_end, mode, use_fixed_balance=False, zero_opening=False):
    rows = []
    opening_balance = Decimal(0)
    current_bal = Decimal(0)
    
    client = Client.query.get(c_id)
    fixed_balance = Decimal(str(client.fixed_balance)) if client and client.fixed_balance is not None else None
    fixed_balance_date = client.fixed_balance_date if client else None
    
    # 1. РАСЧЕТ ВХОДЯЩЕГО САЛЬДО (пропуск при zero_opening — только обороты периода)
    if not zero_opening and f_start:
        f_start_date = datetime.strptime(f_start, '%Y-%m-%d').date()
        
        if use_fixed_balance and fixed_balance is not None and fixed_balance_date is not None and fixed_balance_date < f_start_date:
            base_balance = fixed_balance
            base_date_filter = func.date(Document.date) > fixed_balance_date
            base_date_filter_order = func.date(Order.date) > fixed_balance_date
            base_date_filter_payment = func.date(Payment.date) > fixed_balance_date
        else:
            base_balance = Decimal(0)
            base_date_filter = True
            base_date_filter_order = True
            base_date_filter_payment = True

        past_shipments_real = db.session.query(func.sum(OrderItem.price * DocumentRow.quantity))\
            .select_from(Document)\
            .join(Order, Document.order_id == Order.id)\
            .join(DocumentRow, DocumentRow.document_id == Document.id)\
            .join(OrderItem, and_(
                OrderItem.order_id == Document.order_id,
                OrderItem.plant_id == DocumentRow.plant_id,
                OrderItem.size_id == DocumentRow.size_id,
                OrderItem.field_id == DocumentRow.field_from_id
            ))\
            .filter(Order.client_id == c_id, Document.doc_type == 'shipment', func.date(Document.date) < f_start, base_date_filter).scalar() or Decimal(0)

        past_shipments_ghost = db.session.query(func.sum(OrderItem.price * OrderItem.quantity))\
            .join(Order)\
            .filter(Order.client_id == c_id, Order.status == 'ghost', func.date(Order.date) < f_start, base_date_filter_order).scalar() or Decimal(0)

        past_payments = db.session.query(func.sum(Payment.amount))\
            .join(Order)\
            .filter(Order.client_id == c_id, func.date(Payment.date) < f_start, base_date_filter_payment).scalar() or Decimal(0)
        
        opening_balance = base_balance + (Decimal(str(past_shipments_real)) + Decimal(str(past_shipments_ghost))) - Decimal(str(past_payments))
        
        rows.append({
            'date': datetime.strptime(f_start, '%Y-%m-%d'), 
            'sort_date': datetime.strptime(f_start, '%Y-%m-%d'),
            'desc': 'Входящее сальдо', 'debit': Decimal(0), 'credit': Decimal(0), 
            'is_balance': True, 'doc_items': [], 'invoice_info': '', 'balance': opening_balance,
            'has_payments': False
        })
    elif not zero_opening and use_fixed_balance and fixed_balance is not None and fixed_balance_date is not None:
        opening_balance = fixed_balance
        dt = datetime.combine(fixed_balance_date, datetime.min.time())
        rows.append({
            'date': dt, 
            'sort_date': dt,
            'desc': 'Фиксированное сальдо (Корректировка)', 'debit': Decimal(0), 'credit': Decimal(0), 
            'is_balance': True, 'doc_items': [], 'invoice_info': '', 'balance': opening_balance,
            'has_payments': False
        })

    # 2. СБОР ДАННЫХ
    raw_rows = []
    
    # Предварительно загружаем ID заказов, у которых есть оплаты (для кнопки гармошки)
    # Это нужно, чтобы знать, рисовать ли кнопку "показать оплаты" у отгрузки
    paid_orders_query = db.session.query(Payment.order_id).join(Order).filter(Order.client_id == c_id).distinct()
    paid_orders_ids = set(r[0] for r in paid_orders_query.all())

    # А. Документы (Отгрузки) — pre-load order items for price lookup
    ship_query = db.session.query(Document).join(Order).filter(Order.client_id == c_id, Document.doc_type == 'shipment')
    if f_start: ship_query = ship_query.filter(func.date(Document.date) >= f_start)
    if f_end: ship_query = ship_query.filter(func.date(Document.date) <= f_end)
    if use_fixed_balance and fixed_balance_date is not None:
        ship_query = ship_query.filter(func.date(Document.date) > fixed_balance_date)
    
    ship_docs = ship_query.all()
    ship_order_ids = list(set(d.order_id for d in ship_docs if d.order_id))
    oi_price_map = {}
    if ship_order_ids:
        oi_rows = OrderItem.query.filter(OrderItem.order_id.in_(ship_order_ids)).all()
        for oi in oi_rows:
            oi_price_map[(oi.order_id, oi.plant_id, oi.size_id, oi.field_id)] = oi.price

    for doc in ship_docs:
        doc_sum = Decimal(0); doc_items_list = []
        for r in doc.rows:
            raw_price = oi_price_map.get((doc.order_id, r.plant_id, r.size_id, r.field_from_id))
            price = Decimal(str(raw_price)) if raw_price is not None else Decimal(0)
            row_sum = price * Decimal(r.quantity)
            doc_sum += row_sum
            doc_items_list.append({'date': doc.date, 'name': r.plant.name if r.plant else '-', 'size': r.size.name if r.size else '-', 'field': r.field_from.name if r.field_from else '-', 'qty': r.quantity, 'price': price, 'sum': row_sum})
        
        inv_info = f"Счет № {doc.order.invoice_number} от {doc.order.invoice_date.strftime('%d.%m.%Y')}" if (doc.order and doc.order.invoice_number and doc.order.invoice_date) else (f"Счет № {doc.order.invoice_number}" if (doc.order and doc.order.invoice_number) else "")
        
        raw_rows.append({
            'date': doc.date, 
            'sort_date': doc.date, 
            'desc': f"Отгрузка (Заказ #{doc.order_id})", 
            'invoice_info': inv_info, 
            'debit': doc_sum, 
            'credit': Decimal(0), 
            'order_id': doc.order_id, 
            'doc_items': doc_items_list, 
            'is_grouped': False,
            'has_payments': (doc.order_id in paid_orders_ids) # Флаг наличия оплат
        })

    # Б. Ghost (Архивные отгрузки)
    ghost_query = Order.query.filter(Order.client_id == c_id, Order.status == 'ghost')
    if f_start: ghost_query = ghost_query.filter(func.date(Order.date) >= f_start)
    if f_end: ghost_query = ghost_query.filter(func.date(Order.date) <= f_end)
    if use_fixed_balance and fixed_balance_date is not None:
        ghost_query = ghost_query.filter(func.date(Order.date) > fixed_balance_date)
    
    for o in ghost_query.all():
        g_sum = Decimal(0); ghost_items_list = []
        for i in o.items:
            price = Decimal(str(i.price)) if i.price else Decimal(0)
            row_sum = price * Decimal(i.quantity)
            g_sum += row_sum
            ghost_items_list.append({'date': o.date, 'name': i.plant.name, 'size': i.size.name, 'field': i.field.name, 'qty': i.quantity, 'price': price, 'sum': row_sum})
        
        inv_info = f"Счет № {o.invoice_number} от {o.invoice_date.strftime('%d.%m.%Y')}" if (o.invoice_number and o.invoice_date) else (f"Счет № {o.invoice_number}" if o.invoice_number else "")
        
        raw_rows.append({
            'date': o.date, 
            'sort_date': o.date, 
            'desc': f"Архив. отгрузка #{o.id}", 
            'invoice_info': inv_info, 
            'debit': g_sum, 
            'credit': Decimal(0), 
            'order_id': o.id, 
            'doc_items': ghost_items_list, 
            'is_grouped': False,
            'has_payments': (o.id in paid_orders_ids) # Флаг наличия оплат
        })

    # В. Оплаты
    # Изменили запрос: берем Payment и Order целиком, чтобы достать invoice_number
    pay_query = db.session.query(Payment, Order).join(Order).filter(Order.client_id == c_id)
    if f_start: pay_query = pay_query.filter(func.date(Payment.date) >= f_start)
    if f_end: pay_query = pay_query.filter(func.date(Payment.date) <= f_end)
    if use_fixed_balance and fixed_balance_date is not None:
        pay_query = pay_query.filter(func.date(Payment.date) > fixed_balance_date)
    
    for p, o in pay_query.all():
        display_date = datetime.combine(p.date, datetime.min.time())
        sort_date_val = (o.date + timedelta(seconds=1)) if o.date else display_date
        
        # Формируем информацию о счете так же, как в отгрузках, для группировки
        inv_info = f"Счет № {o.invoice_number} от {o.invoice_date.strftime('%d.%m.%Y')}" if (o.invoice_number and o.invoice_date) else (f"Счет № {o.invoice_number}" if o.invoice_number else "")
        
        # Создаем элемент детализации для оплаты, чтобы показать его внутри группы
        is_writeoff = (p.payment_type or '') == 'writeoff'
        pay_label = (
            f"Списание долга от {p.date.strftime('%d.%m.%Y')}"
            if is_writeoff
            else f"Оплата от {p.date.strftime('%d.%m.%Y')}"
        )
        payment_item_detail = {
            'date': display_date,
            'name': pay_label,
            'size': '-',
            'field': '-',
            'qty': 1,
            'price': Decimal(str(p.amount)),
            'sum': Decimal(str(p.amount)),
            'type': 'payment',
            'payment_id': p.id,
            'payment_type': p.payment_type or 'cashless',
            'comment': (p.comment or '').strip(),
        }

        raw_rows.append({
            'date': display_date, 
            'sort_date': sort_date_val, 
            'desc': (
                f"Списание долга (заказ #{p.order_id})"
                if is_writeoff
                else f"Оплата (по заказу #{p.order_id})"
            ),
            'debit': Decimal(0), 
            'credit': Decimal(str(p.amount)), 
            'order_id': p.order_id,
            'payment_id': p.id,
            'doc_items': [payment_item_detail], # Кладем детализацию сюда
            'invoice_info': inv_info, # Теперь здесь есть номер счета!
            'is_grouped': False,
            'has_payments': False,
            'is_payment_row': True,
            'is_writeoff': is_writeoff,
        })

    # 3. ГРУППИРОВКА И СОРТИРОВКА
    if mode == 'grouped':
        grouped_map = {}
        final_rows = []
        
        for r in raw_rows:
            # Группируем всё (и отгрузки, и оплаты), если есть номер счета
            if r.get('invoice_info'):
                key = r['invoice_info']
                
                if key not in grouped_map:
                    # Создаем новую группу
                    new_group = r.copy()
                    new_group['is_grouped'] = True
                    # Если первая запись была оплатой, меняем описание, иначе оставляем "Реализация..." или меняем на общее
                    new_group['desc'] = "Операции по счету" 
                    new_group['doc_items'] = list(r['doc_items'])
                    # Инициализируем суммы, так как r.copy() взяло только текущие значения
                    new_group['debit'] = r['debit']
                    new_group['credit'] = r['credit']
                    
                    grouped_map[key] = new_group
                else:
                    # Добавляем к существующей группе
                    grouped_map[key]['debit'] += r['debit']
                    grouped_map[key]['credit'] += r['credit'] # Суммируем оплаты
                    grouped_map[key]['doc_items'].extend(r['doc_items'])
                    
                    # Обновляем даты по самой ранней операции
                    if r['sort_date'] < grouped_map[key]['sort_date']: grouped_map[key]['sort_date'] = r['sort_date']
                    if r['date'] < grouped_map[key]['date']: grouped_map[key]['date'] = r['date']
                    
                    # Если это была запись отгрузки (есть order_id с флагом), сохраняем флаг
                    if r.get('has_payments'): grouped_map[key]['has_payments'] = True
            else:
                # Если счета нет - оставляем как есть (например, входящее сальдо или оплата без привязки)
                final_rows.append(r)
        
        # Сортируем детали внутри групп по дате
        for grp in grouped_map.values(): 
            grp['doc_items'].sort(key=lambda x: x['date'])
            
        final_rows.extend(grouped_map.values())
        raw_rows = final_rows

    # Сортировка по дате привязки
    raw_rows.sort(key=lambda x: x['sort_date'])
    
    # 4. РАСЧЕТ ИТОГОВОГО САЛЬДО И ОБОРОТОВ
    current_bal = opening_balance
    
    # Переменные для итогов по колонкам
    total_debit = Decimal(0)
    total_credit = Decimal(0)

    for r in raw_rows:
        # Суммируем обороты за период (не считая входящее сальдо, если оно реализовано как строка)
        # В твоем коде входящее сальдо имеет флаг 'is_balance', его в обороты включать не надо
        if not r.get('is_balance'):
            total_debit += r['debit']
            total_credit += r['credit']

        current_bal += r['debit'] - r['credit']
        r['balance'] = current_bal
        rows.append(r)
        
    return rows, current_bal, total_debit, total_credit


def _parse_zero_opening_arg():
    return request.args.get('zero_opening') in ('1', 'true', 'on', 'yes')


def build_reconciliation_detail_rows(c_id, f_start, f_end):
    """Группы по заказам для детального Excel (формат как «Камолов отгрузки»).

    Возвращает список групп:
      {
        'order_id', 'pp', 'client', 'invoice',
        'lines': [{name, size, field, qty, price, sum, ship_date}, ...],
        'payments': [{date, number, amount, payment_type}, ...],
        'expenses': [{date, amount, description, budget_item,
                      invoice_id, invoice_name, invoice_amount, invoice_due}, ...],
      }
    """
    client = Client.query.get(c_id)
    client_name = client.name if client else ''

    ship_query = db.session.query(Document).join(Order).filter(
        Order.client_id == c_id, Document.doc_type == 'shipment'
    )
    if f_start:
        ship_query = ship_query.filter(func.date(Document.date) >= f_start)
    if f_end:
        ship_query = ship_query.filter(func.date(Document.date) <= f_end)

    ship_docs = ship_query.order_by(Document.date).all()
    ship_order_ids = list({d.order_id for d in ship_docs if d.order_id})

    oi_price_map = {}
    if ship_order_ids:
        for oi in OrderItem.query.filter(OrderItem.order_id.in_(ship_order_ids)).all():
            oi_price_map[(oi.order_id, oi.plant_id, oi.size_id, oi.field_id)] = oi.price

    # Оплаты по заказам с отгрузкой — все оплаты заказа (как в образце),
    # плюс оплаты периода по заказам без отгрузки.
    pay_query = db.session.query(Payment).join(Order).filter(Order.client_id == c_id)
    all_client_payments = pay_query.order_by(Payment.date).all()
    payments_by_order = {}
    for p in all_client_payments:
        payments_by_order.setdefault(p.order_id, []).append(p)

    # Расходы, закрывающие заказ через взаимозачёт / привязку к счёту поставщика
    client_order_ids = [
        r[0] for r in db.session.query(Order.id).filter(
            Order.client_id == c_id,
            Order.status != 'canceled',
            Order.is_deleted == False,
        ).all()
    ]
    expenses_by_order = {}
    if client_order_ids:
        for e in (
            Expense.query.filter(Expense.barter_order_id.in_(client_order_ids))
            .order_by(Expense.date.asc(), Expense.id.asc())
            .all()
        ):
            expenses_by_order.setdefault(e.barter_order_id, []).append(e)

    def _invoice_label(order):
        if not order:
            return ''
        if order.invoice_number and order.invoice_date:
            return f"Счет №{order.invoice_number} от {order.invoice_date.strftime('%d.%m.%Y')}"
        if order.invoice_number:
            return f"Счет №{order.invoice_number}"
        return f"Заказ #{order.id}"

    def _pp_number(order):
        if order and order.invoice_number:
            digits = ''.join(ch for ch in str(order.invoice_number) if ch.isdigit())
            if digits:
                try:
                    return int(digits)
                except ValueError:
                    pass
            return order.invoice_number
        return order.id if order else ''

    def _payment_number(payment):
        comment = (payment.comment or '').strip()
        if comment:
            # часто в комментарии номер ПП
            digits = ''.join(ch for ch in comment if ch.isdigit())
            if digits and len(digits) <= 8:
                return digits
            return comment[:40]
        return payment.id

    def _expense_rows(order_id):
        rows = []
        for e in (expenses_by_order.get(order_id) or []):
            inv = e.invoice
            rows.append({
                'date': e.date.strftime('%d.%m.%Y') if e.date else '',
                'amount': float(Decimal(str(e.amount or 0))),
                'description': (e.description or '').strip(),
                'budget_item': e.item.name if e.item else '',
                'invoice_id': e.invoice_id,
                'invoice_name': (inv.original_name if inv else '') or '',
                'invoice_amount': float(Decimal(str(inv.amount or 0))) if inv else None,
                'invoice_due': inv.due_date.strftime('%d.%m.%Y') if inv and inv.due_date else '',
            })
        return rows

    groups_map = {}
    group_order = []

    def _ensure_group(order):
        if not order:
            return None
        if order.id not in groups_map:
            groups_map[order.id] = {
                'order_id': order.id,
                'pp': _pp_number(order),
                'client': client_name,
                'invoice': _invoice_label(order),
                'lines': [],
                'payments': [
                    {
                        'date': p.date.strftime('%d.%m.%Y') if p.date else '',
                        'number': _payment_number(p),
                        'amount': float(Decimal(str(p.amount or 0))),
                        'payment_type': p.payment_type or 'cashless',
                    }
                    for p in (payments_by_order.get(order.id) or [])
                ],
                'expenses': _expense_rows(order.id),
            }
            group_order.append(order.id)
        return groups_map[order.id]

    for doc in ship_docs:
        group = _ensure_group(doc.order)
        if not group:
            continue
        ship_date = doc.date.strftime('%d.%m.%Y') if doc.date else ''
        for r in doc.rows:
            raw_price = oi_price_map.get((doc.order_id, r.plant_id, r.size_id, r.field_from_id))
            price = Decimal(str(raw_price)) if raw_price is not None else Decimal(0)
            qty = Decimal(r.quantity or 0)
            group['lines'].append({
                'name': r.plant.name if r.plant else '-',
                'size': r.size.name if r.size else '-',
                'field': r.field_from.name if r.field_from else '-',
                'qty': float(qty),
                'price': float(price),
                'sum': float(price * qty),
                'ship_date': ship_date,
            })

    ghost_query = Order.query.filter(Order.client_id == c_id, Order.status == 'ghost')
    if f_start:
        ghost_query = ghost_query.filter(func.date(Order.date) >= f_start)
    if f_end:
        ghost_query = ghost_query.filter(func.date(Order.date) <= f_end)
    for o in ghost_query.order_by(Order.date).all():
        group = _ensure_group(o)
        ship_date = o.date.strftime('%d.%m.%Y') if o.date else ''
        for i in o.items:
            price = Decimal(str(i.price)) if i.price else Decimal(0)
            qty = Decimal(i.quantity or 0)
            group['lines'].append({
                'name': i.plant.name if i.plant else '-',
                'size': i.size.name if i.size else '-',
                'field': i.field.name if i.field else '-',
                'qty': float(qty),
                'price': float(price),
                'sum': float(price * qty),
                'ship_date': ship_date,
            })

    # Оплаты / расходы периода по заказам без отгрузки в выборке
    candidate_ids = set(payments_by_order.keys()) | set(expenses_by_order.keys())
    for order_id in candidate_ids:
        if order_id in groups_map:
            continue
        pays = payments_by_order.get(order_id) or []
        in_period = []
        for p in pays:
            if not p.date:
                continue
            d = p.date.isoformat() if hasattr(p.date, 'isoformat') else str(p.date)
            if f_start and d < f_start:
                continue
            if f_end and d > f_end:
                continue
            in_period.append(p)
        exps = expenses_by_order.get(order_id) or []
        exps_in_period = []
        for e in exps:
            if not e.date:
                continue
            d = e.date.isoformat() if hasattr(e.date, 'isoformat') else str(e.date)
            if f_start and d < f_start:
                continue
            if f_end and d > f_end:
                continue
            exps_in_period.append(e)
        if not in_period and not exps_in_period:
            continue
        order = Order.query.get(order_id)
        group = _ensure_group(order)
        if not group:
            continue
        if in_period:
            group['payments'] = [
                {
                    'date': p.date.strftime('%d.%m.%Y') if p.date else '',
                    'number': _payment_number(p),
                    'amount': float(Decimal(str(p.amount or 0))),
                    'payment_type': p.payment_type or 'cashless',
                }
                for p in in_period
            ]
        if exps_in_period:
            group['expenses'] = [
                {
                    'date': e.date.strftime('%d.%m.%Y') if e.date else '',
                    'amount': float(Decimal(str(e.amount or 0))),
                    'description': (e.description or '').strip(),
                    'budget_item': e.item.name if e.item else '',
                    'invoice_id': e.invoice_id,
                    'invoice_name': (e.invoice.original_name if e.invoice else '') or '',
                    'invoice_amount': float(Decimal(str(e.invoice.amount or 0))) if e.invoice else None,
                    'invoice_due': e.invoice.due_date.strftime('%d.%m.%Y') if e.invoice and e.invoice.due_date else '',
                }
                for e in exps_in_period
            ]
        # Без фейковой строки «Оплаты без отгрузки» на листе расшифровки —
        # такие заказы остаются только на листе оплат/расходов.

    return [groups_map[oid] for oid in group_order]


@bp.route('/reports/reconciliation')
@login_required
def reports_reconciliation():
    clients = Client.query.all()
    cid = request.args.get('client_id')
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')
    mode = request.args.get('mode', 'grouped')
    zero_opening = _parse_zero_opening_arg()
    
    rows = []
    total_bal = Decimal(0)
    t_debit = Decimal(0)
    t_credit = Decimal(0)
    client_name = ''
    barter_orders = []
    barter_totals = {'total': Decimal(0), 'paid': Decimal(0), 'remaining': Decimal(0)}
    writeoff_orders = []
    
    current_url = request.url

    if cid:
        try:
            client_obj = Client.query.get(int(cid))
            client_name = client_obj.name if client_obj else "Неизвестный"
            rows, total_bal, t_debit, t_credit = get_reconciliation_data(
                int(cid), f_start, f_end, mode, zero_opening=zero_opening
            )
            
            # Получаем бартерные заказы клиента (при агентских — только наша часть)
            b_orders = Order.query.filter(Order.client_id == int(cid), Order.is_barter == True, Order.status != 'canceled', Order.is_deleted == False).all()
            for bo in b_orders:
                bo_total = Decimal(str(bo.net_sum if bo.agency_enabled else bo.total_sum or 0))
                bo_paid = sum((Decimal(str(e.amount or 0)) for e in bo.barter_expenses), Decimal(0))
                bo_remaining = bo_total - bo_paid
                barter_orders.append({
                    'order': bo,
                    'total': bo_total,
                    'paid': bo_paid,
                    'remaining': bo_remaining
                })
                barter_totals['total'] += bo_total
                barter_totals['paid'] += bo_paid
                barter_totals['remaining'] += bo_remaining
            writeoff_orders = _client_orders_with_debt(int(cid))
        except Exception as e:
            flash(f"Ошибка: {str(e)}")
            print(f"RECONCILIATION ERROR: {e}")

    # Передаем debit и credit в totals
    return render_template('finance/reports.html', active_tab='reconciliation', clients=clients, rows=rows, 
                           totals={'balance': total_bal, 'debit': t_debit, 'credit': t_credit}, 
                           filters={'client_id': cid, 'start': f_start, 'end': f_end, 'zero_opening': zero_opening},
                           client_name=client_name, mode=mode,
                           zero_opening=zero_opening,
                           current_url=current_url,
                           barter_orders=barter_orders,
                           barter_totals=barter_totals,
                           writeoff_orders=writeoff_orders)

def _order_open_debt(order):
    """Открытый долг по заказу: сумма заказа − сумма оплат (включая writeoff)."""
    total = Decimal(str(order.total_sum or 0))
    paid = sum((Decimal(str(p.amount or 0)) for p in (order.payments or [])), Decimal(0))
    debt = total - paid
    return debt if debt > 0 else Decimal(0)


def _client_orders_with_debt(client_id):
    """Заказы клиента с положительным остатком долга (для списания)."""
    orders = (
        Order.query.filter(
            Order.client_id == client_id,
            Order.status != 'canceled',
            Order.is_deleted == False,
        )
        .order_by(Order.date.desc(), Order.id.desc())
        .all()
    )
    result = []
    for o in orders:
        debt = _order_open_debt(o)
        if debt <= 0:
            continue
        inv = ''
        if o.invoice_number and o.invoice_date:
            inv = f"Счет № {o.invoice_number} от {o.invoice_date.strftime('%d.%m.%Y')}"
        elif o.invoice_number:
            inv = f"Счет № {o.invoice_number}"
        result.append({
            'id': o.id,
            'date': o.date.strftime('%d.%m.%Y') if o.date else '',
            'invoice': inv,
            'total': float(o.total_sum or 0),
            'debt': float(debt),
            'label': f"#{o.id}" + (f" · {inv}" if inv else '') + f" · долг {debt:,.0f}".replace(',', ' '),
        })
    return result


@bp.route('/reports/reconciliation/writeoff', methods=['POST'])
@login_required
def reports_reconciliation_writeoff():
    """Admin-only: корректирующая оплата payment_type=writeoff для списания долга клиента."""
    if current_user.role != 'admin':
        flash('Списание долга доступно только администратору', 'danger')
        return redirect(url_for('finance.reports_reconciliation'))

    cid = request.form.get('client_id')
    order_id = request.form.get('order_id')
    comment = (request.form.get('comment') or '').strip()
    amount_raw = (request.form.get('amount') or '').strip().replace(' ', '').replace(',', '.')
    date_raw = (request.form.get('date') or '').strip()
    return_to = request.form.get('return_to') or ''

    def _back():
        if return_to:
            return redirect(return_to)
        return redirect(url_for(
            'finance.reports_reconciliation',
            client_id=cid,
            start_date=request.form.get('start_date'),
            end_date=request.form.get('end_date'),
            mode=request.form.get('mode') or 'grouped',
        ))

    if not comment:
        flash('Комментарий обязателен для списания долга', 'danger')
        return _back()
    if not cid or not order_id:
        flash('Выберите клиента и заказ', 'danger')
        return _back()

    try:
        amount = Decimal(amount_raw)
    except Exception:
        flash('Некорректная сумма списания', 'danger')
        return _back()
    if amount <= 0:
        flash('Сумма списания должна быть больше нуля', 'danger')
        return _back()

    try:
        pay_date = datetime.strptime(date_raw, '%Y-%m-%d').date() if date_raw else msk_today()
    except Exception:
        flash('Некорректная дата', 'danger')
        return _back()

    order = Order.query.get(int(order_id))
    if not order or int(order.client_id) != int(cid):
        flash('Заказ не найден у этого клиента', 'danger')
        return _back()
    if order.status == 'canceled' or getattr(order, 'is_deleted', False):
        flash('Нельзя списать долг по отменённому заказу', 'danger')
        return _back()

    debt = _order_open_debt(order)
    if amount > debt + Decimal('0.01'):
        flash(f'Сумма превышает долг по заказу ({debt})', 'danger')
        return _back()

    # Чуть округляем вверх до долга при копеечных расхождениях
    if amount > debt:
        amount = debt

    p = Payment(
        order_id=order.id,
        amount=amount,
        date=pay_date,
        payment_type='writeoff',
        comment=comment[:200],
    )
    db.session.add(p)
    db.session.commit()
    log_action(
        f"Списание долга клиента #{cid}: заказ #{order.id}, сумма {amount}, дата {pay_date}, "
        f"комментарий: {comment[:120]}"
    )
    flash(f'Долг списан: {amount} ₽ по заказу #{order.id}', 'success')
    return _back()


@bp.route('/reports/reconciliation/writeoff/delete', methods=['POST'])
@login_required
def reports_reconciliation_writeoff_delete():
    """Admin-only: удаление ранее проведённого списания долга (payment_type=writeoff)."""
    if current_user.role != 'admin':
        flash('Удаление списания доступно только администратору', 'danger')
        return redirect(url_for('finance.reports_reconciliation'))

    payment_id = request.form.get('payment_id')
    return_to = request.form.get('return_to') or ''
    cid = request.form.get('client_id')

    def _back():
        if return_to:
            return redirect(return_to)
        return redirect(url_for(
            'finance.reports_reconciliation',
            client_id=cid,
            start_date=request.form.get('start_date'),
            end_date=request.form.get('end_date'),
            mode=request.form.get('mode') or 'grouped',
        ))

    p = Payment.query.get(payment_id)
    if not p or (p.payment_type or '') != 'writeoff':
        flash('Списание не найдено', 'danger')
        return _back()

    order = Order.query.get(p.order_id)
    if cid and order and int(order.client_id) != int(cid):
        flash('Списание не принадлежит этому клиенту', 'danger')
        return _back()

    amount = p.amount
    order_id = p.order_id
    db.session.delete(p)
    db.session.commit()
    log_action(f"Удалил списание долга: payment #{payment_id}, заказ #{order_id}, сумма {amount}")
    flash(f'Списание удалено: {amount} ₽ (заказ #{order_id})', 'success')
    return _back()


@bp.route('/reports/reconciliation/export')
@login_required
def reports_reconciliation_export():
    from openpyxl.styles import Font, Alignment, Border, Side, PatternFill
    
    cid = request.args.get('client_id')
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')
    mode = request.args.get('mode', 'grouped')
    zero_opening = _parse_zero_opening_arg()
    
    if not cid: return redirect(url_for('finance.reports_reconciliation'))
    
    client_obj = Client.query.get(int(cid))
    client_name = client_obj.name if client_obj else "Неизвестный"
    
    # Получаем данные (ИСПРАВЛЕНО: принимаем 4 значения)
    rows, final_balance, t_debit, t_credit = get_reconciliation_data(
        int(cid), f_start, f_end, mode, zero_opening=zero_opening
    )
    
    wb = Workbook()
    ws = wb.active
    ws.title = "Акт сверки"
    
    # Стили
    bold_font = Font(bold=True)
    italic_font = Font(italic=True, size=10, color="555555") # Для деталей
    header_fill = PatternFill(start_color="E0F2F1", end_color="E0F2F1", fill_type="solid")
    detail_fill = PatternFill(start_color="F9FAFB", end_color="F9FAFB", fill_type="solid") # Фон для деталей
    border_style = Border(left=Side(style='thin'), right=Side(style='thin'), top=Side(style='thin'), bottom=Side(style='thin'))
    align_center = Alignment(horizontal='center', vertical='center')
    align_right = Alignment(horizontal='right', vertical='center')
    
    # Заголовок
    ws.merge_cells('A1:F1')
    ws['A1'] = f"Акт сверки с {client_name}"
    ws['A1'].font = Font(size=14, bold=True, color="2E7D32")
    ws['A1'].alignment = align_center
    
    ws.merge_cells('A2:F2')
    period_str = f"Период: {datetime.strptime(f_start, '%Y-%m-%d').strftime('%d.%m.%Y') if f_start else '...'} - {datetime.strptime(f_end, '%Y-%m-%d').strftime('%d.%m.%Y') if f_end else '...'}"
    if zero_opening:
        period_str += " · без входящего сальдо"
    ws['A2'] = period_str
    ws['A2'].alignment = align_center
    
    # Шапка таблицы
    headers = ["Дата", "Документ / Операция", "Основание (Счет)", "Дебет (Отгрузка)", "Кредит (Оплата)", "Сальдо"]
    ws.append([]) 
    ws.append(headers) 
    
    for col_num, header in enumerate(headers, 1):
        cell = ws.cell(row=4, column=col_num)
        cell.font = bold_font
        cell.fill = header_fill
        cell.border = border_style
        cell.alignment = align_center

    # Данные
    for r in rows:
        # ОСНОВНАЯ СТРОКА
        row_cells = [
            r['date'].strftime('%d.%m.%Y'),
            r['desc'],
            r['invoice_info'] or '-',
            float(r['debit']) if r['debit'] else 0,
            float(r['credit']) if r['credit'] else 0,
            float(r['balance'])
        ]
        ws.append(row_cells)
        curr_row = ws.max_row
        
        # Стилизация основной строки
        for i in range(1, 7):
            cell = ws.cell(row=curr_row, column=i)
            cell.border = border_style
            if i in [4, 5, 6]: 
                cell.number_format = '#,##0.00'
                cell.alignment = align_right
            
            if r.get('is_grouped') or r.get('is_balance'):
                cell.font = bold_font
            
            if r.get('is_balance'): cell.fill = PatternFill(start_color="FFF3E0", fill_type="solid")
            elif r.get('is_grouped'): cell.fill = PatternFill(start_color="FFF8E1", fill_type="solid") # Желтоватый для группы

        # ДЕТАЛИЗАЦИЯ (ГАРМОШКА) В EXCEL
        if r.get('is_grouped') and r.get('doc_items'):
            for item in r['doc_items']:
                is_payment = item.get('type') == 'payment'
                if is_payment:
                    item_desc = f"   ↳ {item['name']}"
                    if item.get('comment'):
                        item_desc += f" ({item['comment']})"
                    debit_val = ""
                    credit_val = float(item['sum'])
                else:
                    item_desc = f"   ↳ {item['name']} ({item['size']}) / {item['field']} / {item['qty']} шт x {float(item['price'])}"
                    debit_val = float(item['sum'])
                    credit_val = ""

                detail_cells = [
                    item['date'].strftime('%d.%m.%Y'),
                    item_desc,
                    "",
                    debit_val,
                    credit_val,
                    ""
                ]
                ws.append(detail_cells)
                det_row = ws.max_row
                
                # Стилизация детали
                for i in range(1, 7):
                    cell = ws.cell(row=det_row, column=i)
                    cell.font = italic_font
                    cell.fill = detail_fill
                    cell.border = border_style
                    
                    if i in (4, 5) and cell.value not in ("", None):
                        cell.number_format = '#,##0.00'
                        cell.alignment = align_right

    # Итоги
    ws.append([])
    # ИСПРАВЛЕНО: Добавляем t_debit и t_credit в строку итогов
    total_label = "ИТОГО ОБОРОТЫ И САЛЬДО ПЕРИОДА:" if zero_opening else "ИТОГО ОБОРОТЫ И САЛЬДО:"
    ws.append(["", "", total_label, float(t_debit), float(t_credit), float(final_balance)])
    last_row = ws.max_row
    
    ws.cell(row=last_row, column=3).alignment = align_right
    ws.cell(row=last_row, column=3).font = bold_font
    
    # Стилизуем итоги оборотов (Дебет и Кредит)
    for col_idx in [4, 5]:
        cell = ws.cell(row=last_row, column=col_idx)
        cell.font = bold_font
        cell.number_format = '#,##0.00'
        cell.border = border_style
        cell.alignment = align_right

    # Стилизуем Сальдо
    bal_cell = ws.cell(row=last_row, column=6)
    bal_cell.font = Font(bold=True, color="C62828" if final_balance > 0 else "2E7D32")
    bal_cell.number_format = '#,##0.00'
    bal_cell.border = border_style

    ws.column_dimensions['A'].width = 12
    ws.column_dimensions['B'].width = 50 # Шире для деталей
    ws.column_dimensions['C'].width = 25
    ws.column_dimensions['D'].width = 15
    ws.column_dimensions['E'].width = 15
    ws.column_dimensions['F'].width = 15

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    
    filename = f"Act_{client_name}_{f_start or ''}_{f_end or ''}.xlsx"
    return send_file(buf, download_name=filename, as_attachment=True)


def _write_detail_excel_two_sheets(wb, client_name, f_start, f_end, groups, *, title_prefix):
    """Два листа: расшифровка заказов и отдельно оплаты+расходы по счетам."""
    bold_font = Font(bold=True)
    header_fill = PatternFill(start_color="D9EAD3", end_color="D9EAD3", fill_type="solid")
    total_fill = PatternFill(start_color="FFF2CC", end_color="FFF2CC", fill_type="solid")
    pay_fill = PatternFill(start_color="E8F5E9", end_color="E8F5E9", fill_type="solid")
    exp_fill = PatternFill(start_color="FFF3CD", end_color="FFF3CD", fill_type="solid")
    grand_fill = PatternFill(start_color="CFE2F3", end_color="CFE2F3", fill_type="solid")
    border_style = Border(
        left=Side(style='thin'), right=Side(style='thin'),
        top=Side(style='thin'), bottom=Side(style='thin'),
    )
    align_center = Alignment(horizontal='center', vertical='center', wrap_text=True)
    align_right = Alignment(horizontal='right', vertical='center')
    align_left = Alignment(horizontal='left', vertical='center')

    period_str = (
        f"Период: {datetime.strptime(f_start, '%Y-%m-%d').strftime('%d.%m.%Y') if f_start else '...'} — "
        f"{datetime.strptime(f_end, '%Y-%m-%d').strftime('%d.%m.%Y') if f_end else '...'}"
    )

    # --- Лист 1: расшифровка по заказам ---
    ws = wb.active
    ws.title = "Расшифровка заказов"

    order_headers = [
        "п/п", "Наименование", "Размер", "Поле", "Кол-во, шт", "Цена, руб",
        "Стоимость, руб", "Клиент", "Счет", "Дата отгрузки",
    ]
    ws.merge_cells('A1:J1')
    ws['A1'] = f"{title_prefix} / расшифровка заказов — {client_name}"
    ws['A1'].font = Font(size=14, bold=True, color="2E7D32")
    ws['A1'].alignment = Alignment(horizontal='center', vertical='center')
    ws.merge_cells('A2:J2')
    ws['A2'] = period_str
    ws['A2'].alignment = Alignment(horizontal='center')
    ws.append([])
    ws.append(order_headers)
    for col_num, header in enumerate(order_headers, 1):
        cell = ws.cell(row=4, column=col_num)
        cell.font = bold_font
        cell.fill = header_fill
        cell.border = border_style
        cell.alignment = align_center

    def _write_order_row(values, *, fill=None, bold=False):
        ws.append(values)
        curr = ws.max_row
        for i in range(1, len(order_headers) + 1):
            cell = ws.cell(row=curr, column=i)
            cell.border = border_style
            if fill:
                cell.fill = fill
            if bold:
                cell.font = bold_font
            if i in (5, 6, 7):
                cell.alignment = align_right
                if isinstance(cell.value, (int, float)):
                    cell.number_format = '#,##0.00' if i != 5 else '0'
            elif i == 1:
                cell.alignment = align_center
            else:
                cell.alignment = align_left
        return curr

    grand_qty = 0.0
    grand_sum = 0.0
    for group in groups:
        lines = group.get('lines') or []
        if not lines:
            continue
        group_qty = sum(float(l.get('qty') or 0) for l in lines)
        group_sum = sum(float(l.get('sum') or 0) for l in lines)
        grand_qty += group_qty
        grand_sum += group_sum
        for i, line in enumerate(lines):
            _write_order_row([
                group.get('pp') if i == 0 else None,
                line.get('name'),
                line.get('size'),
                line.get('field'),
                line.get('qty'),
                line.get('price'),
                line.get('sum'),
                group.get('client') if i == 0 else None,
                group.get('invoice') if i == 0 else None,
                line.get('ship_date'),
            ])
        _write_order_row(
            [None, None, None, 'Итого', group_qty, None, group_sum, None, None, None],
            fill=total_fill,
            bold=True,
        )

    if grand_qty or grand_sum:
        _write_order_row(
            [None, 'ВСЕГО', None, None, grand_qty, None, grand_sum, None, None, None],
            fill=grand_fill,
            bold=True,
        )

    for col, width in {
        'A': 8, 'B': 32, 'C': 14, 'D': 12, 'E': 11, 'F': 12, 'G': 14, 'H': 16, 'I': 28, 'J': 14,
    }.items():
        ws.column_dimensions[col].width = width

    # --- Лист 2: оплаты и расходы ---
    ws2 = wb.create_sheet("Оплаты и расходы")
    money_headers = [
        "Заказ", "Счет клиента", "Тип", "Дата", "№ ПП / описание",
        "Сумма", "Счет поставщика", "Сумма счета", "Срок счета", "Статья",
    ]
    ws2.merge_cells('A1:J1')
    ws2['A1'] = f"{title_prefix} / оплаты и расходы — {client_name}"
    ws2['A1'].font = Font(size=14, bold=True, color="2E7D32")
    ws2['A1'].alignment = Alignment(horizontal='center', vertical='center')
    ws2.merge_cells('A2:J2')
    ws2['A2'] = period_str
    ws2['A2'].alignment = Alignment(horizontal='center')
    ws2.append([])
    ws2.append(money_headers)
    for col_num, header in enumerate(money_headers, 1):
        cell = ws2.cell(row=4, column=col_num)
        cell.font = bold_font
        cell.fill = header_fill
        cell.border = border_style
        cell.alignment = align_center

    def _write_money_row(values, *, fill=None, bold=False):
        ws2.append(values)
        curr = ws2.max_row
        for i in range(1, len(money_headers) + 1):
            cell = ws2.cell(row=curr, column=i)
            cell.border = border_style
            if fill:
                cell.fill = fill
            if bold:
                cell.font = bold_font
            if i in (6, 8):
                cell.alignment = align_right
                if isinstance(cell.value, (int, float)):
                    cell.number_format = '#,##0.00'
            else:
                cell.alignment = align_left
        return curr

    grand_pay = 0.0
    grand_exp = 0.0
    for group in groups:
        payments = group.get('payments') or []
        expenses = group.get('expenses') or []
        if not payments and not expenses:
            continue
        order_label = f"#{group.get('order_id')}"
        invoice = group.get('invoice') or ''
        first = True
        group_pay = 0.0
        group_exp = 0.0

        for p in payments:
            amt = float(p.get('amount') or 0)
            group_pay += amt
            grand_pay += amt
            ptype = p.get('payment_type') or ''
            type_label = 'Оплата'
            if ptype == 'barter':
                type_label = 'Оплата (взаимозачёт)'
            elif ptype == 'writeoff':
                type_label = 'Оплата (списание)'
            _write_money_row([
                order_label if first else None,
                invoice if first else None,
                type_label,
                p.get('date') or '',
                p.get('number') or '',
                amt,
                '', '', '', '',
            ], fill=pay_fill)
            first = False

        for e in expenses:
            amt = float(e.get('amount') or 0)
            group_exp += amt
            grand_exp += amt
            inv_name = ''
            if e.get('invoice_id'):
                inv_name = e.get('invoice_name') or f"#{e['invoice_id']}"
                if e.get('invoice_id') and e.get('invoice_name'):
                    inv_name = f"#{e['invoice_id']} · {e['invoice_name']}"
            desc = e.get('description') or ''
            _write_money_row([
                order_label if first else None,
                invoice if first else None,
                'Расход (закрытие)',
                e.get('date') or '',
                desc,
                amt,
                inv_name,
                e.get('invoice_amount'),
                e.get('invoice_due') or '',
                e.get('budget_item') or '',
            ], fill=exp_fill)
            first = False

        _write_money_row(
            [
                None, 'Итого по заказу', '', '', '',
                group_pay + group_exp if (group_pay or group_exp) else None,
                f"оплаты {group_pay:,.2f} · расходы {group_exp:,.2f}".replace(',', ' '),
                None, None, None,
            ],
            fill=total_fill,
            bold=True,
        )

    if grand_pay or grand_exp:
        _write_money_row(
            [
                None, 'ВСЕГО', '', '', '',
                grand_pay + grand_exp,
                f"оплаты {grand_pay:,.2f} · расходы {grand_exp:,.2f}".replace(',', ' '),
                None, None, None,
            ],
            fill=grand_fill,
            bold=True,
        )

    for col, width in {
        'A': 10, 'B': 28, 'C': 18, 'D': 12, 'E': 28, 'F': 14, 'G': 32, 'H': 14, 'I': 12, 'J': 18,
    }.items():
        ws2.column_dimensions[col].width = width


@bp.route('/reports/reconciliation/export-detail')
@login_required
def reports_reconciliation_export_detail():
    """Детальный Excel: лист расшифровки заказов + лист оплат и расходов по счетам."""
    cid = request.args.get('client_id')
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')

    if not cid:
        return redirect(url_for('finance.reports_reconciliation'))

    client_obj = Client.query.get(int(cid))
    client_name = client_obj.name if client_obj else "Неизвестный"
    groups = build_reconciliation_detail_rows(int(cid), f_start, f_end)

    wb = Workbook()
    _write_detail_excel_two_sheets(
        wb, client_name, f_start, f_end, groups,
        title_prefix="Детальная сверка",
    )

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    filename = f"Act_detail_{client_name}_{f_start or ''}_{f_end or ''}.xlsx"
    return send_file(buf, download_name=filename, as_attachment=True)


_PAYMENT_TYPE_LABELS = {
    'cashless': 'Безнал',
    'cash': 'Нал',
    'barter': 'Взаимозачет',
    'writeoff': 'Списание долга',
}


def _barter_clients():
    """Клиенты, у которых есть незакрытые/любые заказы с флагом взаимозачёта."""
    client_ids = (
        db.session.query(Order.client_id)
        .filter(
            Order.is_barter == True,
            Order.status != 'canceled',
            Order.is_deleted == False,
        )
        .distinct()
        .all()
    )
    ids = [r[0] for r in client_ids if r[0]]
    if not ids:
        return []
    return Client.query.filter(Client.id.in_(ids)).order_by(Client.name).all()


def _invoice_label_for_order(order):
    if not order:
        return ''
    if order.invoice_number and order.invoice_date:
        return f"Счет № {order.invoice_number} от {order.invoice_date.strftime('%d.%m.%Y')}"
    if order.invoice_number:
        return f"Счет № {order.invoice_number}"
    return ''


def _date_in_range(d, f_start, f_end):
    if d is None:
        return False
    if hasattr(d, 'date') and not isinstance(d, date):
        d = d.date()
    s = d.isoformat() if hasattr(d, 'isoformat') else str(d)
    if f_start and s < f_start:
        return False
    if f_end and s > f_end:
        return False
    return True


def build_barter_reconciliation(c_id, f_start=None, f_end=None):
    """Единый отчёт сверки по взаимозачёту для клиента.

    По каждому бартер-заказу: позиции, отгрузки, оплаты, расходы
    (закрытие через barter_order_id, в т.ч. по связанным счетам).
    """
    orders_q = Order.query.filter(
        Order.client_id == c_id,
        Order.is_barter == True,
        Order.status != 'canceled',
        Order.is_deleted == False,
    ).order_by(Order.date.asc(), Order.id.asc())
    all_barter = orders_q.all()
    if not all_barter:
        return [], {
            'order_sum': Decimal(0),
            'expenses_sum': Decimal(0),
            'payments_sum': Decimal(0),
            'covered': Decimal(0),
            'remaining': Decimal(0),
        }

    order_ids = [o.id for o in all_barter]

    # Отгрузки по этим заказам
    ship_docs = (
        Document.query.filter(
            Document.order_id.in_(order_ids),
            Document.doc_type == 'shipment',
        )
        .order_by(Document.date.asc())
        .all()
    )
    ships_by_order = {}
    for doc in ship_docs:
        ships_by_order.setdefault(doc.order_id, []).append(doc)

    # Оплаты по заказам
    payments = (
        Payment.query.filter(Payment.order_id.in_(order_ids))
        .order_by(Payment.date.asc(), Payment.id.asc())
        .all()
    )
    pays_by_order = {}
    for p in payments:
        pays_by_order.setdefault(p.order_id, []).append(p)

    # Расходы, закрывающие взаимозачёт (и связанные счета поставщика)
    expenses = (
        Expense.query.filter(Expense.barter_order_id.in_(order_ids))
        .order_by(Expense.date.asc(), Expense.id.asc())
        .all()
    )
    exps_by_order = {}
    for e in expenses:
        exps_by_order.setdefault(e.barter_order_id, []).append(e)

    rows = []
    totals = {
        'order_sum': Decimal(0),
        'expenses_sum': Decimal(0),
        'payments_sum': Decimal(0),
        'covered': Decimal(0),
        'remaining': Decimal(0),
    }

    for order in all_barter:
        order_date = order.date.date() if hasattr(order.date, 'date') else order.date
        ship_list = ships_by_order.get(order.id) or []
        pay_list = pays_by_order.get(order.id) or []
        exp_list = exps_by_order.get(order.id) or []

        # Период: заказ попадает, если дата заказа / отгрузки / оплаты / расхода в диапазоне
        if f_start or f_end:
            in_period = _date_in_range(order_date, f_start, f_end)
            if not in_period:
                in_period = any(_date_in_range(d.date, f_start, f_end) for d in ship_list)
            if not in_period:
                in_period = any(_date_in_range(p.date, f_start, f_end) for p in pay_list)
            if not in_period:
                in_period = any(_date_in_range(e.date, f_start, f_end) for e in exp_list)
            if not in_period:
                continue

        order_sum = Decimal(str(order.net_sum if order.agency_enabled else order.total_sum or 0))

        lines = []
        for item in (order.items or []):
            unit = Decimal(str(item.net_unit_price if order.agency_enabled else (item.price or 0)))
            qty = Decimal(int(item.quantity or 0))
            lines.append({
                'name': item.plant.name if item.plant else '—',
                'size': item.size.name if item.size else '—',
                'field': item.field.name if item.field else '—',
                'qty': int(qty),
                'price': unit,
                'sum': unit * qty,
            })

        shipments = []
        ship_dates = []
        for doc in ship_list:
            doc_sum = Decimal(0)
            doc_items = []
            price_map = {
                (i.plant_id, i.size_id, i.field_id): (
                    Decimal(str(i.net_unit_price if order.agency_enabled else (i.price or 0)))
                )
                for i in (order.items or [])
            }
            for r in (doc.rows or []):
                price = price_map.get((r.plant_id, r.size_id, r.field_from_id), Decimal(0))
                qty = Decimal(int(r.quantity or 0))
                row_sum = price * qty
                doc_sum += row_sum
                doc_items.append({
                    'name': r.plant.name if r.plant else '—',
                    'size': r.size.name if r.size else '—',
                    'field': r.field_from.name if r.field_from else '—',
                    'qty': int(qty),
                    'price': price,
                    'sum': row_sum,
                })
            ship_date = doc.date.date() if hasattr(doc.date, 'date') else doc.date
            if ship_date:
                ship_dates.append(ship_date)
            shipments.append({
                'doc_id': doc.id,
                'date': ship_date,
                'sum': doc_sum,
                'items': doc_items,
            })

        payment_rows = []
        payments_sum = Decimal(0)
        for p in pay_list:
            amt = Decimal(str(p.amount or 0))
            payments_sum += amt
            payment_rows.append({
                'id': p.id,
                'date': p.date,
                'amount': amt,
                'payment_type': p.payment_type or 'cashless',
                'type_label': _PAYMENT_TYPE_LABELS.get(p.payment_type or 'cashless', p.payment_type or '—'),
                'comment': (p.comment or '').strip(),
            })

        expense_rows = []
        expenses_sum = Decimal(0)
        for e in exp_list:
            amt = Decimal(str(e.amount or 0))
            expenses_sum += amt
            inv = e.invoice
            expense_rows.append({
                'id': e.id,
                'date': e.date,
                'amount': amt,
                'description': (e.description or '').strip(),
                'budget_item': e.item.name if e.item else '—',
                'payment_type': e.payment_type or '',
                'invoice_id': e.invoice_id,
                'invoice_name': (inv.original_name if inv else '') or '',
                'invoice_amount': Decimal(str(inv.amount or 0)) if inv else None,
                'invoice_due': inv.due_date if inv else None,
            })

        # Закрытие взаимозачёта — расходы с barter_order_id (как в карточке заказа)
        covered = expenses_sum
        remaining = order_sum - covered

        ship_dates_sorted = sorted({d for d in ship_dates if d})
        pay_dates = sorted({p['date'] for p in payment_rows if p['date']})
        exp_dates = sorted({e['date'] for e in expense_rows if e['date']})

        rows.append({
            'order_id': order.id,
            'order_date': order_date,
            'invoice_number': order.invoice_number or '',
            'invoice_date': order.invoice_date,
            'invoice_label': _invoice_label_for_order(order),
            'agency_enabled': bool(order.agency_enabled),
            'order_sum': order_sum,
            'lines': lines,
            'shipments': shipments,
            'ship_dates': ship_dates_sorted,
            'ship_dates_label': ', '.join(d.strftime('%d.%m.%Y') for d in ship_dates_sorted) or '—',
            'payments': payment_rows,
            'pay_dates': pay_dates,
            'pay_dates_label': ', '.join(d.strftime('%d.%m.%Y') for d in pay_dates) or '—',
            'payments_sum': payments_sum,
            'expenses': expense_rows,
            'exp_dates': exp_dates,
            'exp_dates_label': ', '.join(d.strftime('%d.%m.%Y') for d in exp_dates) or '—',
            'expenses_sum': expenses_sum,
            'covered': covered,
            'remaining': remaining,
        })

        totals['order_sum'] += order_sum
        totals['expenses_sum'] += expenses_sum
        totals['payments_sum'] += payments_sum
        totals['covered'] += covered
        totals['remaining'] += remaining

    return rows, totals


@bp.route('/reports/barter-reconciliation')
@login_required
def reports_barter_reconciliation():
    """Отдельный акт сверки по взаимозачёту (не трогает обычную сверку)."""
    clients = _barter_clients()
    cid = request.args.get('client_id')
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')

    rows = []
    totals = {
        'order_sum': Decimal(0),
        'expenses_sum': Decimal(0),
        'payments_sum': Decimal(0),
        'covered': Decimal(0),
        'remaining': Decimal(0),
    }
    client_name = ''

    if cid:
        try:
            client_obj = Client.query.get(int(cid))
            client_name = client_obj.name if client_obj else 'Неизвестный'
            rows, totals = build_barter_reconciliation(int(cid), f_start, f_end)
        except Exception as e:
            flash(f'Ошибка сверки взаимозачёта: {e}', 'danger')
            print(f'BARTER RECONCILIATION ERROR: {e}')

    return render_template(
        'finance/barter_reconciliation.html',
        clients=clients,
        rows=rows,
        totals=totals,
        filters={'client_id': cid, 'start': f_start, 'end': f_end},
        client_name=client_name,
        current_url=request.url,
    )


@bp.route('/reports/barter-reconciliation/export')
@login_required
def reports_barter_reconciliation_export():
    """Excel взаимозачёта: лист расшифровки заказов + лист оплат и расходов по счетам."""
    cid = request.args.get('client_id')
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')
    if not cid:
        return redirect(url_for('finance.reports_barter_reconciliation'))

    client_obj = Client.query.get(int(cid))
    client_name = client_obj.name if client_obj else 'Неизвестный'
    rows, _totals = build_barter_reconciliation(int(cid), f_start, f_end)

    groups = []
    for row in rows:
        lines = []
        if row.get('shipments'):
            for ship in row['shipments']:
                sd = ship['date'].strftime('%d.%m.%Y') if ship.get('date') else ''
                for item in (ship.get('items') or []):
                    lines.append({
                        'name': item['name'],
                        'size': item['size'],
                        'field': item['field'],
                        'qty': float(item['qty']),
                        'price': float(item['price']),
                        'sum': float(item['sum']),
                        'ship_date': sd,
                    })
        if not lines:
            od = row['order_date'].strftime('%d.%m.%Y') if row.get('order_date') else ''
            for item in (row.get('lines') or []):
                lines.append({
                    'name': item['name'],
                    'size': item['size'],
                    'field': item['field'],
                    'qty': float(item['qty']),
                    'price': float(item['price']),
                    'sum': float(item['sum']),
                    'ship_date': od,
                })

        payments = []
        for p in (row.get('payments') or []):
            number = (p.get('comment') or '').strip() or p.get('type_label') or p.get('id')
            payments.append({
                'date': p['date'].strftime('%d.%m.%Y') if p.get('date') else '',
                'number': number,
                'amount': float(p['amount']),
                'payment_type': p.get('payment_type') or 'cashless',
            })

        expenses = []
        for e in (row.get('expenses') or []):
            expenses.append({
                'date': e['date'].strftime('%d.%m.%Y') if e.get('date') else '',
                'amount': float(e['amount']),
                'description': e.get('description') or '',
                'budget_item': e.get('budget_item') or '',
                'invoice_id': e.get('invoice_id'),
                'invoice_name': e.get('invoice_name') or '',
                'invoice_amount': float(e['invoice_amount']) if e.get('invoice_amount') is not None else None,
                'invoice_due': e['invoice_due'].strftime('%d.%m.%Y') if e.get('invoice_due') else '',
            })

        groups.append({
            'order_id': row['order_id'],
            'pp': row['order_id'],
            'client': client_name,
            'invoice': row.get('invoice_label') or f"Заказ #{row['order_id']}",
            'lines': lines,
            'payments': payments,
            'expenses': expenses,
        })

    wb = Workbook()
    _write_detail_excel_two_sheets(
        wb, client_name, f_start, f_end, groups,
        title_prefix="Сверка взаимозачёта",
    )

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    safe_name = re.sub(r'[^\w\-]+', '_', client_name, flags=re.UNICODE)[:40]
    filename = f"Vzaimozachet_{safe_name}_{f_start or ''}_{f_end or ''}.xlsx"
    return send_file(buf, download_name=filename, as_attachment=True)


def _order_payments_allowed():
    return current_user.role in ['admin', 'executive', 'shop_manager', 'user']


@bp.route('/reports/order-payments')
@login_required
def reports_order_payments():
    """Реестр оплат по заказам — разбор прихода ДС в Cashflow."""
    if not _order_payments_allowed():
        flash('Недостаточно прав для просмотра поступлений ДС.', 'danger')
        return redirect(url_for('main.index'))

    today = msk_today()
    year = request.args.get('year', type=int) or today.year
    month = request.args.get('month', type=int)
    # По умолчанию — текущий месяц (удобно для разбора аномалии в Cashflow)
    if 'month' not in request.args and 'start_date' not in request.args and 'end_date' not in request.args:
        month = today.month

    f_client = request.args.get('client_id', type=int)
    f_type = (request.args.get('payment_type') or '').strip() or None
    f_order = (request.args.get('order_q') or '').strip()
    f_start = (request.args.get('start_date') or '').strip() or None
    f_end = (request.args.get('end_date') or '').strip() or None
    hide_writeoff = request.args.get('hide_writeoff') == '1'
    sort = (request.args.get('sort') or 'date_desc').strip()
    export = request.args.get('export')

    query = (
        db.session.query(Payment, Order, Client)
        .join(Order, Payment.order_id == Order.id)
        .outerjoin(Client, Order.client_id == Client.id)
    )
    if f_start or f_end:
        if f_start:
            query = query.filter(Payment.date >= f_start)
        if f_end:
            query = query.filter(Payment.date <= f_end)
    else:
        query = query.filter(func.extract('year', Payment.date) == year)
        if month and 1 <= month <= 12:
            query = query.filter(func.extract('month', Payment.date) == month)
    if f_client:
        query = query.filter(Order.client_id == f_client)
    if f_type:
        query = query.filter(Payment.payment_type == f_type)
    if hide_writeoff:
        query = query.filter(or_(Payment.payment_type.is_(None), Payment.payment_type != 'writeoff'))
    if f_order:
        like = f'%{f_order}%'
        query = query.filter(or_(
            Order.invoice_number.ilike(like),
            Client.name.ilike(like),
            cast(Order.id, String).ilike(like),
        ))

    if sort == 'amount_desc':
        query = query.order_by(Payment.amount.desc(), Payment.date.desc())
    elif sort == 'amount_asc':
        query = query.order_by(Payment.amount.asc(), Payment.date.desc())
    elif sort == 'date_asc':
        query = query.order_by(Payment.date.asc(), Payment.id.asc())
    else:
        query = query.order_by(Payment.date.desc(), Payment.id.desc())

    rows_raw = query.all()

    order_ids = list({order.id for _, order, _ in rows_raw})
    order_sum_map = {}
    if order_ids:
        order_sum_map = dict(
            db.session.query(
                OrderItem.order_id,
                func.coalesce(func.sum(OrderItem.price * OrderItem.quantity), 0),
            )
            .filter(OrderItem.order_id.in_(order_ids))
            .group_by(OrderItem.order_id)
            .all()
        )

    type_totals = {k: Decimal(0) for k in _PAYMENT_TYPE_LABELS}
    type_totals['other'] = Decimal(0)
    total_all = Decimal(0)
    total_money = Decimal(0)  # как в Cashflow: без writeoff
    payments = []
    for p, order, client in rows_raw:
        amt = Decimal(p.amount or 0)
        ptype = (p.payment_type or 'cashless').strip() or 'cashless'
        total_all += amt
        if ptype in type_totals:
            type_totals[ptype] += amt
        else:
            type_totals['other'] += amt
        if ptype not in Payment.NON_CASH_TYPES:
            total_money += amt
        payments.append({
            'id': p.id,
            'date': p.date,
            'amount': amt,
            'payment_type': ptype,
            'type_label': _PAYMENT_TYPE_LABELS.get(ptype, ptype),
            'comment': p.comment or '',
            'file_path': p.file_path,
            'order_id': order.id,
            'invoice_number': order.invoice_number or '',
            'order_date': order.date,
            'order_sum': Decimal(order_sum_map.get(order.id) or 0),
            'order_status': order.status,
            'order_deleted': bool(order.is_deleted),
            'client_id': client.id if client else None,
            'client_name': client.name if client else '—',
        })

    if export == 'xlsx':
        wb = Workbook()
        ws = wb.active
        ws.title = 'Поступления ДС'
        headers = [
            'Дата', 'Сумма', 'Тип', 'Клиент', '№ счёта', 'ID заказа',
            'Сумма заказа', 'Статус заказа', 'Комментарий',
        ]
        header_fill = PatternFill(start_color='CFE2F3', end_color='CFE2F3', fill_type='solid')
        for col, h in enumerate(headers, 1):
            cell = ws.cell(1, col, h)
            cell.font = Font(bold=True)
            cell.fill = header_fill
        for i, row in enumerate(payments, 2):
            ws.cell(i, 1, row['date'].strftime('%d.%m.%Y') if row['date'] else '')
            ws.cell(i, 2, float(row['amount']))
            ws.cell(i, 3, row['type_label'])
            ws.cell(i, 4, row['client_name'])
            ws.cell(i, 5, row['invoice_number'])
            ws.cell(i, 6, row['order_id'])
            ws.cell(i, 7, float(row['order_sum']))
            ws.cell(i, 8, row['order_status'] or '')
            ws.cell(i, 9, row['comment'])
        for col, width in enumerate([12, 14, 16, 32, 14, 10, 14, 12, 40], 1):
            ws.column_dimensions[get_column_letter(col)].width = width
        buf = io.BytesIO()
        wb.save(buf)
        buf.seek(0)
        period = f'{year}' + (f'_{month:02d}' if month else '')
        return send_file(
            buf,
            download_name=f'order_payments_{period}.xlsx',
            as_attachment=True,
        )

    clients = Client.query.order_by(Client.name).all()
    years = sorted({
        int(y) for (y,) in db.session.query(func.extract('year', Payment.date)).distinct().all() if y
    } | {today.year}, reverse=True)

    filters = {
        'year': year,
        'month': month,
        'client_id': f_client,
        'payment_type': f_type,
        'order_q': f_order,
        'start_date': f_start,
        'end_date': f_end,
        'hide_writeoff': hide_writeoff,
        'sort': sort,
    }

    return render_template(
        'finance/order_payments.html',
        payments=payments,
        clients=clients,
        years=years,
        filters=filters,
        type_totals=type_totals,
        type_labels=_PAYMENT_TYPE_LABELS,
        total_all=total_all,
        total_money=total_money,
        total_writeoff=type_totals.get('writeoff', Decimal(0)),
        total_barter=type_totals.get('barter', Decimal(0)),
        month_names=MONTH_NAMES,
        count=len(payments),
    )


@bp.route('/reports/turnover')
@login_required
def reports_turnover():
    if current_user.role == 'user2':
        return redirect(url_for('main.index'))
    
    f_plant = request.args.get('plant_id', type=int)
    f_size = request.args.get('size_id', type=int)
    f_field = request.args.get('field_id', type=int)
    f_year = request.args.get('year', type=int)
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')
    
    rows =[]
    opening_balance = 0
    closing_balance = 0

    if f_plant and f_size and f_field and f_year:
        doc_rows = db.session.query(DocumentRow, Document).join(Document).filter(
            DocumentRow.plant_id == f_plant, DocumentRow.size_id == f_size, DocumentRow.year == f_year,
            or_(DocumentRow.field_from_id == f_field, DocumentRow.field_to_id == f_field)
        ).all()
        
        ghosts = db.session.query(OrderItem, Order).join(Order).filter(
            OrderItem.plant_id == f_plant, OrderItem.size_id == f_size,
            OrderItem.field_id == f_field, OrderItem.year == f_year, Order.status == 'ghost'
        ).all()
        
        all_events =[]
        for r, d in doc_rows:
            qty = r.quantity
            is_income = False
            is_expense = False
            doc_name = ""
            
            if d.doc_type in ('income', 'correction'):
                if r.field_to_id == f_field:
                    is_income = True
                    # НОВАЯ ЛОГИКА: если год <= 2025, то это "Первоначальный импорт остатков"
                    if d.date.year <= 2025:
                        doc_name = "Первоначальный импорт остатков"
                    else:
                        doc_name = "Поступление" if d.doc_type == 'income' else "Импорт"
            elif d.doc_type in ('writeoff', 'shipment'):
                if r.field_from_id == f_field:
                    is_expense = True
                    doc_name = "Списание" if d.doc_type == 'writeoff' else f"Отгрузка (Заказ #{d.order_id})"
            elif d.doc_type == 'move':
                if r.field_to_id == f_field:
                    is_income = True
                    doc_name = "Перемещение (ВХ)"
                elif r.field_from_id == f_field:
                    is_expense = True
                    doc_name = "Перемещение (ИСХ)"
            
            if is_income or is_expense:
                all_events.append({
                    'date': d.date, 
                    'type': 'real', 
                    'doc_name': doc_name, 
                    'income': qty if is_income else 0, 
                    'expense': qty if is_expense else 0, 
                    'author': d.user.username if d.user else '', 
                    'comment': d.comment, 
                    'size_name': r.size.name if r.size else ''
                })

        for item, order in ghosts:
            all_events.append({
                'date': order.date, 
                'type': 'ghost', 
                'doc_name': f"Ghost #{order.id}", 
                'income': 0, 
                'expense': item.quantity, 
                'author': 'Ghost', 
                'comment': order.client.name, 
                'size_name': item.size.name if item.size else ''
            })

        all_events.sort(key=lambda x: x.get('date'))
        
        current_balance = 0
        start_dt = datetime.strptime(f_start, '%Y-%m-%d') if f_start else datetime.min
        end_dt = datetime.strptime(f_end, '%Y-%m-%d').replace(hour=23, minute=59) if f_end else datetime.max

        for ev in all_events:
            if ev.get('type') == 'real':
                current_balance += ev.get('income', 0) - ev.get('expense', 0)
            
            ev['balance'] = current_balance
            
            if ev.get('date') < start_dt and ev.get('type') == 'real':
                opening_balance = current_balance
            
            if start_dt <= ev.get('date') <= end_dt:
                rows.append(ev)
        
        closing_balance = current_balance

    return render_template('finance/reports.html', active_tab='turnover', rows=rows, opening_balance=opening_balance, closing_balance=closing_balance, plants=Plant.query.all(), sizes=Size.query.all(), fields=Field.query.all(), filters=request.args)

@bp.route('/reports/financial')
@login_required
def reports_financial():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: return redirect(url_for('main.index'))
    year = int(request.args.get('year', msk_now().year))
    # Партнёры в финрезе — только по слайдеру admin/executive (как cf_partners в кешфлоу).
    _fin_partners_raw = (request.args.get('fin_partners') or '0')
    fin_partners = (
        current_user.role in ('admin', 'executive')
        and str(_fin_partners_raw).strip().lower() in ('1', 'true', 'on', 'yes')
    )

    # Расходы — та же база, что у накопительного/графика: target_year + прочие типы + 15%.
    exp = _year_expenses_fin(year)
    ec = exp['cash']
    ecl = exp['cashless']
    exp_other = exp['other']
    tax15 = exp['tax_cash_15']

    cd_prev = calculate_cost_data(year - 1)
    partner_debt, breakdown = calculate_investor_debt(year, cd_prev['accumulated_costs_map'])
    partner_debt = Decimal(partner_debt or 0)

    base_exp = exp['total']
    total_exp = base_exp + (partner_debt if fin_partners else Decimal(0))

    orders = Order.query.filter(
        func.extract('year', Order.date) == year,
        Order.status != 'canceled',
        Order.is_deleted == False,
    ).all()

    # Потенциал / резерв / отгружено — только наша часть (price − агентские/шт).
    val_shipped = Decimal(0)
    val_reserved = Decimal(0)
    for o in orders:
        for item in o.items:
            unit = Decimal(str(item.price if item.price is not None else 0))
            if o.agency_enabled:
                unit -= Decimal(str(item.agency_per_unit or 0))
            shipped_qty = Decimal(int(item.shipped_quantity or 0))
            reserved_qty = Decimal(int(item.quantity or 0)) - shipped_qty
            val_shipped += shipped_qty * unit
            if reserved_qty > 0:
                val_reserved += reserved_qty * unit

    cash_in = _year_payments(year)
    shipped_client_debt = _year_shipped_client_debt(year)
    fin_revenue = _fin_result_revenue(year)
    fin_revenue_label = _fin_result_revenue_label(year)

    net_profit = fin_revenue - total_exp
    # Накопительный финрез (лёгкий, без партнёров по всем годам — иначе воркеры виснут)
    fin_series = _fin_result_yearly_series(year)
    cum_fin = fin_series[-1]['cum'] if fin_series else Decimal(0)
    # Для отображаемого года вычитаем партнёров из накопительного остатка один раз
    # (партнёры прошлых лет в накоплении не учтены — см. подпись в шаблоне)
    cum_fin_with_partners = cum_fin - partner_debt
    fin_cum_chart = {
        'labels': [str(r['year']) for r in fin_series],
        'net': [float(r['net'] or 0) for r in fin_series],
        'cum': [float(r['cum'] or 0) for r in fin_series],
    }

    data = {
        'exp_cash': ec,
        'exp_cashless': ecl,
        'exp_other': exp_other,
        'tax_cash_15': tax15,
        'investor_debt': partner_debt,
        'investor_breakdown': breakdown,
        'total_expenses': total_exp,
        'realized_revenue': fin_revenue,
        'fin_revenue': fin_revenue,
        'fin_revenue_label': fin_revenue_label,
        'net_profit': net_profit,
        'cum_fin_balance': cum_fin,
        'cum_fin_with_partners': cum_fin_with_partners,
        'fin_series': fin_series,
        'val_reserved': val_reserved,
        'val_shipped': val_shipped,
        'val_partial_shipped': 0,
        'val_partial_unshipped': 0,
        'total_sales_potential': val_shipped + val_reserved,
        'cash_in': cash_in,
        'shipped_client_debt': shipped_client_debt,
    }
    today = msk_today()
    year_choices = sorted({
        year,
        today.year,
        *(year + d for d in range(-3, 4)),
        *(int(r['year']) for r in fin_series),
    })
    year_choices = [y for y in year_choices if 2017 <= y <= 2050]
    quick_years = sorted({today.year - 1, today.year, today.year + 1} | {
        int(r['year']) for r in fin_series[-4:]
    })
    quick_years = [y for y in quick_years if 2017 <= y <= 2050][-5:]
    return render_template(
        'finance/reports.html',
        active_tab='financial',
        years=year_choices,
        quick_years=quick_years,
        selected_year=year,
        data=data,
        fin_cum_chart=fin_cum_chart,
        fin_partners=fin_partners,
        as_of_date=today,
        fin_cash_from_year=FIN_RESULT_CASH_FROM_YEAR,
    )


def _ensure_align_client():
    name = 'Архив Excel (выравнивание)'
    c = Client.query.filter_by(name=name).first()
    if not c:
        c = Client(name=name)
        db.session.add(c)
        db.session.commit()
    return c


def _ensure_align_budget_item():
    code = 'ARCH.ADJ'
    item = BudgetItem.query.filter_by(code=code).first()
    if not item:
        item = BudgetItem(code=code, name='Корректировка архива (Excel)')
        db.session.add(item)
        db.session.commit()
    return item


def _align_stub_refs():
    """Минимальные plant/size/field для ghost-корректировки выручки."""
    plant = Plant.query.order_by(Plant.id).first()
    size = Size.query.order_by(Size.id).first()
    field = Field.query.order_by(Field.id).first()
    if not plant or not size or not field:
        return None
    return plant, size, field


@bp.route('/archive-align', methods=['GET', 'POST'])
@login_required
def archive_align():
    """Admin: выравнивание годовых итогов финреза/кешфлоу под Excel (лист 50)."""
    if current_user.role != 'admin':
        flash('Только администратор', 'danger')
        return redirect(url_for('finance.reports_financial'))

    if request.method == 'POST':
        year = int(request.form.get('year') or 0)
        action = request.form.get('action')
        if year == 2026:
            flash('2026 не корректируем — год уже вёлся в ERP', 'warning')
            return redirect(url_for('finance.archive_align', year=year))
        if year not in EXCEL_FIN_TARGETS:
            flash('Нет целевых цифр Excel для этого года', 'danger')
            return redirect(url_for('finance.archive_align'))

        target = EXCEL_FIN_TARGETS[year]
        cur_rev = _year_realized_revenue(year)
        cur_exp = _year_expenses_fin(year)
        # Цель Excel по затратам сравниваем с проведёнными Expense (без авто-15%)
        rev_delta = target['revenue'] - cur_rev
        exp_delta = target['expenses'] - cur_exp['posted']

        if action == 'rollback_year':
            removed = _rollback_archive_align_year(year)
            if removed['orders'] == 0 and removed['expenses'] == 0:
                flash(f'{year}: корректировок ALIGN не найдено', 'warning')
            else:
                db.session.commit()
                log_action(
                    f'Архив-откат {year}: orders={removed["orders"]}, expenses={removed["expenses"]}'
                )
                flash(
                    f'{year}: откат — заказов ALIGN {removed["orders"]}, '
                    f'расходов ARCH.ADJ {removed["expenses"]}',
                    'success',
                )
            return redirect(url_for('finance.archive_align', year=year))

        if action == 'align_revenue':
            if abs(rev_delta) < Decimal('0.01'):
                flash(f'{year}: выручка уже совпадает с Excel', 'success')
                return redirect(url_for('finance.archive_align', year=year))
            if Order.query.filter_by(invoice_number=f'ALIGN-{year}').first():
                flash(
                    f'{year}: уже есть ALIGN-{year}. Сначала «Откат», потом снова Выручка',
                    'warning',
                )
                return redirect(url_for('finance.archive_align', year=year))
            refs = _align_stub_refs()
            if not refs:
                flash('Нужны справочники: растение / размер / поле', 'danger')
                return redirect(url_for('finance.archive_align', year=year))
            plant, size, field = refs
            client = _ensure_align_client()
            order = Order(
                client_id=client.id,
                date=date(year, 12, 31),
                status='ghost',
                invoice_number=f'ALIGN-{year}',
            )
            db.session.add(order)
            db.session.flush()
            db.session.add(OrderItem(
                order_id=order.id,
                plant_id=plant.id,
                size_id=size.id,
                field_id=field.id,
                year=year,
                quantity=1,
                shipped_quantity=1,
                price=rev_delta,
            ))
            # Оплата = сумма корректировки (чтобы ДЗ архива не рос; знак как у выручки)
            db.session.add(Payment(
                order_id=order.id,
                date=date(year, 12, 31),
                amount=rev_delta,
                payment_type='cashless',
                comment=f'Выравнивание выручки {year} под Excel',
            ))
            db.session.commit()
            log_action(f'Архив-выравнивание: выручка {year} delta={rev_delta} (ghost #{order.id})')
            flash(f'{year}: проведена корректировка выручки {rev_delta} ₽ (ghost + оплата)', 'success')

        elif action == 'align_expense':
            if abs(exp_delta) < Decimal('0.01'):
                flash(f'{year}: расходы уже совпадают с Excel', 'success')
                return redirect(url_for('finance.archive_align', year=year))
            item = _ensure_align_budget_item()
            db.session.add(Expense(
                date=date(year, 12, 31),
                budget_item_id=item.id,
                description=f'Выравнивание расходов {year} под Excel',
                amount=exp_delta,
                payment_type='cashless',
                target_year=year,
                target_month=12,
            ))
            db.session.commit()
            log_action(f'Архив-выравнивание: расход {year} delta={exp_delta}')
            flash(f'{year}: проведён корректирующий расход {exp_delta} ₽', 'success')

        elif action == 'align_all':
            # Сначала расход, потом выручка (порядок не критичен)
            msgs = []
            if abs(rev_delta) >= Decimal('0.01') and Order.query.filter_by(invoice_number=f'ALIGN-{year}').first():
                flash(
                    f'{year}: уже есть ALIGN-{year}. Сначала «Откат», потом снова Всё',
                    'warning',
                )
                return redirect(url_for('finance.archive_align', year=year))
            if abs(exp_delta) >= Decimal('0.01'):
                item = _ensure_align_budget_item()
                db.session.add(Expense(
                    date=date(year, 12, 31),
                    budget_item_id=item.id,
                    description=f'Выравнивание расходов {year} под Excel',
                    amount=exp_delta,
                    payment_type='cashless',
                    target_year=year,
                    target_month=12,
                ))
                msgs.append(f'расход {exp_delta}')
            if abs(rev_delta) >= Decimal('0.01'):
                refs = _align_stub_refs()
                if not refs:
                    flash('Нужны справочники: растение / размер / поле', 'danger')
                    return redirect(url_for('finance.archive_align', year=year))
                plant, size, field = refs
                client = _ensure_align_client()
                order = Order(
                    client_id=client.id,
                    date=date(year, 12, 31),
                    status='ghost',
                    invoice_number=f'ALIGN-{year}',
                )
                db.session.add(order)
                db.session.flush()
                db.session.add(OrderItem(
                    order_id=order.id,
                    plant_id=plant.id,
                    size_id=size.id,
                    field_id=field.id,
                    year=year,
                    quantity=1,
                    shipped_quantity=1,
                    price=rev_delta,
                ))
                db.session.add(Payment(
                    order_id=order.id,
                    date=date(year, 12, 31),
                    amount=rev_delta,
                    payment_type='cashless',
                    comment=f'Выравнивание выручки {year} под Excel',
                ))
                msgs.append(f'выручка {rev_delta}')
            if not msgs:
                flash(f'{year}: уже совпадает с Excel', 'success')
            else:
                db.session.commit()
                log_action(f'Архив-выравнивание ALL {year}: {", ".join(msgs)}')
                flash(f'{year}: проведено — {", ".join(msgs)}', 'success')
        else:
            flash('Неизвестное действие', 'danger')

        return redirect(url_for('finance.archive_align', year=year))

    year = int(request.args.get('year') or (msk_now().year - 1))
    rows = []
    arch_item = BudgetItem.query.filter_by(code='ARCH.ADJ').first()
    # Лёгкая сводка: без calculate_cost_data / партнёров —
    # иначе GET после кнопки «Выручка» на 9 годах вешает всех воркеров gunicorn.
    for y in sorted(EXCEL_FIN_TARGETS.keys()):
        t = EXCEL_FIN_TARGETS[y]
        rev = _year_realized_revenue(y)
        exp = _year_expenses_fin(y)
        has_align = bool(Order.query.filter_by(invoice_number=f'ALIGN-{y}').first())
        has_exp_adj = Expense.query.filter(
            Expense.description.like(f'Выравнивание расходов {y}%')
        ).first() is not None
        if not has_exp_adj and arch_item:
            has_exp_adj = Expense.query.filter(
                Expense.budget_item_id == arch_item.id,
                or_(
                    Expense.target_year == y,
                    and_(
                        func.extract('year', Expense.date) == y,
                        Expense.description.like('%Выравнивание%'),
                    ),
                ),
            ).first() is not None
        rows.append({
            'year': y,
            'excel_rev': t['revenue'],
            'excel_exp': t['expenses'],
            'excel_net': t['revenue'] - t['expenses'],
            'cur_rev': rev,
            'cur_exp_posted': exp['posted'],
            'cur_exp_total': exp['total'],
            'cur_tax15': exp['tax_cash_15'],
            'cur_net': rev - exp['total'],
            'rev_delta': t['revenue'] - rev,
            'exp_delta': t['expenses'] - exp['posted'],
            'partner': None,
            'partner_breakdown': {},
            'locked': y == 2026,
            'has_align': has_align or has_exp_adj,
        })

    return render_template(
        'finance/archive_align.html',
        rows=rows,
        selected_year=year,
        now_year=msk_now().year,
    )


@bp.route('/reports/margin')
@login_required
def reports_margin():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: return redirect(url_for('main.index'))
    year = int(request.args.get('year', msk_now().year))
    view = (request.args.get('view') or 'snapshot').lower()
    if view not in ('snapshot', 'dynamics'):
        view = 'snapshot'

    # Получаем списки ID для фильтрации
    f_plants = [int(x) for x in request.args.getlist('filter_plant')]
    f_sizes = [int(x) for x in request.args.getlist('filter_size')]
    f_fields = [int(x) for x in request.args.getlist('filter_field')]

    rows = []
    dynamics = None

    if view == 'snapshot':
        cost_data = calculate_cost_data(year)
        accum = cost_data['accumulated_costs_map']

        for r in get_detailed_stock_at_year_end(year):
            if f_plants and r['plant_id'] not in f_plants: continue
            if f_sizes and r['size_id'] not in f_sizes: continue
            if f_fields and r['field_id'] not in f_fields: continue

            tc = r['purchase_price'] + accum.get(r['year'], Decimal(0))
            margin = r['selling_price'] - tc
            margin_percent = (margin / r['selling_price'] * 100) if r['selling_price'] > 0 else 0

            rows.append({
                'name': r['name'], 'size': r['size'], 'field': r['field'],
                'price': r['selling_price'], 'cost': tc,
                'margin': margin, 'margin_percent': margin_percent,
                'size_name': r['size'],
            })
    else:
        dynamics = _build_margin_dynamics(
            year_from=int(request.args.get('year_from') or (year - 4)),
            year_to=int(request.args.get('year_to') or year),
            f_plants=f_plants, f_sizes=f_sizes, f_fields=f_fields,
        )

    return render_template('finance/reports.html', active_tab='margin', years=range(2017, 2051),
                           selected_year=year, rows=rows,
                           view=view, dynamics=dynamics,
                           all_plants=Plant.query.order_by(Plant.name).all(),
                           all_sizes=Size.query.all(),
                           all_fields=Field.query.all(),
                           filters={'plants': f_plants, 'sizes': f_sizes, 'fields': f_fields})


def _build_margin_dynamics(year_from, year_to, f_plants=None, f_sizes=None, f_fields=None):
    """Динамика фактической маржинальности в разрезе растения × года отгрузки.

    Маржа считается по фактически отгруженным позициям (shipped_quantity > 0):
    - выручка = price * shipped_quantity (из OrderItem);
    - себестоимость = (purchase_price партии + накопленная себестоимость до year_of_sale - 1) * qty;
    - год отгрузки определяем по Order.date.year (исключаем canceled/ghost/is_deleted).

    Возвращает структуру, удобную для рендера:
    {
        'years': [2020, 2021, ...],
        'plants': [ {plant_id, name, cells: {year: {qty, revenue, cost, margin, pct}},
                     total_qty, total_revenue, total_cost, total_margin, total_pct,
                     trend_delta, spark_points: [(idx, pct), ...],
                     sizes: [ { size_name, cells: {...}, total_* } ]
                   }, ...],
        'year_totals': {year: {qty, revenue, cost, margin, pct}},
        'grand_total': {qty, revenue, cost, margin, pct},
    }
    """
    from sqlalchemy.orm import joinedload

    if year_from > year_to:
        year_from, year_to = year_to, year_from
    years = list(range(year_from, year_to + 1))
    f_plants = f_plants or []
    f_sizes = f_sizes or []
    f_fields = f_fields or []

    # Кеш цен закупки по партиям
    stock_prices = {
        (sb.plant_id, sb.size_id, sb.field_id, sb.year): (sb.purchase_price or Decimal(0))
        for sb in StockBalance.query.all()
    }
    # Кеш накопленной себестоимости: {year_basis: {batch_year: Decimal}}
    costs_cache = {}

    q = db.session.query(OrderItem, Order).join(Order).options(
        joinedload(OrderItem.plant), joinedload(OrderItem.size)
    ).filter(
        Order.status != 'canceled',
        Order.status != 'ghost',
        Order.is_deleted == False,  # noqa: E712
        OrderItem.shipped_quantity > 0,
        func.extract('year', Order.date) >= year_from,
        func.extract('year', Order.date) <= year_to,
    )
    if f_plants:
        q = q.filter(OrderItem.plant_id.in_(f_plants))
    if f_sizes:
        q = q.filter(OrderItem.size_id.in_(f_sizes))
    if f_fields:
        q = q.filter(OrderItem.field_id.in_(f_fields))

    def _empty_cell():
        return {'qty': Decimal(0), 'revenue': Decimal(0), 'cost': Decimal(0),
                'margin': Decimal(0), 'pct': 0.0}

    plants_map = {}  # plant_id -> {name, cells{year:_cell}, sizes{size_name:_cell}, ...}

    for item, order in q.all():
        ysale = order.date.year
        if ysale not in years:
            continue
        qty = Decimal(item.shipped_quantity or 0)
        if qty <= 0:
            continue
        price = item.price if item.price is not None else Decimal(0)
        revenue = price * qty

        basis = ysale - 1
        if basis not in costs_cache:
            costs_cache[basis] = calculate_cost_data(basis).get('accumulated_costs_map', {})
        accum_unit = costs_cache[basis].get(item.year, Decimal(0))
        purch_unit = stock_prices.get((item.plant_id, item.size_id, item.field_id, item.year), Decimal(0))
        cost_unit = (purch_unit or Decimal(0)) + (accum_unit or Decimal(0))
        cost = cost_unit * qty

        pid = item.plant_id
        pdata = plants_map.setdefault(pid, {
            'plant_id': pid,
            'name': item.plant.name if item.plant else f'Растение #{pid}',
            'cells': {y: _empty_cell() for y in years},
            'sizes_map': {},
            'total_qty': Decimal(0), 'total_revenue': Decimal(0),
            'total_cost': Decimal(0), 'total_margin': Decimal(0),
        })

        c = pdata['cells'][ysale]
        c['qty'] += qty
        c['revenue'] += revenue
        c['cost'] += cost
        c['margin'] = c['revenue'] - c['cost']

        pdata['total_qty'] += qty
        pdata['total_revenue'] += revenue
        pdata['total_cost'] += cost

        # Детализация по размеру
        size_name = item.size.name if item.size else '—'
        sdata = pdata['sizes_map'].setdefault(size_name, {
            'size_name': size_name,
            'cells': {y: _empty_cell() for y in years},
            'total_qty': Decimal(0), 'total_revenue': Decimal(0),
            'total_cost': Decimal(0), 'total_margin': Decimal(0),
        })
        sc = sdata['cells'][ysale]
        sc['qty'] += qty
        sc['revenue'] += revenue
        sc['cost'] += cost
        sc['margin'] = sc['revenue'] - sc['cost']
        sdata['total_qty'] += qty
        sdata['total_revenue'] += revenue
        sdata['total_cost'] += cost

    # Постобработка: проценты, тренд, sparkline
    def _finalize(d):
        for y, c in d['cells'].items():
            c['pct'] = float(c['margin'] / c['revenue'] * 100) if c['revenue'] > 0 else 0.0
        d['total_margin'] = d['total_revenue'] - d['total_cost']
        d['total_pct'] = float(d['total_margin'] / d['total_revenue'] * 100) if d['total_revenue'] > 0 else 0.0
        non_empty = [(y, d['cells'][y]['pct']) for y in years if d['cells'][y]['revenue'] > 0]
        if len(non_empty) >= 2:
            d['trend_delta'] = non_empty[-1][1] - non_empty[0][1]
            d['first_year'] = non_empty[0][0]
            d['last_year'] = non_empty[-1][0]
        else:
            d['trend_delta'] = 0.0
            d['first_year'] = d['last_year'] = None
        d['spark_points'] = [(i, d['cells'][y]['pct'] if d['cells'][y]['revenue'] > 0 else None)
                             for i, y in enumerate(years)]

    year_totals = {y: _empty_cell() for y in years}
    plants = []
    for pid, pdata in plants_map.items():
        _finalize(pdata)
        # Сортируем размеры по выручке
        sizes = sorted(pdata['sizes_map'].values(), key=lambda s: s['total_revenue'], reverse=True)
        for s in sizes:
            _finalize(s)
        pdata['sizes'] = sizes
        pdata.pop('sizes_map', None)
        plants.append(pdata)
        # Копим общие итоги по годам
        for y in years:
            c = pdata['cells'][y]
            yt = year_totals[y]
            yt['qty'] += c['qty']
            yt['revenue'] += c['revenue']
            yt['cost'] += c['cost']
            yt['margin'] = yt['revenue'] - yt['cost']

    for y, yt in year_totals.items():
        yt['pct'] = float(yt['margin'] / yt['revenue'] * 100) if yt['revenue'] > 0 else 0.0

    grand = {'qty': Decimal(0), 'revenue': Decimal(0), 'cost': Decimal(0), 'margin': Decimal(0), 'pct': 0.0}
    for yt in year_totals.values():
        grand['qty'] += yt['qty']
        grand['revenue'] += yt['revenue']
        grand['cost'] += yt['cost']
    grand['margin'] = grand['revenue'] - grand['cost']
    grand['pct'] = float(grand['margin'] / grand['revenue'] * 100) if grand['revenue'] > 0 else 0.0

    # Сортируем растения по выручке (от большего к меньшему)
    plants.sort(key=lambda p: p['total_revenue'], reverse=True)

    return {
        'years': years,
        'year_from': year_from,
        'year_to': year_to,
        'plants': plants,
        'year_totals': year_totals,
        'grand_total': grand,
    }

@bp.route('/reports/investor')
@login_required
def reports_investor():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: return redirect(url_for('main.index'))
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')
    real_picture = request.args.get('real_picture', '0') == '1'
    use_fixed_balance = not real_picture
    
    # Списки ID для мульти-фильтра
    f_fields = [int(x) for x in request.args.getlist('filter_field')]
    f_plants = [int(x) for x in request.args.getlist('filter_plant')]
    
    # Условия выборки
    conds = [
        Order.status != 'canceled', 
        Order.is_deleted == False, 
        OrderItem.shipped_quantity > 0, 
        Field.investor_id.isnot(None),
        or_(
            func.extract('year', Order.date) < 2025, 
            Order.client_id != Field.investor_id
        )
    ]
    
    if f_start: conds.append(func.date(Order.date) >= f_start)
    if f_end: conds.append(func.date(Order.date) <= f_end)
    if f_fields: conds.append(OrderItem.field_id.in_(f_fields))
    if f_plants: conds.append(OrderItem.plant_id.in_(f_plants))
    
    # Запрос детализации (Главный запрос)
    details_query = db.session.query(OrderItem, Order, Field, Client)\
        .select_from(OrderItem)\
        .join(Order).join(Field).join(Client, Order.client_id == Client.id)\
        .filter(and_(*conds))\
        .order_by(Order.date.desc())
    
    raw_details = details_query.all()
    
    # Кэши
    stock_prices = { (sb.plant_id, sb.size_id, sb.field_id, sb.year): sb.purchase_price for sb in StockBalance.query.all() }
    costs_cache = {} # { year: { batch_year: amount } }
    
    investor_details = []
    investors_summary = {} # { inv_id: {name, share, balance_act, net_result} }
    
    total_period_share = Decimal(0) # Общая сумма доли за период по всем строкам

    for item, order, field, client in raw_details:
        # 1. Основные данные
        qty_det = Decimal(item.shipped_quantity)
        price_det = item.price if item.price is not None else Decimal(0)
        is_return = (field.investor_id == order.client_id)
        
        # 2. Цена закупки (из партии)
        purch_price = stock_prices.get((item.plant_id, item.size_id, item.field_id, item.year), Decimal(0))
        
        # 3. Накопленная себестоимость (База = Год продажи - 1)
        # Мы НЕ смотрим в базу (StockBalance.current_total_cost), мы считаем динамически через сервис
        ship_year = order.date.year
        calc_basis_year = ship_year - 1
        
        if calc_basis_year not in costs_cache:
            costs_cache[calc_basis_year] = calculate_cost_data(calc_basis_year)['accumulated_costs_map']
            
        accum_cost = costs_cache[calc_basis_year].get(item.year, Decimal(0))
        
        # 4. Финальная математика
        full_cost_unit = purch_price + accum_cost
        share_unit = (price_det / 2) - full_cost_unit
        total_share_row = share_unit * qty_det
        
        # 5. Сбор данных в список
        investor_details.append({
            'date': order.date, 
            'order_id': order.id, 
            'plant': item.plant.name, 
            'size': item.size.name,
            'field': field.name, 
            'batch_year': item.year, # Год партии
            'investor': field.investor.name if field.investor else '-',
            'buyer': client.name, 
            'type_code': 2 if is_return else 1,
            'qty': int(qty_det), 
            'price': price_det,
            
            # Новые поля
            'full_cost_unit': full_cost_unit, # Полная себестоимость
            'share_unit': share_unit,         # Доля с 1 шт
            'total_share': total_share_row    # Итого доля строки
        })
        
        # 6. Агрегация для сводки
        total_period_share += total_share_row
        
        if field.investor_id:
            inv_id = field.investor_id
            if inv_id not in investors_summary:
                investors_summary[inv_id] = {'name': field.investor.name, 'share': Decimal(0), 'balance_act': Decimal(0), 'net_result': Decimal(0)}
            investors_summary[inv_id]['share'] += total_share_row

    # 7. Догружаем баланс из Акта сверки (Сальдо)
    for inv_id, data in investors_summary.items():
        # Берем сальдо из акта сверки именно за этот период
        _, balance, _, _ = get_reconciliation_data(inv_id, f_start, f_end, 'grouped', use_fixed_balance=use_fixed_balance)
        data['balance_act'] = balance
        # Итого = Сальдо (Долг клиента) - Доля (Наш долг)
        data['net_result'] = balance - data['share']

    return render_template('finance/reports.html', active_tab='investor', 
                           investor_summary=investors_summary,
                           investor_details=investor_details,
                           total_period_share=total_period_share,
                           filters={'start': f_start, 'end': f_end, 'fields': f_fields, 'plants': f_plants}, 
                           all_fields=Field.query.all(), all_plants=Plant.query.all(),
                           real_picture=real_picture)

@bp.route('/reports/investor/export')
@login_required
def reports_investor_export():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: return redirect(url_for('main.index'))
    
    # Получаем параметры (так же как в view)
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')
    real_picture = request.args.get('real_picture', '0') == '1'
    use_fixed_balance = not real_picture
    f_fields = [int(x) for x in request.args.getlist('filter_field')]
    f_plants = [int(x) for x in request.args.getlist('filter_plant')]
    
    # Базовый запрос
    conds = [
        Order.status != 'canceled', 
        Order.is_deleted == False, 
        OrderItem.shipped_quantity > 0, 
        Field.investor_id.isnot(None),
        or_(func.extract('year', Order.date) < 2025, Order.client_id != Field.investor_id)
    ]
    
    if f_start: conds.append(func.date(Order.date) >= f_start)
    if f_end: conds.append(func.date(Order.date) <= f_end)
    if f_fields: conds.append(OrderItem.field_id.in_(f_fields))
    if f_plants: conds.append(OrderItem.plant_id.in_(f_plants))
    
    raw_details = db.session.query(OrderItem, Order, Field, Client)\
        .select_from(OrderItem)\
        .join(Order).join(Field).join(Client, Order.client_id == Client.id)\
        .filter(and_(*conds))\
        .order_by(Order.date.desc()).all()
        
    stock_prices = { (sb.plant_id, sb.size_id, sb.field_id, sb.year): sb.purchase_price for sb in StockBalance.query.all() }
    costs_cache = {} 

    wb = Workbook()
    ws = wb.active
    ws.title = "Партнер"
    
    # Шапка
    headers = ["Дата", "Партнер", "Покупатель", "Растение", "Размер", "Поле", "Партия", "Цена (Прайс)", "Себест (Полная)", "Доля (Прибыль/шт)", "Кол-во", "Сумма Доли"]
    ws.append(headers)
    for cell in ws[1]: cell.font = Font(bold=True)

    for item, order, field, client in raw_details:
        purch_price = stock_prices.get((item.plant_id, item.size_id, item.field_id, item.year), Decimal(0))
        
        calc_basis_year = order.date.year - 1
        if calc_basis_year not in costs_cache:
            costs_cache[calc_basis_year] = calculate_cost_data(calc_basis_year)['accumulated_costs_map']
        
        accum_cost = costs_cache[calc_basis_year].get(item.year, Decimal(0))
        full_cost_unit = purch_price + accum_cost
        
        price_det = item.price if item.price is not None else Decimal(0)
        share_unit = (price_det / 2) - full_cost_unit
        total_share = share_unit * Decimal(item.shipped_quantity)
        
        ws.append([
            order.date.strftime('%d.%m.%Y'),
            field.investor.name if field.investor else '-',
            client.name,
            item.plant.name,
            item.size.name,
            field.name,
            item.year,
            float(price_det),
            float(full_cost_unit),
            float(share_unit),
            item.shipped_quantity,
            float(total_share)
        ])

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    
    return send_file(
        buf, 
        download_name=f'investor_report.xlsx', 
        as_attachment=True,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
    )

@bp.route('/reports/calculator', methods=['GET', 'POST'])
@login_required
def reports_calculator():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: return redirect(url_for('main.index'))
    
    calc_results = []
    current_y = msk_now().year
    
    if request.method == 'POST':
        # Получаем списки данных из формы
        p_ids = request.form.getlist('plant_id[]')
        s_ids = request.form.getlist('size_id[]')
        f_ids = request.form.getlist('field_id[]')
        prices = request.form.getlist('price[]')
        years_input = request.form.getlist('year[]')
        
        # Загружаем данные для расчетов
        # Берем прошлый год для себестоимости (т.к. текущий еще не закрыт), либо текущий если надо
        calc_cost_year = current_y - 1 
        cost_data = calculate_cost_data(calc_cost_year)
        accum_costs_map = cost_data['accumulated_costs_map'] # Здесь сидят и Опер. расходы, и Амортизация
        
        # Кэшируем справочники для быстрого доступа
        plants_d = {p.id: p.name for p in Plant.query.all()}
        sizes_d = {s.id: s.name for s in Size.query.all()}
        fields_d = {f.id: f for f in Field.query.all()} 
        
        for i in range(len(p_ids)):
            try:
                # Парсим данные строки
                pid = int(p_ids[i])
                sid = int(s_ids[i])
                fid = int(f_ids[i])
                in_price = Decimal(prices[i]) if prices[i] else Decimal(0)
                
                # Год партии: если не выбран, берем 2017 (начало)
                y_val = years_input[i]
                year = int(y_val) if y_val else 2017
                
                f_obj = fields_d.get(fid)
                is_investor = (f_obj.investor_id is not None)
                
                # 1. Цена закупки (из остатков конкретной партии)
                sb = StockBalance.query.filter_by(plant_id=pid, size_id=sid, field_id=fid, year=year).first()
                purchase_price = sb.purchase_price if sb else Decimal(0)
                
                # 2. Накопленная себестоимость (Опер + Аморт) до года партии
                # Используем accum_costs_map[year], который содержит сумму unit_cost за все годы жизни растения
                accum_cost = accum_costs_map.get(year, Decimal(0))
                
                # Полная себестоимость
                total_cost = purchase_price + accum_cost
                
                # 3. Расчет результата
                if is_investor:
                    # Формула: (Цена продажи / 2) - Полная себестоимость
                    share = (in_price / 2) - total_cost
                    status_text = f"Партнер: {f_obj.investor.name}"
                    formula_text = f"({in_price} / 2) - {total_cost}"
                else:
                    # Собственное: Прибыль = Цена продажи (ни с кем не делим)
                    share = in_price
                    status_text = "Собственность (Без партнера)"
                    formula_text = "100% от цены"

                calc_results.append({
                    'plant': plants_d.get(pid), 
                    'size': sizes_d.get(sid), 
                    'field': f_obj.name, 
                    'year': year, 
                    'status': status_text,
                    'input_price': in_price, 
                    'total_cost': total_cost, 
                    'purchase_price': purchase_price,
                    'accum_cost': accum_cost,
                    'formula': formula_text,
                    'result_price': share,
                    'is_investor': is_investor
                })
            except Exception as e: 
                print(f"Calc error row {i}: {e}")
            
    return render_template('finance/reports.html', active_tab='calculator', calc_results=calc_results, 
                           plants=Plant.query.all(), sizes=Size.query.all(), fields=Field.query.all(), 
                           years_range=range(2017, msk_now().year+1))

@bp.route('/cost/save_to_db', methods=['POST'])
@login_required
def save_cost_to_db():
    if current_user.role != 'admin': 
        return redirect(url_for('main.index'))
    
    # 1. Считаем за прошлый год (чтобы взять полные закрытые данные)
    # Или текущий - 1
    calc_year = msk_now().year - 1 
    
    # 2. Получаем сложную математику из utils.py
    data = calculate_cost_data(calc_year)
    accum_costs_map = data['accumulated_costs_map']

    container_project_ids = get_cost_container_project_ids()
    container_data = calculate_container_cost_data(
        project_ids=container_project_ids,
        selected_year=calc_year,
    )
    container_accum_map = container_data['accumulated_costs_map']
    container_field_ids = get_container_field_ids()
    container_rates = container_data.get('container_rates') or {}
    size_names = {s.id: s.name for s in Size.query.all()}
    
    stocks = StockBalance.query.filter(StockBalance.quantity > 0).all()
    count = 0
    container_count = 0
    
    for sb in stocks:
        if sb.field_id in container_field_ids:
            ac = container_accum_map.get(sb.year, Decimal(0))
            ac += container_rate_for(
                container_code_from_size_name(size_names.get(sb.size_id, '')),
                sb.year,
                container_rates,
                calc_year,
            )
            container_count += 1
        else:
            ac = accum_costs_map.get(sb.year, Decimal(0))
        sb.current_total_cost = sb.purchase_price + ac
        count += 1
        
    db.session.commit()
    flash(
        f'Записана себестоимость для {count} позиций '
        f'(база: {calc_year} г., контейнерная площадка: {container_count}).'
    )
    log_action("Пересчитал и сохранил себестоимость в БД")
    
    # Возвращаем пользователя на вкладку "Влияние на цену"
    return redirect(url_for('finance.cost_report', tab='impact'))

@bp.route('/reports/projects')
@login_required
def reports_projects():
    if current_user.role not in ['admin', 'executive', 'shop_manager']: 
        return redirect(url_for('main.index'))
    
    # Фильтр по году создания
    f_year = request.args.get('year', msk_now().year, type=int)
    
    # Берем проекты
    projects_db = Project.query.options(*_project_list_load_options()).filter(
        or_(
            func.extract('year', Project.created_at) == f_year,
            Project.status == 'active'
        )
    ).order_by(Project.created_at.desc()).all()
    
    report_data = []
    stock_prices, costs_cache, yard_rows_by_field = _shared_project_economics_caches(projects_db)
    
    for p in projects_db:
        eco = p.get_economics(
            stock_prices=stock_prices,
            costs_cache=costs_cache,
            yard_rows_by_field=yard_rows_by_field,
        )
        
        report_data.append({
            'id': p.id,
            'name': p.name,
            'status': p.status,
            'revenue': eco['revenue'],
            'plants_cost': eco['plants_cost'],
            'direct_expenses': eco['direct_expenses'],
            'plan_expenses': sum(b.amount for b in p.budget_items),
            'profit': eco['profit'],
            'margin': eco['margin'],
            'orders_count': len(p.orders)
        })
        
    return render_template('finance/reports.html', active_tab='projects', projects=report_data, selected_year=f_year, years=range(2020, 2030))

def _potting_item_label(item):
    plant = item.plant.name if item.plant else '—'
    size = item.size.name if item.size else '—'
    return f'{plant} · {size}'


def _potting_effective_workers(d_str, meta_saved, meta_counts, timesheet_counts):
    """Число работников за день: сохранённое в meta, иначе из табеля."""
    if d_str in meta_saved:
        return meta_counts.get(d_str, 0)
    return timesheet_counts.get(d_str, 0)


def _project_potting_day_workers_context(project, view_date):
    """Значение поля «Работников» и подсказка из табеля для ежедневного ввода."""
    day_meta = ProjectPottingDayMeta.query.filter_by(
        project_id=project.id, log_date=view_date,
    ).first()
    ts_count = timesheet_workers_count_on_date(view_date)
    if day_meta is not None:
        display = day_meta.workers_count
    else:
        display = ts_count if ts_count else ''
    return {
        'potting_day_workers': display,
        'potting_timesheet_workers': ts_count,
    }


def _potting_day_qty_for_form(project, view_date, skip_load=False):
    """Поля «За этот день» — только приращение; не подставляем уже сохранённое за дату."""
    return {}


def _parse_potting_qty_raw(q_raw):
    q_raw = (q_raw or '').strip()
    if not q_raw:
        return 0
    try:
        return max(0, int(q_raw))
    except (TypeError, ValueError):
        return 0


def apply_daily_potting_save(project, log_date, item_ids, qtys, user_id):
    """Добавляет введённое количество к записи за день (пустое = 0, строка пропускается)."""
    saved = 0
    cleared = 0
    for i in range(len(item_ids)):
        try:
            iid = int(item_ids[i])
        except (TypeError, ValueError):
            continue
        item = ProjectItem.query.filter_by(id=iid, project_id=project.id).first()
        if not item:
            continue
        entered = _parse_potting_qty_raw(qtys[i] if i < len(qtys) else '')
        if entered == 0:
            continue
        existing = ProjectPottingLog.query.filter_by(
            project_item_id=iid,
            log_date=log_date,
        ).first()
        existing_qty = int(existing.quantity or 0) if existing else 0
        new_qty = existing_qty + entered
        if new_qty <= 0:
            if existing:
                db.session.delete(existing)
                cleared += 1
            continue
        if existing:
            existing.quantity = new_qty
        else:
            db.session.add(ProjectPottingLog(
                project_id=project.id,
                project_item_id=iid,
                log_date=log_date,
                quantity=new_qty,
                created_by_id=user_id,
            ))
        saved += 1
    return saved, cleared


def _potting_log_label(row):
    item = row.project_item
    plant = item.plant.name if item and item.plant else '—'
    size = item.size.name if item and item.size else '—'
    d = row.log_date.strftime('%d.%m.%Y') if row.log_date else '—'
    return f'{d}, {plant} · {size}'


def apply_potting_log_edit(project, log_id, qty_raw):
    """Редактирование или удаление (qty=0) одной строки журнала посадки."""
    row = ProjectPottingLog.query.filter_by(id=log_id, project_id=project.id).first()
    if not row:
        return False, 'Запись посадки не найдена', 'warning'
    new_qty = _parse_potting_qty_raw(qty_raw)
    label = _potting_log_label(row)
    old_qty = int(row.quantity or 0)
    if new_qty == 0:
        db.session.delete(row)
        db.session.commit()
        log_action(
            f'Удалена запись посадки в горшки, проект {project.id}: '
            f'{label} ({old_qty} шт)'
        )
        return True, 'Запись посадки удалена', 'success'
    row.quantity = new_qty
    db.session.commit()
    log_action(
        f'Изменена посадка в горшки, проект {project.id}: '
        f'{label}, {old_qty} → {new_qty} шт'
    )
    return True, 'Запись посадки обновлена', 'success'


def delete_potting_log_row(project, log_id):
    """Удаление одной строки журнала посадки (admin/executive)."""
    row = ProjectPottingLog.query.filter_by(id=log_id, project_id=project.id).first()
    if not row:
        return False, 'Запись посадки не найдена', 'warning'
    label = _potting_log_label(row)
    old_qty = int(row.quantity or 0)
    db.session.delete(row)
    db.session.commit()
    log_action(
        f'Удалена запись посадки в горшки, проект {project.id}: '
        f'{label} ({old_qty} шт)'
    )
    return True, 'Запись посадки удалена', 'success'


def _project_potting_analytics(project):
    """Данные графика посадки в горшки (по образцу аналитики выкопки)."""
    empty = {
        'has_data': False,
        'chart_data': None,
        'summary': None,
        'plant_options': [],
        'chart_start': None,
        'chart_end': None,
        'chart_start_fmt': None,
        'chart_end_fmt': None,
    }
    bounds = db.session.query(
        func.min(ProjectPottingLog.log_date),
        func.max(ProjectPottingLog.log_date),
    ).filter(ProjectPottingLog.project_id == project.id).first()
    if not bounds or not bounds[0]:
        return empty

    start_date, end_date = bounds[0], bounds[1]
    items = {i.id: i for i in project.items}
    if not items:
        log_items = db.session.query(ProjectItem).join(
            ProjectPottingLog, ProjectPottingLog.project_item_id == ProjectItem.id,
        ).filter(ProjectPottingLog.project_id == project.id).distinct().all()
        items = {i.id: i for i in log_items}
    if not items:
        return empty

    daily_totals = db.session.query(
        ProjectPottingLog.log_date,
        func.sum(ProjectPottingLog.quantity).label('qty'),
    ).filter(
        ProjectPottingLog.project_id == project.id,
        ProjectPottingLog.log_date >= start_date,
        ProjectPottingLog.log_date <= end_date,
    ).group_by(ProjectPottingLog.log_date).all()
    total_map = {
        (r.log_date.strftime('%Y-%m-%d') if hasattr(r.log_date, 'strftime') else str(r.log_date)): int(r.qty or 0)
        for r in daily_totals
    }

    item_daily = db.session.query(
        ProjectPottingLog.log_date,
        ProjectPottingLog.project_item_id,
        func.sum(ProjectPottingLog.quantity).label('qty'),
    ).filter(
        ProjectPottingLog.project_id == project.id,
        ProjectPottingLog.log_date >= start_date,
        ProjectPottingLog.log_date <= end_date,
    ).group_by(ProjectPottingLog.log_date, ProjectPottingLog.project_item_id).all()
    item_data_map = {}
    for r in item_daily:
        d_str = r.log_date.strftime('%Y-%m-%d') if hasattr(r.log_date, 'strftime') else str(r.log_date)
        item_data_map.setdefault(d_str, {})[r.project_item_id] = int(r.qty or 0)

    meta_rows = ProjectPottingDayMeta.query.filter(
        ProjectPottingDayMeta.project_id == project.id,
        ProjectPottingDayMeta.log_date >= start_date,
        ProjectPottingDayMeta.log_date <= end_date,
    ).all()
    meta_saved = set()
    meta_counts = {}
    for m in meta_rows:
        d_str = timelog_date_str(m.log_date)
        meta_saved.add(d_str)
        meta_counts[d_str] = int(m.workers_count or 0)
    timesheet_counts = timesheet_workers_count_by_date(start_date, end_date)

    days = []
    cur = start_date
    while cur <= end_date:
        days.append(cur)
        cur += timedelta(days=1)

    labels = [d.strftime('%d.%m') for d in days]
    potted_per_day = []
    workers_per_day = []
    efficiency_per_day = []
    for d in days:
        d_str = d.strftime('%Y-%m-%d')
        qty = total_map.get(d_str, 0)
        w = _potting_effective_workers(d_str, meta_saved, meta_counts, timesheet_counts)
        potted_per_day.append(qty)
        workers_per_day.append(w)
        if w and w > 0 and qty > 0:
            efficiency_per_day.append(round(qty / w, 1))
        else:
            efficiency_per_day.append(None)

    palette = [
        '#3366CC', '#DC3912', '#FF9900', '#109618', '#990099',
        '#0099C6', '#DD4477', '#66AA00', '#B82E2E', '#316395',
    ]
    plant_series = []
    plant_options = []
    for idx, (iid, item) in enumerate(sorted(items.items(), key=lambda x: _potting_item_label(x[1]))):
        label = _potting_item_label(item)
        data = []
        total = 0
        for d in days:
            d_str = d.strftime('%Y-%m-%d')
            q = item_data_map.get(d_str, {}).get(iid, 0)
            data.append(q)
            total += q
        plant_options.append({'id': iid, 'label': label, 'total': total})
        plant_series.append({
            'itemId': iid,
            'label': label,
            'data': data,
            'type': 'line',
            'borderColor': palette[idx % len(palette)],
            'backgroundColor': palette[idx % len(palette)],
            'fill': False,
            'hidden': True,
            'yAxisID': 'y1',
            'tension': 0.2,
            'pointRadius': 2,
        })

    days_with_potting = sum(1 for q in potted_per_day if q > 0)
    total_potted = sum(potted_per_day)
    total_workers_days = sum(workers_per_day)
    eff_valid = [e for e in efficiency_per_day if e is not None and e > 0]
    avg_efficiency_by_day = round(sum(eff_valid) / len(eff_valid), 1) if eff_valid else 0
    peak_efficiency = max(eff_valid) if eff_valid else 0

    summary = {
        'days': len(days),
        'days_with_potting': days_with_potting,
        'total_workers': total_workers_days,
        'total_potted': total_potted,
        'avg_potted_per_day': int(round(total_potted / days_with_potting)) if days_with_potting > 0 else 0,
        'avg_potted_per_worker': round(total_potted / total_workers_days, 1) if total_workers_days > 0 else 0,
        'avg_efficiency_by_day': avg_efficiency_by_day,
        'peak_efficiency': peak_efficiency,
    }

    chart_data = {
        'labels': labels,
        'workers': workers_per_day,
        'potted': potted_per_day,
        'efficiency': efficiency_per_day,
        'plantSeries': plant_series,
    }

    return {
        'has_data': True,
        'chart_data': chart_data,
        'summary': summary,
        'plant_options': plant_options,
        'chart_start': start_date.isoformat(),
        'chart_end': end_date.isoformat(),
        'chart_start_fmt': start_date.strftime('%d.%m.%Y'),
        'chart_end_fmt': end_date.strftime('%d.%m.%Y'),
    }


def _save_potting_day_workers(project, log_date, workers_raw):
    """Сохраняет число работников за день (admin). Пустое поле — не трогаем запись."""
    if workers_raw is None:
        return
    raw = str(workers_raw).strip()
    if raw == '':
        return
    try:
        workers = max(0, int(raw))
    except (TypeError, ValueError):
        return
    meta = ProjectPottingDayMeta.query.filter_by(
        project_id=project.id,
        log_date=log_date,
    ).first()
    if workers == 0 and not meta:
        return
    if meta:
        meta.workers_count = workers
    else:
        db.session.add(ProjectPottingDayMeta(
            project_id=project.id,
            log_date=log_date,
            workers_count=workers,
        ))


def _project_potting_context(project):
    """Сводка поставки vs посадки в горшки для карточки проекта."""
    items = list(project.items)
    item_ids = [i.id for i in items]
    potted_map = {}
    if item_ids:
        rows = db.session.query(
            ProjectPottingLog.project_item_id,
            func.sum(ProjectPottingLog.quantity),
        ).filter(
            ProjectPottingLog.project_item_id.in_(item_ids)
        ).group_by(ProjectPottingLog.project_item_id).all()
        potted_map = {pid: int(s or 0) for pid, s in rows}

    supply_rows = []
    field_id = _project_potting_stock_field_id(project)
    stock_year = msk_today().year
    for item in items:
        potted = potted_map.get(item.id, 0)
        stock_qty = None
        if field_id and item.size_id:
            sb = StockBalance.query.filter_by(
                plant_id=item.plant_id,
                size_id=item.size_id,
                field_id=field_id,
                year=stock_year,
            ).first()
            stock_qty = int(sb.quantity or 0) if sb else 0
        supply_rows.append({
            'item': item,
            'potted': potted,
            'deviation': potted - (item.quantity or 0),
            'stock_qty': stock_qty,
        })

    potting_daily = []
    logs = (
        ProjectPottingLog.query.filter_by(project_id=project.id)
        .order_by(ProjectPottingLog.log_date.desc(), ProjectPottingLog.id.desc())
        .all()
    )
    by_date = {}
    for log in logs:
        by_date.setdefault(log.log_date, []).append(log)
    meta_saved = set()
    meta_counts = {}
    timesheet_counts = {}
    if by_date:
        dates_list = list(by_date.keys())
        metas = ProjectPottingDayMeta.query.filter(
            ProjectPottingDayMeta.project_id == project.id,
            ProjectPottingDayMeta.log_date.in_(dates_list),
        ).all()
        for m in metas:
            d_str = timelog_date_str(m.log_date)
            meta_saved.add(d_str)
            meta_counts[d_str] = int(m.workers_count or 0)
        timesheet_counts = timesheet_workers_count_by_date(min(dates_list), max(dates_list))
    for d in sorted(by_date.keys(), reverse=True):
        entries = by_date[d]
        d_str = timelog_date_str(d)
        potting_daily.append({
            'date': d,
            'entries': entries,
            'total': sum(e.quantity for e in entries),
            'workers': _potting_effective_workers(d_str, meta_saved, meta_counts, timesheet_counts),
        })

    supply_total = sum(i.quantity or 0 for i in items)
    potted_total = sum(potted_map.values())
    _, potting_field_label = _project_potting_stock_field_label(project)
    return {
        'supply_rows': supply_rows,
        'potting_daily': potting_daily,
        'potting_totals': {
            'supply': supply_total,
            'potted': potted_total,
            'deviation': potted_total - supply_total,
        },
        'potting_default_date': msk_today().isoformat(),
        'potting_stock_field_label': potting_field_label,
    }


POTTING_RECOUNT_DOC_TYPE = 'potting_recount'
PROJECT_NAME_MAX_LEN = 200
PROJECT_DESCRIPTION_MAX_LEN = 500


def apply_project_settings_from_form(project, form):
    """Обновляет название, описание, статус и поле пересчёта посадки из формы update_project."""
    raw_name = (form.get('name') or '').strip()
    if not raw_name:
        return False, 'Укажите название проекта', 'warning'
    if len(raw_name) > PROJECT_NAME_MAX_LEN:
        return False, f'Название не длиннее {PROJECT_NAME_MAX_LEN} символов', 'warning'

    desc = (form.get('description') or '').strip()
    if len(desc) > PROJECT_DESCRIPTION_MAX_LEN:
        return False, f'Описание не длиннее {PROJECT_DESCRIPTION_MAX_LEN} символов', 'warning'

    status = (form.get('status') or '').strip()
    if status not in ('active', 'closed'):
        return False, 'Некорректный статус проекта', 'warning'

    pf = (form.get('potting_stock_field_id') or '').strip()
    potting_field_id = None
    if pf:
        try:
            potting_field_id = int(pf)
        except (TypeError, ValueError):
            return False, 'Некорректное поле склада для пересчёта', 'warning'

    old_name = project.name
    project.name = raw_name
    project.description = desc or None
    project.status = status
    project.potting_stock_field_id = potting_field_id
    db.session.commit()

    if old_name != raw_name:
        log_action(f'Переименовал проект {project.id}: «{old_name}» → «{raw_name}»')
    return True, 'Настройки проекта обновлены', 'success'


def _default_potting_stock_field_id():
    """Глобальное поле для посадки: AppSetting → контейнерные площадки → «Грядки»."""
    setting = AppSetting.query.get('potting_stock_field_id')
    if setting and setting.value:
        try:
            return int(setting.value)
        except (TypeError, ValueError):
            pass
    try:
        from app.services import get_container_field_id, list_container_yard_fields
        yards = list_container_yard_fields()
        if yards:
            return get_container_field_id() or yards[0].id
    except Exception:
        pass
    for pattern in ('контейнерная площадка', 'контейнер'):
        field = Field.query.filter(func.lower(Field.name).like(f'%{pattern}%')).first()
        if field:
            return field.id
    field = Field.query.filter(func.lower(Field.name).like('%грядк%')).first()
    if field:
        return field.id
    return None


def _project_potting_stock_field_id(project):
    """Поле склада для посадки в горшки: проект → глобальная настройка / автопоиск."""
    if project.potting_stock_field_id:
        return project.potting_stock_field_id
    return _default_potting_stock_field_id()


def _project_potting_stock_field_label(project):
    field_id = _project_potting_stock_field_id(project)
    if not field_id:
        return None, 'не задано'
    field = Field.query.get(field_id)
    return field_id, (field.name if field else f'#{field_id}')


def resolve_project_id_for_yard_fields(field_ids):
    """Проект, у которого контейнерная площадка совпадает с одним из полей позиций."""
    ids = []
    for fid in field_ids or []:
        try:
            n = int(fid)
        except (TypeError, ValueError):
            continue
        if n:
            ids.append(n)
    if not ids:
        return None
    row = (
        Project.query
        .filter(Project.potting_stock_field_id.in_(ids))
        .order_by(Project.id.asc())
        .first()
    )
    return row.id if row else None


def _get_project_potting_recount_doc(project):
    return Document.query.filter_by(
        doc_type=POTTING_RECOUNT_DOC_TYPE,
        project_id=project.id,
    ).order_by(Document.id.asc()).first()


def _ensure_potting_recount_doc(project, user_id, comment=None):
    doc = _get_project_potting_recount_doc(project)
    created = False
    if not doc:
        doc = Document(
            doc_type=POTTING_RECOUNT_DOC_TYPE,
            project_id=project.id,
            user_id=user_id,
            date=msk_now(),
            comment=comment or f'Пересчёт по посадке в горшки: {project.name}',
        )
        db.session.add(doc)
        db.session.flush()
        created = True
    return doc, created


def _apply_potting_item_stock_dolly(project, item, field_id, year, doc, applied_sums, rmap):
    """Тележка: при нулевом остатке записать на склад «Посажено» и учесть отклонение."""
    qty = int(item.potted_total())
    if qty <= 0:
        return {'ok': True, 'action': 'skip', 'reason': 'no_planted'}

    if not item.size_id:
        return {'ok': False, 'error': f'Позиция #{item.id}: не указан размер'}

    stock = get_or_create_stock(item.plant_id, item.size_id, field_id, year)
    old_qty = int(stock.quantity or 0)
    if old_qty != 0:
        return {'ok': True, 'action': 'defer'}

    already = int(applied_sums.get(item.id, 0) or 0)
    pending = int(item.potting_deviation) - already

    reserved = int(rmap.get((item.plant_id, item.size_id, field_id, year), 0) or 0)
    if qty < reserved:
        return {
            'ok': False,
            'error': (
                f'{_potting_item_label(item)}: нельзя установить {qty} шт — '
                f'в резерве {reserved} шт'
            ),
        }

    stock.quantity = qty
    delta = qty - old_qty
    row = None
    if delta != 0:
        row = DocumentRow(
            document_id=doc.id,
            plant_id=item.plant_id,
            size_id=item.size_id,
            field_to_id=field_id,
            year=year,
            quantity=delta,
        )
        db.session.add(row)
        db.session.flush()

    if pending != 0 and not ProjectPottingRecountLine.query.filter_by(
        project_id=project.id,
        project_item_id=item.id,
        quantity_delta=pending,
    ).first():
        db.session.add(ProjectPottingRecountLine(
            project_id=project.id,
            project_item_id=item.id,
            quantity_delta=pending,
            document_row_id=row.id if row is not None else None,
        ))
        applied_sums[item.id] = already + pending

    return {'ok': True, 'action': 'dolly', 'qty': qty, 'pending': pending}


def apply_project_potting_recount(project, user_id):
    """Создаёт/дополняет карточку пересчёта по посадке в горшки.

    При нулевом остатке на позиции — как тележка (остаток = «Посажено»).
    Иначе — дельта отклонения (посажено − поставка), уже учтённая ранее.
    """
    from app.stock_helpers import get_reserved_map

    field_id = _project_potting_stock_field_id(project)
    if not field_id:
        return {
            'ok': False,
            'message': (
                'Укажите поле склада для посадки в настройках проекта '
                'или создайте поле «Контейнерная площадка» в справочнике полей.'
            ),
        }

    field_obj = Field.query.get(field_id)
    if not field_obj:
        return {'ok': False, 'message': 'Поле склада для пересчёта не найдено.'}

    year = msk_today().year
    doc, created_doc = _ensure_potting_recount_doc(project, user_id)

    applied_sums = dict(
        db.session.query(
            ProjectPottingRecountLine.project_item_id,
            func.sum(ProjectPottingRecountLine.quantity_delta),
        )
        .filter_by(project_id=project.id)
        .group_by(ProjectPottingRecountLine.project_item_id)
        .all()
    )

    rmap = get_reserved_map()
    added = dolly_count = skipped = zero = 0
    errors = []

    for item in project.items:
        if not item.size_id:
            if int(item.potted_total()) > 0 or item.potting_deviation != 0:
                errors.append(f'Позиция #{item.id}: не указан размер')
            continue

        dolly_result = _apply_potting_item_stock_dolly(
            project, item, field_id, year, doc, applied_sums, rmap,
        )
        if not dolly_result.get('ok'):
            errors.append(dolly_result.get('error') or 'Ошибка прихода')
            continue
        if dolly_result.get('action') == 'dolly':
            dolly_count += 1
            added += 1
            continue
        if dolly_result.get('action') == 'skip' and item.potting_deviation == 0:
            zero += 1
            continue

        current_dev = item.potting_deviation
        if current_dev == 0:
            zero += 1
            continue

        already = int(applied_sums.get(item.id, 0) or 0)
        pending = int(current_dev) - already
        if pending == 0:
            skipped += 1
            continue

        if ProjectPottingRecountLine.query.filter_by(
            project_id=project.id,
            project_item_id=item.id,
            quantity_delta=pending,
        ).first():
            skipped += 1
            continue

        if pending < 0:
            stock = get_or_create_stock(item.plant_id, item.size_id, field_id, year)
            available = int(stock.quantity or 0)
            reserved = int(rmap.get((item.plant_id, item.size_id, field_id, year), 0) or 0)
            free = available - reserved
            if free + pending < 0:
                label = _potting_item_label(item)
                errors.append(
                    f'{label}: списание {abs(pending)} шт превышает свободный остаток ({free} шт)'
                )
                continue

        stock = get_or_create_stock(item.plant_id, item.size_id, field_id, year)
        stock.quantity = int(stock.quantity or 0) + pending

        row = DocumentRow(
            document_id=doc.id,
            plant_id=item.plant_id,
            size_id=item.size_id,
            field_to_id=field_id,
            year=year,
            quantity=pending,
        )
        db.session.add(row)
        db.session.flush()

        db.session.add(ProjectPottingRecountLine(
            project_id=project.id,
            project_item_id=item.id,
            quantity_delta=pending,
            document_row_id=row.id,
        ))
        applied_sums[item.id] = already + pending
        added += 1

    if errors:
        db.session.rollback()
        return {'ok': False, 'message': '; '.join(errors)}

    if created_doc and added == 0:
        doc_id = None
        if doc.rows:
            doc_id = doc.id
        elif doc.id:
            db.session.delete(doc)
    else:
        doc_id = doc.id

    db.session.commit()

    if added == 0 and not doc_id:
        msg = f'Новых строк нет (пропущено: {skipped}, без отклонения: {zero}).'
    elif created_doc and added > 0:
        msg = (
            f'Создана карточка пересчёта #{doc_id}: строк — {added}, '
            f'пропущено — {skipped}.'
        )
    elif added > 0:
        msg = (
            f'Карточка пересчёта #{doc_id} обновлена: строк — {added}, '
            f'пропущено — {skipped}.'
        )
    else:
        msg = f'Карточка пересчёта #{doc_id} уже актуальна (пропущено: {skipped}).'

    if dolly_count:
        msg += f' Приход «посажено» (как тележка): {dolly_count} поз.'

    if doc_id and added > 0:
        log_action(
            f'Пересчёт посадки в горшки, проект {project.id}, док #{doc_id}: '
            f'+{added} (тележка {dolly_count}) / skip {skipped}'
        )
        try:
            from app.anomaly_engine import sync_recount_anomaly_for_doc
            sync_recount_anomaly_for_doc(doc_id)
        except Exception:
            pass

    return {
        'ok': True,
        'message': msg,
        'doc_id': doc_id,
        'added': added,
        'dolly_count': dolly_count,
        'skipped': skipped,
        'created_doc': bool(created_doc and added > 0),
    }


def apply_project_item_potting_receipt(project, item_id, user_id):
    """Приход одной позиции на поле посадки: остаток = «Посажено» (перезапись, не +)."""
    from app.stock_helpers import get_reserved_map

    item = ProjectItem.query.filter_by(id=item_id, project_id=project.id).first()
    if not item:
        return {'ok': False, 'message': 'Позиция не найдена'}
    if not item.size_id:
        return {'ok': False, 'message': 'У позиции не указан размер'}

    qty = int(item.potted_total())
    if qty <= 0:
        return {'ok': False, 'message': 'Посажено 0 шт — нечего приходовать на склад'}

    field_id = _project_potting_stock_field_id(project)
    if not field_id:
        return {
            'ok': False,
            'message': (
                'Не задано поле склада. Укажите в настройках проекта или создайте '
                'поле «Контейнерная площадка» в справочнике.'
            ),
        }

    field_obj = Field.query.get(field_id)
    if not field_obj:
        return {'ok': False, 'message': 'Поле склада для прихода не найдено'}

    year = msk_today().year
    stock = get_or_create_stock(item.plant_id, item.size_id, field_id, year)
    old_qty = int(stock.quantity or 0)

    if qty < old_qty:
        rmap = get_reserved_map()
        reserved = int(rmap.get((item.plant_id, item.size_id, field_id, year), 0) or 0)
        if qty < reserved:
            return {
                'ok': False,
                'message': (
                    f'{_potting_item_label(item)}: нельзя установить {qty} шт — '
                    f'в резерве {reserved} шт на поле «{field_obj.name}»'
                ),
            }

    doc, _ = _ensure_potting_recount_doc(
        project, user_id, comment=f'Приход посадки в горшки: {project.name}',
    )
    applied_sums = {
        item.id: int(
            db.session.query(func.coalesce(func.sum(ProjectPottingRecountLine.quantity_delta), 0))
            .filter_by(project_id=project.id, project_item_id=item.id)
            .scalar() or 0
        )
    }
    rmap = get_reserved_map()

    if old_qty == 0:
        result = _apply_potting_item_stock_dolly(
            project, item, field_id, year, doc, applied_sums, rmap,
        )
        if not result.get('ok'):
            return {'ok': False, 'message': result.get('error') or 'Ошибка прихода'}
    else:
        stock.quantity = qty
        delta = qty - old_qty
        row = None
        if delta != 0:
            row = DocumentRow(
                document_id=doc.id,
                plant_id=item.plant_id,
                size_id=item.size_id,
                field_to_id=field_id,
                year=year,
                quantity=delta,
            )
            db.session.add(row)
            db.session.flush()

        already = applied_sums.get(item.id, 0)
        pending = int(item.potting_deviation) - already
        if pending != 0 and not ProjectPottingRecountLine.query.filter_by(
            project_id=project.id,
            project_item_id=item.id,
            quantity_delta=pending,
        ).first():
            db.session.add(ProjectPottingRecountLine(
                project_id=project.id,
                project_item_id=item.id,
                quantity_delta=pending,
                document_row_id=row.id if row is not None else None,
            ))

    db.session.commit()

    label = _potting_item_label(item)
    msg = (
        f'«{label}»: на «{field_obj.name}» ({year}) записано {qty} шт '
        f'(было {old_qty}, перезапись).'
    )
    log_action(f'Приход посадки, проект {project.id}: {label} → {qty} шт на {field_obj.name}')

    doc_id = doc.id if doc else None
    if doc_id:
        try:
            from app.anomaly_engine import sync_recount_anomaly_for_doc
            sync_recount_anomaly_for_doc(doc_id)
        except Exception:
            pass

    return {
        'ok': True,
        'message': msg,
        'doc_id': doc_id,
        'qty': qty,
        'old_qty': old_qty,
        'field_name': field_obj.name,
    }


@bp.route('/project/<int:project_id>/potting-recount', methods=['POST'])
@login_required
def project_potting_recount(project_id):
    if current_user.role not in ['admin', 'executive', 'shop_manager']:
        flash('Недостаточно прав', 'warning')
        return redirect(url_for('main.index'))

    project = Project.query.get_or_404(project_id)
    result = apply_project_potting_recount(project, current_user.id)
    flash(result['message'], 'success' if result['ok'] else 'warning')
    return redirect(url_for('finance.project_detail', project_id=project.id))


@bp.route('/project/<int:project_id>', methods=['GET', 'POST'])
@login_required
def project_detail(project_id):
    if current_user.role not in ['admin', 'executive', 'shop_manager']:
        return redirect(url_for('main.index'))
        
    project = Project.query.get_or_404(project_id)
    redirect_potting_date = None

    if request.method == 'POST':
        # 1. Редактирование проекта
        if 'seedling_action' in request.form:
            from app.seedlings import handle_seedling_project_form
            from app.utils import log_action as _log_action
            ok, msg, category = handle_seedling_project_form(project, request.form, current_user.id)
            flash(msg, category)
            if ok:
                _log_action(f'Саженцы/проект #{project.id}: {msg}')
            return redirect(url_for('finance.project_detail', project_id=project.id))

        if 'update_project' in request.form:
            ok, msg, category = apply_project_settings_from_form(project, request.form)
            flash(msg, category)

        # 2. Добавление Растений
        elif 'add_item' in request.form:
            plant_id = request.form.get('plant_id')
            size_id = request.form.get('size_id')
            qty = int(request.form.get('quantity') or 0)
            db.session.add(ProjectItem(project_id=project.id, plant_id=plant_id, size_id=size_id, quantity=qty))
            db.session.commit()

        # 2b. Массовое добавление растений (несколько строк за один POST)
        elif 'bulk_add_items' in request.form:
            plant_ids = request.form.getlist('bulk_plant_id[]')
            size_ids = request.form.getlist('bulk_size_id[]')
            qtys = request.form.getlist('bulk_quantity[]')
            added = 0
            skipped = 0
            for i in range(len(plant_ids)):
                pid = (plant_ids[i] or '').strip()
                sid = (size_ids[i] or '').strip()
                q_raw = (qtys[i] if i < len(qtys) else '').strip()
                if not pid or not sid or not q_raw:
                    skipped += 1
                    continue
                try:
                    pid_i = int(pid); sid_i = int(sid); q_i = int(q_raw)
                except (TypeError, ValueError):
                    skipped += 1
                    continue
                if q_i <= 0:
                    skipped += 1
                    continue
                db.session.add(ProjectItem(
                    project_id=project.id,
                    plant_id=pid_i, size_id=sid_i, quantity=q_i,
                ))
                added += 1
            if added:
                db.session.commit()
                flash(f'Добавлено позиций: {added}' + (f' (пропущено {skipped})' if skipped else ''))
                log_action(f'Массовое добавление в проект {project.id}: {added} строк')
            else:
                flash('Не добавлено ни одной строки. Проверьте заполнение.', 'warning')

        elif 'delete_item' in request.form:
            ProjectItem.query.filter_by(id=request.form.get('item_id')).delete()
            db.session.commit()

        # 2c. Посадка в горшки (ежедневный ввод)
        elif 'save_daily_potting' in request.form:
            d_raw = (request.form.get('potting_date') or '').strip()
            try:
                log_date = datetime.strptime(d_raw, '%Y-%m-%d').date()
            except (TypeError, ValueError):
                log_date = msk_today()

            saved, cleared = apply_daily_potting_save(
                project,
                log_date,
                request.form.getlist('potting_item_id[]'),
                request.form.getlist('potting_qty[]'),
                current_user.id,
            )
            _save_potting_day_workers(
                project, log_date, request.form.get('potting_workers'),
            )
            db.session.commit()
            if saved or cleared:
                flash(
                    f'Посадка в горшки за {log_date.strftime("%d.%m.%Y")}: '
                    f'добавлено позиций — {saved}'
                    + (f', очищено — {cleared}' if cleared else '')
                )
                log_action(f'Посадка в горшки, проект {project.id}, дата {log_date}')
                redirect_potting_date = log_date.isoformat()
            elif request.form.get('potting_workers', '').strip() != '':
                flash(
                    f'Число работников за {log_date.strftime("%d.%m.%Y")} сохранено',
                    'success',
                )
                redirect_potting_date = log_date.isoformat()
            else:
                flash('Нет данных для сохранения', 'warning')

        elif 'edit_potting_log' in request.form:
            ok, msg, category = apply_potting_log_edit(
                project,
                request.form.get('potting_log_id'),
                request.form.get('potting_log_qty'),
            )
            flash(msg, category)

        elif 'delete_potting_log' in request.form:
            ok, msg, category = delete_potting_log_row(
                project, request.form.get('potting_log_id'),
            )
            flash(msg, category)

        elif 'receipt_item_stock' in request.form:
            result = apply_project_item_potting_receipt(
                project, request.form.get('item_id'), current_user.id,
            )
            flash(result['message'], 'success' if result['ok'] else 'warning')

        # 3. БЮДЖЕТ (ПЛАНОВЫЕ РАСХОДЫ)
        elif 'add_budget' in request.form:
            name = request.form.get('name')
            amount = float(request.form.get('amount') or 0)
            db.session.add(ProjectBudget(project_id=project.id, name=name, amount=amount))
            db.session.commit()
            flash('Статья бюджета добавлена')

        elif 'delete_budget' in request.form:
            ProjectBudget.query.filter_by(id=request.form.get('budget_id')).delete()
            db.session.commit()

        # 4. ПРИВЯЗКА ЗАКАЗА К ПРОЕКТУ
        elif 'link_order' in request.form:
            oid = request.form.get('order_id')
            order = Order.query.get(oid)
            if order:
                order.project_id = project.id
                db.session.commit()
                flash(f'Заказ #{oid} привязан к проекту')
        
        elif 'unlink_order' in request.form:
            oid = request.form.get('order_id')
            order = Order.query.get(oid)
            if order and order.project_id == project.id:
                order.project_id = None
                db.session.commit()
                flash('Заказ отвязан')

        if redirect_potting_date:
            return redirect(url_for(
                'finance.project_detail',
                project_id=project.id,
                potting_date=redirect_potting_date,
                potting_day_cleared=1,
            ))
        return redirect(url_for('finance.project_detail', project_id=project.id))

    # Сбор статистики через новый единый метод модели
    eco = project.get_economics()
    
    # Подготовка данных для таблицы бюджета (План/Факт по статьям)
    budget_comparison = []
    total_plan = Decimal(0)
    
    for item in project.budget_items:
        # Считаем сумму расходов, привязанных к ЭТОЙ статье бюджета
        item_fact = db.session.query(func.sum(Expense.amount))\
            .filter(Expense.project_budget_id == item.id).scalar() or Decimal(0)
        
        total_plan += item.amount
        
        budget_comparison.append({
            'id': item.id,
            'name': item.name,
            'plan': item.amount,
            'fact': item_fact,
            'diff': item.amount - item_fact # Положительное - экономия, Отрицательное - перерасход
        })
    
    # Формируем объект статистики из данных get_economics
    stats = {
        'total_plan': total_plan,
        'total_fact': eco['direct_expenses'],
        # Алиасы для шаблона: исторически шаблон называл план/факт расходов
        # `plan_expenses`/`fact_expenses`. Чтобы не ломать совместимость и
        # не плодить дубли, отдаём оба имени.
        'plan_expenses': total_plan,
        'fact_expenses': eco['direct_expenses'],
        'unallocated_fact': eco['unallocated_fact'],
        'revenue': eco['revenue'],
        'plants_cost': eco['plants_cost'],
        'profit': eco['profit'],
        'margin': eco['margin'],
        'items_count': sum(i.quantity for i in project.items),
        'cost_per_item': 0,
        'order_yard': eco.get('order_yard') or {},
        'yard_scoped': eco.get('yard_scoped'),
    }
    
    if stats['items_count'] > 0:
        stats['cost_per_item'] = stats['total_fact'] / Decimal(stats['items_count'])
        
    # ИЗМЕНЕНИЕ: Загружаем ВСЕ активные заказы (кроме отмененных и удаленных), 
    # чтобы можно было перепривязать заказ из другого проекта сюда.
    all_orders = Order.query.filter(
        Order.status != 'canceled', 
        Order.is_deleted == False
    ).order_by(Order.date.desc()).all()

    potting_ctx = _project_potting_context(project)
    potting_analytics = _project_potting_analytics(project)
    from app.seedlings import seedling_context_for_project
    seedling_ctx = seedling_context_for_project(project)
    view_date_raw = request.args.get('potting_date', '').strip()
    try:
        view_date = datetime.strptime(view_date_raw, '%Y-%m-%d').date() if view_date_raw else msk_today()
    except ValueError:
        view_date = msk_today()
    potting_day_qty = _potting_day_qty_for_form(
        project, view_date,
        skip_load=request.args.get('potting_day_cleared') == '1',
    )

    potting_recount_doc = _get_project_potting_recount_doc(project)

    return render_template(
        'finance/project_detail.html',
        project=project,
        stats=stats,
        budget_comparison=budget_comparison,
        all_orders=all_orders,
        plants=sorted(Plant.query.all(), key=lambda x: x.name),
        sizes=Size.query.all(),
        fields=sorted(Field.query.all(), key=natural_key),
        potting_recount_doc=potting_recount_doc,
        potting_view_date=view_date.isoformat(),
        potting_day_qty=potting_day_qty,
        **_project_potting_day_workers_context(project, view_date),
        **potting_ctx,
        **potting_analytics,
        **seedling_ctx,
    )


@bp.route('/project/<int:project_id>/seedling_dieback.xlsx')
@login_required
def seedling_dieback_export(project_id):
    if current_user.role not in ['admin', 'executive', 'shop_manager', 'user']:
        return redirect(url_for('main.index'))
    project = Project.query.get_or_404(project_id)
    from app.seedlings import export_dieback_workbook
    wb = export_dieback_workbook(project.id)
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return send_file(
        buf,
        as_attachment=True,
        download_name=f"vypad_project_{project.id}.xlsx",
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    )


@bp.route('/project/<int:project_id>/seedling_dieback_summary.xlsx')
@login_required
def seedling_dieback_summary_export(project_id):
    if current_user.role not in ['admin', 'executive', 'shop_manager', 'user']:
        return redirect(url_for('main.index'))
    project = Project.query.get_or_404(project_id)
    from app.seedlings import export_dieback_summary_workbook
    from app.utils import msk_now
    year = int(request.args.get('year') or msk_now().year)
    period_type = (request.args.get('period') or 'month').strip()
    try:
        period_n = int(request.args.get('n') or msk_now().month)
    except (TypeError, ValueError):
        period_n = msk_now().month
    try:
        wb, period_label = export_dieback_summary_workbook(project, year, period_type, period_n)
    except ValueError as exc:
        flash(str(exc))
        return redirect(url_for('finance.project_detail', project_id=project.id, seed_tab='seedTabDieback'))
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    safe = period_label.replace(' ', '_')
    return send_file(
        buf,
        as_attachment=True,
        download_name=f"vypad_svod_{project.id}_{safe}.xlsx",
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    )


@bp.route('/project/<int:project_id>/yard_stock.xlsx')
@login_required
def seedling_yard_stock_export(project_id):
    if current_user.role not in ['admin', 'executive', 'shop_manager', 'user']:
        return redirect(url_for('main.index'))
    project = Project.query.get_or_404(project_id)
    from app.seedlings import export_yard_stock_workbook
    try:
        wb = export_yard_stock_workbook(project)
    except ValueError as exc:
        flash(str(exc))
        return redirect(url_for('finance.project_detail', project_id=project.id))
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    filename = f'yard_stock_p{project.id}.xlsx'
    return send_file(
        buf,
        as_attachment=True,
        download_name=filename,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    )


@bp.route('/finance/invoices', methods=['GET', 'POST'])
@login_required
def invoices_list():
    # Перенаправляем на объединенную вкладку "Счета и расходы"
    return redirect(url_for('finance.expenses', tab='invoices'))

@bp.route('/finance/invoices/download/<int:inv_id>')
@login_required
def invoice_download(inv_id):
    if current_user.role not in ['admin', 'executive', 'shop_manager']:
        return redirect(url_for('main.index'))
    
    inv = PaymentInvoice.query.get_or_404(inv_id)
    from app.invoice_files import flask_send
    resp = flask_send(inv, as_attachment=True)
    if resp is None:
        flash("Файл не найден на сервере")
        return redirect(url_for('finance.expenses', tab='invoices'))
    return resp

@bp.route('/finance/summary', methods=['GET'])
@login_required
def invoices_summary():
    # Доступ разрешен всем авторизованным (включая менеджеров 'user')
    # Фильтры
    f_client = request.args.get('client_id')
    f_start = request.args.get('start_date')
    f_end = request.args.get('end_date')
    
    # Базовый запрос: Все активные заказы
    query = Order.query.filter(Order.is_deleted == False)
    
    # Применяем фильтры
    if f_client:
        query = query.filter(Order.client_id == int(f_client))
    if f_start:
        query = query.filter(func.date(Order.date) >= f_start)
    if f_end:
        query = query.filter(func.date(Order.date) <= f_end)
        
    orders = query.order_by(Order.date.desc()).all()
    
    # Группировка по (client_id, invoice_number)
    # Используем словарь для объединения
    invoices_map = {}
    
    from decimal import Decimal
    
    for o in orders:
        # Если номера счета нет, группируем под ключом "no_invoice" или пропускаем
        # Чтобы отчет был красивым, лучше группировать пустые тоже, но отдельно
        inv_num = o.invoice_number if o.invoice_number else "Без счета"
        
        # Ключ уникальности: Клиент + Номер счета
        # (Разные клиенты могут иметь счета с одинаковым номером "1", "2" и т.д.)
        key = (o.client_id, inv_num)
        
        if key not in invoices_map:
            invoices_map[key] = {
                'client_id': o.client_id,
                'client_name': o.client.name,
                'invoice_number': inv_num,
                'has_invoice': bool(o.invoice_number), # Флаг для ссылки
                'date': o.invoice_date if o.invoice_date else o.date.date(), # Если даты счета нет, берем дату заказа
                'orders_count': 0,
                'total_sum': Decimal(0),
                'paid_sum': Decimal(0),
                'shipped_sum': Decimal(0),
                'debt': Decimal(0),
                'status': 'paid' # По умолчанию paid, если найдем долг - сменим
            }
            
        row = invoices_map[key]
        row['orders_count'] += 1
        row['total_sum'] += o.total_sum
        row['paid_sum'] += o.paid_sum
        
        # Считаем отгруженное (сумма)
        shipped_val = Decimal(0)
        for item in o.items:
            price = item.price if item.price is not None else Decimal(0)
            shipped_val += price * item.shipped_quantity
        row['shipped_sum'] += shipped_val
        
        # Если есть хотя бы одна дата счета в группе, берем её (приоритет у заполненной)
        if o.invoice_date and row['invoice_number'] != "Без счета":
            row['date'] = o.invoice_date

    # Превращаем словарь в список
    report_rows = list(invoices_map.values())
    
    # Досчитываем долги и статусы
    for r in report_rows:
        r['debt'] = r['total_sum'] - r['paid_sum']
        
        if r['debt'] <= 0:
            r['status'] = 'paid' # Оплачен
        elif r['paid_sum'] > 0:
            r['status'] = 'partial' # Частично
        else:
            r['status'] = 'unpaid' # Не оплачен

    # Сортировка (по умолчанию по дате убывания)
    report_rows.sort(key=lambda x: x['date'], reverse=True)
    
    return render_template(
        'finance/invoices_summary.html',
        invoices=report_rows,
        clients=Client.query.order_by(Client.name).all(),
        filters={'client_id': f_client, 'start': f_start, 'end': f_end}
    )

# --- УПРАВЛЕНИЕ ПРОЕКТАМИ ---

@bp.route('/projects', methods=['GET', 'POST'])
@login_required
def projects_list():
    if current_user.role not in ['admin', 'executive', 'shop_manager']:
        return redirect(url_for('main.index'))

    tab = request.args.get('tab', 'list')

    if request.method == 'POST':
        name = request.form.get('name')
        desc = request.form.get('description')
        if name:
            new_proj = Project(name=name, description=desc, status='active')
            db.session.add(new_proj)
            db.session.commit()
            flash(f'Проект "{name}" создан')
            log_action(f"Создал проект {name}")
        return redirect(url_for('finance.projects_list', tab='list'))

    # Фильтр статуса
    show_closed = request.args.get('show_closed') == '1'

    # Таб "Список"
    projects_data = []
    if tab == 'list':
        query = Project.query.options(*_project_list_load_options())
        if not show_closed:
            query = query.filter_by(status='active')
        projects_db = query.order_by(Project.created_at.desc()).all()
        stock_prices, costs_cache, yard_rows_by_field = _shared_project_economics_caches(projects_db)

        for p in projects_db:
            eco = p.get_economics(
                stock_prices=stock_prices,
                costs_cache=costs_cache,
                yard_rows_by_field=yard_rows_by_field,
            )
            projects_data.append({
                'id': p.id,
                'name': p.name,
                'description': p.description,
                'status': p.status,
                'total_revenue': eco['revenue'],
                'total_expenses': eco['direct_expenses'],
                'profit': eco['profit']
            })

    # Таб "Отчеты"
    report_data = []
    selected_year = request.args.get('year', msk_now().year, type=int)
    if tab == 'reports':
        projects_db = Project.query.options(*_project_list_load_options()).filter(
            or_(
                func.extract('year', Project.created_at) == selected_year,
                Project.status == 'active'
            )
        ).order_by(Project.created_at.desc()).all()
        stock_prices, costs_cache, yard_rows_by_field = _shared_project_economics_caches(projects_db)

        for p in projects_db:
            eco = p.get_economics(
                stock_prices=stock_prices,
                costs_cache=costs_cache,
                yard_rows_by_field=yard_rows_by_field,
            )
            report_data.append({
                'id': p.id,
                'name': p.name,
                'status': p.status,
                'revenue': eco['revenue'],
                'plants_cost': eco['plants_cost'],
                'direct_expenses': eco['direct_expenses'],
                'plan_expenses': sum(b.amount for b in p.budget_items),
                'profit': eco['profit'],
                'margin': eco['margin'],
                'orders_count': len(p.orders)
            })

    return render_template('finance/projects_list.html', 
                           active_tab=tab,
                           projects=projects_data,
                           report_data=report_data,
                           show_closed=show_closed,
                           selected_year=selected_year,
                           current_year=msk_now().year)

from app.models import (
    db, Expense, BudgetItem, BudgetPlan, CashflowPlan, Employee, UnitCostOverride, 
    Plant, StockBalance, Order, OrderItem, Field, Payment, Document, DocumentRow, Size,
    Client, PaymentInvoice, Project, ProjectItem, ProjectPottingLog, ProjectPottingDayMeta, ProjectBudget
)