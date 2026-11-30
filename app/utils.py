import io
import os
import re
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import quote, unquote, urlparse

from flask import make_response, has_app_context, current_app
from flask_login import current_user
from sqlalchemy import func
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

from app.models import (
    db, StockBalance, Order, OrderItem, BudgetItem, ActionLog, PriceHistory,
    Plant, Size, Field, Client, Supplier
)

# --- КОНСТАНТЫ ---
MONTH_NAMES = {1: 'Январь', 2: 'Февраль', 3: 'Март', 4: 'Апрель', 5: 'Май', 6: 'Июнь', 
               7: 'Июль', 8: 'Август', 9: 'Сентябрь', 10: 'Октябрь', 11: 'Ноябрь', 12: 'Декабрь'}
RATE_TYPES_LABELS = {'norm': 'Обычный', 'norm_over': 'Обычный (Перераб)', 'spec': 'Копка/Стрижка', 'spec_over': 'Копка/Стрижка (Перераб)'}
EMPLOYEE_ROLES = {'worker': 'Рабочий', 'brigadier': 'Бригадир', 'assistant': 'Помощник', 'manager': 'Менеджер', 'mechanic': 'Механик'}

# --- ФУНКЦИЯ ВРЕМЕНИ (MSK UTC+3) ---
def msk_now():
    return datetime.utcnow() + timedelta(hours=3)

def msk_today():
    return msk_now().date()


def parse_iso_date(value):
    """YYYY-MM-DD (или date/datetime) → date. Postgres не сравнивает date >= varchar."""
    if value is None or value == '':
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.strptime(str(value).strip()[:10], '%Y-%m-%d').date()
    except (TypeError, ValueError):
        return None

def timelog_date_str(d):
    """YYYY-MM-DD для даты из TimeLog (защита от разных типов SQLite)."""
    return d.strftime('%Y-%m-%d') if hasattr(d, 'strftime') else str(d)

def timesheet_worker_sets_by_date(start_date, end_date):
    """Уникальные employee_id по дням, где сумма часов (все ставки) > 1."""
    from app.models import TimeLog
    tl = db.session.query(
        TimeLog.date,
        TimeLog.employee_id,
        (TimeLog.hours_norm + TimeLog.hours_norm_over + TimeLog.hours_spec + TimeLog.hours_spec_over).label('hours'),
    ).filter(TimeLog.date >= start_date, TimeLog.date <= end_date).all()
    worked = {}
    for row in tl:
        if row.hours and row.hours > 1:
            worked.setdefault(timelog_date_str(row.date), set()).add(row.employee_id)
    return worked

def timesheet_digging_stats_by_date(start_date, end_date):
    """Статистика табеля только по часам копки (hours_spec + hours_spec_over).

    Возвращает dict date_str -> {'diggers': set(employee_id), 'dig_hours': float}.
    В diggers попадают сотрудники с часами копки > 0 (частичный день тоже считается).
    """
    from app.models import TimeLog
    tl = db.session.query(
        TimeLog.date,
        TimeLog.employee_id,
        (TimeLog.hours_spec + TimeLog.hours_spec_over).label('dig_hours'),
    ).filter(TimeLog.date >= start_date, TimeLog.date <= end_date).all()
    stats = {}
    for row in tl:
        dig_h = float(row.dig_hours or 0)
        if dig_h <= 0:
            continue
        key = timelog_date_str(row.date)
        bucket = stats.setdefault(key, {'diggers': set(), 'dig_hours': 0.0})
        bucket['diggers'].add(row.employee_id)
        bucket['dig_hours'] += dig_h
    return stats

def timesheet_workers_count_by_date(start_date, end_date):
    sets = timesheet_worker_sets_by_date(start_date, end_date)
    return {d: len(s) for d, s in sets.items()}

def timesheet_workers_count_on_date(d):
    return timesheet_workers_count_by_date(d, d).get(timelog_date_str(d), 0)

# --- ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ ---
def log_action(text):
    """Записывает действие текущего пользователя в лог."""
    try:
        if current_user.is_authenticated:
            log = ActionLog(user_id=current_user.id, action=text, date=msk_now())
            db.session.add(log)
            db.session.commit()
    except Exception as e:
        print(f"Log error: {e}")

def get_or_create_stock(plant_id, size_id, field_id, year):
    """Ищет запись остатка, если нет - создает нулевую.

    int(None) раньше давал TypeError на отгрузке позиций без поля/года.
    """
    try:
        plant_id = int(plant_id)
        size_id = int(size_id)
        field_id = int(field_id)
        year = int(year)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f'get_or_create_stock: bad ids plant={plant_id!r} size={size_id!r} '
            f'field={field_id!r} year={year!r}'
        ) from exc
    stock = StockBalance.query.filter_by(plant_id=plant_id, size_id=size_id, field_id=field_id, year=year).first()
    if not stock:
        stock = StockBalance(plant_id=plant_id, size_id=size_id, field_id=field_id, year=year, quantity=0, price=0, purchase_price=0)
        db.session.add(stock)
        db.session.flush()
        try:
            from app.stock import plant_size_sale_price, _apply_inherited_price
            inherited = plant_size_sale_price(plant_id, size_id)
            if inherited:
                _apply_inherited_price(stock, inherited, source='inherit')
        except Exception:
            pass
    return stock

def natural_key(obj):
    """Для сортировки (C1, C2, C10...)"""
    text = obj.name if hasattr(obj, 'name') else str(obj)
    if isinstance(obj, BudgetItem): text = obj.code
    return [int(s) if s.isdigit() else s.lower() for s in re.split('([0-9]+)', text)]


def size_natural_key(obj):
    """Сортировка размеров растений по возрастанию чисел в названии.

    60-80 → 80-100 → 80-100 / 100-120 → 100-120 → 120-140
    (лексикографически «100-120» ошибочно шло раньше «60-80»).
    Числа и текст сравнимы безопасно (без TypeError int vs str).
    """
    text = obj.name if hasattr(obj, 'name') else str(obj or '')
    parts = []
    for s in re.split(r'([0-9]+)', text):
        if not s:
            continue
        if s.isdigit():
            parts.append((0, int(s)))
        else:
            parts.append((1, s.lower()))
    return parts or [(1, '')]

def field_skips_stock_check(field_id):
    """Поле «Не распределено» и аналоги — услуги/внескладовые позиции, без остатка."""
    if field_id is None or field_id == '':
        return True
    try:
        fid = int(field_id)
    except (TypeError, ValueError):
        return True
    fld = Field.query.get(fid)
    if not fld:
        return False
    name = (fld.name or '').strip().lower().replace('ё', 'е')
    if not name:
        return False
    if name in ('не распределено', 'нераспределено'):
        return True
    return 'не распредел' in name


def check_stock_availability(plant_id, size_id, field_id, year, quantity_needed, exclude_item_id=None):
    """Проверяет, хватает ли свободного остатка (с учётом резервов).

    Для размеров-саженцев дефицит разрешён всегда (рост быстрый, минус чинят
    в заказе через предложение других промеров).
    """
    from app.stock_helpers import compute_free
    from app.models import Size
    from app.seedlings import allows_order_deficit

    plant_id = int(plant_id)
    size_id = int(size_id)
    field_id = int(field_id)
    year = int(year)
    quantity_needed = int(quantity_needed)
    _fact, _reserved, free_qty = compute_free(
        plant_id, size_id, field_id, year, exclude_item_id=exclude_item_id
    )
    size = Size.query.get(size_id)
    if size and allows_order_deficit(size.name):
        return True, free_qty
    if free_qty < quantity_needed:
        return False, free_qty
    return True, free_qty


def check_order_line_stock(
    plant_id,
    size_id,
    field_id,
    year,
    quantity,
    *,
    exclude_item_id=None,
    shipped_quantity=0,
):
    """Остаток для строки заказа при сохранении / правке.

    - В складской резерв идут только ещё не отгруженные штуки (quantity − shipped).
    - exclude_item_id снимает текущую строку из резерва на время проверки,
      иначе «свободно 15» при плане 102 ломает сохранение тех же 102.
    - Поле «Не распределено» / без поля — без складской проверки (услуги).
    """
    if field_id is None or field_id == '' or year is None or year == '':
        return True, None
    if field_skips_stock_check(field_id):
        return True, None

    shipped = max(0, int(shipped_quantity or 0))
    qty = max(0, int(quantity or 0))
    needed = max(0, qty - shipped)
    if needed <= 0:
        return True, None

    return check_stock_availability(
        plant_id,
        size_id,
        field_id,
        year,
        needed,
        exclude_item_id=exclude_item_id,
    )

def get_actual_price(plant_id, size_id, field_id, check_year=None):
    """Получает цену товара из истории или текущих остатков."""
    curr_year = check_year if check_year else msk_now().year
    hist = PriceHistory.query.filter_by(
        plant_id=plant_id, size_id=size_id, field_id=field_id, year=curr_year,
    ).first()
    if hist and hist.price and float(hist.price) > 0:
        return hist.price
    hist = PriceHistory.query.filter_by(
        plant_id=plant_id, size_id=size_id, field_id=field_id,
    ).order_by(PriceHistory.year.desc()).first()
    if hist and hist.price and float(hist.price) > 0:
        return hist.price
    hist = PriceHistory.query.filter_by(
        plant_id=plant_id, size_id=size_id, year=curr_year,
    ).first()
    if hist and hist.price and float(hist.price) > 0:
        return hist.price
    sb = StockBalance.query.filter_by(
        plant_id=plant_id, size_id=size_id, field_id=field_id, year=curr_year,
    ).first()
    if sb and sb.price:
        return sb.price
    sb = StockBalance.query.filter_by(
        plant_id=plant_id, size_id=size_id, field_id=field_id,
    ).order_by(StockBalance.year.desc()).first()
    if sb and sb.price:
        return sb.price
    hist = (
        PriceHistory.query.filter_by(plant_id=plant_id, size_id=size_id)
        .filter(PriceHistory.price > 0)
        .order_by(PriceHistory.year.desc())
        .first()
    )
    if hist:
        return hist.price
    sb = (
        StockBalance.query.filter_by(plant_id=plant_id, size_id=size_id)
        .filter(StockBalance.price > 0)
        .order_by(StockBalance.year.desc())
        .first()
    )
    return sb.price if sb else Decimal('0.00')

PDF_FONT_FILES = (
    ('DejaVuSans', 'DejaVuSans.ttf'),
    ('DejaVuSans-Bold', 'DejaVuSans-Bold.ttf'),
    ('DejaVuSans-Oblique', 'DejaVuSans-Oblique.ttf'),
)


def _pdf_static_dir():
    """Каталог static со шрифтами PDF.

    У витрины knyajestvo Flask root_path = shop_site/, а static_folder
    явно указывает на app/static. Ищем папку, где реально лежит DejaVuSans.ttf.
    """
    root = Path(current_app.root_path)
    candidates = []
    folder = (current_app.static_folder or '').strip()
    if folder:
        candidates.append(Path(folder))
    candidates.extend((
        root / 'static',
        root.parent / 'app' / 'static',
        root.parent / 'static',
    ))
    seen = set()
    fallback = None
    for path in candidates:
        try:
            resolved = path.resolve()
        except OSError:
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        if not resolved.is_dir():
            continue
        if fallback is None:
            fallback = resolved
        if (resolved / 'DejaVuSans.ttf').is_file():
            return resolved
    return fallback or (root / 'static')


def _iter_dejavu_font_paths(filename: str):
    """Пути к TTF: app/static и системные каталоги Linux (Amvera)."""
    yield _pdf_static_dir() / filename
    for base in (
        Path('/usr/share/fonts/truetype/dejavu'),
        Path('/usr/share/fonts/dejavu'),
        Path('/usr/local/share/fonts'),
    ):
        yield base / filename


def ensure_dejavu_fonts():
    """Регистрирует TTF в ReportLab — запасной путь для xhtml2pdf."""
    from reportlab.lib.fonts import addMapping
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont

    registered = set(pdfmetrics.getRegisteredFontNames())

    for name, filename in PDF_FONT_FILES:
        if name in registered:
            continue
        for path in _iter_dejavu_font_paths(filename):
            if path.is_file():
                pdfmetrics.registerFont(TTFont(name, str(path.resolve())))
                registered.add(name)
                break

    # Если Bold/Oblique не найдены — используем regular, чтобы PDF не падал.
    regular_path = next((p for p in _iter_dejavu_font_paths('DejaVuSans.ttf') if p.is_file()), None)
    if regular_path:
        regular = str(regular_path.resolve())
        for alias in ('DejaVuSans-Bold', 'DejaVuSans-Oblique'):
            if alias not in registered:
                pdfmetrics.registerFont(TTFont(alias, regular))
                registered.add(alias)

    if 'DejaVuSans' in registered:
        addMapping('DejaVuSans', 0, 0, 'DejaVuSans')
        addMapping('DejaVuSans', 1, 0, 'DejaVuSans-Bold')
        addMapping('DejaVuSans', 0, 1, 'DejaVuSans-Oblique')
        addMapping('DejaVuSans', 1, 1, 'DejaVuSans-Bold')


def resolve_upload_path_from_uri(uri: str):
    """Локальный файл из /uploads/... или https://host/uploads/... — без HTTP self-fetch."""
    if not uri or not has_app_context():
        return None
    raw = (uri or '').strip()
    path_part = raw
    if '://' in raw:
        path_part = unquote(urlparse(raw).path or '')
    path_part = path_part.replace('\\', '/')
    if path_part.startswith('/uploads/'):
        rel = path_part[len('/uploads/'):]
    elif path_part.startswith('uploads/'):
        rel = path_part[len('uploads/'):]
    else:
        return None
    rel = unquote(rel).lstrip('/')
    if not rel or '..' in rel.split('/'):
        return None
    upload_root = Path(current_app.config['UPLOAD_FOLDER'])
    candidate = (upload_root / rel).resolve()
    try:
        candidate.relative_to(upload_root.resolve())
    except ValueError:
        return None
    if candidate.is_file():
        return candidate
    return None


def pdf_resource_callback(uri, rel):
    """Разрешает url() в CSS (@font-face) и /uploads/ в локальные файлы."""
    if not has_app_context():
        return uri

    upload_path = resolve_upload_path_from_uri(uri)
    if upload_path is not None:
        return str(upload_path)

    static = _pdf_static_dir()
    bare = uri.split('?')[0].split('/')[-1]
    if bare in {f for _, f in PDF_FONT_FILES}:
        path = static / bare
        if path.is_file():
            return str(path.resolve())

    rel_uri = uri.replace('\\', '/').lstrip('/')
    if rel_uri.startswith('data-sidebar/'):
        candidates = [_pdf_static_dir() / rel_uri]
        if has_app_context():
            candidates.append(Path(current_app.config['UPLOAD_FOLDER']) / rel_uri)
        for path in candidates:
            if path.is_file():
                return str(path.resolve())

    sidebar = static / 'data-sidebar' / bare
    if sidebar.is_file():
        return str(sidebar.resolve())

    if uri.startswith('file:'):
        path = unquote(urlparse(uri).path)
        if os.name == 'nt' and path.startswith('/') and len(path) > 2 and path[2] == ':':
            path = path[1:]
        if os.path.isfile(path):
            return path

    # Не отдаём http(s) обратно в xhtml2pdf — на 1–2 воркерах self-fetch
    # промо-фото (по 3 МБ) подвешивает генерацию прайса почти бесконечно.
    if uri.startswith('http://') or uri.startswith('https://'):
        return None

    return uri


def build_pdf_bytes(html_content, *, page_bg=None, page_margin='1cm'):
    """Собирает PDF в bytes через xhtml2pdf.

    На Windows без системного Cairo reportlab тянет rlPyCairo и падает.
    Если установлен rl_renderPM — включаем PIL-бэкенд `_renderPM`.
    На Linux (Amvera) пакет не ставим: там обычно работает cairo/по умолчанию.
    """
    try:
        import sys
        if sys.platform.startswith('win'):
            import importlib.util
            if importlib.util.find_spec('rl_renderPM') or importlib.util.find_spec('_rl_renderPM'):
                from reportlab import rl_config
                if getattr(rl_config, 'renderPMBackend', None) != '_renderPM':
                    rl_config.renderPMBackend = '_renderPM'
    except Exception:
        pass

    from reportlab.lib.colors import HexColor
    from reportlab.platypus.frames import Frame
    from xhtml2pdf.context import pisaContext
    from xhtml2pdf.document import pisaStory
    from xhtml2pdf.files import cleanFiles
    from xhtml2pdf.util import getBox
    from xhtml2pdf.xhtml2pdf_reportlab import PmlBaseDoc, PmlPageTemplate

    link_cb = pdf_resource_callback if has_app_context() else None
    ctx = pisaContext()
    if has_app_context():
        ensure_dejavu_fonts()
        for font_name, _ in PDF_FONT_FILES:
            ctx.registerFont(font_name)
    if link_cb:
        ctx.pathCallback = link_cb

    ctx = pisaStory(
        io.BytesIO(html_content.encode('UTF-8')),
        link_callback=link_cb,
        encoding='UTF-8',
        context=ctx,
    )
    if ctx.err:
        cleanFiles()
        return None

    out = io.BytesIO()
    doc = PmlBaseDoc(
        out,
        pagesize=ctx.pageSize,
        author=ctx.meta.get('author', '').strip(),
        subject=ctx.meta.get('subject', '').strip(),
        keywords=[x.strip() for x in ctx.meta.get('keywords', '').strip().split(',') if x],
        title=ctx.meta.get('title', '').strip(),
        showBoundary=0,
        allowSplitting=1,
    )

    margin_box = page_margin if page_margin != '0' else '0 0 0 0'

    if 'body' in ctx.templateList:
        body = ctx.templateList['body']
        del ctx.templateList['body']
    else:
        x, y, w, h = getBox(margin_box, ctx.pageSize)
        body = PmlPageTemplate(
            id='body',
            frames=[
                Frame(
                    x, y, w, h, id='body',
                    leftPadding=0, rightPadding=0, bottomPadding=0, topPadding=0,
                )
            ],
            pagesize=ctx.pageSize,
        )

    if page_bg:
        fill = HexColor(page_bg)
        prev_before = getattr(body, 'beforeDrawPage', None)

        def _paint_page_bg(canvas, doc):
            canvas.saveState()
            canvas.setFillColor(fill)
            pw, ph = doc.pagesize
            canvas.rect(0, 0, pw, ph, fill=1, stroke=0)
            canvas.restoreState()
            if prev_before:
                prev_before(canvas, doc)

        body.beforeDrawPage = _paint_page_bg

    doc.addPageTemplates([body, *list(ctx.templateList.values())])
    if ctx.multiBuild:
        doc.multiBuild(ctx.story)
    else:
        doc.build(ctx.story)

    cleanFiles()
    return out.getvalue()


def merge_pdf_bytes(chunks):
    """Склеивает несколько PDF без пустых страниц между частями."""
    from pypdf import PdfReader, PdfWriter

    writer = PdfWriter()
    for chunk in chunks:
        if not chunk:
            continue
        reader = PdfReader(io.BytesIO(chunk))
        for page in reader.pages:
            writer.add_page(page)
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()


def stamp_pdf_page_numbers(data: bytes) -> bytes:
    """Накладывает «1 / N» внизу каждой страницы. Без кириллицы — шрифт Helvetica."""
    if not data:
        return data
    try:
        from pypdf import PdfReader, PdfWriter
        from reportlab.pdfgen import canvas as rl_canvas
    except ImportError:
        return data
    reader = PdfReader(io.BytesIO(data))
    n = len(reader.pages)
    if n == 0:
        return data
    writer = PdfWriter()
    for i, page in enumerate(reader.pages, start=1):
        box = page.mediabox
        width, height = float(box.width), float(box.height)
        overlay_buf = io.BytesIO()
        canvas = rl_canvas.Canvas(overlay_buf, pagesize=(width, height))
        canvas.setFillColorRGB(0.33, 0.33, 0.33)
        canvas.setFont('Helvetica', 8)
        canvas.drawCentredString(width / 2.0, 14, f'{i} / {n}')
        canvas.save()
        overlay_buf.seek(0)
        page.merge_page(PdfReader(overlay_buf).pages[0])
        writer.add_page(page)
    out = io.BytesIO()
    writer.write(out)
    return out.getvalue()


def create_pdf_response(
    html_content, filename, *, page_bg=None, page_margin='1cm', pdf_parts=None,
    page_number_part_indexes=None, number_pages=False, cache_seconds=None,
    pdf_bytes=None,
):
    """PDF через xhtml2pdf. pdf_parts — список HTML-фрагментов для склейки в один файл.

    number_pages — нумерация всего файла. page_number_part_indexes — только
    указанные части (0-based), каждая со своей нумерацией 1/N.
    pdf_bytes — готовые байты (кэш), без повторной сборки.
    cache_seconds — Cache-Control max-age для публичных выгрузок.
    """
    if pdf_bytes is not None:
        data = pdf_bytes
    else:
        parts = pdf_parts if pdf_parts else [html_content]
        stamp_idx = set(page_number_part_indexes or ())
        blobs = []
        for idx, part in enumerate(parts):
            blob = build_pdf_bytes(part, page_bg=page_bg, page_margin=page_margin)
            if not blob:
                return 'Error generating PDF'
            if number_pages or idx in stamp_idx:
                blob = stamp_pdf_page_numbers(blob)
            blobs.append(blob)

        data = merge_pdf_bytes(blobs) if len(blobs) > 1 else blobs[0]
    response = make_response(data)
    response.headers['Content-Type'] = 'application/pdf'
    # ASCII fallback нужен браузерам/Яндексу: кириллица в filename= превращается в «_ _ _».
    # Русское имя отдаём только в filename* (RFC 5987).
    ascii_fallback = filename
    m = re.search(r'(\d{2}\.\d{2}\.\d{4})', filename or '')
    date_part = m.group(1) if m else msk_now().strftime('%d.%m.%Y')
    if 'Прайс' in (filename or '') or 'прайс' in (filename or '').lower():
        ascii_fallback = f'Price_Knyazhestvo_ot_{date_part}.pdf'
    else:
        ascii_fallback = re.sub(r'[^A-Za-z0-9._-]+', '_', filename or 'download.pdf').strip('_')
        if not ascii_fallback.lower().endswith('.pdf'):
            ascii_fallback += '.pdf'
    quoted_name = quote(filename)
    response.headers['Content-Disposition'] = (
        f'attachment; filename="{ascii_fallback}"; '
        f"filename*=UTF-8''{quoted_name}"
    )
    if cache_seconds and int(cache_seconds) > 0:
        response.headers['Cache-Control'] = f'public, max-age={int(cache_seconds)}'
    else:
        response.headers['Cache-Control'] = 'no-cache, no-store, must-revalidate'
    return response

def apply_excel_styles(ws):
    header_fill = PatternFill(start_color="E0F2F1", end_color="E0F2F1", fill_type="solid")
    header_font = Font(bold=True, color="004D40")
    thin_border = Border(left=Side(style='thin'), right=Side(style='thin'), top=Side(style='thin'), bottom=Side(style='thin'))
    for cell in ws[1]:
        cell.fill = header_fill; cell.font = header_font; cell.alignment = Alignment(horizontal="center"); cell.border = thin_border
    for col in ws.columns:
        max_length = 0; column = col[0].column_letter
        for cell in col:
            cell.border = thin_border
            try:
                if len(str(cell.value)) > max_length: max_length = len(str(cell.value))
            except Exception: pass
        ws.column_dimensions[column].width = max_length + 2

# --- ФУНКЦИИ ФОРМАТИРОВАНИЯ ---
def format_money(value):
    if value is None: return ""
    try: return "{:,.2f} ₽".format(float(value)).replace(',', ' ')
    except (ValueError, TypeError): return str(value)

def format_money_int(value):
    if value is None: return ""
    try: return "{:,.0f} ₽".format(float(value)).replace(',', ' ')
    except (ValueError, TypeError): return str(value)

def dateru(value):
    if value is None: return ""
    if isinstance(value, str): return value 
    return value.strftime('%d.%m.%Y')

# --- EXCEL IMPORT MAP HELPERS ---
def get_plant_map():
    return {p.name.strip().lower(): p.id for p in Plant.query.all()}

def get_size_map():
    return {s.name.strip().lower(): s.id for s in Size.query.all()}

def get_field_map():
    return {f.name.strip().lower(): f.id for f in Field.query.all()}

def get_client_map():
    return {c.name.strip().lower(): c.id for c in Client.query.all()}

def get_supplier_map():
    return {s.name.strip().lower(): s.id for s in Supplier.query.all()}