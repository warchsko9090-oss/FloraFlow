"""Личный inbox идей админа в Telegram (тот же бот ERP).

Голос/текст в личку → короткая выжимка → копилка до flush.
/flush или кнопка «Собрать в промпт» — выгрузить всё с прошлого flush.
"""
from __future__ import annotations

import os
import re
import uuid

from flask import current_app

from app.models import TgIdeaDigest, User, db
from app.utils import msk_now

_CMD_FLUSH = re.compile(r'(?i)^/(flush|dump|ideas_flush|собрать)(@\w+)?\s*$')
_CMD_PENDING = re.compile(r'(?i)^/(pending|ideas|ideas_pending|очередь)(@\w+)?\s*$')
_CMD_CLEAR = re.compile(r'(?i)^/(ideas_clear|clear_ideas|очистить_идеи)(@\w+)?\s*$')
_CMD_HELP = re.compile(r'(?i)^/(idea|ideas_help|идеи)(@\w+)?(\s+.*)?$')
_CMD_UNDO = re.compile(r'(?i)^/(undo_idea|ideas_undo|отмена_идеи)(@\w+)?\s*$')


def _env_admin_ids() -> set[str]:
    raw = (os.environ.get('TG_IDEA_ADMIN_IDS') or '').strip()
    ids = {p.strip() for p in re.split(r'[,;\s]+', raw) if p.strip()}
    # Личный TG_CHAT_ID часто = id админа
    personal = (os.environ.get('TG_CHAT_ID') or '').strip()
    if personal and not personal.startswith('-'):
        ids.add(personal)
    return ids


def is_idea_admin(tg_user_id) -> bool:
    if tg_user_id is None:
        return False
    tid = str(tg_user_id)
    if tid in _env_admin_ids():
        return True
    try:
        user = User.query.filter_by(telegram_id=int(tid)).first()
    except Exception:
        user = None
    if user and (user.role or '') in ('admin', 'executive'):
        return True
    return False


def _keyboard(pending_count: int = 0):
    label = 'Собрать в промпт'
    if pending_count > 0:
        label = f'Собрать в промпт ({pending_count})'
    return {
        'inline_keyboard': [[
            {'text': label, 'callback_data': 'idea:flush'},
            {'text': 'Очередь', 'callback_data': 'idea:pending'},
        ], [
            {'text': 'Отменить последнюю', 'callback_data': 'idea:undo'},
            {'text': 'Очистить очередь', 'callback_data': 'idea:clear'},
        ]],
    }


def _pending_q(admin_tg_id: str):
    return (
        TgIdeaDigest.query
        .filter_by(admin_tg_id=str(admin_tg_id), flushed_at=None)
        .order_by(TgIdeaDigest.id.asc())
    )


def _pending_count(admin_tg_id: str) -> int:
    return _pending_q(admin_tg_id).count()


def _plain(text: str) -> str:
    """Убираем символы, из‑за которых Telegram HTML-режим ломает сообщение."""
    return (text or '').replace('<', '‹').replace('>', '›')


def _reply(chat_id, text, *, with_keyboard: bool = True, admin_tg_id: str | None = None):
    from app.telegram import send_chat_message
    markup = None
    if with_keyboard:
        markup = _keyboard(_pending_count(admin_tg_id or chat_id))
    ok, err = send_chat_message(chat_id, _plain(text), reply_markup=markup)
    if not ok:
        try:
            current_app.logger.warning('tg_idea_inbox reply failed: %s', err)
        except Exception:
            pass
    return ok


def _summarize_idea(raw: str) -> str:
    raw = (raw or '').strip()
    if not raw:
        return ''
    system = (
        'Ты секретарь руководителя питомника. Сжимаешь голосовую/текстовую заметку '
        'в 2–5 коротких пунктов для последующей вставки в промпт. Без воды, без приветствий.'
    )
    prompt = (
        'Сделай краткую выжимку идеи/правки на русском пунктами «•».\n'
        'Сохрани суть, имена, цифры, сроки. До ~500 символов.\n\n'
        f'Заметка:\n{raw[:4000]}'
    )
    try:
        if (os.environ.get('GEMINI_API_KEY') or '').strip():
            from app.gemini_util import gemini_generate_text
            text = (gemini_generate_text(
                prompt=prompt,
                system=system,
                temperature=0.2,
                max_output_tokens=500,
                timeout_sec=40,
            ) or '').strip()
            if len(text) >= 10:
                return text[:2000]
    except Exception:
        try:
            current_app.logger.exception('tg_idea_inbox gemini digest failed')
        except Exception:
            pass
    try:
        key = (os.environ.get('GROQ_API_KEY') or '').strip()
        if key:
            from groq import Groq
            from app.groq_util import groq_model_chat
            client = Groq(api_key=key)
            resp = client.chat.completions.create(
                model=groq_model_chat(),
                messages=[
                    {'role': 'system', 'content': system},
                    {'role': 'user', 'content': prompt},
                ],
                temperature=0.2,
                max_tokens=400,
            )
            text = (resp.choices[0].message.content or '').strip()
            if len(text) >= 10:
                return text[:2000]
    except Exception:
        try:
            current_app.logger.exception('tg_idea_inbox groq digest failed')
        except Exception:
            pass
    # fallback: обрезанный оригинал
    lines = [ln.strip() for ln in raw.splitlines() if ln.strip()]
    if not lines:
        return raw[:500]
    return '• ' + '\n• '.join(lines[:6])[:2000]


def _extract_raw(msg: dict) -> tuple[str, str]:
    """Возвращает (raw_text, kind)."""
    text = (msg.get('text') or msg.get('caption') or '').strip()
    kind = 'text'
    if msg.get('voice'):
        kind = 'voice'
    elif msg.get('video_note'):
        kind = 'video_note'
    elif msg.get('audio'):
        kind = 'voice'
    elif msg.get('video'):
        kind = 'video'
    if msg.get('voice') or msg.get('audio') or msg.get('video') or msg.get('video_note'):
        try:
            from app.telegram import message_text_with_voice
            text = message_text_with_voice(msg, text) or text
        except Exception:
            try:
                current_app.logger.exception('tg_idea_inbox STT failed')
            except Exception:
                pass
    # убрать технические теги расшифровки из «сырья» для читаемости
    cleaned = re.sub(r'^\[(голос|видео|кружок)\]\s*', '', text or '', flags=re.I).strip()
    return cleaned or text or '', kind


def _help_text() -> str:
    return (
        'Inbox идей (личка с ботом)\n\n'
        '• Пришлите голос или текст с идеей/правкой — сделаю короткую выжимку и положу в очередь.\n'
        '• /flush или кнопка «Собрать в промпт» — выгрузить всё накопленное с прошлого сбора.\n'
        '• /pending — сколько в очереди\n'
        '• /undo_idea — убрать последнюю\n'
        '• /ideas_clear — очистить очередь без выгрузки\n\n'
        'Период = от прошлого flush до следующего.'
    )


def _architecture_block() -> str:
    """Короткий контекст инфраструктуры для coding-агентов в flush-промпте."""
    return (
        'Архитектура FloraFlow (для агента):\n'
        '• Home server LAN 192.168.1.126 (Windows): ERP waitress 127.0.0.1:5000, '
        'Shop 127.0.0.1:5001; наружу только через Caddy :80/:443 (:8443 запас).\n'
        '• ERP: erp.floraflow.netcraze.link -> Caddy -> :5000. '
        'Shop: knyajestvo.ru -> Caddy -> :5001.\n'
        '• Деплой с рабочего ПК: SMB \\\\192.168.1.126\\FloraFlow (и FloraFlow-Shop); '
        'рестарт задач FloraFlow-ERP / FloraFlow-Shop. Секреты в %USERPROFILE%\\.floraflow\\, не в git.\n'
        '• Failover: Amvera door/watch -> дом при падении; на сервере не включать Happ/full-tunnel '
        '(ломает «чистый» интернет/WAN).\n'
        '• Telegram: long-polling на домашнем ERP; при необходимости SOCKS только через уже '
        'настроенный LAN-relay на рабочий ПК (не поднимать VPN на сервере).\n'
        '• Ниже — выжимки идей с прошлого /flush; правь код с этим контекстом.\n'
    )


def flush_ideas(admin_tg_id: str, chat_id: str) -> tuple[bool, str]:
    rows = _pending_q(admin_tg_id).all()
    if not rows:
        return True, 'Очередь пуста — нечего собирать.'
    batch = uuid.uuid4().hex[:16]
    now = msk_now()
    blocks = []
    for i, row in enumerate(rows, 1):
        when = row.created_at.strftime('%d.%m %H:%M') if row.created_at else '?'
        blocks.append(f'{i}. [{when}]\n{row.digest_text}')
        row.flushed_at = now
        row.flush_batch_id = batch
    db.session.commit()
    header = (
        f'Идеи для промпта ({len(rows)} шт.)\n'
        f'Период: с прошлого сбора → {now.strftime("%d.%m.%Y %H:%M")}\n'
        f'— — —\n'
        f'{_architecture_block()}'
        f'— — —\n'
    )
    body = header + '\n\n'.join(blocks)
    # Telegram limit ~4096; режем на части
    from app.telegram import send_chat_message
    chunks = []
    cur = ''
    for part in body.split('\n\n'):
        if len(cur) + len(part) + 2 > 3500:
            if cur:
                chunks.append(cur)
            cur = part
        else:
            cur = f'{cur}\n\n{part}' if cur else part
    if cur:
        chunks.append(cur)
    ok_any = False
    for idx, chunk in enumerate(chunks):
        prefix = f'(часть {idx + 1}/{len(chunks)})\n' if len(chunks) > 1 else ''
        markup = _keyboard(0) if idx == len(chunks) - 1 else None
        ok, _ = send_chat_message(chat_id, _plain(prefix + chunk), reply_markup=markup)
        ok_any = ok_any or ok
    return ok_any, f'Выгружено: {len(rows)}'


def undo_last(admin_tg_id: str) -> str:
    row = (
        _pending_q(admin_tg_id)
        .order_by(TgIdeaDigest.id.desc())
        .first()
    )
    if not row:
        return 'Нечего отменять.'
    preview = (row.digest_text or '')[:80]
    db.session.delete(row)
    db.session.commit()
    return f'Убрал последнюю выжимку: {preview}'


def clear_pending(admin_tg_id: str) -> str:
    n = _pending_q(admin_tg_id).delete(synchronize_session=False)
    db.session.commit()
    return f'Очистил очередь: {n}'


def handle_callback(cb: dict) -> bool:
    """True если callback наш (idea:...)."""
    data = str(cb.get('data') or '')
    if not data.startswith('idea:'):
        return False
    from app.telegram import answer_callback_query
    cb_id = cb.get('id')
    sender = cb.get('from') or {}
    tg_id = sender.get('id')
    msg = cb.get('message') or {}
    chat = msg.get('chat') or {}
    chat_id = chat.get('id')
    if not is_idea_admin(tg_id):
        answer_callback_query(cb_id, text='Нет доступа')
        return True
    action = data.split(':', 1)[-1]
    admin_tg_id = str(tg_id)
    if action == 'flush':
        ok, info = flush_ideas(admin_tg_id, str(chat_id))
        answer_callback_query(cb_id, text=info[:180])
        if info.startswith('Очередь пуста'):
            _reply(chat_id, info, admin_tg_id=admin_tg_id)
        return True
    if action == 'pending':
        n = _pending_count(admin_tg_id)
        answer_callback_query(cb_id, text=f'В очереди: {n}')
        _reply(chat_id, _pending_preview(admin_tg_id), admin_tg_id=admin_tg_id)
        return True
    if action == 'undo':
        msg_text = undo_last(admin_tg_id)
        answer_callback_query(cb_id, text='Ок')
        _reply(chat_id, msg_text, admin_tg_id=admin_tg_id)
        return True
    if action == 'clear':
        msg_text = clear_pending(admin_tg_id)
        answer_callback_query(cb_id, text='Очищено')
        _reply(chat_id, msg_text, admin_tg_id=admin_tg_id)
        return True
    answer_callback_query(cb_id)
    return True


def _pending_preview(admin_tg_id: str) -> str:
    rows = _pending_q(admin_tg_id).all()
    if not rows:
        return 'Очередь пуста.'
    lines = [f'В очереди: {len(rows)} (с прошлого flush)\n']
    for i, row in enumerate(rows[-8:], 1):
        when = row.created_at.strftime('%d.%m %H:%M') if row.created_at else '?'
        one = (row.digest_text or '').replace('\n', ' ')[:120]
        lines.append(f'{i}. [{when}] {one}')
    if len(rows) > 8:
        lines.append(f'… и ещё {len(rows) - 8}')
    return '\n'.join(lines)


def handle_private_message(msg: dict) -> bool:
    """True — апдейт обработан inbox'ом (не отдавать AI/счетам повторно)."""
    chat = msg.get('chat') or {}
    if chat.get('type') != 'private':
        return False
    sender = msg.get('from') or {}
    tg_id = sender.get('id')
    if not is_idea_admin(tg_id):
        return False

    chat_id = chat.get('id')
    admin_tg_id = str(tg_id)
    text = (msg.get('text') or '').strip()

    if _CMD_HELP.match(text) or text in ('идеи', 'Идеи'):
        _reply(chat_id, _help_text(), admin_tg_id=admin_tg_id)
        return True
    if _CMD_FLUSH.match(text):
        _, info = flush_ideas(admin_tg_id, str(chat_id))
        if info.startswith('Очередь пуста'):
            _reply(chat_id, info, admin_tg_id=admin_tg_id)
        return True
    if _CMD_PENDING.match(text):
        _reply(chat_id, _pending_preview(admin_tg_id), admin_tg_id=admin_tg_id)
        return True
    if _CMD_CLEAR.match(text):
        _reply(chat_id, clear_pending(admin_tg_id), admin_tg_id=admin_tg_id)
        return True
    if _CMD_UNDO.match(text):
        _reply(chat_id, undo_last(admin_tg_id), admin_tg_id=admin_tg_id)
        return True

    # Команды не наши — не перехватываем (пусть /start и счета живут в tg_pay)
    if text.startswith('/'):
        return False

    has_media = bool(
        msg.get('voice') or msg.get('audio') or msg.get('video')
        or msg.get('video_note') or msg.get('text') or msg.get('caption')
    )
    if not has_media:
        return False

    # Документы/фото-чеки — не трогаем (tg_pay уже мог обработать раньше)
    if msg.get('document') or msg.get('photo'):
        return False

    raw, kind = _extract_raw(msg)
    if not raw or raw in ('[аудио]', '[видео]', '[голос]', '[кружок]'):
        _reply(
            chat_id,
            'Не разобрал речь. Пришлите ещё раз или текстом.',
            admin_tg_id=admin_tg_id,
        )
        return True

    digest = _summarize_idea(raw)
    row = TgIdeaDigest(
        admin_tg_id=admin_tg_id,
        chat_id=str(chat_id),
        source_message_id=int(msg.get('message_id') or 0) or None,
        kind=kind,
        raw_text=raw[:8000],
        digest_text=digest,
        created_at=msk_now(),
    )
    db.session.add(row)
    db.session.commit()
    n = _pending_count(admin_tg_id)
    _reply(
        chat_id,
        f'В очередь ({n}):\n{digest}',
        admin_tg_id=admin_tg_id,
    )
    return True
