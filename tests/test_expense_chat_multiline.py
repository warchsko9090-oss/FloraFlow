# -*- coding: utf-8 -*-
from decimal import Decimal

from app.expense_chat import (
    parse_expense_lines,
    parse_expense_text,
    sibling_tg_message_id,
)


def test_parse_multiline_two_payroll_and_shared_cash():
    text = "20000р зп Бэхруз\n15000р зп Алексей\nНал"
    lines = parse_expense_lines(text)
    assert len(lines) == 2
    assert lines[0]["amount"] == Decimal("20000")
    assert lines[0]["description"] == "зп Бэхруз"
    assert lines[0]["payment_type"] == "cash"
    assert lines[1]["amount"] == Decimal("15000")
    assert lines[1]["description"] == "зп Алексей"
    assert lines[1]["payment_type"] == "cash"


def test_parse_expense_text_returns_first_line_only():
    text = "20000р зп Бэхруз\n15000р зп Алексей\nНал"
    one = parse_expense_text(text)
    assert one is not None
    assert one["amount"] == Decimal("20000")
    assert one["payment_type"] == "cash"  # Нал from last line


def test_sibling_tg_message_id_stable():
    assert sibling_tg_message_id(14557, 1) == -(14557 * 100 + 1)
    assert sibling_tg_message_id(14557, 2) == -(14557 * 100 + 2)
