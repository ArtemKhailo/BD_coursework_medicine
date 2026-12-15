"""Налаштування читання і запису MongoDB з config.yaml (реплікація, бонусний етап).

read_preference      - звідки читає застосунок за замовчуванням (primary: завжди свіжі дані);
analytics_read_preference - звідки читає аналітика по шардах і продажах (secondaryPreferred:
                       важкі агрегації йдуть на SECONDARY-вузли і не навантажують PRIMARY,
                       ціна - відставання на частки секунди, для статистики прийнятно);
write_concern        - majority: запис підтверджується, коли його має більшість вузлів
                       replica set (не загубиться при перемиканні primary); 1 - лише primary
                       (швидше, але при збої primary останні записи можуть бути відкочені).
"""
from __future__ import annotations

from pymongo import ReadPreference
from pymongo.read_preferences import _ServerMode

READ_PREFERENCES: dict[str, _ServerMode] = {
    "primary": ReadPreference.PRIMARY,
    "primaryPreferred": ReadPreference.PRIMARY_PREFERRED,
    "secondary": ReadPreference.SECONDARY,
    "secondaryPreferred": ReadPreference.SECONDARY_PREFERRED,
    "nearest": ReadPreference.NEAREST,
}


def read_preference(name: str) -> _ServerMode:
    try:
        return READ_PREFERENCES[name]
    except KeyError:
        raise ValueError(f"mongo read preference: очікується одне з {sorted(READ_PREFERENCES)}, "
                         f"отримано {name!r}") from None


def write_concern_value(value: str) -> int | str:
    """'majority' або число вузлів ('1')."""
    value = str(value).strip()
    return int(value) if value.isdigit() else value
