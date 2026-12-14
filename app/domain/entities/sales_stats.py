"""Статистика продажів, зібрана з кількох шард за схемою map-reduce (доповнення до етапу 14).

Колекція sales шардована за {medicine_id, sold_at}, тому продажі кожного дня розкидані
по всіх шардах, і будь-який підсумок за датами потребує даних з усіх шард.

map:      кожна шарда рахує часткові підсумки (кількість продажів, упаковок, виручку,
          мінімальну і максимальну ціну) лише за своїми документами (SalesPartial);
reduce:   часткові підсумки однакових груп складаються;
finalize: середній чек і середня ціна упаковки - лише після зведення.

Для групування за днями map групує ще й за терапевтичним класом: так після reduce
можна визначити, який клас дав найбільшу виручку в кожен день.
"""
from __future__ import annotations

from dataclasses import dataclass, field

SALES_GROUPS = ("day", "therapeutic_class", "manufacturer")
SALES_TIMEZONE = "UTC"   # дні рахуються за UTC; продажі 8:00-21:00 за Києвом лежать у межах однієї доби UTC


@dataclass(frozen=True)
class SalesPartial:
    """Частковий підсумок однієї групи на одній шарді (результат map)."""
    key: str                     # день "2026-12-01", клас або виробник
    orders: int                  # кількість продажів (чеків)
    units: int                   # продано упаковок
    revenue: float               # виручка, грн
    price_min: float             # найменша ціна упаковки
    price_max: float             # найбільша ціна упаковки
    sub_key: str | None = None   # для днів: терапевтичний клас


@dataclass
class SalesShardPartial:
    """Результат map на одній шарді."""
    shard: str
    groups: list[SalesPartial] = field(default_factory=list)
    elapsed_ms: float = 0.0
    targeted: list[str] = field(default_factory=list)

    @property
    def orders(self) -> int:
        return sum(g.orders for g in self.groups)


@dataclass(frozen=True)
class SalesStats:
    """Підсумковий рядок після reduce і finalize."""
    key: str
    orders: int
    units: int
    revenue: float
    avg_check: float             # виручка / кількість продажів
    avg_unit_price: float        # виручка / кількість упаковок
    min_price: float
    max_price: float
    top_class: str | None = None          # лише для днів: клас з найбільшою виручкою
    top_class_revenue: float = 0.0
    shards: tuple[str, ...] = ()


@dataclass
class SalesNativeAggregation:
    """Той самий запит одним aggregate через mongos."""
    groups: list[SalesStats] = field(default_factory=list)
    elapsed_ms: float = 0.0
    shards: list[str] = field(default_factory=list)
    merger: str | None = None
    shards_part: list[str] = field(default_factory=list)
    merger_part: list[str] = field(default_factory=list)
