"""Reduce і finalize для статистики продажів, зібраної з кількох шард."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

from app.domain.entities.sales_stats import SalesPartial, SalesShardPartial, SalesStats


@dataclass
class _Acc:
    orders: int = 0
    units: int = 0
    revenue: float = 0.0
    price_min: float = float("inf")
    price_max: float = float("-inf")
    shards: set[str] = field(default_factory=set)

    def add(self, part: SalesPartial, shard: str) -> None:
        if part.orders == 0:
            return
        self.orders += part.orders
        self.units += part.units
        self.revenue += part.revenue
        self.price_min = min(self.price_min, part.price_min)
        self.price_max = max(self.price_max, part.price_max)
        self.shards.add(shard)


class SalesReducer:
    def reduce(self, partials: list[SalesShardPartial], group_by: str) -> list[SalesStats]:
        """Зводить часткові підсумки всіх шард.

        Дні впорядковано хронологічно, класи й виробників - за виручкою (спадання).
        """
        totals: dict[str, _Acc] = {}
        by_sub: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
        for partial in partials:
            for part in partial.groups:
                totals.setdefault(part.key, _Acc()).add(part, partial.shard)
                if part.sub_key is not None:
                    by_sub[part.key][part.sub_key] += part.revenue

        result = [self.finalize(key, acc, by_sub.get(key)) for key, acc in totals.items() if acc.orders]
        if group_by == "day":
            return sorted(result, key=lambda s: s.key)
        return sorted(result, key=lambda s: (-s.revenue, s.key))

    @staticmethod
    def finalize(key: str, acc: _Acc, subs: dict[str, float] | None = None) -> SalesStats:
        top_class, top_revenue = None, 0.0
        if subs:
            top_class, top_revenue = max(subs.items(), key=lambda item: (item[1], item[0]))
        return SalesStats(
            key=key,
            orders=acc.orders,
            units=acc.units,
            revenue=acc.revenue,
            avg_check=acc.revenue / acc.orders,          # середні - лише після зведення сум
            avg_unit_price=acc.revenue / acc.units if acc.units else 0.0,
            min_price=acc.price_min,
            max_price=acc.price_max,
            top_class=top_class,
            top_class_revenue=top_revenue,
            shards=tuple(sorted(acc.shards)),
        )

    @staticmethod
    def same_result(a: list[SalesStats], b: list[SalesStats], tolerance: float = 1e-6) -> bool:
        if len(a) != len(b):
            return False
        index = {s.key: s for s in b}
        for x in a:
            y = index.get(x.key)
            if y is None or (x.orders, x.units, x.top_class) != (y.orders, y.units, y.top_class):
                return False
            for u, v in ((x.revenue, y.revenue), (x.min_price, y.min_price), (x.max_price, y.max_price)):
                if abs(u - v) > tolerance * max(1.0, abs(u)):
                    return False
        return True
