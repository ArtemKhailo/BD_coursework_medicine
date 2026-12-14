"""Статистика продажів за датами: reduce, умови запиту, генератор, обробник і маршрут."""
import importlib.util
import random
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from app.application.dto.sales import SalesStatsQuery
from app.application.queries.get_sales_stats_handler import GetSalesStatsHandler
from app.domain.entities.sales_stats import (
    SalesNativeAggregation, SalesPartial, SalesShardPartial,
)
from app.domain.entities.shard_stats import ShardPartition
from app.domain.ports.outbound.sales_analytics import SalesAnalytics
from app.domain.services.sales_reducer import SalesReducer
from app.infrastructure.persistence.mongo_sales_analytics_adapter import (
    day_bounds, sales_pipeline, to_partial,
)
from app.presentation.rest.analytics_controller import AnalyticsController

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "generate_sales.py"
spec = importlib.util.spec_from_file_location("generate_sales", SCRIPT)
gen = importlib.util.module_from_spec(spec)
sys.modules["generate_sales"] = gen
spec.loader.exec_module(gen)


def part(key, orders, units, revenue, lo=10.0, hi=100.0, sub=None):
    return SalesPartial(key, orders, units, revenue, lo, hi, sub)


# ---------------------------------------------------------------- reduce
def test_day_totals_are_summed_across_shards_and_sorted_by_date():
    shard1 = SalesShardPartial("shard1rs", [part("2026-12-02", 3, 5, 500.0, sub="cardiac"),
                                            part("2026-12-01", 2, 2, 100.0, sub="cardiac")])
    shard2 = SalesShardPartial("shard2rs", [part("2026-12-02", 1, 1, 50.0, lo=5.0, sub="neuro cns")])
    days = SalesReducer().reduce([shard1, shard2], "day")
    assert [d.key for d in days] == ["2026-12-01", "2026-12-02"]
    dec2 = days[1]
    assert (dec2.orders, dec2.units, dec2.revenue) == (4, 6, 550.0)
    assert dec2.min_price == 5.0
    assert dec2.avg_check == pytest.approx(550.0 / 4)          # середнє лише після зведення
    assert dec2.shards == ("shard1rs", "shard2rs")


def test_top_class_of_the_day_uses_revenue_from_all_shards():
    # на shard1 лідирує cardiac, але разом з shard2 neuro cns дає більше виручки
    shard1 = SalesShardPartial("shard1rs", [part("d", 1, 1, 300.0, sub="cardiac"),
                                            part("d", 1, 1, 200.0, sub="neuro cns")])
    shard2 = SalesShardPartial("shard2rs", [part("d", 1, 1, 250.0, sub="neuro cns")])
    (day,) = SalesReducer().reduce([shard1, shard2], "day")
    assert day.top_class == "neuro cns"
    assert day.top_class_revenue == 450.0


def test_classes_are_sorted_by_revenue():
    rows = SalesReducer().reduce([SalesShardPartial("s", [part("a", 1, 1, 10.0), part("b", 1, 1, 30.0)])],
                                 "therapeutic_class")
    assert [r.key for r in rows] == ["b", "a"]
    assert rows[0].top_class is None


def test_same_result_detects_difference():
    reducer = SalesReducer()
    a = reducer.reduce([SalesShardPartial("s", [part("d", 2, 3, 100.0, sub="x")])], "day")
    b = reducer.reduce([SalesShardPartial("s", [part("d", 2, 3, 100.0, sub="x")])], "day")
    c = reducer.reduce([SalesShardPartial("s", [part("d", 2, 3, 101.0, sub="x")])], "day")
    assert reducer.same_result(a, b)
    assert not reducer.same_result(a, c)


# ---------------------------------------------------------------- запит MongoDB
def test_day_bounds_include_whole_last_day():
    cond = day_bounds(date(2026, 12, 1), date(2026, 12, 3))["sold_at"]
    assert cond["$gte"] == datetime(2026, 12, 1, tzinfo=timezone.utc)
    assert cond["$lt"] == datetime(2026, 12, 4, tzinfo=timezone.utc)
    assert day_bounds(None, None) == {}


def test_pipeline_groups_days_by_class_and_returns_only_additive_values():
    group = sales_pipeline({}, "day")[1]["$group"]
    assert set(group["_id"]) == {"k", "s"}
    assert set(group) == {"_id", "orders", "units", "revenue", "price_min", "price_max"}
    assert set(sales_pipeline({}, "manufacturer")[1]["$group"]["_id"]) == {"k"}
    with pytest.raises(ValueError):
        sales_pipeline({}, "price")


def test_to_partial_reads_compound_key():
    row = {"_id": {"k": "2026-12-01", "s": "cardiac"}, "orders": 2, "units": 3,
           "revenue": 99.5, "price_min": 10, "price_max": 50}
    p = to_partial(row)
    assert (p.key, p.sub_key, p.orders, p.revenue) == ("2026-12-01", "cardiac", 2, 99.5)


# ---------------------------------------------------------------- генератор
def test_weekend_has_fewer_sales():
    rng = random.Random(1)
    start = date(2026, 12, 7)                                   # понеділок
    monday = gen.day_count(date(2026, 12, 7), start, 7, 1000, random.Random(1))
    sunday = gen.day_count(date(2026, 12, 13), start, 7, 1000, random.Random(1))
    assert sunday < monday
    assert gen.day_count(start, start, 7, 1000, rng) > 0


def test_popular_products_weigh_more():
    w = gen.popularity_weights(5)
    assert w == sorted(w, reverse=True) and w[0] == 1.0


def test_sale_document_is_consistent():
    medicine = {"medicine_id": "abc", "name": "x", "therapeutic_class": "cardiac",
                "manufacturer": "M", "is_prescription": False, "price": 123.456}
    sale = gen.make_sale(medicine, date(2026, 12, 1), random.Random(5))
    assert sale["total"] == pytest.approx(sale["unit_price"] * sale["quantity"])
    assert 1 <= sale["quantity"] <= 3
    assert sale["sold_at"].date() == date(2026, 12, 1)
    assert 6 <= sale["sold_at"].hour < 19


# ---------------------------------------------------------------- обробник і маршрут
class FakeSales(SalesAnalytics):
    async def partitions(self):
        return [ShardPartition("shard1rs"), ShardPartition("shard2rs")]

    async def map_partition(self, partition, group_by, date_from, date_to):
        revenue = 100.0 if partition.shard == "shard1rs" else 50.0
        return SalesShardPartial(partition.shard, [part("2026-12-01", 1, 2, revenue, sub="cardiac")],
                                 elapsed_ms=3.0)

    async def aggregate(self, group_by, date_from, date_to):
        groups = SalesReducer().reduce(
            [SalesShardPartial("native", [part("2026-12-01", 2, 4, 150.0, sub="cardiac")])], group_by)
        return SalesNativeAggregation(groups=groups, elapsed_ms=1.0)


async def test_handler_runs_map_on_every_shard_and_matches_native():
    result = await GetSalesStatsHandler(FakeSales()).handle(SalesStatsQuery(group_by="day"))
    assert result.total_orders == 2 and result.total_revenue == 150.0
    assert [s.shard for s in result.shards] == ["shard1rs", "shard2rs"]
    assert result.matches_native and result.sharded
    assert result.groups[0].top_class == "cardiac"


def test_query_rejects_reversed_range():
    with pytest.raises(ValueError):
        SalesStatsQuery(date_from=date(2026, 12, 5), date_to=date(2026, 12, 1))


def test_sales_route_exists():
    paths = {route.path for route in AnalyticsController(None, None).router.routes}
    assert {"/api/analytics/stats", "/api/analytics/sales"} <= paths
