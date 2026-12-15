"""Каталог ризиків (етап 21): для кожного компонента - наслідки збою і порядок відновлення.

Ці правила - частина предметної області системи: вони однакові для API, вкладки
«Стан системи» і документа docs/risk_analysis.md.
"""
from __future__ import annotations

from app.domain.entities.system_health import RiskScenario

SCENARIOS: dict[str, RiskScenario] = {
    "mongos": RiskScenario(
        component="mongos",
        impact="не працюють каталог, картки, пошук, аналітика і продажі: усі запити до MongoDB ідуть "
               "через mongos, а пошук читає з MongoDB картки знайдених препаратів",
        still_works="журнал і стан системи; Elasticsearch і Redis працюють, дані на шардах цілі",
        recovery="docker start mongos (або docker compose ... up -d); mongos не має даних, тому стартує за секунди",
        data_loss="ні: дані лежать на шардах, mongos лише маршрутизує",
    ),
    "cfgrs": RiskScenario(
        component="cfgrs",
        impact="не можна змінювати метадані: шардувати колекції, переносити діапазони, балансувати",
        still_works="читання і запис: mongos використовує кешовану таблицю діапазонів",
        recovery="docker start mongo-config; для відмовостійкості - replica set сервера конфігурації з 3 вузлів",
        data_loss="ні, якщо том config_data цілий; інакше - відновлення з резервної копії (scripts/migrate_data.ps1)",
    ),
    "shard": RiskScenario(
        component="shard",
        impact="недоступні документи з діапазонів цієї шарди: запити на них повертають 503, "
               "аналітика показує неповний результат",
        still_works="документи на інших шардах, запити з фільтром за класом, що не лежить на цій шарді",
        recovery="docker start mongo-shardN; з replica set із 3 вузлів новий primary обирається "
                 "автоматично за ~10 с без втручання",
        data_loss="ні: невдалий запис повертає помилку і повторюється після відновлення "
                  "(scripts/shard_outage_test.py)",
    ),
    "elasticsearch": RiskScenario(
        component="elasticsearch",
        impact="не працює повнотекстовий пошук (503 з поясненням)",
        still_works="каталог, фільтри, картки, аналітика - вони працюють через MongoDB",
        recovery="docker start medicine-elasticsearch; якщо індекс втрачено - python scripts/load_elastic.py",
        data_loss="ні: індекс будується з даних MongoDB",
    ),
    "neo4j": RiskScenario(
        component="neo4j",
        impact="у картці препарату не показуються аналоги (503 з поясненням)",
        still_works="каталог, картки, пошук, аналітика, навантаження",
        recovery="docker start medicine-neo4j; якщо граф втрачено - python scripts/load_neo4j.py",
        data_loss="ні: граф будується з prepared/*.csv, канонічні дані - у MongoDB",
    ),
    "redis": RiskScenario(
        component="redis",
        impact="пошук без кешу: повторні запити повільніші (сотні мс замість кількох)",
        still_works="усе, включно з пошуком",
        recovery="docker start medicine-redis; кеш наповниться сам під час нових пошуків",
        data_loss="ні: у Redis лише тимчасовий кеш",
    ),
}


def scenario_for(name: str, kind: str) -> RiskScenario | None:
    """Сценарій за назвою компонента, для шард - спільний сценарій «shard»."""
    return SCENARIOS.get("shard" if kind == "shard" else name)
