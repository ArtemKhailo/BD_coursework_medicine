# Medicine Polyglot High-Load

Курсова робота з дисципліни «Бази даних та інформаційні системи».
Тема: проєктування та розробка розподіленої високонавантаженої системи збору,
збереження, повнотекстового пошуку та моніторингу інформації.
Варіант №17: «Медичні симптоми та Ліки».

КПІ ім. Ігоря Сікорського, ФПМ, група КМ-42.
Автори: Запорожець А. А., Коваль Д. С., Бойко Д. А., Хайло А. Р.

## Про проєкт

Довідник лікарських препаратів (датасет Kaggle, 222 825 препаратів після очищення) з
повнотекстовим пошуком за інструкціями, фільтрацією, пошуком аналогів і панеллю моніторингу.
Дані зберігаються в поліглотному сховищі, кожна БД обслуговує свій тип запитів:

| Сховище | Що зберігає | Для яких запитів |
|---|---|---|
| MongoDB (3 шарди) | картки препаратів, журнал пошуку | картка за id, фільтрація, агрегація |
| Elasticsearch | `full_description` (показання, побічні ефекти, механізм дії) | повнотекстовий пошук |
| Neo4j | вузли Medicine, Disease, Symptom і ребра між ними | аналоги, «аналог без побічного ефекту X» |
| Redis | результати пошуку, ключ `config:rate` | кеш, керування швидкістю генератора |

Між генератором і записом у БД стоїть черга RabbitMQ.
Стек: Python 3.11+, asyncio, FastAPI, Pydantic, Docker.

**Поточний стан (10.10.2026).** Архітектура, класи й контракти готові. Тіла методів поки
`NotImplementedError`. Реалізовано: підготовку датасету, автоматичні тести архітектури,
генератор схем із коду та Docker-стенд (власний образ + MongoDB).

## Архітектура

Шарова + гексагональна архітектура (порти й адаптери) + CQRS. Три незалежні процеси:
**API** (читання), **generator** (публікує пакети в чергу), **ingest_worker** (пише з черги в БД).

```
presentation ──> application ──> domain <── infrastructure
   (REST, SSE)     (вхідні порти,   (сутності,   (адаптери БД,
                    обробники,       служби,      черга, логування)
                    DTO)             вихідні порти)
                                        ^
workers ── через порти ─────────────────┘      infrastructure/config/container.py
                                               збирає все разом
```

Правило: залежності спрямовані до домену, домен не імпортує нічого. Правило перевіряють
тести та скрипт `tools/arch_diagrams.py --check`.

Схеми лежать у каталозі `docs/diagrams/` (PNG, SVG і вихідний `.dot`; дата стоїть на кожній).
Схеми 01-11 згенеровано з коду скриптом `tools/arch_diagrams.py`, схеми 12-14 задано вручну
в `tools/system_diagrams.py` (етап 20, актуальні на 14.12.2026):

| Файл | Що показує |
|---|---|
| `01_modules` | залежності між модулями і правило шарів |
| `02_domain_model` | доменна модель: сутності, служби, винятки |
| `03_ports_inbound`, `04_ports_outbound` | вхідні та вихідні порти з реалізаціями |
| `05_search_slice` | зріз «Пошук препаратів» |
| `06_ingest_slice` | зріз «Запис документів» |
| `07_card_slice` | зріз «Картка препарату» (ланцюжок п. 4) |
| `08_class_diagram` | діаграма класів усього застосунку |
| `09_analytics_slice` | зріз «Аналітика по шардах» (map-reduce каталогу і продажів) |
| `10_logs_slice` | зріз «Журнал застосунку» |
| `11_documents_odm` | порт DocumentRepository: драйвер і ODM |
| `12_architecture` | архітектура UI → Backend → Cache → DBs |
| `13_db_topology` | топологія баз даних, що де лежить, як ідуть запити |
| `14_deployment` | контейнери Docker і процес застосунку |

### Ланцюжок Controller → Facade → Service → Repository

| Роль | Приклад із завдання | У проєкті |
|---|---|---|
| Контролер | `MovieController` | `MedicineController`, `SearchController`, `AnaloguesController`, `RateController` |
| Фасад | `MovieFacade` | вхідні порти `ListMedicines`, `GetMedicineCard`, `CreateMedicine`, `UpdateMedicine`, `DeleteMedicine`… |
| Сервіси | `MovieInformationService`, `MoviePictureService` | обробники `*Handler` + доменні служби `QueryNormalizer`, `DocumentValidator`, `ShardKeyService` |
| Репозиторії | `MovieInformationRepository`, `MoviePictureRepository` | `DocumentRepository` (CRUD), `GraphRepository`, `SearchIndex`, `CacheStore`: окремий для кожного сховища |
| Реалізації | — | `MongoDocumentAdapter`, `Neo4jGraphAdapter`, `SearchIndexAdapter`, `RedisCacheAdapter` |

Окремого класу-фасаду немає: його роль виконують вхідні порти (детальніше: звіт, п. 3.6.2).

### Цифри (з `docs/diagrams/summary.json`)

94 модулі, 142 класи: 18 сутностей, 5 доменних служб (і 2 допоміжні класи-акумулятори),
16 вхідних і 9 вихідних портів, 16 обробників, 35 DTO, 10 адаптерів, 1 ODM-модель,
7 контролерів, 2 процеси; 27 реалізацій портів; порушень правила залежностей і циклів немає
(станом на 14.12.2026).

## Структура репозиторію

```
app/
  domain/           сутності, доменні служби, вихідні порти, винятки
  application/      вхідні порти, commands/ і queries/ (CQRS), DTO, mappers.py
  infrastructure/   адаптери persistence/, messaging/, observability/; config/ = Container
  presentation/     rest/ (контролери), stream/ (SSE)
  main.py           точка входу API
workers/            generator.py, ingest_worker.py: окремі процеси
scripts/            process_dataset.py: підготовка датасету (Додаток А звіту)
tools/              arch_diagrams.py: схеми з коду + перевірка архітектури
tests/unit/         автоматичні тести архітектури (18)
docker/             Dockerfile, docker-compose.smoke.yml, smoke_check.py
docs/diagrams/      згенеровані схеми
prepared/           підготовлені файли для БД (не в git)
```

## Як запустити й перевірити

Потрібно: **Git**, **Docker Desktop** (на Windows працює через WSL 2), за бажанням **Python 3.11+**.
Усі команди виконуються в корені проєкту.

```
git clone https://github.com/ArtemHaylo/BD_coursework_medicine.git
cd BD_coursework_medicine
```

### 1. Docker-стенд: власний образ + MongoDB (п. 6 завдання)

Контейнер `app` (образ `medicine-app:0.1` з кодом проєкту) підключається до контейнера `mongo`,
записує препарат, читає його назад і порівнює. Логи пишуться в консоль і у файл `logs/smoke.log`
на вашому комп'ютері (bind mount), тому лишаються після видалення контейнерів.

```
docker compose -f docker/docker-compose.smoke.yml up --build --attach app --exit-code-from app
```

- `--build` збирає образ (перший раз кілька хвилин, далі можна без цього прапорця);
- `--attach app` показує лише логи нашого контейнера (MongoDB пише багато службових рядків);
- `--exit-code-from app` зупиняє все, коли `app` завершився, і повертає його код виходу.

Очікуваний вивід:

```
smoke-app  | ... | INFO    | MongoDB відповідає (спроба 1, uri=mongodb://mongo:27017)
smoke-app  | ... | INFO    | ЗАПИС: id=... name='smoke-test medicine'
smoke-app  | ... | INFO    | ЧИТАННЯ: id=... name='smoke-test medicine' price=100.0
smoke-app  | ... | INFO    | ПОРІВНЯННЯ: записане і прочитане збігаються
smoke-app  | ... | INFO    | У колекції smoke.checks тепер 1 запис(ів)
smoke-app exited with code 0
```

Перевірити, що логи пережили видалення контейнерів:

```
docker compose -f docker/docker-compose.smoke.yml down
Get-Content logs\smoke.log -Encoding UTF8      # Windows PowerShell
cat logs/smoke.log                             # Linux / macOS / Git Bash
```

Без `-Encoding UTF8` старий PowerShell показує кирилицю «кракозябрами»: файл при цьому правильний.
Час у логах за UTC. Під час повторного запуску лічильник записів зростає (2, 3, …): дані MongoDB
лежать в іменованому томі `mongo_data`. Прибрати все разом із даними:

```
docker compose -f docker/docker-compose.smoke.yml down -v
```

### 2. Тести

Варіант без встановлення Python, у тому самому образі (код проєкту монтується в контейнер):

```
docker run --rm -v "${PWD}:/app" medicine-app:0.1 python -m pytest tests/unit -q
```

`${PWD}` працює в PowerShell і bash; у `cmd` замініть на `%cd%`.

Варіант з локальним Python:

```
python -m venv .venv
.venv\Scripts\Activate.ps1          # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
python -m pytest tests/unit -q
```

Очікуваний результат: `18 passed`. Тести не потребують запущених БД.

| Тест | Що гарантує |
|---|---|
| `test_domain.py` | домен не імпортує жодного зовнішнього шару; сутності й порти коректні |
| `test_application.py` | `application` не імпортує `infrastructure`, `presentation`, `workers`; кожен обробник реалізує вхідний порт |
| `test_infrastructure.py` | кожен адаптер реалізує всі методи свого порту; адаптери не імпортують `application` і `presentation` |
| `test_presentation.py` | усі REST-маршрути зареєстровані; контролери не імпортують `infrastructure` |
| `test_workers.py` | воркери створюються з портів і не залежать від конкретних адаптерів |
| `test_diagrams.py` | немає порушень шарів і циклів; кожен порт має реалізацію; схеми будуються з коду з датою |

### 3. Схеми архітектури з коду

```
python tools/arch_diagrams.py --check                          # лише перевірка, код 1 при порушеннях
python tools/arch_diagrams.py --out docs/diagrams --date 14.12.2026
python tools/system_diagrams.py --out docs/diagrams --date 14.12.2026   # архітектура, топологія, розгортання
```

Потрібен лише Python; для PNG/SVG ще Graphviz (`dot`), без нього створюються `.dot` і `summary.json`.

### 4. Підготовка датасету

Датасет «250k Medicines Usage, Side Effects and Substitutes» (Kaggle) у git не зберігається.
Покладіть `medicine_dataset.csv` у корінь проєкту і запустіть:

```
python scripts/process_dataset.py
```

Скрипт виводить аудит (цифри розділу 2.1.1 звіту) і створює в `prepared/` файли для кожного
сховища: `medicines.jsonl`, `search_docs.jsonl`, `diseases.csv`, `symptoms.csv`, `treats.csv`,
`causes.csv`, `analogs.csv`, `search_queries.csv`. Генерація відсутніх полів відтворювана (`seed = 42`).

### 5. Етап 13: партиціонування, шардінг і бенчмарк запису

```
# спершу основний кластер (3 шарди) і дані, потім ще 2 шарди для порівняння
docker compose -f docker/docker-compose.mongo.yml up -d
python scripts/load_mongo.py --drop          # основні дані; ingest_log стає колекцією часових рядів
docker compose -f docker/docker-compose.mongo.yml -f docker/docker-compose.mongo.scale.yml up -d
python scripts/storage_sizes.py              # обсяги сховищ (чому шардується MongoDB)

python scripts/bench_sharding.py prepare     # 1,1 млн перемішаних документів у prepared/bench/
python scripts/bench_sharding.py run --shards 1
python scripts/bench_sharding.py run --shards 3
python scripts/bench_sharding.py run --shards 4 5
python scripts/bench_sharding.py report      # results/bench/summary.csv і throughput.png
```

Бенчмарк пише в колекцію `medicines_bench`, основну `medicines` не змінює. Для N шард
колекцію заздалегідь ділять на 4 x N чанків і розносять по колу; «1 шард» означає, що всі
чанки лежать на shard1rs, а інші шарди не використовуються. Записувачі - окремі процеси
(1, 4, 8), пакети по 1000 і 5000 документів, по 3 прогони, у підсумку - медіана.
Для графіка потрібен `pip install matplotlib`. Порядок важливий: якщо створити базу вже
на 5 шардах, основна колекція може лягти на shard4rs/shard5rs, а не на shard1-3, як у звіті.

#### Динамічне балансування колекції `medicines`

За стандартного chunkSize (128 МБ) балансувальник переносить дані лише за різниці
понад 3 x 128 МБ між шардами, тож для нашої колекції (~154 МіБ) він нічого не робить.
Скрипт `scripts/balancing.py` зменшує chunkSize саме для `medicines`, і балансувальник
починає сам ділити діапазони й переносити їх між шардами:

```
python scripts/balancing.py status                  # шарди, діапазони, документи, обсяг, стан балансувальника
python scripts/balancing.py enable --chunk-size 2   # поріг стає 6 МБ
python scripts/balancing.py watch                   # вирівнювання в реальному часі (Ctrl+C - вихід)

# нова шарда: дані самі переїдуть на неї
docker compose -f docker/docker-compose.mongo.yml -f docker/docker-compose.mongo.scale.yml up -d
python scripts/balancing.py watch

# виведення шарди: дані самі переїдуть з неї (повторювати, поки не completed)
python scripts/balancing.py remove shard5rs

python scripts/balancing.py reset                   # повернути стандартні 128 МБ
```

Компроміс: після динамічного балансування межі діапазонів визначає MongoDB, а не ми,
тому окремий терапевтичний клас може опинитися на двох шардах, і запит за ним піде на обидві.
Перед виведенням шарди варто видалити тестову колекцію: `python scripts/bench_sharding.py clean`.

### 6. Етап 14: один запит з усіх шард (map-reduce)

```
python scripts/mapreduce_demo.py                              # статистика за виробниками
python scripts/mapreduce_demo.py --group-by therapeutic_class
python -m uvicorn app.main:create_app --factory --reload      # вкладка «Аналітика по шардах»
```

Сервіс читає з `config.chunks`, які діапазони ключа лежать на кожній шарді, і паралельно
виконує на кожній шарді часткову агрегацію (map: кількість, сума цін, мінімум, максимум).
Застосунок зводить часткові підсумки (reduce) і лише потім рахує середні та частки.
Для перевірки той самий запит виконується вбудованою агрегацією MongoDB (у `explain` видно
`shardsPart` і `mergerPart`), і результати порівнюються. API: `GET /api/analytics/stats`.
На нешардованій базі (MongoDB Atlas у Render) уся колекція обробляється як одна частина.

#### Статистика продажів за діапазоном дат

У датасеті немає продажів, тому їх генерує скрипт: ~200 тис. продажів за 90 днів
(15.09–13.12.2026), популярні препарати продаються частіше, у вихідні продажів менше.

```
python scripts/generate_sales.py --drop                       # колекція sales, шардована
python -m uvicorn app.main:create_app --factory --reload      # «Аналітика по шардах» → «Статистика продажів»
```

Колекція `sales` шардована за `{medicine_id: 1, sold_at: 1}`: ідентифікатор препарату стоїть
першим, тож продажі кожного дня розподілені по всіх шардах і немає «гарячої» шарди для нових
записів. Документ продажу містить копію назви, класу й виробника препарату, тому статистика
не потребує об'єднання з колекцією `medicines`.

Map-reduce той самий, що й для каталогу: кожна шарда рахує за днями (або класами, виробниками)
кількість продажів, упаковок, виручку, мінімальну й максимальну ціну, застосунок складає їх,
рахує середній чек і визначає клас-лідер за виручкою кожного дня. API:
`GET /api/analytics/sales?group_by=day&date_from=2026-11-01&date_to=2026-11-30`
(`group_by`: `day`, `therapeutic_class`, `manufacturer`). Дні рахуються за UTC.

## Контейнеризація

Docker + Docker Compose дають однакове середовище для всієї команди і дозволяють підняти
шардований кластер MongoDB разом з іншими БД на одному комп'ютері. Обґрунтування, схема
розгортання і результати стенда наведено в звіті, п. 3.10. Цільовий склад кластера:
`api`, `generator`, `ingest-worker` (один образ `medicine-app`), `mongos`, `configsvr`,
`shard1–3`, `elasticsearch`, `neo4j`, `redis`, `rabbitmq`. Кожна БД має іменований том, а логи
застосунку пишуться в `./logs`. Повний `docker-compose.yml` з'явиться разом із реалізацією адаптерів.


### 7. Етап 15. Повнотекстовий пошук Elasticsearch та кешування Redis

### Реалізована функціональність

- Повнотекстовий пошук за назвою та описом препарату.
- Ранжування результатів за релевантністю.
- Пріоритет точних збігів над нечіткими.
- Нечіткий пошук (fuzzy search).
- Підсвічування знайдених фрагментів тексту.
- Пакетний пошук із використанням search_after.
- Фільтрація за ціною та рецептурністю.
- Кешування результатів пошуку в Redis.
- Автоматичне видалення кешу за TTL (60 секунд).
- Обробка недоступності Redis без зупинки пошуку.
- Збереження метрик пошуку в MongoDB.
- REST API та окрема вкладка вебінтерфейсу.

### Архітектура

MongoDB використовується як основне сховище
інформації про лікарські засоби.

Elasticsearch використовується для повнотекстового
пошуку та ранжування документів.

Redis використовується для кешування результатів
повторюваних пошукових запитів.

Взаємодію між сховищами реалізовано відповідно
до принципів гексагональної архітектури через
вихідні порти та інфраструктурні адаптери.

### Запуск Elasticsearch та Redis

Передбачається, що MongoDB уже запущено
та заповнено підготовленими даними.

```bash
docker compose -f docker/docker-compose.search.yml up -d --wait
```

Ключ `--wait` чекає, доки обидва контейнери стануть `healthy`
(Elasticsearch стартує 20–60 с). Для Redis вимкнено запис на диск
і задано `maxmemory 256mb` з політикою `allkeys-lru`: це лише кеш,
тому старі ключі витісняються, а не накопичуються.

Перевірка стану контейнерів:

```bash
docker ps
```

Перевірка Redis:

```bash
docker exec medicine-redis redis-cli ping
```

### Локальні налаштування

У `config.yaml` адреси вказано через `127.0.0.1`:

```yaml
elastic:
  url: http://127.0.0.1:9200
redis:
  url: redis://127.0.0.1:6379
```

На Windows ім'я `localhost` спочатку перетворюється на IPv6-адресу `::1`,
а контейнери слухають лише `127.0.0.1`. Через це кожне підключення
до Redis чекало тайм-аут 2 с, пошук тривав понад 4 с і кеш не працював.
За потреби адреси можна перевизначити змінними `ELASTIC_URL` і `REDIS_URL`
у `.env`.

### Індексація документів

```bash
python scripts/load_elastic.py
```

Параметри запуску скрипту:

```bash
python scripts/load_elastic.py --help
```

У пошуковому індексі medicines зберігаються поля:

- medicine_id;
- name;
- full_description.

Під час локальної індексації було завантажено
222 825 документів.

### Запуск застосунку

```bash
python -m uvicorn app.main:create_app --factory --reload
```

### REST API

GET /api/search

Параметри запиту:

| Параметр | Опис |
|---|---|
| q | Текст пошукового запиту |
| price_max | Максимальна ціна |
| is_prescription | Рецептурність препарату |
| limit | Максимальна кількість результатів (1–100) |

Приклади запитів:

```http
GET /api/search?q=paracetamol&limit=10
GET /api/search?q=paracetmol&limit=10
GET /api/search?q=headache&price_max=150
GET /api/search?q=nausea&is_prescription=false
```

Відповідь містить список знайдених препаратів,
кількість повернутих результатів, оцінки
релевантності, підсвічені фрагменти тексту,
час обробки та ознаку використання кешу.

Фільтри `price_max` та `is_prescription` застосовуються після
отримання документів з MongoDB. Щоб вибірковий фільтр не змушував
переглядати весь індекс, обробник зупиняється після 2000 переглянутих
збігів Elasticsearch (`MAX_SCANNED_HITS`).

### Поведінка при відмові сервісів

| Ситуація | Результат |
|---|---|
| Redis недоступний | пошук працює без кешу (завжди MISS), помилка пишеться в лог |
| Elasticsearch недоступний або не відповів | `/api/search` повертає 503, вебінтерфейс показує повідомлення; каталог і аналітика працюють |
| Неіснуючий запит | порожній результат (0 препаратів), а не помилка |

На Render (MongoDB Atlas) Elasticsearch і Redis не розгорнуто,
тому вкладка повнотекстового пошуку там повертає 503;
решта сайту працює.


### Бенчмаркінг

Для порівняння продуктивності пошуку з використанням
кешу Redis та без нього:

```bash
python scripts/bench_search.py
```

Результати експерименту зберігаються у файлі:

`results/bench_search.csv`

Для побудови графіків на основі отриманих результатів:

```bash
python scripts/plot_search_benchmark.py
```

У результаті виконання скрипту створюються три графіки:

- `results/search_http_latency.png` — порівняння часу
  виконання HTTP-запитів;
- `results/search_handler_latency.png` — порівняння часу
  виконання SearchMedicinesHandler;
- `results/search_speedup.png` — коефіцієнт прискорення
  пошуку з використанням Redis.

Для кожного з п'яти пошукових запитів виконано
10 пар вимірювань Cache MISS та Cache HIT.

| Запит | Медіана MISS, мс | Медіана HIT, мс | Прискорення |
|---|---:|---:|---:|
| paracetamol | 26.01 | 6.85 | 3.80x |
| headache | 24.91 | 7.04 | 3.54x |
| nausea | 28.77 | 6.67 | 4.31x |
| bacterial infection | 22.99 | 6.36 | 3.62x |
| paracetmol | 73.01 | 6.06 | 12.04x |

За результатами експерименту:

- Середній час HTTP-запитів зменшився з 37.49 мс
  до 9.97 мс (на 73.4%).
- Прискорення HTTP-запитів за медіанним часом
  становить від 3.54 до 12.04 раза.
- Найбільше прискорення має запит з помилкою
  (`paracetmol`): без кешу Elasticsearch виконує
  два проходи — точний, а потім нечіткий.
- Усі вимірювання, зокрема без кешу, вкладаються
  у вимогу Latency < 100 мс.
- Результати пошуку з кешуванням та без нього
  є ідентичними в усіх 50 парах вимірювань.

Експеримент проведено в локальному середовищі
з використанням Docker Compose та послідовних
HTTP-запитів.


### Автоматизоване тестування

Запуск модульних тестів:

```bash
python -m pytest tests/unit -q
```

Запуск інтеграційних тестів пошуку:

```bash
python -m pytest tests/integration/test_search_integration.py -v
```

Запуск усіх тестів:

```bash
python -m pytest tests -q
```

У межах етапу 15 додано:

- 21 модульний тест;
- 5 інтеграційних тестів.

Інтеграційні тести використовують тимчасові
тестові дані та локальні екземпляри сховищ.
Якщо MongoDB, Elasticsearch або Redis не запущено,
відповідні тести пропускаються (skip), а не падають.

### Обмеження реалізації

- Elasticsearch та Redis розгорнуто локально
  за допомогою Docker Compose; на Render їх немає.
- Фільтри ціни та рецептурності застосовуються
  після пошуку, тому при дуже вибірковому фільтрі
  результатів може бути менше, ніж є насправді
  (межа — 2000 переглянутих збігів). Повноцінне
  рішення — зберігати ці поля в індексі
  Elasticsearch і фільтрувати в самому запиті.
- Коли Redis недоступний, кожен запит чекає
  тайм-аут підключення (2 с на читання і 2 с на запис кешу).
- Пакетний пошук розрахований на індекс, який
  не змінюється під час проходження пакетів.
- Кешовані результати можуть залишатися
  актуальними в Redis до завершення TTL,
  навіть якщо основні дані було змінено.


### 8. Етап 17: ORM-механізм (ODM Beanie)

Для MongoDB ORM-механізм - це ODM (Object-Document Mapper). Використано
[Beanie](https://beanie-odm.dev): документ колекції `medicines` описано класом
`MedicineDocument` (Pydantic-модель), запити будуються з його полів
(`MedicineDocument.price <= 300`), а типи перевіряються під час читання і запису.

```
pip install -r requirements.txt                          # додано beanie
# config.yaml: mongo.repository: odm   (або змінна середовища MONGO_REPOSITORY=odm)
python -m uvicorn app.main:create_app --factory --reload # у лозі: DocumentRepository: BeanieDocumentAdapter
python scripts/bench_orm.py                              # драйвер проти ODM, results/orm/bench_orm.csv
python -m pytest tests/unit/test_orm.py tests/integration/test_orm.py -v
```

`BeanieDocumentAdapter` реалізує той самий порт `DocumentRepository`, що й
`MongoDocumentAdapter`, тому домен, обробники і контролери не змінювалися: адаптер вибирає
`Container` за параметром `mongo.repository` (`driver` за замовчуванням або `odm`).
Обидва адаптери пишуть однакові документи і працюють з тими самими даними.

| Файл | Що містить |
|---|---|
| `app/infrastructure/persistence/odm/medicine_document.py` | ODM-модель, мапінг у сутність `Medicine` і назад |
| `app/infrastructure/persistence/odm/beanie_document_adapter.py` | адаптер порту на Beanie |
| `app/infrastructure/config/container.py` | вибір адаптера, `init_beanie` у `start()` |
| `scripts/bench_orm.py` | порівняння швидкості драйвера і ODM |
| `tests/unit/test_orm.py`, `tests/integration/test_orm.py` | мапінг і запити без сервера; однаковий набір перевірок для обох адаптерів на кластері |

Шардінг, індекси і `explain` лишилися на драйвері: Beanie не має для них API. Зміна
`therapeutic_class` (поля ключа шардінгу) виконується фільтром за повним ключем, а не
`Document.set()`, який оновлює лише за `_id`.


### 9. Етап 18: транзакційність та узгодженість даних

Досліджено гарантії атомарності, узгодженості, ізольованості та довговічності
операцій у MongoDB, Elasticsearch та Redis. Окремо перевірено поведінку двох
реалізацій порту `DocumentRepository` — `MongoDocumentAdapter` та
`BeanieDocumentAdapter` — при повторному та конкурентному записі.

Для експериментів потрібні запущені MongoDB (щонайменше дві шарди),
Elasticsearch та Redis:

```
docker compose -f docker/docker-compose.mongo.yml up -d
docker compose -f docker/docker-compose.search.yml up -d --wait

python scripts/check_transactions.py
python scripts/check_adapters.py driver
python scripts/check_adapters.py odm
```

Скрипти використовують тимчасові тестові бази MongoDB, окремий індекс
Elasticsearch та тестовий ключ Redis. Основний каталог препаратів не
використовується для операцій запису. Запуск FastAPI не потрібен.

| Файл | Що містить |
|---|---|
| `scripts/check_transactions.py` | 13 експериментів: транзакції, конкурентний запис, дублікати, узгодженість сховищ |
| `scripts/check_adapters.py` | 4 експерименти для кожної реалізації `DocumentRepository` |

| Сценарій | Результат |
|---|---|
| Повторне вставлення однакового ID та ключа шардінгу | помилка 11000, дублікат не створюється |
| Одночасне вставлення однакового ID та ключа шардінгу | один запис успішний, другий відхилено |
| Одночасне вставлення різних ID | обидва документи записано |
| Конкурентне оновлення через `$set` | Lost Update: одне оновлення втрачено |
| Атомарне оновлення через `$inc` | обидві зміни враховано |
| Оптимістичний контроль версій (OCC) | один запис успішний, другий виявляє конфлікт |
| Міжшардова транзакція MongoDB | `abort` скасовує обидві зміни, `commit` зберігає обидві |
| Оновлення Elasticsearch | зміни доступні для пошуку після синхронізації та `refresh` |
| Конкурентне оновлення Elasticsearch | конфлікт виявляється через `if_seq_no` та `if_primary_term` |
| Неактуальність кешу Redis | усувається після завершення TTL або явної інвалідації |
| Однаковий `_id` на різних шардах | можливе створення двох документів |
| Конфлікт транзакцій MongoDB | WriteConflict (код 112), контрольований повтор успішний |
| Історичні дані продажів | ціна продажу не змінюється при зміні ціни каталогу |

Обидва адаптери MongoDB показали однакову поведінку в перевірених сценаріях.
Використання Beanie не усуває проблему Lost Update: при конкурентному
збільшенні початкової ціни 100 на 10 та 20 отримано 110 замість 130.
Атомарний оператор `$inc` в окремому експерименті забезпечив правильний результат — 130.

MongoDB є основним джерелом даних. Спільної ACID-транзакції між MongoDB,
Elasticsearch та Redis немає, тому пошуковий індекс і кеш можуть тимчасово
містити неактуальні дані. TTL пошукового кешу — 60 секунд (в експерименті
використано 5 секунд для скорочення часу перевірки).

Поточний ключ шардінгу (`therapeutic_class`, `medicine_id`) не гарантує
глобальної унікальності `_id` між різними шардами. Для попередження
конкурентних конфліктів запропоновано атомарні оператори, версіонування
документів, однаковий порядок отримання ресурсів та контрольовані
повторні спроби.

Механізми захисту перевірено в експериментальних скриптах без зміни
основних адаптерів і архітектури застосунку.

**Результати:** 13 експериментів зі сховищами та по 4 для
драйвера і ODM — усі 21 перевірка успішні. Кількість документів основної колекції
MongoDB та пошукового індексу Elasticsearch після експериментів залишилася
незмінною — 222 825 у кожному сховищі.

### 10. Етап 19: логування

Логування налаштовується в `config.yaml` (секція `logging`), без зміни коду:

```yaml
logging:
  level: INFO              # ERROR / WARNING / INFO / DEBUG; змінна LOG_LEVEL
  file: logs/app.log       # файл з ротацією (max_bytes, backup_count)
  slow_request_ms: 1000    # повільніші HTTP-запити пишуться як WARNING
  loggers:                 # рівні бібліотек
    pymongo: WARNING
```

| Рівень | Що пишеться |
|---|---|
| ERROR | необроблений виняток у запиті (з трасуванням), недоступна база |
| WARNING | відповідь 5xx, повільний запит, недоступний Redis, зміна рівня логування |
| INFO | кожен HTTP-запит (метод, URL, статус, час), пошуковий запит і кількість результатів, статистика по шардах, скільки документів записано |
| DEBUG | кожна команда MongoDB з адресою вузла і часом, час Redis, Elasticsearch, кожної шарди в map-reduce |

Кожен рядок має `request_id` (заголовок `X-Request-ID` у відповіді): за ним видно всі рядки
одного запиту. Записи йдуть у консоль, у `logs/app.log` і в буфер у пам'яті.

Вкладка «Логи» на сайті показує журнал у реальному часі (Server-Sent Events): рядки з'являються
по одному в міру появи, є фільтр за рівнем, пошук, пауза і зміна рівня логування сервера
без перезапуску. API: `GET /api/logs?level=WARNING&q=...`, `GET /api/logs/stream`,
`GET|PUT /api/logs/level`.

| Файл | Що містить |
|---|---|
| `app/infrastructure/observability/logging_config.py` | `setup_logging`, буфер `MemoryLogStore`, `request_id` |
| `app/infrastructure/observability/request_logging.py` | рядок журналу на кожен HTTP-запит |
| `app/infrastructure/observability/mongo_command_logger.py` | DEBUG-трасування команд MongoDB |
| `app/presentation/rest/logs_controller.py` | REST і SSE для журналу |
| `tests/unit/test_logging.py` | 12 тестів |

### 11. Етап 21: аналіз ризиків і відновлення

Повний опис збоїв, наслідків і команд відновлення - `docs/risk_analysis.md`.

* Вкладка **«Стан системи»** і `GET /api/system/health`: mongos, сервер конфігурації, кожна шарда
  з вузлами replica set, Elasticsearch, Redis; для компонента, що не працює, - наслідки і як відновити.
  Банер під заголовком сайту з'являється на будь-якій вкладці.
* Недоступна база або шарда - відповідь 503 з поясненням (не 500); ліміт часу `mongo.timeout_ms`.
* Статистика по шардах і продажі при недоступній шарді показують неповний результат з переліком шард.
* Застосунок стартує і без MongoDB: ODM підключиться у фоні.
* Реплікація shard1rs (3 вузли) і автоматичне перемикання primary:

```
docker compose -f docker/docker-compose.mongo.yml -f docker/docker-compose.mongo.scale.yml \
               -f docker/docker-compose.mongo.replica.yml up -d
docker stop mongo-shard1        # primary переїжджає на mongo-shard1b / mongo-shard1c
docker start mongo-shard1       # вузол повертається як SECONDARY
```

* Запис під час відключення шарди без втрат: `python scripts/shard_outage_test.py --duration 90`,
  під час роботи `docker stop mongo-shard2`, потім `docker start mongo-shard2` - «Втрачено: 0».

### 12. Навантаження: генератор запису і фонове читання

Вкладка **«Навантаження»** (вимоги методички до UI: слайдер швидкості запису, слайдер читання,
статистика в реальному часі, останні пошукові запити).

```
генератор (prepared/medicines.jsonl по колу, нові id) -> обмежена черга (load.queue_max пакетів)
    -> load.writers записувачів -> IngestDocumentHandler -> MongoDB medicines_stream (+ ingest_log)
фоновий читач: 40 % картка, 40 % пошук (Redis -> ES -> MongoDB), 20 % фільтр; повторів <= 20 %
```

* Швидкість запису 10..5000 док/с, ключ `config:rate` у Redis; генератор читає його перед кожним пакетом.
* Колекція `medicines_stream` шардована за хешованим `_id` і не змінює каталог; кнопка «Очистити колекцію».
* Повна черга сповільнює генератор (зворотний тиск), пакет з помилкою повторюється один раз.
* Статистика щосекунди: `GET /api/stream/stats` (SSE), знімок `GET /api/stats`; швидкість запису -
  за сумою `ingest_log` у MongoDB.
* API: `GET/PUT /api/load`, `POST /api/load/reset`, `PUT /api/rate`.
* Без UI: `python -m workers.load_runner --rate 1000 --read 50`.

| Файл | Що робить |
|---|---|
| `workers/generator.py` | `LoadGenerator`: пакети з потрібною швидкістю |
| `workers/ingest_worker.py` | `IngestWorker`: пакет із черги -> `IngestDocument` |
| `workers/reader.py` | `ShadowReader`: фонове читання, затримка сер./p95 |
| `workers/load_runner.py` | `LoadRunner` (порт `LoadDriver`): запуск і зупинка задач |
| `app/infrastructure/messaging/memory_queue.py` | обмежена черга `MemoryQueueAdapter` |
| `app/infrastructure/persistence/mongo_stream_target.py` | колекція генератора (`LoadTarget`) |
| `app/application/commands/control_load_handler.py` | `ControlLoadHandler`: команди з UI |
| `app/application/queries/get_stats_handler.py` | `GetStatsHandler`: статистика з БД |
| `tests/unit/test_load.py` | 11 тестів: черга, конвеєр без втрат, повтори <= 20 %, статистика |

### 13. Neo4j: граф аналогів

```
docker compose -f docker/docker-compose.graph.yml up -d --wait
python scripts/load_neo4j.py              # Medicine/Disease/Symptom + ~3 млн ребер, кілька хвилин
```

* Граф: `(:Medicine)-[:ЛІКУЄ]->(:Disease)`, `(:Medicine)-[:ВИКЛИКАЄ]->(:Symptom)`,
  `(:Medicine)-[:МАЄ_АНАЛОГ]->(:Medicine)`; унікальні обмеження на id, індекси за назвою.
* `GET /api/medicines/{id}/analogues?depth=1|2&exclude_symptom=nausea` - аналоги (глибина 1-2)
  без указаного побічного ефекту; Neo4j повертає id, MongoDB - дані для показу, результат у Redis на 5 хв.
* У картці препарату - блок «Аналоги (граф Neo4j)»; на вкладці «Стан системи» - картка neo4j.
* Neo4j недоступна - 503 з поясненням лише для аналогів, решта працює. Браузер графа: http://localhost:7474
  (neo4j / change_me; пароль має збігатися з `neo4j.password` у config.yaml або `NEO4J_PASSWORD` у .env).

### 14. Створення, редагування і видалення препаратів (CRUD)

* Кнопка «+ Додати препарат» над фільтрами; у картці препарату - «Редагувати» і «Видалити».
* `POST /api/medicines` (201; та сама назва - 409), `PATCH /api/medicines/{id}`, `DELETE /api/medicines/{id}` (204).
* Порядок запису: MongoDB (джерело істини) -> Elasticsearch і Neo4j паралельно, з одним повтором.
  Якщо похідне сховище не оновилось, зміна в MongoDB лишається, а відповідь містить `warnings`.
* Оптимістичне блокування (рекомендація етапу 18): поле `version` (+1 при кожному оновленні);
  форма редагування надсилає `expected_version`, і якщо препарат уже змінив хтось інший - 409.
  Без `expected_version` оновлення працює як раніше (сценарій Lost Update з `check_adapters.py`).
* Тести: `tests/unit/test_crud.py`.

### 15. Реплікація всіх шард і сервера конфігурації

```
docker compose -f docker/docker-compose.mongo.yml -f docker/docker-compose.mongo.scale.yml \
               -f docker/docker-compose.mongo.replica.yml -f docker/docker-compose.mongo.replica-all.yml up -d
```

* shard1rs, shard2rs, shard3rs і cfgrs - по 3 вузли; падіння одного вузла - новий primary за ~10 с.
* `config.yaml`: `write_concern: majority`, `read_preference: primary` (картки, CRUD),
  `analytics_read_preference: secondaryPreferred` (аналітика читає з SECONDARY).
* Обґрунтування, синхронність/асинхронність і розміщення на 4 серверах - `docs/replication.md`.

### 16. Навантажувальне тестування

```
python -m uvicorn app.main:create_app --factory     # в окремому терміналі
python scripts/load_test.py                         # ~5 хв; --quick - ~2 хв
```

Кроки: читання 10..800 RPS (відкрита модель, суміш картка/пошук/фільтр), запис 100..5000 док/с
(через генератор, швидкість за даними БД), читання під час запису, пропускна здатність кожного
шару (Redis, API, MongoDB, Elasticsearch, Neo4j, запис). Перевантаження - p95 > 100 мс або
фактичний RPS < 90 % заданого. Результати й графіки - `results/load_test/`.

## Статус

- [x] Скелет каталогів і класи всіх шарів (domain, application, infrastructure, presentation, workers)
- [x] Підготовка датасету
- [x] Автоматичні тести архітектури та генератор схем з датою
- [x] Docker: кластер MongoDB (5 шард, реплікація shard1-3 і cfgrs), Elasticsearch, Redis, Neo4j
- [x] Адаптери й обробники: каталог, пошук, аналітика, аналоги, CRUD з OCC, логування, стан системи
- [x] Веб-інтерфейс і генератор з керуванням швидкістю (вкладка «Навантаження»)
- [x] Навантажувальне тестування (`scripts/load_test.py`)
- [x] Схеми системи з коду (`docs/diagrams`, станом на 15.12.2026)
- [ ] RabbitMQ: замість брокера - обмежена черга в пам'яті процесу (обґрунтування - розділ 12)
