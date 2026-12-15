# Реплікація MongoDB

## Що налаштовано

| Replica set | Вузли | Файл |
|---|---|---|
| shard1rs | mongo-shard1, mongo-shard1b, mongo-shard1c | `docker/docker-compose.mongo.replica.yml` |
| shard2rs | mongo-shard2, mongo-shard2b, mongo-shard2c | `docker/docker-compose.mongo.replica-all.yml` |
| shard3rs | mongo-shard3, mongo-shard3b, mongo-shard3c | `docker/docker-compose.mongo.replica-all.yml` |
| cfgrs (сервер конфігурації) | mongo-config, mongo-configsvr2, mongo-configsvr3 | `docker/docker-compose.mongo.replica-all.yml` |

```
docker compose -f docker/docker-compose.mongo.yml -f docker/docker-compose.mongo.scale.yml \
               -f docker/docker-compose.mongo.replica.yml -f docker/docker-compose.mongo.replica-all.yml up -d
```

Контейнери `mongo-init-replica*` додають вузли командою `replSetReconfig` і чекають, поки ті
скопіюють дані (стан SECONDARY). mongos дізнається про нові вузли сам. Стан вузлів - на вкладці
«Стан системи» (PRIMARY / SECONDARY / недоступний).

## Чому 3 вузли

Primary обирається голосуванням, потрібна більшість. Із 3 вузлів після падіння одного лишається
2 з 3 - більшість є, новий primary обирається приблизно за 10 с. Із 2 вузлів після падіння
одного лишається 1 з 2 - більшості немає, шарда доступна лише для читання. Тому 3 вузли -
мінімум для автоматичного перемикання.

## Запис і читання

| Параметр (`config.yaml`, секція `mongo`) | Значення | Що означає |
|---|---|---|
| `write_concern` | `majority` | Запис іде лише на PRIMARY і підтверджується, коли його має більшість вузлів. Такий запис не загубиться при перемиканні primary. |
| `read_preference` | `primary` | Картки, каталог, пошук, CRUD читають з PRIMARY: користувач одразу бачить свою зміну. |
| `analytics_read_preference` | `secondaryPreferred` | Важкі агрегації (аналітика по шардах, продажі) йдуть на SECONDARY і не гальмують запис. Якщо SECONDARY немає, читання йде з PRIMARY. |

Реплікація в MongoDB асинхронна: PRIMARY записує операцію в журнал oplog, SECONDARY-вузли
копіюють і застосовують її із затримкою (зазвичай мілісекунди). Тому читання з SECONDARY - це
узгодженість «з часом» (eventual consistency): аналітика може на мить не бачити щойно записаних
продажів. `write_concern: majority` робить підтвердження синхронним щодо більшості: клієнт чекає,
поки запис скопіюють 2 з 3 вузлів. Якщо поставити `1`, запис швидший, але при падінні PRIMARY
до копіювання останні записи буде відкочено.

## Розміщення на 4 серверах

Щоб падіння будь-якого одного сервера не зупинило жодну шарду, вузли одного replica set
розносяться по різних серверах (на кожному сервері не більше одного вузла кожного набору):

| Сервер | shard1rs | shard2rs | shard3rs | cfgrs |
|---|---|---|---|---|
| A | PRIMARY | SECONDARY | - | PRIMARY |
| B | SECONDARY | - | PRIMARY | SECONDARY |
| C | - | PRIMARY | SECONDARY | SECONDARY |
| D | SECONDARY | SECONDARY | SECONDARY | - |

Падіння будь-якого сервера забирає щонайбільше один вузол кожного набору: у кожного лишається
2 з 3 вузлів, отже більшість, і система працює далі. PRIMARY розподілені між A, B, C, щоб запис
не впирався в один сервер; D тримає лише копії і підходить для читання аналітики.
На одному ноутбуці всі контейнери стоять на одній машині, тож ця схема описує робоче розгортання.

## Демонстрація

```
docker stop mongo-shard2        # primary shard2rs зупинено
# ~10 с: на вкладці «Стан системи» shard2rs жовта, новий PRIMARY - shard2b або shard2c;
# каталог і запис на вкладці «Навантаження» працюють далі
docker start mongo-shard2       # вузол повертається як SECONDARY і доганяє oplog
docker exec mongo-shard2b mongosh --port 27018 --quiet --eval "rs.status().members.map(m => m.name + ' ' + m.stateStr)"
```
