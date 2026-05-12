# 2PC Distributed Banking System

Учебный прототип системы банковских переводов между шардами с атомарностью через Two-Phase Commit (2PC) поверх durable Write-Ahead Log (WAL).

## Архитектура

Система состоит из 3 типов процессов, каждый запускается отдельно:

- **Coordinator** — точка входа для `transfer`. Хранит WAL в `<data-dir>/coordinator/wal.log`. Реализует 2PC: Phase 1 (PREPARE → VOTE), Phase 2 (COMMIT/ABORT → ACK).
- **Participant (Shard)** — хранит балансы счетов в памяти, пишет WAL в `<data-dir>/<shardId>/wal.log`. State machine: `INIT → PREPARED → COMMITTED/ABORTED`.
- **CLI** — консольное приложение для управления. Подключается к координатору по TCP.

Все процессы общаются по **TCP** с использованием **JSON Lines** (1 JSON на строку, `\n` разделитель).

## Формат WAL

WAL — append-only файл. Единственный источник истины; балансы, брони и in-memory состояние полностью восстанавливаются из WAL при старте.

**Координатор:**
```json
{"txId":"a1b2","event":"BEGIN","plan":[{"node":"shardA","op":"DEBIT alice 100"},{"node":"shardB","op":"CREDIT bob 100"}]}
{"txId":"a1b2","event":"DECISION","decision":"COMMIT"}
```

**Участник:**
```json
{"txId":"a1b2","event":"PREPARED","operation":"DEBIT alice 100"}
{"txId":"a1b2","event":"COMMITTED","operation":"DEBIT alice 100"}
```

### Инварианты log-before-reply

1. `VOTE_COMMIT` отправляется **только после** записи `PREPARED` в WAL (fsync)
2. `COMMIT/ABORT` рассылается **только после** записи `DECISION` в WAL (fsync)
3. `ACK` отправляется **только после** записи `COMMITTED/ABORTED` в WAL (fsync)

## Сетевой протокол

| Направление | Типы сообщений |
|---|---|
| CLI → Coordinator | CLIENT_TRANSFER, CLIENT_BALANCE, CLIENT_SET_BALANCE, CLIENT_LIST_TX, CLIENT_TX_LOG, CLIENT_CLUSTER_DUMP, CLIENT_SET_DELAY, CLIENT_ARM_CRASH |
| Coordinator → Participant | PREPARE, COMMIT, ABORT |
| Participant → Coordinator | VOTE, ACK |
| Recovery | STATUS_QUERY → STATUS_RESPONSE |

## Recovery

Recovery — автоматический при старте процесса с тем же `--data-dir`.

**Координатор:** читает WAL, для DECISION — досылает решения, для BEGIN без DECISION — **safe abort** (записывает DECISION=ABORT, рассылает ABORT).

**Участник:** replay WAL восстанавливает балансы и брони. Для PREPARED без финала — `STATUS_QUERY` координатору.

## Запуск

```bash
# Участники
./gradlew runParticipant --args="--id shardA --port 10001 --data-dir data --coordinator localhost:9000"
./gradlew runParticipant --args="--id shardB --port 10002 --data-dir data --coordinator localhost:9000"
./gradlew runParticipant --args="--id shardC --port 10003 --data-dir data --coordinator localhost:9000"

# Координатор
./gradlew runCoordinator --args="--port 9000 --data-dir data --shards shardA:localhost:10001,shardB:localhost:10002,shardC:localhost:10003"

# CLI
./gradlew runCli --args="--host localhost --port 9000"
```

### Параметры

| Процесс | Параметры |
|---|---|
| Coordinator | `--port`, `--data-dir`, `--shards` (формат: `id:host:port,...`) |
| Participant | `--id`, `--port`, `--data-dir`, `--coordinator` (формат: `host:port`) |
| CLI | `--host`, `--port` |

## Safe Abort

При recovery координатора транзакции с `BEGIN` без `DECISION` получают safe abort: координатор записывает `DECISION=ABORT` и рассылает `ABORT`. Это консервативная политика — лучше абортнуть неизвестную транзакцию, чем нарушить атомарность.

## LLM

При разработке использовался Claude (Anthropic) для генерации кода, тестирования сценариев и написания документации.
