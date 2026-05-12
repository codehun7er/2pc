# Demo Scenarios

Все сценарии предполагают запуск кластера из 5 терминалов. Между запуском участников и координатора нужно подождать ~5 секунд.

## Запуск кластера

```bash
# Terminal 1: Participant A
./gradlew runParticipant --args="--id shardA --port 10001 --data-dir data --coordinator localhost:9000"

# Terminal 2: Participant B
./gradlew runParticipant --args="--id shardB --port 10002 --data-dir data --coordinator localhost:9000"

# Terminal 3: Participant C
./gradlew runParticipant --args="--id shardC --port 10003 --data-dir data --coordinator localhost:9000"

# Terminal 4: Coordinator
./gradlew runCoordinator --args="--port 9000 --data-dir data --shards shardA:localhost:10001,shardB:localhost:10002,shardC:localhost:10003"

# Terminal 5: CLI
./gradlew runCli --args="--host localhost --port 9000"
```

Для чистого запуска: `rm -rf data` перед стартом.

---

## Сценарий 1 — Happy path

```
> setBalance alice 200
> setBalance bob 0
> transfer alice bob 100
TX <txId>: decision=COMMIT

> balance alice
alice: balance=100

> balance bob
bob: balance=100

> txLog
WAL (coordinator):
  {"txId":"...","event":"BEGIN","plan":[...]}
  {"txId":"...","event":"DECISION","decision":"COMMIT"}

> txLog --participant shardA
WAL (shardA):
  {"txId":"...","event":"PREPARED","operation":"DEBIT alice 100"}
  {"txId":"...","event":"COMMITTED","operation":"DEBIT alice 100"}
```

**Ожидание:** decision=COMMIT, alice=100, bob=100. WAL координатора содержит BEGIN + DECISION=COMMIT. WAL shardA: PREPARED строго перед COMMITTED.

---

## Сценарий 2 — Abort по голосу участника

```
> setBalance alice 50
> transfer alice bob 100
TX <txId>: decision=ABORT

> balance alice
alice: balance=50

> txLog --participant shardA
```

**Ожидание:** VOTE_ABORT от shardA (50 < 100), decision=ABORT, балансы не изменены. В WAL shardA нет записи COMMITTED.

---

## Сценарий 3 — Abort по таймауту фазы 1

```
> setBalance alice 200
> setBalance bob 0
> setRpcTimeout 1000
> setRpcRetries 2
> crashParticipant shardB after-prepared
> transfer alice bob 100
TX <txId>: decision=ABORT
```

shardB записал PREPARED, но упал до отправки VOTE. Координатор после таймаута выбирает ABORT.

```
> balance alice
alice: balance=200
```

Бронь на shardA снята. Перезапуск shardB с тем же `--data-dir`:

```bash
# Terminal 2 (заново):
./gradlew runParticipant --args="--id shardB --port 10002 --data-dir data --coordinator localhost:9000"
```

shardB при старте делает replay WAL, видит PREPARED → STATUS_QUERY → координатор отвечает ABORT → shardB пишет ABORTED.

---

## Сценарий 4 — Потеря ACK и ретрай фазы 2

```
> setBalance alice 200
> setBalance bob 0
> setDelay shardB after-committed 3000
> transfer alice bob 100
```

Фаза 1 проходит без задержек — оба шарда голосуют COMMIT. Координатор решает COMMIT и рассылает его. shardB получает COMMIT, применяет операцию, пишет WAL COMMITTED, но засыпает на 3 секунды до отправки ACK. Координатор таймаутит (дефолт 2с < delay 3с), ретраит COMMIT. После окончания delay lock освобождается, retry видит state=COMMITTED — возвращает идемпотентный ACK.

```
TX <txId>: decision=COMMIT
> balance alice
alice: balance=100
> balance bob
bob: balance=100
```

**Ожидание:** фаза 2 идемпотентна — повторный COMMIT = no-op + ACK. В логах shardB видно `[background retry]` или повторный ACK.

---

## Сценарий 5 — Crash координатора после DECISION (durable recovery)

```
> setBalance alice 200
> setBalance bob 0
> crashCoordinator after-decision
> transfer alice bob 100
```

Координатор записал DECISION=COMMIT и сделал System.exit. CLI теряет соединение.

```bash
# Проверить WAL:
cat data/coordinator/wal.log
# Должен содержать BEGIN и DECISION=COMMIT
```

Перезапуск координатора:

```bash
# Terminal 4 (заново):
./gradlew runCoordinator --args="--port 9000 --data-dir data --shards shardA:localhost:10001,shardB:localhost:10002,shardC:localhost:10003"
```

Recovery читает WAL, видит DECISION=COMMIT, досылает COMMIT участникам.

```
> balance alice
alice: balance=100
> balance bob
bob: balance=100
```

---

## Сценарий 6 — Blocking problem и safe abort

```
> setBalance alice 200
> setBalance bob 0
> crashCoordinator before-decision
> transfer alice bob 100
```

Координатор получил все голоса и упал **до** записи DECISION. На диске координатора только BEGIN.

```bash
cat data/coordinator/wal.log
# Только BEGIN, нет DECISION
```

shardA в PREPARED, держит бронь:

```
> clusterDump
# (нужно отправить через CLI к другому координатору или посмотреть напрямую)
# shardA: reservations = [{txId: ..., account: alice, amount: 100}]
```

Перезапуск координатора:

```bash
# Terminal 4:
./gradlew runCoordinator --args="--port 9000 --data-dir data --shards shardA:localhost:10001,shardB:localhost:10002,shardC:localhost:10003"
```

Recovery: BEGIN без DECISION → **safe abort** → DECISION=ABORT → ABORT рассылается. Бронь снимается.

```
> balance alice
alice: balance=200
> clusterDump
# reservations пусты
```

**Ключевой момент:** участник **не может** сам выбрать исход — это blocking problem. Бронь может висеть сколь угодно долго.

---

## Сценарий 7 — Crash участника после PREPARED (replay + STATUS_QUERY)

### Вариант A: crash после COMMITTED

```
> setBalance alice 200
> setBalance bob 0
> crashParticipant shardA after-committed
> transfer alice bob 100
```

shardA записал COMMITTED и упал до ACK. Координатор ретраит COMMIT.

```bash
cat data/shardA/wal.log
# PREPARED + COMMITTED

# Перезапуск shardA:
./gradlew runParticipant --args="--id shardA --port 10001 --data-dir data --coordinator localhost:9000"
```

Replay видит COMMITTED → баланс восстановлен корректно (alice=100). Повторный COMMIT от координатора — no-op + ACK.

```
> balance alice
alice: balance=100
> balance bob
bob: balance=100
```

### Вариант B: crash после PREPARED

```
> setBalance alice 200
> setBalance bob 0
> crashParticipant shardA after-prepared
> transfer alice bob 100
```

shardA записал PREPARED и упал. Координатор таймаутит и решает ABORT.

```bash
# Перезапуск shardA:
./gradlew runParticipant --args="--id shardA --port 10001 --data-dir data --coordinator localhost:9000"
```

Replay видит PREPARED → бронь восстановлена → STATUS_QUERY координатору → ABORT → WAL ABORTED, бронь снята.

---

## Сценарий 8 — Durability check (replay балансов)

```
> setBalance alice 1000
> setBalance bob 0
```

Прогнать 50 переводов в цикле (из CLI или скриптом):

```bash
for i in $(seq 1 50); do
  echo '{"type":"CLIENT_TRANSFER","from":"alice","to":"bob","amount":10}' | nc -w 5 localhost 9000
done
```

Сделать `kill -9` процесса shardA:

```bash
kill -9 $(lsof -ti:10001)
```

Перезапустить shardA:

```bash
./gradlew runParticipant --args="--id shardA --port 10001 --data-dir data --coordinator localhost:9000"
```

```
> clusterDump
```

**Ожидание:** балансы консистентны для всех завершенных транзакций. Для незавершенных (PREPARED без финала) — бронь восстановлена и снимается через STATUS_QUERY. Никаких потерянных списаний или дублирований.
