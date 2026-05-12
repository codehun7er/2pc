package com.codehun7er.participant

import com.codehun7er.common.json.objectMapper
import com.codehun7er.common.net.RpcClient
import com.codehun7er.common.net.TcpServer
import com.codehun7er.common.protocol.Envelope
import com.codehun7er.common.protocol.MessageType
import com.codehun7er.wal.DurableLog
import com.codehun7er.wal.ParticipantWalEvent
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

enum class ParticipantState { INIT, PREPARED, COMMITTED, ABORTED }

data class Reservation(val account: String, val amount: Long)
data class ParticipantRecord(val state: ParticipantState, val operation: String)

class ParticipantApp(
    private val id: String,
    private val port: Int,
    private val wal: DurableLog,
    private val coordinatorHost: String,
    private val coordinatorPort: Int,
    private val rpcClient: RpcClient
) {
    private val lock = ReentrantLock()
    private val balances = mutableMapOf<String, Long>()
    private val reservations = mutableMapOf<String, Reservation>()
    private val records = mutableMapOf<String, ParticipantRecord>()

    @Volatile var crashHook: String? = null
    val delays = mutableMapOf<String, Long>()

    private lateinit var server: TcpServer

    fun start() {
        recover()
        server = TcpServer(port) { envelope -> handleMessage(envelope) }
        server.start()
        println("[$id] Participant started on port $port")
        resolvePrepareds()
    }

    fun stop() {
        server.stop()
    }

    private fun recover() {
        val startMs = System.currentTimeMillis()
        val lines = wal.readAll()
        for (line in lines) {
            val event = objectMapper.readValue(line, ParticipantWalEvent::class.java)
            when (event.event) {
                "PREPARED" -> {
                    records[event.txId] = ParticipantRecord(ParticipantState.PREPARED, event.operation)
                    for (parsed in parseOperations(event.operation)) {
                        if (parsed.type == "DEBIT" || parsed.type == "TRANSFER") {
                            reservations[event.txId] = Reservation(parsed.account, parsed.amount)
                        }
                    }
                }
                "COMMITTED" -> {
                    for (parsed in parseOperations(event.operation)) {
                        applyOperation(parsed)
                    }
                    reservations.remove(event.txId)
                    records[event.txId] = ParticipantRecord(ParticipantState.COMMITTED, event.operation)
                }
                "ABORTED" -> {
                    reservations.remove(event.txId)
                    records[event.txId] = ParticipantRecord(ParticipantState.ABORTED, event.operation)
                }
                "SET_BALANCE" -> {
                    val parts = event.operation.split(" ")
                    balances[parts[1]] = parts[2].toLong()
                }
            }
        }
        val replayMs = System.currentTimeMillis() - startMs
        if (lines.isNotEmpty()) {
            println("[$id] Recovery: replayed ${lines.size} WAL entries, ${balances.size} accounts, ${reservations.size} active reservations, walReplayMs=$replayMs")
        }
    }

    private fun resolvePrepareds() {
        val prepared = lock.withLock { records.filter { it.value.state == ParticipantState.PREPARED }.keys.toList() }
        for (txId in prepared) {
            Thread {
                try {
                    val resp = rpcClient.send(
                        coordinatorHost, coordinatorPort,
                        Envelope(type = MessageType.STATUS_QUERY, txId = txId), 2000
                    )
                    if (resp != null && resp.type == MessageType.STATUS_RESPONSE) {
                        lock.withLock {
                            val rec = records[txId] ?: return@withLock
                            if (rec.state != ParticipantState.PREPARED) return@withLock
                            when (resp.decision) {
                                "COMMIT" -> doCommit(txId)
                                "ABORT" -> doAbort(txId)
                            }
                        }
                    }
                } catch (_: Exception) {
                    println("[$id] STATUS_QUERY for $txId failed, remaining PREPARED (blocking)")
                }
            }.start()
        }
    }

    private fun handleMessage(envelope: Envelope): Envelope? = lock.withLock {
        when (envelope.type) {
            MessageType.PREPARE -> handlePrepare(envelope)
            MessageType.COMMIT -> handleCommit(envelope)
            MessageType.ABORT -> handleAbort(envelope)
            MessageType.BALANCE_QUERY -> handleBalanceQuery(envelope)
            MessageType.SET_BALANCE -> handleSetBalance(envelope)
            MessageType.DUMP -> handleDump(envelope)
            MessageType.SET_DELAY -> handleSetDelay(envelope)
            MessageType.ARM_CRASH -> handleArmCrash(envelope)
            MessageType.TX_LOG_QUERY -> handleTxLog(envelope)
            MessageType.DIRECT_CREDIT -> handleDirectCredit(envelope)
            else -> Envelope.error("Unknown message type: ${envelope.type}")
        }
    }

    private fun handlePrepare(env: Envelope): Envelope {
        val txId = env.txId!!
        val operation = env.operation!!
        val existing = records[txId]
        if (existing != null) {
            return when (existing.state) {
                ParticipantState.PREPARED, ParticipantState.COMMITTED ->
                    Envelope(type = MessageType.VOTE, txId = txId, vote = "COMMIT")
                ParticipantState.ABORTED ->
                    Envelope(type = MessageType.VOTE, txId = txId, vote = "ABORT")
                else -> Envelope(type = MessageType.VOTE, txId = txId, vote = "ABORT")
            }
        }

        val ops = parseOperations(operation)
        for (parsed in ops) {
            if (parsed.type == "DEBIT" || parsed.type == "TRANSFER") {
                val available = getAvailableBalance(parsed.account)
                if (available < parsed.amount) {
                    println("[$id] PREPARE $txId: VOTE_ABORT (insufficient funds: ${parsed.account} available=$available, need=${parsed.amount})")
                    return Envelope(type = MessageType.VOTE, txId = txId, vote = "ABORT")
                }
                reservations[txId] = Reservation(parsed.account, parsed.amount)
            }
        }

        records[txId] = ParticipantRecord(ParticipantState.PREPARED, operation)
        val walEvent = ParticipantWalEvent(txId, "PREPARED", operation)
        wal.append(objectMapper.writeValueAsString(walEvent))

        checkCrashHook("after-prepared")
        applyDelay("after-prepared")

        println("[$id] PREPARE $txId: VOTE_COMMIT ($operation)")
        return Envelope(type = MessageType.VOTE, txId = txId, vote = "COMMIT")
    }

    private fun handleCommit(env: Envelope): Envelope? {
        val txId = env.txId!!
        val rec = records[txId]

        if (rec == null) return null
        if (rec.state == ParticipantState.COMMITTED) {
            return Envelope(type = MessageType.ACK, txId = txId, kind = "COMMITTED")
        }
        if (rec.state != ParticipantState.PREPARED) return null

        doCommit(txId)
        return Envelope(type = MessageType.ACK, txId = txId, kind = "COMMITTED")
    }

    private fun handleAbort(env: Envelope): Envelope? {
        val txId = env.txId!!
        val rec = records[txId]

        if (rec == null) return Envelope(type = MessageType.ACK, txId = txId, kind = "ABORTED")
        if (rec.state == ParticipantState.ABORTED) {
            return Envelope(type = MessageType.ACK, txId = txId, kind = "ABORTED")
        }
        if (rec.state == ParticipantState.COMMITTED) return null
        if (rec.state != ParticipantState.PREPARED) return null

        doAbort(txId)
        return Envelope(type = MessageType.ACK, txId = txId, kind = "ABORTED")
    }

    private fun doCommit(txId: String) {
        val rec = records[txId]!!
        for (parsed in parseOperations(rec.operation)) {
            applyOperation(parsed)
        }
        reservations.remove(txId)
        records[txId] = rec.copy(state = ParticipantState.COMMITTED)

        val walEvent = ParticipantWalEvent(txId, "COMMITTED", rec.operation)
        wal.append(objectMapper.writeValueAsString(walEvent))

        checkCrashHook("after-committed")
        applyDelay("after-committed")

        println("[$id] COMMIT $txId: applied ${rec.operation}")
    }

    private fun doAbort(txId: String) {
        val rec = records[txId]!!
        reservations.remove(txId)
        records[txId] = rec.copy(state = ParticipantState.ABORTED)

        val walEvent = ParticipantWalEvent(txId, "ABORTED", rec.operation)
        wal.append(objectMapper.writeValueAsString(walEvent))

        println("[$id] ABORT $txId: released reservation for ${rec.operation}")
    }

    private fun handleBalanceQuery(env: Envelope): Envelope {
        val account = env.account!!
        val bal = balances.getOrDefault(account, 0L)
        return Envelope(type = MessageType.BALANCE_RESPONSE, account = account, balance = bal)
    }

    private fun handleSetBalance(env: Envelope): Envelope {
        val account = env.account!!
        val amount = env.amount!!
        balances[account] = amount
        val walEvent = ParticipantWalEvent("_", "SET_BALANCE", "SET_BALANCE $account $amount")
        wal.append(objectMapper.writeValueAsString(walEvent))
        println("[$id] SET_BALANCE $account = $amount")
        return Envelope(type = MessageType.RESPONSE, status = "OK")
    }

    private fun handleDump(env: Envelope): Envelope {
        val data = mapOf(
            "balances" to balances.toMap(),
            "reservations" to reservations.map { (txId, res) -> mapOf("txId" to txId, "account" to res.account, "amount" to res.amount) }
        )
        return Envelope(type = MessageType.DUMP_RESPONSE, nodeId = id, shardData = data)
    }

    private fun handleSetDelay(env: Envelope): Envelope {
        val hook = env.hook!!
        val ms = env.ms!!
        delays[hook] = ms
        println("[$id] SET_DELAY $hook = ${ms}ms")
        return Envelope(type = MessageType.RESPONSE, status = "OK")
    }

    private fun handleArmCrash(env: Envelope): Envelope {
        val hook = env.hook!!
        crashHook = hook
        println("[$id] ARM_CRASH at hook: $hook")
        return Envelope(type = MessageType.RESPONSE, status = "OK")
    }

    private fun handleTxLog(env: Envelope): Envelope {
        val lines = wal.readAll()
        return Envelope(type = MessageType.TX_LOG_RESPONSE, lines = lines)
    }

    private fun handleDirectCredit(env: Envelope): Envelope {
        val account = env.account!!
        val amount = env.amount!!
        balances[account] = (balances[account] ?: 0L) + amount
        return Envelope(type = MessageType.RESPONSE, status = "OK")
    }

    private fun getAvailableBalance(account: String): Long {
        val bal = balances.getOrDefault(account, 0L)
        val reserved = reservations.values.filter { it.account == account }.sumOf { it.amount }
        return bal - reserved
    }

    private fun applyOperation(parsed: ParsedOperation) {
        when (parsed.type) {
            "DEBIT" -> balances[parsed.account] = (balances[parsed.account] ?: 0L) - parsed.amount
            "CREDIT" -> balances[parsed.account] = (balances[parsed.account] ?: 0L) + parsed.amount
            "TRANSFER" -> {
                balances[parsed.account] = (balances[parsed.account] ?: 0L) - parsed.amount
                balances[parsed.toAccount!!] = (balances[parsed.toAccount] ?: 0L) + parsed.amount
            }
        }
    }

    private fun checkCrashHook(hook: String) {
        if (crashHook == hook) {
            println("[$id] CRASH at hook: $hook")
            System.exit(1)
        }
    }

    private fun applyDelay(hook: String) {
        val ms = delays[hook] ?: return
        println("[$id] DELAY at hook: $hook for ${ms}ms")
        Thread.sleep(ms)
    }
}

data class ParsedOperation(val type: String, val account: String, val amount: Long, val toAccount: String? = null)

fun parseOperation(op: String): ParsedOperation {
    val parts = op.split(" ")
    return when (parts[0]) {
        "TRANSFER" -> ParsedOperation("TRANSFER", parts[1], parts[3].toLong(), toAccount = parts[2])
        else -> ParsedOperation(parts[0], parts[1], parts[2].toLong())
    }
}

fun parseOperations(op: String): List<ParsedOperation> = op.split(";").map { parseOperation(it) }
