package com.codehun7er.coordinator

import com.codehun7er.common.json.objectMapper
import com.codehun7er.common.net.RpcClient
import com.codehun7er.common.net.TcpServer
import com.codehun7er.common.protocol.Envelope
import com.codehun7er.common.protocol.MessageType
import com.codehun7er.wal.CoordinatorWalEvent
import com.codehun7er.wal.DurableLog
import com.codehun7er.wal.PlanEntry
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

data class NodeEndpoint(val host: String, val port: Int)

enum class TxState { BEGUN, DECIDED_COMMIT, DECIDED_ABORT }

class CoordinatorApp(
    private val port: Int,
    private val wal: DurableLog,
    private val shards: Map<String, NodeEndpoint>,
    private val rpcClient: RpcClient
) {
    private val plans = ConcurrentHashMap<String, List<PlanEntry>>()
    private val states = ConcurrentHashMap<String, TxState>()
    private val sortedShardIds = shards.keys.sorted()

    @Volatile var crashHook: String? = null
    val delays = ConcurrentHashMap<String, Long>()
    @Volatile var rpcTimeoutMs = 2000
    @Volatile var rpcRetries = 3

    private lateinit var server: TcpServer

    fun start() {
        recover()
        server = TcpServer(port) { envelope -> handleMessage(envelope) }
        server.start()
        println("[coordinator] Started on port $port, shards: ${shards.keys}")
    }

    fun stop() {
        server.stop()
    }

    private fun recover() {
        val lines = wal.readAll()
        for (line in lines) {
            val event = objectMapper.readValue(line, CoordinatorWalEvent::class.java)
            when (event.event) {
                "BEGIN" -> {
                    plans[event.txId] = event.plan!!
                    states[event.txId] = TxState.BEGUN
                }
                "DECISION" -> {
                    states[event.txId] = if (event.decision == "COMMIT") TxState.DECIDED_COMMIT else TxState.DECIDED_ABORT
                }
            }
        }

        if (lines.isNotEmpty()) {
            println("[coordinator] Recovery: replayed ${lines.size} WAL entries")
        }

        val toRecover = states.entries.toList()
        for ((txId, state) in toRecover) {
            val plan = plans[txId] ?: continue
            when (state) {
                TxState.DECIDED_COMMIT -> {
                    Thread { broadcastDecision(txId, plan, "COMMIT") }.start()
                }
                TxState.DECIDED_ABORT -> {
                    Thread { broadcastDecision(txId, plan, "ABORT") }.start()
                }
                TxState.BEGUN -> {
                    println("[coordinator] Recovery: safe abort for $txId (BEGIN without DECISION)")
                    val walEvent = CoordinatorWalEvent(txId, "DECISION", decision = "ABORT")
                    wal.append(objectMapper.writeValueAsString(walEvent))
                    states[txId] = TxState.DECIDED_ABORT
                    Thread { broadcastDecision(txId, plan, "ABORT") }.start()
                }
            }
        }
    }

    private fun handleMessage(envelope: Envelope): Envelope? {
        return when (envelope.type) {
            MessageType.CLIENT_TRANSFER -> handleTransfer(envelope)
            MessageType.CLIENT_BALANCE -> handleBalance(envelope)
            MessageType.CLIENT_SET_BALANCE -> handleSetBalance(envelope)
            MessageType.CLIENT_LIST_TX -> handleListTx(envelope)
            MessageType.CLIENT_TX_LOG -> handleTxLog(envelope)
            MessageType.CLIENT_CLUSTER_DUMP -> handleClusterDump(envelope)
            MessageType.CLIENT_SET_DELAY -> handleSetDelay(envelope)
            MessageType.CLIENT_ARM_CRASH -> handleArmCrash(envelope)
            MessageType.CLIENT_SET_RPC_TIMEOUT -> handleSetRpcTimeout(envelope)
            MessageType.CLIENT_SET_RPC_RETRIES -> handleSetRpcRetries(envelope)
            MessageType.STATUS_QUERY -> handleStatusQuery(envelope)
            else -> Envelope.error("Unknown message type: ${envelope.type}")
        }
    }

    private fun handleTransfer(env: Envelope): Envelope {
        val from = env.from ?: return Envelope.error("Missing field: from")
        val to = env.to ?: return Envelope.error("Missing field: to")
        val amount = env.amount ?: return Envelope.error("Missing field: amount")
        val txId = UUID.randomUUID().toString().take(8)

        val fromShard = shardOf(from)
        val toShard = shardOf(to)

        val basePlan = if (fromShard == toShard) {
            listOf(PlanEntry(fromShard, "TRANSFER $from $to $amount"))
        } else {
            listOf(PlanEntry(fromShard, "DEBIT $from $amount"), PlanEntry(toShard, "CREDIT $to $amount"))
        }

        val commissionEntries = (env.commissions ?: emptyList()).map { commAcc ->
            PlanEntry(shardOf(commAcc), "CREDIT $commAcc ${env.commissionAmount ?: 1}")
        }
        val plan = basePlan + commissionEntries

        plans[txId] = plan
        states[txId] = TxState.BEGUN

        val walEvent = CoordinatorWalEvent(txId, "BEGIN", plan)
        wal.append(objectMapper.writeValueAsString(walEvent))

        checkCrashHook("after-begin")
        applyDelay("after-begin")

        println("[coordinator] Transfer $txId: $from -> $to ($amount), plan: $plan")

        // Phase 1: Prepare (parallel, grouped by node)
        val groupedOps = plan.groupBy { it.node }.mapValues { (_, entries) ->
            entries.joinToString(";") { it.op }
        }
        val votes = ConcurrentHashMap<String, String>()
        val prepareThreads = groupedOps.map { (node, combinedOp) ->
            Thread {
                val endpoint = shards[node]!!
                val prepareMsg = Envelope(type = MessageType.PREPARE, txId = txId, operation = combinedOp)
                val response = rpcClient.sendWithRetries(endpoint.host, endpoint.port, prepareMsg, rpcTimeoutMs, rpcRetries)
                val vote = if (response != null && response.vote == "COMMIT") "COMMIT" else response?.vote ?: "TIMEOUT"
                votes[node] = vote
                println("[coordinator] Phase 1 $txId: $node voted $vote")
            }
        }
        prepareThreads.forEach { it.start() }
        prepareThreads.forEach { it.join() }
        val allCommit = votes.values.all { it == "COMMIT" }

        val decision = if (allCommit) "COMMIT" else "ABORT"

        checkCrashHook("before-decision")
        applyDelay("before-decision")

        val decisionEvent = CoordinatorWalEvent(txId, "DECISION", decision = decision)
        wal.append(objectMapper.writeValueAsString(decisionEvent))
        states[txId] = if (decision == "COMMIT") TxState.DECIDED_COMMIT else TxState.DECIDED_ABORT

        checkCrashHook("after-decision")
        applyDelay("after-decision")

        println("[coordinator] Phase 2 $txId: decision=$decision")

        // Phase 2: Commit/Abort
        broadcastDecision(txId, plan, decision)

        return Envelope(type = MessageType.RESPONSE, status = "OK", txId = txId, decision = decision)
    }

    private fun broadcastDecision(txId: String, plan: List<PlanEntry>, decision: String) {
        val msgType = if (decision == "COMMIT") MessageType.COMMIT else MessageType.ABORT
        val uniqueNodes = plan.map { it.node }.distinct()
        for (node in uniqueNodes) {
            val endpoint = shards[node]!!
            val msg = Envelope(type = msgType, txId = txId)
            val ack = rpcClient.sendWithRetries(endpoint.host, endpoint.port, msg, rpcTimeoutMs, rpcRetries)
            if (ack != null) {
                println("[coordinator] Phase 2 $txId: $node ACK ($decision)")
            } else {
                println("[coordinator] Phase 2 $txId: $node no ACK, retrying in background")
                Thread {
                    var delay = 1000L
                    val maxDelay = 30000L
                    while (true) {
                        Thread.sleep(delay)
                        val retryAck = rpcClient.send(endpoint.host, endpoint.port, msg, rpcTimeoutMs)
                        if (retryAck != null) {
                            println("[coordinator] Phase 2 $txId: $node ACK ($decision) [background retry]")
                            return@Thread
                        }
                        delay = (delay * 2).coerceAtMost(maxDelay)
                    }
                }.start()
            }
        }
    }

    private fun handleBalance(env: Envelope): Envelope {
        val account = env.account ?: return Envelope.error("Missing field: account")
        val shardId = shardOf(account)
        val endpoint = shards[shardId]!!
        val msg = Envelope(type = MessageType.BALANCE_QUERY, account = account)
        val response = rpcClient.send(endpoint.host, endpoint.port, msg, rpcTimeoutMs)
            ?: return Envelope.error("Shard $shardId unreachable")
        return Envelope(type = MessageType.RESPONSE, status = "OK", account = account, balance = response.balance)
    }

    private fun handleSetBalance(env: Envelope): Envelope {
        val account = env.account ?: return Envelope.error("Missing field: account")
        val amount = env.amount ?: return Envelope.error("Missing field: amount")
        val shardId = shardOf(account)
        val endpoint = shards[shardId]!!
        val msg = Envelope(type = MessageType.SET_BALANCE, account = account, amount = amount)
        val response = rpcClient.send(endpoint.host, endpoint.port, msg, rpcTimeoutMs)
            ?: return Envelope.error("Shard $shardId unreachable")
        return Envelope(type = MessageType.RESPONSE, status = "OK", account = account, balance = amount, nodeId = shardId)
    }

    private fun handleListTx(env: Envelope): Envelope {
        val txList = states.map { (txId, state) ->
            mapOf("txId" to txId, "state" to state.name)
        }
        return Envelope(type = MessageType.RESPONSE, status = "OK", transactions = txList)
    }

    private fun handleTxLog(env: Envelope): Envelope {
        val participantId = env.participantId
        if (participantId != null) {
            val endpoint = shards[participantId] ?: return Envelope.error("Unknown participant: $participantId")
            val msg = Envelope(type = MessageType.TX_LOG_QUERY)
            val response = rpcClient.send(endpoint.host, endpoint.port, msg, rpcTimeoutMs)
                ?: return Envelope.error("Shard $participantId unreachable")
            return Envelope(type = MessageType.RESPONSE, status = "OK", lines = response.lines, nodeId = participantId)
        }
        val lines = wal.readAll()
        return Envelope(type = MessageType.RESPONSE, status = "OK", lines = lines, nodeId = "coordinator")
    }

    private fun handleClusterDump(env: Envelope): Envelope {
        val allData = mutableMapOf<String, Any>()
        for ((shardId, endpoint) in shards) {
            val msg = Envelope(type = MessageType.DUMP)
            val response = rpcClient.send(endpoint.host, endpoint.port, msg, rpcTimeoutMs)
            if (response != null && response.shardData != null) {
                allData[shardId] = response.shardData
            } else {
                allData[shardId] = mapOf("error" to "unreachable")
            }
        }
        return Envelope(type = MessageType.RESPONSE, status = "OK", shardData = allData)
    }

    private fun handleSetDelay(env: Envelope): Envelope {
        val component = env.component!!
        val hook = env.hook!!
        val ms = env.ms!!
        if (component == "coord") {
            delays[hook] = ms
            println("[coordinator] SET_DELAY $hook = ${ms}ms")
            return Envelope(type = MessageType.RESPONSE, status = "OK")
        }
        val endpoint = shards[component] ?: return Envelope.error("Unknown component: $component")
        val msg = Envelope(type = MessageType.SET_DELAY, hook = hook, ms = ms)
        return rpcClient.send(endpoint.host, endpoint.port, msg, rpcTimeoutMs)
            ?: Envelope.error("Shard $component unreachable")
    }

    private fun handleArmCrash(env: Envelope): Envelope {
        val component = env.component
        val hook = env.hook!!
        if (component == null || component == "coord") {
            crashHook = hook
            println("[coordinator] ARM_CRASH at hook: $hook")
            return Envelope(type = MessageType.RESPONSE, status = "OK")
        }
        val endpoint = shards[component] ?: return Envelope.error("Unknown component: $component")
        val msg = Envelope(type = MessageType.ARM_CRASH, hook = hook)
        return rpcClient.send(endpoint.host, endpoint.port, msg, rpcTimeoutMs)
            ?: Envelope.error("Shard $component unreachable")
    }

    private fun handleSetRpcTimeout(env: Envelope): Envelope {
        rpcTimeoutMs = env.ms!!.toInt()
        println("[coordinator] RPC timeout = ${rpcTimeoutMs}ms")
        return Envelope(type = MessageType.RESPONSE, status = "OK")
    }

    private fun handleSetRpcRetries(env: Envelope): Envelope {
        rpcRetries = env.n!!
        println("[coordinator] RPC retries = $rpcRetries")
        return Envelope(type = MessageType.RESPONSE, status = "OK")
    }

    private fun handleStatusQuery(env: Envelope): Envelope {
        val txId = env.txId!!
        val state = states[txId]
        val decision = when (state) {
            TxState.DECIDED_COMMIT -> "COMMIT"
            TxState.DECIDED_ABORT -> "ABORT"
            else -> "UNKNOWN"
        }
        return Envelope(type = MessageType.STATUS_RESPONSE, txId = txId, decision = decision)
    }

    private fun shardOf(account: String): String {
        val idx = (account.hashCode() and Int.MAX_VALUE) % sortedShardIds.size
        return sortedShardIds[idx]
    }

    private fun checkCrashHook(hook: String) {
        if (crashHook == hook) {
            println("[coordinator] CRASH at hook: $hook")
            System.exit(1)
        }
    }

    private fun applyDelay(hook: String) {
        val ms = delays[hook] ?: return
        println("[coordinator] DELAY at hook: $hook for ${ms}ms")
        Thread.sleep(ms)
    }
}
