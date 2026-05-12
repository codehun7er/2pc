package com.codehun7er.cli

import com.codehun7er.common.json.objectMapper
import com.codehun7er.common.net.TcpRequestClient
import com.codehun7er.common.parseArgs
import com.codehun7er.common.protocol.Envelope
import com.codehun7er.common.protocol.MessageType
import java.io.BufferedReader
import java.io.InputStreamReader

fun main(args: Array<String>) {
    val argsMap = parseArgs(args)
    val host = argsMap["--host"] ?: "localhost"
    val port = argsMap["--port"]?.toInt() ?: error("Missing --port")

    println("2PC CLI connected to $host:$port")
    println("Commands: transfer, balance, setBalance, clusterDump, listTransactions, txLog,")
    println("          crashCoordinator, crashParticipant, setDelay, setRpcTimeout, setRpcRetries")

    val reader = BufferedReader(InputStreamReader(System.`in`, Charsets.UTF_8))
    while (true) {
        print("> ")
        val line = reader.readLine() ?: break
        val tokens = line.trim().split("\\s+".toRegex())
        if (tokens.isEmpty() || tokens[0].isBlank()) continue

        try {
            val response = executeCommand(host, port, tokens)
            if (response != null) {
                printResponse(response)
            }
        } catch (e: Exception) {
            println("Error: ${e.message}")
        }
    }
}

private fun executeCommand(host: String, port: Int, tokens: List<String>): Envelope? {
    val cmd = tokens[0].lowercase()
    val msg: Envelope = when (cmd) {
        "transfer" -> {
            require(tokens.size >= 4) { "Usage: transfer <from> <to> <amount>" }
            Envelope(type = MessageType.CLIENT_TRANSFER, from = tokens[1], to = tokens[2], amount = tokens[3].toLong())
        }
        "balance" -> {
            require(tokens.size >= 2) { "Usage: balance <account>" }
            Envelope(type = MessageType.CLIENT_BALANCE, account = tokens[1])
        }
        "setbalance" -> {
            require(tokens.size >= 3) { "Usage: setBalance <account> <amount>" }
            Envelope(type = MessageType.CLIENT_SET_BALANCE, account = tokens[1], amount = tokens[2].toLong())
        }
        "clusterdump" -> Envelope(type = MessageType.CLIENT_CLUSTER_DUMP)
        "listtransactions" -> Envelope(type = MessageType.CLIENT_LIST_TX)
        "txlog" -> {
            val participantId = if (tokens.size >= 3 && tokens[1] == "--participant") tokens[2] else null
            Envelope(type = MessageType.CLIENT_TX_LOG, participantId = participantId)
        }
        "crashcoordinator" -> {
            require(tokens.size >= 2) { "Usage: crashCoordinator <hook>" }
            Envelope(type = MessageType.CLIENT_ARM_CRASH, hook = tokens[1])
        }
        "crashparticipant" -> {
            require(tokens.size >= 3) { "Usage: crashParticipant <nodeId> <hook>" }
            Envelope(type = MessageType.CLIENT_ARM_CRASH, component = tokens[1], hook = tokens[2])
        }
        "setdelay" -> {
            require(tokens.size >= 4) { "Usage: setDelay <component> <hook> <ms>" }
            Envelope(type = MessageType.CLIENT_SET_DELAY, component = tokens[1], hook = tokens[2], ms = tokens[3].toLong())
        }
        "setrpctimeout" -> {
            require(tokens.size >= 2) { "Usage: setRpcTimeout <ms>" }
            Envelope(type = MessageType.CLIENT_SET_RPC_TIMEOUT, ms = tokens[1].toLong())
        }
        "setrpcretries" -> {
            require(tokens.size >= 2) { "Usage: setRpcRetries <n>" }
            Envelope(type = MessageType.CLIENT_SET_RPC_RETRIES, n = tokens[1].toInt())
        }
        "exit", "quit" -> {
            println("Bye")
            System.exit(0)
            return null
        }
        else -> {
            println("Unknown command: $cmd")
            return null
        }
    }

    return TcpRequestClient.send(host, port, msg, 10000)
}

private fun printResponse(env: Envelope) {
    when {
        env.status == "ERROR" -> println("ERROR: ${env.errorMessage}")
        env.decision != null -> println("TX ${env.txId}: decision=${env.decision}")
        env.balance != null -> println("${env.account}: balance=${env.balance}" + if (env.nodeId != null) " (${env.nodeId})" else "")
        env.transactions != null -> {
            println("Transactions:")
            env.transactions.forEach { tx -> println("  ${tx["txId"]}: ${tx["state"]}") }
        }
        env.lines != null -> {
            println("WAL (${env.nodeId}):")
            env.lines.forEach { println("  $it") }
        }
        env.shardData != null -> {
            println("Cluster dump:")
            val json = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(env.shardData)
            println(json)
        }
        env.status == "OK" -> println("OK")
        else -> println(objectMapper.writeValueAsString(env))
    }
}
