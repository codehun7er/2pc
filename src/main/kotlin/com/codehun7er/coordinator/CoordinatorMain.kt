package com.codehun7er.coordinator

import com.codehun7er.common.net.TcpRpcClient
import com.codehun7er.common.parseArgs
import com.codehun7er.wal.FileWalLog
import java.nio.file.Paths

fun main(args: Array<String>) {
    val argsMap = parseArgs(args)
    val port = argsMap["--port"]?.toInt() ?: error("Missing --port")
    val dataDir = argsMap["--data-dir"] ?: error("Missing --data-dir")
    val shardsStr = argsMap["--shards"] ?: error("Missing --shards")

    val shards = shardsStr.split(",").associate { entry ->
        val parts = entry.split(":")
        parts[0] to NodeEndpoint(parts[1], parts[2].toInt())
    }

    val walPath = Paths.get(dataDir, "coordinator", "wal.log")
    val wal = FileWalLog(walPath)

    val app = CoordinatorApp(port, wal, shards, TcpRpcClient())
    Runtime.getRuntime().addShutdownHook(Thread { app.stop() })
    app.start()
    Thread.currentThread().join()
}
