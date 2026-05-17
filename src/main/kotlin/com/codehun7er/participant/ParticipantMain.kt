package com.codehun7er.participant

import com.codehun7er.common.net.TcpRpcClient
import com.codehun7er.common.parseArgs
import com.codehun7er.wal.FileWalLog
import java.nio.file.Paths

fun main(args: Array<String>) {
    val argsMap = parseArgs(args)
    val id = argsMap["--id"] ?: error("Missing --id")
    val port = argsMap["--port"]?.toInt() ?: error("Missing --port")
    val dataDir = argsMap["--data-dir"] ?: error("Missing --data-dir")
    val coordinator = argsMap["--coordinator"] ?: error("Missing --coordinator")

    val (coordHost, coordPort) = coordinator.split(":")
    val walPath = Paths.get(dataDir, id, "wal.log")
    val wal = FileWalLog(walPath)

    val app = ParticipantApp(id, port, wal, coordHost, coordPort.toInt(), TcpRpcClient())
    Runtime.getRuntime().addShutdownHook(Thread { app.stop() })
    app.start()
    Thread.currentThread().join()
}
