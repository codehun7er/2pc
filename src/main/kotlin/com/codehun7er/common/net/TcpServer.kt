package com.codehun7er.common.net

import com.codehun7er.common.protocol.Envelope
import java.net.ServerSocket
import java.util.concurrent.Executors

class TcpServer(
    private val port: Int,
    private val handler: (Envelope) -> Envelope?
) {
    private val executor = Executors.newCachedThreadPool()
    @Volatile private var running = false
    private var serverSocket: ServerSocket? = null

    fun start() {
        running = true
        val ss = ServerSocket(port)
        serverSocket = ss
        
        executor.submit {
            while (running) {
                try {
                    val clientSocket = ss.accept()
                    executor.submit {
                        try {
                            JsonLineConnection(clientSocket).use { conn ->
                                val request = conn.read() ?: return@use
                                val response = handler(request)
                                if (response != null) conn.write(response)
                            }
                        } catch (e: Exception) {
                            if (running) System.err.println("Handler error: ${e.message}")
                        }
                    }
                } catch (e: Exception) {
                    if (running) System.err.println("Accept error: ${e.message}")
                }
            }
        }
    }

    fun stop() {
        running = false
        serverSocket?.close()
        executor.shutdownNow()
    }
}
