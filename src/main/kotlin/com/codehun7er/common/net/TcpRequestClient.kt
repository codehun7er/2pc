package com.codehun7er.common.net

import com.codehun7er.common.protocol.Envelope
import java.net.Socket

object TcpRequestClient {
    fun send(host: String, port: Int, request: Envelope, timeoutMs: Int = 2000): Envelope? {
        return try {
            val socket = Socket()
            socket.connect(java.net.InetSocketAddress(host, port), timeoutMs)
            socket.soTimeout = timeoutMs
            JsonLineConnection(socket).use { conn ->
                conn.write(request)
                conn.read()
            }
        } catch (e: Exception) {
            null
        }
    }

    fun sendWithRetries(host: String, port: Int, request: Envelope, timeoutMs: Int = 2000, retries: Int = 3): Envelope? {
        repeat(retries) {
            val response = send(host, port, request, timeoutMs)
            if (response != null) return response
        }
        
        return null
    }
}
