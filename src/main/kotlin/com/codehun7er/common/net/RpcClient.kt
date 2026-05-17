package com.codehun7er.common.net

import com.codehun7er.common.protocol.Envelope

interface RpcClient {
    fun send(host: String, port: Int, request: Envelope, timeoutMs: Int = 2000): Envelope?
    fun sendWithRetries(host: String, port: Int, request: Envelope, timeoutMs: Int = 2000, retries: Int = 3): Envelope?
}

class TcpRpcClient : RpcClient {
    override fun send(host: String, port: Int, request: Envelope, timeoutMs: Int): Envelope? =
        TcpRequestClient.send(host, port, request, timeoutMs)

    override fun sendWithRetries(host: String, port: Int, request: Envelope, timeoutMs: Int, retries: Int): Envelope? =
        TcpRequestClient.sendWithRetries(host, port, request, timeoutMs, retries)
}
