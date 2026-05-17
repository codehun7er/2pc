package com.codehun7er.common.net

import com.codehun7er.common.json.objectMapper
import com.codehun7er.common.protocol.Envelope
import java.io.BufferedReader
import java.io.BufferedWriter
import java.io.InputStreamReader
import java.io.OutputStreamWriter
import java.net.Socket

class JsonLineConnection(private val socket: Socket) : AutoCloseable {
    private val reader = BufferedReader(InputStreamReader(socket.getInputStream(), Charsets.UTF_8))
    private val writer = BufferedWriter(OutputStreamWriter(socket.getOutputStream(), Charsets.UTF_8))

    fun read(): Envelope? {
        val line = reader.readLine() ?: return null
        return objectMapper.readValue(line, Envelope::class.java)
    }

    fun write(envelope: Envelope) {
        val json = objectMapper.writeValueAsString(envelope)
        writer.write(json)
        writer.write("\n")
        writer.flush()
    }

    override fun close() {
        socket.close()
    }
}
