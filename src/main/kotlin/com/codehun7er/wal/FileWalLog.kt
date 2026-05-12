package com.codehun7er.wal

import java.io.FileOutputStream
import java.nio.file.Files
import java.nio.file.Path

class FileWalLog(private val filePath: Path) : DurableLog {
    init {
        Files.createDirectories(filePath.parent)
    }

    @Synchronized
    override fun append(record: String) {
        FileOutputStream(filePath.toFile(), true).use { fos ->
            fos.write((record + "\n").toByteArray(Charsets.UTF_8))
            fos.fd.sync()
        }
    }

    @Synchronized
    override fun readAll(): List<String> {
        if (!Files.exists(filePath)) return emptyList()
        return Files.readAllLines(filePath, Charsets.UTF_8).filter { it.isNotBlank() }
    }
}
