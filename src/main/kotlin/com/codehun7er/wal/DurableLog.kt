package com.codehun7er.wal

import com.fasterxml.jackson.annotation.JsonInclude

interface DurableLog {
    fun append(record: String)
    fun readAll(): List<String>
}

data class PlanEntry(val node: String, val op: String)

@JsonInclude(JsonInclude.Include.NON_NULL)
data class CoordinatorWalEvent(
    val txId: String,
    val event: String,
    val plan: List<PlanEntry>? = null,
    val decision: String? = null
)

data class ParticipantWalEvent(
    val txId: String,
    val event: String,
    val operation: String
)
