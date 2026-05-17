package com.codehun7er.common.protocol

import com.fasterxml.jackson.annotation.JsonInclude

@JsonInclude(JsonInclude.Include.NON_NULL)
data class Envelope(
    val type: MessageType,
    val requestId: String? = null,
    val status: String? = null,
    val errorMessage: String? = null,

    val txId: String? = null,
    val operation: String? = null,
    val vote: String? = null,
    val decision: String? = null,
    val kind: String? = null,

    val account: String? = null,
    val amount: Long? = null,
    val from: String? = null,
    val to: String? = null,

    val nodeId: String? = null,
    val component: String? = null,
    val hook: String? = null,
    val ms: Long? = null,

    val balance: Long? = null,
    val lines: List<String>? = null,
    val shardData: Map<String, Any>? = null,
    val participantId: String? = null,
    val n: Int? = null,

    val transactions: List<Map<String, String>>? = null,
    val commissions: List<String>? = null,
    val commissionAmount: Long? = null
) {
    companion object {
        fun error(message: String, requestId: String? = null): Envelope =
            Envelope(type = MessageType.RESPONSE, requestId = requestId, status = "ERROR", errorMessage = message)
    }
}
