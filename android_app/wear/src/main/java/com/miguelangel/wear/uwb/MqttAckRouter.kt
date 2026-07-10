package com.miguelangel.wear.uwb

import android.util.Log
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.withTimeoutOrNull
import org.json.JSONObject
import java.util.concurrent.ConcurrentHashMap

/** Resultado distinguible de awaitAck — Busy no debe contar como fallo. */
enum class AckResult { Ready, Busy, Timeout, Invalid }

class MqttAckRouter {

    private val pending = ConcurrentHashMap<String, CompletableDeferred<AckResult>>()

    fun expect(anchor: String) {
        val key = anchor.uppercase()
        pending.remove(key)?.cancel()
        pending[key] = CompletableDeferred()
    }

    suspend fun awaitAck(anchor: String, timeoutMs: Long): AckResult {
        val key = anchor.uppercase()
        val deferred = pending[key] ?: return AckResult.Invalid
        return try {
            withTimeoutOrNull(timeoutMs) { deferred.await() } ?: run {
                pending.remove(key)?.cancel()
                Log.w(TAG, "Timeout esperando ACK de $key")
                AckResult.Timeout
            }
        } catch (e: Exception) {
            Log.w(TAG, "awaitAck($key) cancelado: ${e.message}")
            AckResult.Invalid
        }
    }

    fun onAckPayload(topic: String, payload: String) {
        val anchor = topic.substringAfterLast('/').uppercase()
        val result = try {
            val json = JSONObject(payload)
            val ready = json.optBoolean("ready", false)
            val reason = json.optString("reason", "")
            when {
                ready                -> AckResult.Ready
                reason == "busy"     -> AckResult.Busy
                else                 -> AckResult.Busy  // cualquier no-ready reintentable
            }
        } catch (e: Exception) {
            Log.e(TAG, "ACK payload inválido en $topic: $payload", e)
            AckResult.Invalid
        }
        val deferred = pending.remove(anchor)
        if (deferred == null) {
            Log.d(TAG, "ACK recibido de $anchor sin petición pendiente, ignorado")
        } else {
            deferred.complete(result)
            Log.d(TAG, "ACK de $anchor → $result")
        }
    }

    fun cancelAll() {
        pending.values.forEach { it.cancel() }
        pending.clear()
    }

    companion object { private const val TAG = "MqttAckRouter" }
}