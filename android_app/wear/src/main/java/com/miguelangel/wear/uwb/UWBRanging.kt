package eu.sasodoma.dwm3001cdkranging

import android.util.Log
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.core.uwb.RangingMeasurement
import androidx.core.uwb.RangingParameters
import androidx.core.uwb.RangingPosition
import androidx.core.uwb.RangingResult
import androidx.core.uwb.UwbAddress
import androidx.core.uwb.UwbClientSessionScope
import androidx.core.uwb.UwbComplexChannel
import androidx.core.uwb.UwbDevice
import androidx.core.uwb.UwbManager
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.onStart
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

class UWBRanging(
    private val uwbManager: UwbManager,
    private val onAddressReady: ((String) -> Unit)? = null
) {
    private var clientSession: UwbClientSessionScope? = null

    // Estado observable para la UI (Compose)
    var localAdr by mutableStateOf("XX:XX")
        private set
    var rangingActive by mutableStateOf(false)
        private set
    var lastPosition by mutableStateOf(
        RangingPosition(
            RangingMeasurement(0F),
            RangingMeasurement(0F),
            RangingMeasurement(0F),
            0L
        )
    )
        private set

    /**
     * Adquiere un UwbClientSessionScope nuevo y suspende hasta tenerlo.
     * Debe llamarse antes de cada rangeFor(), porque los scopes son de un solo uso.
     */
    suspend fun prepareSession(controller: Boolean) = withContext(Dispatchers.Main.immediate) {
        val session = if (controller) uwbManager.controllerSessionScope()
        else            uwbManager.controleeSessionScope()
        clientSession = session
        localAdr = session.localAddress.toString()
        onAddressReady?.invoke(localAdr)
        Log.d(TAG, "Sesión preparada (controller=$controller), localAdr=$localAdr")
    }

    /**
     * Ejecuta una sesión de ranging durante [durationMs] ms contra [remoteAdr]
     * y devuelve todas las posiciones recibidas.
     */
    suspend fun rangeFor(remoteAdr: String, durationMs: Long, sessionId: Int
        ): List<RangingPosition> {
        val session = clientSession ?: run {
            Log.w(TAG, "rangeFor sin sesión preparada")
            return emptyList()
        }

        val params = RangingParameters(
            uwbConfigType = RangingParameters.CONFIG_UNICAST_DS_TWR,
            sessionId = sessionId,
            subSessionId = 0,
            sessionKeyInfo = byteArrayOf(0x08, 0x07, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06),
            subSessionKeyInfo = null,
            complexChannel = UwbComplexChannel(9, 9),
            peerDevices = listOf(UwbDevice(UwbAddress(remoteAdr))),
            updateRateType = RangingParameters.RANGING_UPDATE_RATE_FREQUENT,
        )

        val samples = mutableListOf<RangingPosition>()
        rangingActive = true

        try {
            withContext(Dispatchers.Main.immediate) {
                withTimeoutOrNull(durationMs) {
                    session.prepareSession(params)
                        .onStart { Log.d(TAG, "Ranging iniciado con $remoteAdr") }
                        .catch { e -> Log.e(TAG, "Flow ranging falló con $remoteAdr", e) }
                        .collectUntilPeerGone(remoteAdr, samples)
                }
            }
        } finally {
            rangingActive = false
            clientSession = null  // scope consumido
            Log.d(TAG, "Ranging terminado con $remoteAdr, muestras=${samples.size}")
        }
        return samples
    }

    /**
     * Helper para cortar el flow cuando el peer se desconecta sin tener que
     * lanzar excepciones manualmente dentro de collect{}.
     */
    private suspend fun Flow<RangingResult>.collectUntilPeerGone(
        expected: String,
        sink: MutableList<RangingPosition>
    ) {
        try {
            onEach { result ->
                when (result) {
                    is RangingResult.RangingResultPosition -> {
                        result.position.distance?.let {
                            sink.add(result.position)
                            lastPosition = result.position
                        }
                    }
                    is RangingResult.RangingResultPeerDisconnected -> {
                        Log.w(TAG, "Peer $expected desconectado, abortando sesión")
                        throw PeerDisconnectedException()
                    }
                }
            }.catch { e ->
                if (e !is PeerDisconnectedException) throw e
            }.collect { /* drenado por onEach */ }
        } catch (_: TimeoutCancellationException) {
            // normal: cierre por duración agotada
        }
    }

    private class PeerDisconnectedException : RuntimeException()

    companion object { private const val TAG = "UWBRanging" }
}