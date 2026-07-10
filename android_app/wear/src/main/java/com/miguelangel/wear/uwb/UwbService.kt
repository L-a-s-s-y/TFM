package com.miguelangel.wear.uwb

import android.app.*
import android.content.Context
import android.content.Intent
import android.os.BatteryManager
import android.os.IBinder
import android.os.PowerManager
import android.util.Log
import androidx.core.app.NotificationCompat
import androidx.core.uwb.UwbManager
import eu.sasodoma.dwm3001cdkranging.UWBRanging
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.eclipse.paho.client.mqttv3.*
import org.json.JSONObject
import java.util.UUID

class UwbService : Service() {

    private val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private lateinit var wakeLock: PowerManager.WakeLock
    private lateinit var mqttClient: MqttClient
    private lateinit var uwbRanging: UWBRanging
    private lateinit var watchId: String
    private var lastSchedulerId: String? = null
    private val ackRouter = MqttAckRouter()

    private var localMac: String = "--:--"

    // Estado dirigido por el scheduler global
    private val assignmentMutex = Mutex()
    private var currentAssignment: String? = null   // anchor asignado en el slot actual
    private var currentSlotNum: Int = -1
    private var lastScheduleTs: Long = 0             // ms del último schedule recibido

    // Parámetros temporales
    private val T_ACK_MS           = 2_500L
    private val T_MEAS_MS          = 2_000L
    private val T_HEARTBEAT_MS     = 4_000L
    private val T_SCHEDULE_STALE_MS = 15_000L        // Tiempo de gracia hasta que se considera inactivo
    private val T_POLL_MS          = 200L            // frecuencia de poll del loop principal

    private enum class RangeOutcome { Ok, Fail, Busy }

    override fun onCreate() {
        super.onCreate()
        startForegroundNotification()
        acquireWakeLock()

        val prefs = getSharedPreferences("uwb_data", Context.MODE_PRIVATE)
        watchId = prefs.getString("watch_id", null) ?: run {
            val id = "watch_" + UUID.randomUUID().toString().substring(0, 8)
            prefs.edit().putString("watch_id", id).apply()
            id
        }
        Log.d(TAG, "watch_id: $watchId")

        initMqtt()

        val uwbManager = UwbManager.createInstance(this)
        uwbRanging = UWBRanging(uwbManager) { mac ->
            localMac = mac
            Log.d(TAG, "MAC local: $mac")
        }

        startHeartbeat()
        startScheduler()
    }

    //TODO: Si es necesario se debe borrar
    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        return START_NOT_STICKY
    }

    override fun onDestroy() {
        Log.d(TAG, "onDestroy iniciando")
        // 1. Parar el MQTT primero para no recibir más mensajes
        runCatching {
            if (::mqttClient.isInitialized) {
                mqttClient.setCallback(null)
                mqttClient.disconnect()
            }
        }
        // 2. Cancelar corutinas
        scope.cancel("Service destroyed")
        // 3. Cancelar ACKs pendientes
        ackRouter.cancelAll()
        // 4. Soltar el WakeLock
        if (::wakeLock.isInitialized && wakeLock.isHeld) wakeLock.release()

        super.onDestroy()
        Log.d(TAG, "onDestroy completo")
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun acquireWakeLock() {
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "uwb::cpu_lock")
        wakeLock.acquire()
    }

    private fun initMqtt() {
        val uri = "tcp://192.168.178.47:1883"
        val clientId = "wear_$watchId"
        try {
            mqttClient = MqttClient(uri, clientId, null)
            mqttClient.setCallback(object : MqttCallbackExtended {
                override fun connectComplete(reconnect: Boolean, serverURI: String?) {
                    Log.d(TAG, "MQTT ${if (reconnect) "reconectado" else "conectado"} a $serverURI")
                }
                override fun connectionLost(cause: Throwable?) {
                    Log.e(TAG, "MQTT conexión perdida: ${cause?.message}")
                }
                override fun messageArrived(topic: String, message: MqttMessage) {
                    val payload = String(message.payload)
                    when {
                        topic.startsWith("uwb/range_ack/") -> ackRouter.onAckPayload(topic, payload)
                        topic == "uwb/schedule"            -> handleSchedule(payload)
                    }
                }
                override fun deliveryComplete(token: IMqttDeliveryToken?) {}
            })

            val options = MqttConnectOptions().apply {
                isAutomaticReconnect = true
                isCleanSession = false
                connectionTimeout = 10
                keepAliveInterval = 20
            }
            mqttClient.connect(options)
            mqttClient.subscribe("uwb/range_ack/#", 0)
            mqttClient.subscribe("uwb/schedule", 0)
            Log.d(TAG, "MQTT conectado y suscrito")
        } catch (e: MqttException) {
            Log.e(TAG, "Error MQTT: ${e.reasonCode} - ${e.message}", e)
        }
    }

    private fun publish(topic: String, payload: String) {
        if (::mqttClient.isInitialized && mqttClient.isConnected) {
            runCatching { mqttClient.publish(topic, MqttMessage(payload.toByteArray())) }
                .onFailure { Log.e(TAG, "Publish falló en $topic", it) }
        }
    }

    private fun sessionIdFor(anchor: String): Int =
        (watchId.hashCode() xor anchor.hashCode()) and 0x7FFFFFFF

    // ---------------------------------------------------------------------
    //  Manejo de mensajes del scheduler
    // ---------------------------------------------------------------------
    private var lastHandledSlot = -1
    private fun handleSchedule(payload: String) {
        try {
            val json = JSONObject(payload)
            val schedulerId = json.optString("scheduler_id", "")
            val slotNum = json.getInt("slot_num")
            val assignments = json.getJSONObject("assignments")
            val myAnchor = if (assignments.has(watchId)) assignments.getString(watchId) else null
            val now = System.currentTimeMillis()

            runBlocking {
                assignmentMutex.withLock {
                    // Detectar reinicio del scheduler
                    if (lastSchedulerId != null && lastSchedulerId != schedulerId) {
                        Log.d(TAG, "Scheduler reiniciado (${lastSchedulerId} -> $schedulerId), reseteando")
                        lastHandledSlot = -1
                        // Reset del estado relacionado con el scheduler
                        // (mueve esto fuera del mutex si necesitas tocar otras estructuras)
                    }
                    lastSchedulerId = schedulerId
                    currentSlotNum = slotNum
                    currentAssignment = myAnchor
                    lastScheduleTs = now
                }
            }
            Log.d(TAG, "Slot $slotNum → ${myAnchor ?: "(no asignado)"}")
        } catch (e: Exception) {
            Log.e(TAG, "Error parseando schedule: $payload", e)
        }
    }
    /*private fun handleSchedule(payload: String) {
        try {

            val json = JSONObject(payload)
            val slotNum = json.getInt("slot_num")
            val assignments = json.getJSONObject("assignments")
            val myAnchor = if (assignments.has(watchId)) assignments.getString(watchId) else null
            val now = System.currentTimeMillis()

            // Usamos runBlocking aquí porque estamos en el thread de Paho
            // y el mutex es rápido (solo actualiza tres campos).
            runBlocking {
                assignmentMutex.withLock {
                    currentSlotNum = slotNum
                    currentAssignment = myAnchor
                    lastScheduleTs = now
                }
            }
            Log.d(TAG, "Slot $slotNum → ${myAnchor ?: "(no asignado)"}")
        } catch (e: Exception) {
            Log.e(TAG, "Error parseando schedule: $payload", e)
        }
    }*/

    // ---------------------------------------------------------------------
    //  Heartbeat periódico al scheduler
    // ---------------------------------------------------------------------

    private fun startHeartbeat() = scope.launch {
        while (isActive) {
            publish("uwb/watch_heartbeat/$watchId",
                """{"ts":${System.currentTimeMillis()}}""")
            // La batería no es crítica; la publicamos junto al heartbeat
            publish("uwb/battery_level/$watchId", readBattery().toString())
            delay(T_HEARTBEAT_MS)
        }
    }

    // ---------------------------------------------------------------------
    //  Scheduler local: dirigido por las asignaciones del scheduler global
    // ---------------------------------------------------------------------

    private fun startScheduler() = scope.launch {
        while (isActive) {
            // Leer todo el estado compartido bajo el mutex
            data class State(
                val slotNum: Int,
                val anchor: String?,
                val scheduleTs: Long,
                val isNewSlot: Boolean
            )

            val state = assignmentMutex.withLock {
                val isNewSlot = currentSlotNum > lastHandledSlot
                if (isNewSlot) {
                    lastHandledSlot = currentSlotNum
                }
                State(
                    slotNum = currentSlotNum,
                    anchor = currentAssignment,
                    scheduleTs = lastScheduleTs,
                    isNewSlot = isNewSlot
                )
            }

            val now = System.currentTimeMillis()
            val scheduleAge = now - state.scheduleTs

            // Dependencia dura: si hace demasiado que no llega un schedule, no rangear.
            if (state.scheduleTs == 0L || scheduleAge > T_SCHEDULE_STALE_MS) {
                if (state.scheduleTs == 0L) {
                    Log.d(TAG, "Esperando primer schedule del scheduler global...")
                } else {
                    Log.w(TAG, "Schedule obsoleto (${scheduleAge}ms), no rangeando")
                }
                delay(T_POLL_MS)
                continue
            }

            // Solo actuar cuando hemos detectado un slot nuevo
            if (state.isNewSlot && state.anchor != null) {
                val outcome = try {
                    rangeOnce(state.anchor)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    Log.e(TAG, "rangeOnce falló en slot ${state.slotNum}", e)
                    RangeOutcome.Fail
                }
                Log.d(TAG, "Slot ${state.slotNum} contra ${state.anchor} → $outcome")
            } else if (state.isNewSlot && state.anchor == null) {
                Log.d(TAG, "Slot ${state.slotNum} sin asignación para $watchId")
            }

            delay(T_POLL_MS)
        }
    }
    /*private fun startScheduler() = scope.launch {
        //var lastHandledSlot = -1

        while (isActive) {
            val (slotNum, anchor, scheduleTs) = assignmentMutex.withLock {
                Triple(currentSlotNum, currentAssignment, lastScheduleTs)
            }

            val now = System.currentTimeMillis()
            val scheduleAge = now - scheduleTs

            // Dependencia dura: si hace demasiado que no llega un schedule, no rangear.
            if (scheduleTs == 0L || scheduleAge > T_SCHEDULE_STALE_MS) {
                if (scheduleTs == 0L) {
                    Log.d(TAG, "Esperando primer schedule del scheduler global...")
                } else {
                    Log.w(TAG, "Schedule obsoleto (${scheduleAge}ms), no rangeando")
                }
                delay(T_POLL_MS)
                continue
            }

            // Solo actuar cuando cambia el slot y hay asignación para nosotros
            if (slotNum > lastHandledSlot && anchor != null) {
                lastHandledSlot = slotNum
                val outcome = try {
                    rangeOnce(anchor)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    Log.e(TAG, "rangeOnce falló en slot $slotNum", e)
                    RangeOutcome.Fail
                }
                Log.d(TAG, "Slot $slotNum contra $anchor → $outcome")
            } else if (slotNum > lastHandledSlot && anchor == null) {
                // Slot nuevo pero sin asignación: lo damos por visto para no spammear logs
                lastHandledSlot = slotNum
                Log.d(TAG, "Slot $slotNum sin asignación para $watchId")
            }

            delay(T_POLL_MS)
        }
    }*/

    private suspend fun rangeOnce(anchor: String): RangeOutcome {
        uwbRanging.prepareSession(controller = true)

        val sessionId = sessionIdFor(anchor)
        ackRouter.expect(anchor)
        val request = JSONObject().apply {
            put("watch_id", watchId)
            put("controller_mac", localMac)
            put("target", anchor)
            put("session_id", sessionId)
        }.toString()
        publish("uwb/range_request", request)

        return when (ackRouter.awaitAck(anchor, T_ACK_MS)) {
            AckResult.Ready -> {
                val samples = uwbRanging.rangeFor(anchor, T_MEAS_MS, sessionId)
                publishResult(anchor, samples)
                if (samples.isNotEmpty()) RangeOutcome.Ok else RangeOutcome.Fail
            }
            AckResult.Busy -> RangeOutcome.Busy
            AckResult.Timeout, AckResult.Invalid -> {
                Log.w(TAG, "Sin ACK utilizable de $anchor")
                RangeOutcome.Fail
            }
        }
    }

    private fun publishResult(anchor: String, samples: List<androidx.core.uwb.RangingPosition>) {
        val distances = samples.mapNotNull { it.distance?.value }
        val json = JSONObject().apply {
            put("watch_id", watchId)
            put("anchor", anchor)
            put("controller_mac", localMac)
            put("n_samples", distances.size)
            put("mean_m", if (distances.isEmpty()) JSONObject.NULL else distances.average())
            put("min_m",  if (distances.isEmpty()) JSONObject.NULL else distances.min())
            put("max_m",  if (distances.isEmpty()) JSONObject.NULL else distances.max())
            put("ts", System.currentTimeMillis())
        }.toString()
        publish("uwb/range_result/$watchId/$anchor", json)
        Log.d(TAG, "Resultado $anchor: n=${distances.size} media=${distances.takeIf { it.isNotEmpty() }?.average()}")
    }

    private fun readBattery(): Int {
        val bm = getSystemService(Context.BATTERY_SERVICE) as BatteryManager
        return bm.getIntProperty(BatteryManager.BATTERY_PROPERTY_CAPACITY)
    }

    private fun startForegroundNotification() {
        val id = "uwb"
        val nm = getSystemService(NOTIFICATION_SERVICE) as NotificationManager
        nm.createNotificationChannel(
            NotificationChannel(id, "UWB", NotificationManager.IMPORTANCE_LOW)
        )
        val notif = NotificationCompat.Builder(this, id)
            .setContentTitle("UWB Service")
            .setContentText("Activo")
            .setSmallIcon(android.R.drawable.stat_notify_sync)
            .build()
        startForeground(1, notif)
    }

    companion object { private const val TAG = "UwbService" }
}