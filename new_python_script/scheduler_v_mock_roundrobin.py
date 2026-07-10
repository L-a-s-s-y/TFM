#!/usr/bin/env python3
"""
Scheduler global TDMA para ranging UWB multi-reloj (variante ROUND ROBIN).

Variante para comparacion con el scheduler basado en prioridad temporal:
- No hay penalizacion tras fallos: los pares siempre son elegibles.
- No hay prioridad por antiguedad: la asignacion es puramente rotatoria.
- Cuando hay mas relojes que anclas, los que esperan rotan por slot para
  que ningun reloj quede sistematicamente sin asignacion.

El algoritmo es determinista dado el conjunto de relojes/anclas y el slot_num:
en el slot k, los relojes se ordenan por (indice + k) mod N y los primeros
min(N_relojes, N_anclas) reciben asignacion, cada uno contra la anchor
correspondiente en el mismo orden. Esto garantiza reparto perfectamente
uniforme entre relojes y matriz de pares uniforme.

Sigue registrando las mismas metricas que el scheduler de referencia
(slots.csv, assignments.csv, results.csv) para permitir el mismo analisis
en el notebook.

Compatible con Python 3.5.3.
"""
import json
import time
import threading
import paho.mqtt.client as mqtt
import uuid
import csv
import os
from datetime import datetime

# --- CONFIGURACION ---
MQTT_BROKER = "192.168.178.47"
MQTT_PORT = 1883

SLOT_DURATION_S = 4.0
STALE_MS = 12000

# Topics
TOPIC_WATCH_HB = "uwb/watch_heartbeat/"
TOPIC_ANCHOR_HB = "uwb/anchor_heartbeat/"
TOPIC_RANGE_RESULT_PREFIX = "uwb/range_result/"
TOPIC_SCHEDULE = "uwb/schedule"

# Umbral minimo de muestras para considerar "rangeo exitoso".
# Solo se usa para etiquetar los resultados en results.csv; el algoritmo de
# asignacion round robin no consulta esta informacion.
MIN_SAMPLES_FOR_SUCCESS = 1

# Directorio donde se guardan los CSV de metricas. Distinto del scheduler de
# referencia para poder comparar ambos sin mezclar datos.
METRICS_DIR = "scheduler-metrics-rr"


class Scheduler(object):
    def __init__(self):
        self.lock = threading.Lock()
        self.watches = {}                      # watch_id -> last_heartbeat_ms
        self.anchors = {}                      # anchor_mac -> last_heartbeat_ms
        # Los siguientes se mantienen solo para las metricas (no se usan para
        # decidir la asignacion en esta variante).
        self.last_successful_range_ts = {}     # watch_id -> ts (ultimo exito GLOBAL del reloj)
        self.last_pair_success_ts = {}         # (watch_id, anchor) -> ts (ultimo exito del par)
        self.slot_num = 0

        self.client = mqtt.Client(client_id="scheduler_rr")
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

        self.scheduler_id = str(uuid.uuid4())[:8]
        print("[SCHED-RR] Identificador de esta instancia: {0}".format(self.scheduler_id))

        self._init_metrics()

    def _on_connect(self, client, userdata, flags, rc):
        print("[SCHED-RR] Conectado al broker, rc={0}".format(rc))
        client.subscribe(TOPIC_WATCH_HB + "#")
        client.subscribe(TOPIC_ANCHOR_HB + "#")
        client.subscribe(TOPIC_RANGE_RESULT_PREFIX + "+/+")

    def _on_message(self, client, userdata, msg):
        topic = msg.topic
        try:
            payload = json.loads(msg.payload.decode())
        except Exception:
            return

        now = int(time.time() * 1000)

        if topic.startswith(TOPIC_WATCH_HB):
            watch_id = topic[len(TOPIC_WATCH_HB):]
            with self.lock:
                if payload.get("status") == "offline":
                    if watch_id in self.watches:
                        print("[SCHED-RR] Reloj {0} offline (LWT)".format(watch_id))
                        del self.watches[watch_id]
                else:
                    if watch_id not in self.watches:
                        print("[SCHED-RR] Nuevo reloj registrado: {0}".format(watch_id))
                    self.watches[watch_id] = now

        elif topic.startswith(TOPIC_ANCHOR_HB):
            anchor_mac = topic[len(TOPIC_ANCHOR_HB):].upper()
            with self.lock:
                if payload.get("status") == "offline":
                    if anchor_mac in self.anchors:
                        print("[SCHED-RR] Anchor {0} offline (LWT)".format(anchor_mac))
                        del self.anchors[anchor_mac]
                else:
                    if anchor_mac not in self.anchors:
                        print("[SCHED-RR] Nuevo anchor registrado: {0}".format(anchor_mac))
                    self.anchors[anchor_mac] = now

        elif topic.startswith(TOPIC_RANGE_RESULT_PREFIX):
            self._handle_range_result(topic, payload, now)

    def _handle_range_result(self, topic, payload, now):
        """Actualiza el estado del par segun el resultado del ranging.
        En esta variante, el algoritmo de asignacion no consulta el resultado
        de rangeos previos. Los timestamps se mantienen solo para poder
        registrarlos en assignments.csv y compararlos con el scheduler de
        referencia en el analisis offline."""
        # topic: uwb/range_result/<watch_id>/<anchor>
        parts = topic[len(TOPIC_RANGE_RESULT_PREFIX):].split("/")
        if len(parts) != 2:
            return

        watch_id = parts[0]
        anchor = parts[1].upper()
        n_samples = payload.get("n_samples", 0)
        mean_m = payload.get("mean_m", None)
        key = (watch_id, anchor)

        if n_samples >= MIN_SAMPLES_FOR_SUCCESS:
            outcome = "success"
            with self.lock:
                self.last_successful_range_ts[watch_id] = now
                self.last_pair_success_ts[key] = now
                slot_at_result = self.slot_num
        else:
            outcome = "fail"
            with self.lock:
                slot_at_result = self.slot_num

        # Log del resultado a CSV (fuera del lock para no bloquear E/S del callback MQTT)
        self._log_result(slot_at_result, now, watch_id, anchor,
                         outcome, n_samples, mean_m)

    def _log_result(self, slot_num, ts_ms, watch_id, anchor,
                    outcome, n_samples, mean_m):
        """Vuelca al CSV de resultados una fila por cada range_result recibido."""
        mean_str = "" if mean_m is None else "{0:.4f}".format(mean_m)
        with open(self.metrics_results_path, "a", newline="") as f:
            csv.writer(f).writerow([
                slot_num, ts_ms, watch_id, anchor,
                outcome, n_samples, mean_str,
            ])

    def _prune_stale(self):
        now = int(time.time() * 1000)
        stale_watches = [w for w, ts in self.watches.items() if now - ts > STALE_MS]
        stale_anchors = [a for a, ts in self.anchors.items() if now - ts > STALE_MS]

        for w in stale_watches:
            print("[SCHED-RR] Reloj inactivo eliminado: {0}".format(w))
            del self.watches[w]
        for a in stale_anchors:
            print("[SCHED-RR] Anchor inactivo eliminado: {0}".format(a))
            del self.anchors[a]

        # Limpiar historial de rangeos globales para relojes ya no presentes
        active_watches = set(self.watches.keys())
        for w in list(self.last_successful_range_ts.keys()):
            if w not in active_watches:
                del self.last_successful_range_ts[w]

        # Limpiar estado por par cuando el reloj o el anchor desaparecen
        active_anchors = set(self.anchors.keys())
        for k in list(self.last_pair_success_ts.keys()):
            watch_id, anchor = k
            if watch_id not in active_watches or anchor not in active_anchors:
                del self.last_pair_success_ts[k]

    def _compute_assignment(self):
        with self.lock:
            self._prune_stale()
            watch_list = sorted(self.watches.keys())
            anchor_list = sorted(self.anchors.keys())

        if not watch_list or not anchor_list:
            return {}

        num_watches = len(watch_list)
        num_anchors = len(anchor_list)
        n_pairs = min(num_watches, num_anchors)

        # Rotacion de los relojes: en el slot k, arrancamos por el reloj en
        # indice k mod N_relojes y tomamos n_pairs en orden circular. Los que
        # caen fuera esperan.
        watch_offset = self.slot_num % num_watches
        selected_watches = [
            watch_list[(watch_offset + i) % num_watches]
            for i in range(n_pairs)
        ]

        # Los anchors se asignan en su orden fijo. Como los relojes seleccionados
        # cambian entre slots, cada reloj acaba visitando todos los anchors.
        selected_anchors = anchor_list[:n_pairs]

        return dict(zip(selected_watches, selected_anchors))

    def _init_metrics(self):
        """Prepara los archivos CSV. Cada ejecucion del scheduler crea un
        subdirectorio propio identificado por timestamp y scheduler_id, donde
        se guardan tres archivos:
        - slots.csv: una fila por slot (vista temporal)
        - assignments.csv: una fila por asignacion (vista detallada)
        - results.csv: una fila por cada range_result recibido (verdad del rangeo)
        """
        if not os.path.isdir(METRICS_DIR):
            os.makedirs(METRICS_DIR)

        ts_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
        session_dir = os.path.join(
            METRICS_DIR, "{0}_{1}".format(ts_tag, self.scheduler_id))
        os.makedirs(session_dir)

        self.metrics_slots_path = os.path.join(session_dir, "slots.csv")
        self.metrics_assign_path = os.path.join(session_dir, "assignments.csv")
        self.metrics_results_path = os.path.join(session_dir, "results.csv")

        with open(self.metrics_slots_path, "w", newline="") as f:
            csv.writer(f).writerow([
                "slot_num", "ts_ms", "n_watches", "n_anchors",
                "n_assigned", "n_waiting", "n_quarantined",
                "utilization_pct",
            ])

        with open(self.metrics_assign_path, "w", newline="") as f:
            csv.writer(f).writerow([
                "slot_num", "ts_ms", "watch_id", "anchor",
                "pool", "watch_last_success_ms", "pair_last_success_ms",
            ])

        with open(self.metrics_results_path, "w", newline="") as f:
            csv.writer(f).writerow([
                "slot_num", "ts_ms", "watch_id", "anchor",
                "outcome", "n_samples", "mean_m",
            ])

        print("[SCHED-RR] Directorio de metricas: {0}".format(session_dir))

    def _log_metrics(self, assignment, now_ms):
        """Vuelca el estado del slot actual a los dos CSV.
        Lee bajo lock para tener una foto consistente."""
        with self.lock:
            n_watches = len(self.watches)
            n_anchors = len(self.anchors)
            last_success_global = dict(self.last_successful_range_ts)
            last_success_pair = dict(self.last_pair_success_ts)

        n_assigned = len(assignment)
        n_quarantined = 0  # esta variante no tiene cuarentena
        # Capacidad teorica del slot: min(relojes, anchors) ya que cada anchor
        # solo sirve a un reloj a la vez.
        capacity = min(n_watches, n_anchors)
        n_waiting = max(0, n_watches - n_assigned)
        utilization_pct = (100.0 * n_assigned / capacity) if capacity > 0 else 0.0

        with open(self.metrics_slots_path, "a", newline="") as f:
            csv.writer(f).writerow([
                self.slot_num, now_ms, n_watches, n_anchors,
                n_assigned, n_waiting, n_quarantined,
                "{0:.2f}".format(utilization_pct),
            ])

        if assignment:
            with open(self.metrics_assign_path, "a", newline="") as f:
                w = csv.writer(f)
                for watch_id, anchor in sorted(assignment.items()):
                    # En esta variante siempre se registra "success" como pool,
                    # ya que no existe la distincion success/failed.
                    w.writerow([
                        self.slot_num, now_ms, watch_id, anchor, "success",
                        last_success_global.get(watch_id, 0),
                        last_success_pair.get((watch_id, anchor), 0),
                    ])

    def _publish_schedule(self):
        assignment = self._compute_assignment()
        now_ms = int(time.time() * 1000)
        payload = {
            "scheduler_id": self.scheduler_id,
            "slot_num": self.slot_num,
            "slot_duration_ms": int(SLOT_DURATION_S * 1000),
            "ts": now_ms,
            "assignments": assignment,
        }
        self.client.publish(TOPIC_SCHEDULE, json.dumps(payload))

        self._log_metrics(assignment, now_ms)

        with self.lock:
            n_watches = len(self.watches)
            n_anchors = len(self.anchors)

        if assignment:
            summary = ", ".join(
                "{0}->{1}".format(w, a) for w, a in sorted(assignment.items())
            )
            with self.lock:
                excluded = [w for w in self.watches.keys() if w not in assignment]
            if excluded:
                summary += "  [esperando: {0}]".format(", ".join(sorted(excluded)))
            print("[SCHED-RR] Slot {0}: {1}".format(self.slot_num, summary))
        else:
            print("[SCHED-RR] Slot {0}: sin asignaciones (relojes={1}, anchors={2})".format(
                self.slot_num, n_watches, n_anchors))

    def run(self):
        print("[SCHED-RR] Conectando a {0}:{1}...".format(MQTT_BROKER, MQTT_PORT))
        self.client.connect(MQTT_BROKER, MQTT_PORT, 60)
        self.client.loop_start()

        try:
            while True:
                self._publish_schedule()
                self.slot_num += 1
                time.sleep(SLOT_DURATION_S)
        except KeyboardInterrupt:
            print("\n[SCHED-RR] Terminando...")
        finally:
            self.client.loop_stop()
            self.client.disconnect()


if __name__ == "__main__":
    Scheduler().run()