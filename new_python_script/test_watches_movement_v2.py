#!/usr/bin/env python3
"""
Simulador de N relojes para tests del scheduler TDMA con geometria.

Cada reloj:
  - Tiene una posicion (x, y, z) en el escenario.
  - Publica heartbeat cada 5 s.
  - Escucha uwb/schedule y, cuando recibe asignacion, simula una sesion de
    ranging que tiene exito si la distancia al anchor es menor o igual que
    MAX_RANGE_M, y falla si la supera. Modelo determinista basado en umbral.
  - Se desplaza siguiendo un patron "ir a destino -> pararse -> repetir":
    elige un punto aleatorio del escenario, camina hacia el a velocidad
    constante, al llegar se queda parado un tiempo aleatorio, y vuelve a
    elegir otro destino.

Las anclas son fijas y se ubican en posiciones predefinidas (esquinas del
escenario por defecto).

Reproducibilidad:
  Con SEED fija, las trayectorias son deterministas y reproducibles entre
  ejecuciones. Esto se consigue con dos mecanismos:
  1. Cada reloj tiene su propio generador aleatorio, sembrado con
     (SEED, watch_id). Asi la secuencia de posiciones y destinos de cada
     reloj es independiente del orden en que los threads consumen el RNG.
  2. El estado de movimiento avanza por slot, no por milisegundos de reloj
     real: un reloj cambia de "parado" a "moviendose" cuando llega el
     slot N previsto, no cuando pasan X segundos wallclock.

Metricas:
  El simulador escribe el log de posiciones en metrics/positions_<ts>.csv
  para permitir reconstruir y graficar la trayectoria de cada reloj.

Variables de entorno:
  BROKER, PORT: configuracion MQTT.
  SEED: semilla para reproducibilidad (entero).
  VERBOSE: si esta definida, imprime posiciones y distancias por slot.
"""
import json
import math
import os
import random
import threading
import time
import csv
from datetime import datetime
import paho.mqtt.client as mqtt

# --- CONFIGURACION MQTT ---
MQTT_BROKER = os.environ.get("BROKER", "192.168.178.47")
MQTT_PORT = int(os.environ.get("PORT", "1883"))

# --- RELOJES Y ANCLAS ---
WATCHES = ["watch_A", "watch_B", "watch_C", "watch_D", "watch_E", "watch_F", "watch_G"]
#WATCHES = ["watch_A", "watch_B", "watch_C", "watch_D"]

# Posiciones fijas de las anclas (deben coincidir con las que usa el scheduler
# en sus heartbeats). Si cambias estas, cambia tambien test_anchors.sh.
#ANCHOR_POSITIONS = {
#    "00:01": (5.0,  5.0,  0.0),
#    "00:02": (10.0, 5.0,  0.0),
#    "00:03": (10.0,  10.0, 0.0),
#    "00:04": (5.0, 10.0, 0.0),
#}

ANCHOR_POSITIONS = {
    "00:01": (7.5,  7.5,  0.0),
    "00:02": (15.0, 7.5,  0.0),
    "00:03": (15.0,  15.0, 0.0),
    "00:04": (7.5, 15.0, 0.0),
}

#ANCHOR_POSITIONS = {
#    "00:01": (0.0,  0.0,  0.0),
#    "00:02": (20.0, 0.0,  0.0),
#    "00:03": (0.0,  20.0, 0.0),
#    "00:04": (20.0, 20.0, 0.0),
#}


# --- ESCENARIO ---
# Caja en la que se mueven los relojes. Define los limites del random walk.
# Caja en la que se mueven los relojes. Define los limites del random walk.
#SCENE_X_MIN, SCENE_X_MAX = 0.0, 20.0
#SCENE_Y_MIN, SCENE_Y_MAX = 0.0, 20.0
#SCENE_Z_MIN, SCENE_Z_MAX = 0.0, 0.0   # plano 2D por defecto (z=0)

SCENE_X_MIN, SCENE_X_MAX = 0.0, 30.0
SCENE_Y_MIN, SCENE_Y_MAX = 0.0, 30.0
SCENE_Z_MIN, SCENE_Z_MAX = 0.0, 0.0   # plano 2D por defecto (z=0)

# --- MODELO DE FALLO POR DISTANCIA ---
# Umbral duro: exito si la distancia es <= MAX_RANGE_M, fallo en caso contrario.
# Modelo determinista (sin componente aleatoria): el resultado depende solo de
# la posicion del reloj. Util para tests reproducibles donde se quiere aislar
# el comportamiento del scheduler de la varianza estadistica.
MAX_RANGE_M = 15.0

# --- MOVIMIENTO ---
# Modelo "ir a destino -> pararse -> repetir":
# - El reloj se mueve a velocidad SPEED_MPS hacia un destino aleatorio.
# - Al llegar, se queda parado entre STOP_TIME_MIN_S y STOP_TIME_MAX_S segundos.
# - Despues elige nuevo destino y vuelve a moverse.
SPEED_MPS = 1.0              # velocidad de caminar lento
STOP_TIME_MIN_S = 5.0        # tiempo minimo parado en un destino
STOP_TIME_MAX_S = 15.0       # tiempo maximo parado en un destino
SLOT_DURATION_S = 4.0        # debe coincidir con el del scheduler

# --- PARAMETROS DE LA SESION ---
N_SAMPLES_OK_MIN = 12
N_SAMPLES_OK_MAX = 28
SESSION_DELAY_S = 2.0
HEARTBEAT_INTERVAL_S = 5.0

VERBOSE = True
SEED = 42
if SEED is not None:
    random.seed(SEED)

# --- LOG DE POSICIONES ---
# Archivo CSV donde se vuelcan las posiciones de cada reloj a lo largo del
# tiempo, para reconstruir y graficar las trayectorias.
POSITIONS_CSV_PATH = None
_positions_lock = threading.Lock()


def _init_positions_csv():
    """Crea el archivo CSV de posiciones con cabecera. Llamar al inicio."""
    global POSITIONS_CSV_PATH
    if not os.path.isdir("metrics"):
        os.makedirs("metrics")
    ts_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
    POSITIONS_CSV_PATH = "metrics/positions_{0}.csv".format(ts_tag)
    with open(POSITIONS_CSV_PATH, "w", newline="") as f:
        csv.writer(f).writerow([
            "ts_ms", "slot_num", "watch_id",
            "x", "y", "z", "state",
            "target_x", "target_y", "target_z",
        ])
    print("[TEST] Log de posiciones: {0}".format(POSITIONS_CSV_PATH))


def _log_position(watch_id, slot_num, position, state, target):
    """Anota una fila en el CSV de posiciones. Thread-safe."""
    if POSITIONS_CSV_PATH is None:
        return
    with _positions_lock:
        with open(POSITIONS_CSV_PATH, "a", newline="") as f:
            csv.writer(f).writerow([
                now_ms(), slot_num, watch_id,
                round(position[0], 3), round(position[1], 3), round(position[2], 3),
                state,
                round(target[0], 3), round(target[1], 3), round(target[2], 3),
            ])


def now_ms():
    return int(time.time() * 1000)


def distance(pos1, pos2):
    return math.sqrt(
        (pos1[0] - pos2[0]) ** 2 +
        (pos1[1] - pos2[1]) ** 2 +
        (pos1[2] - pos2[2]) ** 2
    )


def is_in_range(distance):
    return distance <= MAX_RANGE_M


def advance_towards(pos, target, max_step):
    """Avanza desde pos hacia target en linea recta, como mucho max_step metros.
    Si la distancia al target es menor o igual que max_step, devuelve el target
    (llegamos). Si no, avanza max_step en la direccion del target."""
    distance_x = target[0] - pos[0]
    distance_y = target[1] - pos[1]
    distance_z = target[2] - pos[2]
    displacement = distance(pos, target)
    if displacement <= max_step or displacement == 0:
        return target
    return (
        pos[0] + distance_x / displacement * max_step,
        pos[1] + distance_y / displacement * max_step,
        pos[2] + distance_z / displacement * max_step,
    )


class WatchSimulator(object):
    """Cada instancia simula un reloj independiente con posicion en el espacio."""

    def __init__(self, watch_id):
        self.watch_id = watch_id
        self.last_handled_slot = -1
        self.lock = threading.Lock()

        # RNG dedicado por reloj, sembrado con (SEED, watch_id). Esto hace las
        # trayectorias reproducibles: cada reloj produce siempre la misma
        # secuencia de posiciones y destinos, independientemente del orden en
        # que se planifican los threads o los mensajes MQTT.
        # Dos generadores aleatorios INDEPENDIENTES por reloj, sembrados de
        # forma distinta pero determinista:
        #  - rng_move: gobierna el movimiento (destinos y tiempos de parada).
        #  - rng_session: gobierna el rangeo (n_samples en exitos).
        # Es imprescindible que esten separados. Si se compartiera un unico
        # RNG, el consumo del rangeo (que solo ocurre en exitos, y el exito
        # depende de la asignacion que da el scheduler, un proceso externo no
        # determinista) desincronizaria el flujo de aleatoriedad del movimiento.
        # Con dos RNG, la trayectoria del reloj es identica entre ejecuciones
        # aunque el scheduler asigne de forma distinta.
        if SEED is not None:
            self.rng_move = random.Random("{0}_{1}_move".format(SEED, watch_id))
            self.rng_session = random.Random("{0}_{1}_session".format(SEED, watch_id))
        else:
            self.rng_move = random.Random()
            self.rng_session = random.Random()

        # Posicion inicial aleatoria dentro del escenario.
        # El reloj arranca en estado "parado" en su posicion inicial, con un
        # tiempo de parada aleatorio antes de elegir su primer destino.
        # El tiempo se mide en slots (no en ms wallclock) para que sea
        # reproducible: el reloj cambia de estado cuando llega el slot N
        # previsto, no cuando pasan X segundos reales.
        self.position = self._random_position_in_scene()
        self.target = self.position
        self.state = "stopped"
        self.stopped_until_slot = self._random_stop_slots(from_slot=0)

        self.client = mqtt.Client(client_id="sim_" + watch_id)
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

    def _random_position_in_scene(self):
        """Devuelve un punto aleatorio dentro de la caja del escenario,
        usando el RNG de movimiento del reloj."""
        return (
            self.rng_move.uniform(SCENE_X_MIN, SCENE_X_MAX),
            self.rng_move.uniform(SCENE_Y_MIN, SCENE_Y_MAX),
            self.rng_move.uniform(SCENE_Z_MIN, SCENE_Z_MAX) if SCENE_Z_MAX > SCENE_Z_MIN else 0.0,
        )

    def _random_stop_slots(self, from_slot):
        """Devuelve el numero de slot hasta el que el reloj sigue parado.
        Muestrea la duracion en segundos entre STOP_TIME_MIN_S y STOP_TIME_MAX_S
        y la convierte a slots redondeando hacia arriba (asi la parada dura al
        menos 1 slot)."""
        stop_duration_s = self.rng_move.uniform(STOP_TIME_MIN_S, STOP_TIME_MAX_S)
        stop_slots = int(math.ceil(stop_duration_s / SLOT_DURATION_S))
        return from_slot + stop_slots

    def _advance_movement(self, current_slot):
        """Avanza el estado de movimiento por un slot. Debe llamarse con
        self.lock adquirido. Tres casos:
        - Parado y aun no ha llegado al slot de fin: no hace nada.
        - Parado y ya llego el slot de fin: elige nuevo destino, pasa a moving.
        - Moviendose: avanza hacia el target; si llega, pasa a estado stopped.

        Trabaja con slots en lugar de milisegundos wallclock para que la
        trayectoria sea reproducible dada la SEED.
        """
        if self.state == "stopped":
            if current_slot < self.stopped_until_slot:
                return
            # Tiempo de parada agotado: nuevo destino
            self.target = self._random_position_in_scene()
            self.state = "moving"

        # Estado moving (ya sea desde antes o recien cambiado)
        max_step = SPEED_MPS * SLOT_DURATION_S
        new_pos = advance_towards(self.position, self.target, max_step)
        self.position = new_pos
        if new_pos == self.target:
            # Hemos llegado al destino: paramos hasta un slot futuro aleatorio.
            self.state = "stopped"
            self.stopped_until_slot = self._random_stop_slots(from_slot=current_slot)

    def _on_connect(self, client, userdata, flags, rc):
        print("[{0}] Conectado, rc={1}, pos=({2:.2f},{3:.2f},{4:.2f})".format(
            self.watch_id, rc, self.position[0], self.position[1], self.position[2]))
        client.subscribe("uwb/schedule")
        # Registrar posicion inicial (slot_num = -1 indica "antes del primer slot")
        _log_position(self.watch_id, -1, self.position, self.state, self.target)

    def _on_message(self, client, userdata, msg):
        if msg.topic != "uwb/schedule":
            return
        try:
            payload = json.loads(msg.payload.decode())
        except Exception:
            return

        slot_num = payload.get("slot_num", -1)
        assignments = payload.get("assignments", {})
        my_anchor = assignments.get(self.watch_id)

        with self.lock:
            if slot_num <= self.last_handled_slot:
                return

            # Avanzar el movimiento tantas veces como slots hayan transcurrido
            # desde el ultimo procesado. Esto cubre dos casos:
            #  1) Caso normal: last_handled_slot = slot_num - 1, un solo paso.
            #  2) Caso de conexion tardia: el reloj se ha conectado despues de
            #     que el scheduler ya llevaba varios slots publicados, o se
            #     ha perdido mensajes. Ejecutamos el movimiento correspondiente
            #     a cada slot que no procesamos para que la trayectoria del
            #     reloj no dependa de cuando se conecto al broker (esencial
            #     para reproducibilidad entre ejecuciones).
            for k in range(self.last_handled_slot + 1, slot_num + 1):
                self._advance_movement(current_slot=k)

            self.last_handled_slot = slot_num
            pos_snapshot = self.position
            state_snapshot = self.state
            target_snapshot = self.target

            # Precomputar el resultado del rangeo aqui, dentro del lock, para
            # que el consumo del RNG de sesion (rng_session, para n_samples)
            # ocurra siempre en el orden determinista del thread de Paho. El
            # rng_session esta separado del rng_move precisamente para que el
            # numero de exitos (que depende del scheduler, externo y no
            # determinista) no afecte al flujo de aleatoriedad del movimiento.
            session_data = None
            if my_anchor is not None:
                anchor_pos = ANCHOR_POSITIONS.get(my_anchor)
                if anchor_pos is None:
                    distance_to_anchor = float("inf")
                    in_range = False
                else:
                    distance_to_anchor = distance(pos_snapshot, anchor_pos)
                    in_range = is_in_range(distance_to_anchor)

                if in_range:
                    n_samples = self.rng_session.randint(N_SAMPLES_OK_MIN, N_SAMPLES_OK_MAX)
                    mean_m = round(distance_to_anchor, 2)
                else:
                    n_samples = 0
                    mean_m = None

                session_data = (distance_to_anchor, n_samples, mean_m)

        # Log fuera del lock para no bloquear otros threads durante la E/S.
        _log_position(self.watch_id, slot_num,
                      pos_snapshot, state_snapshot, target_snapshot)

        if my_anchor is None:
            # Sin asignacion: solo movimiento y log, ya hechos arriba.
            return

        # Con asignacion: lanzar sesion en un thread aparte para no bloquear
        # el callback de Paho. La sesion solo publica el resultado ya calculado;
        # NO toca el RNG ni el estado del reloj.
        distance_to_anchor, n_samples, mean_m = session_data
        threading.Thread(
            target=self._simulate_session,
            args=(slot_num, my_anchor, distance_to_anchor, n_samples, mean_m),
            daemon=True
        ).start()

    def _simulate_session(self, slot_num, anchor, distance_to_anchor, n_samples, mean_m):
        """Solo simula la latencia de la sesion UWB real y publica el resultado.
        NO consume el RNG del reloj ni modifica su estado: todo eso se hizo
        antes, dentro del thread de Paho bajo lock, para preservar el orden
        determinista del consumo de aleatoriedad."""
        time.sleep(SESSION_DELAY_S)

        topic = "uwb/range_result/{0}/{1}".format(self.watch_id, anchor)
        payload = {
            "watch_id": self.watch_id,
            "anchor": anchor,
            "n_samples": n_samples,
            "mean_m": mean_m,
            "ts": now_ms(),
        }
        try:
            self.client.publish(topic, json.dumps(payload))
            outcome = "OK ({0} muestras)".format(n_samples) if n_samples > 0 else "FALLO"
            if VERBOSE:
                print("[{0}] Slot {1} contra {2} → {3}  d={4:.2f}m  (umbral={5}m)".format(
                    self.watch_id, slot_num, anchor, outcome, distance_to_anchor, MAX_RANGE_M))
            else:
                print("[{0}] Slot {1} contra {2} → {3}".format(
                    self.watch_id, slot_num, anchor, outcome))
        except Exception as e:
            print("[{0}] Error publicando resultado: {1}".format(self.watch_id, e))

    def _heartbeat_loop(self):
        topic = "uwb/watch_heartbeat/{0}".format(self.watch_id)
        while True:
            try:
                self.client.publish(topic, json.dumps({"ts": now_ms()}))
            except Exception as e:
                print("[{0}] Heartbeat fallo: {1}".format(self.watch_id, e))
            time.sleep(HEARTBEAT_INTERVAL_S)

    def start(self):
        self.client.connect(MQTT_BROKER, MQTT_PORT, keepalive=15)
        self.client.loop_start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()


def print_scene_summary():
    print("[TEST] Escenario: x=[{0},{1}] y=[{2},{3}] z=[{4},{5}]".format(
        SCENE_X_MIN, SCENE_X_MAX, SCENE_Y_MIN, SCENE_Y_MAX,
        SCENE_Z_MIN, SCENE_Z_MAX))
    print("[TEST] Anclas:")
    for mac, pos in sorted(ANCHOR_POSITIONS.items()):
        print("         {0}: ({1:.2f},{2:.2f},{3:.2f})".format(mac, *pos))
    print("[TEST] Modelo de fallo: umbral duro a {0}m".format(MAX_RANGE_M))
    print("[TEST]   exito si distancia <= {0}m, fallo en caso contrario".format(MAX_RANGE_M))
    print("[TEST] Movimiento: ir a destino aleatorio -> parar -> repetir")
    print("[TEST]   velocidad: {0} m/s (recorre {1:.1f}m por slot)".format(
        SPEED_MPS, SPEED_MPS * SLOT_DURATION_S))
    print("[TEST]   tiempo parado en destino: {0}-{1}s aleatorio".format(
        STOP_TIME_MIN_S, STOP_TIME_MAX_S))


def main():
    print("[TEST] Lanzando {0} relojes simulados".format(len(WATCHES)))
    print("[TEST] Broker: {0}:{1}".format(MQTT_BROKER, MQTT_PORT))
    if SEED is not None:
        print("[TEST] Semilla aleatoria: {0}".format(SEED))
    print_scene_summary()
    _init_positions_csv()
    print()

    sims = []
    for w in WATCHES:
        sim = WatchSimulator(w)
        sim.start()
        sims.append(sim)
        time.sleep(0.1)  # pequeno escalonado para no saturar la conexion

    print()
    print("[TEST] Todos los relojes activos. Pulsa Ctrl+C para parar.")
    print()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print()
        print("[TEST] Terminando...")


if __name__ == "__main__":
    main()