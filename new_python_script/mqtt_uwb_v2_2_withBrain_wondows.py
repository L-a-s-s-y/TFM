#!/usr/bin/env python3
import os
import time
import json
import threading
from datetime import datetime
import subprocess
import random

import paho.mqtt.client as mqtt
VENV_PYTHON = os.path.join(".","venv","Scripts","python.exe")
DEFAULT_PORT = "COM6"
SERIAL_PORT = os.environ.get("UWB_SERIAL_PORT",DEFAULT_PORT)

# --- CONFIGURACIÓN ---
MQTT_BROKER   = "192.168.178.47"
MQTT_PORT     = 1883
#SERIAL_PORT   = "/dev/ttyACM0"
MY_MAC        = "00:01"


REQUEST_TOPIC = "uwb/range_request"
ACK_TOPIC     = f"uwb/range_ack/{MY_MAC}"

HEARTBEAT_T = 4

# Lock de "ocupado": solo una sesión UWB a la vez porque compartimos /dev/ttyACM0
busy_lock = threading.Lock()

def _heartbeat_loop(client):
    while True:
        try:
            client.publish("uwb/anchor_heartbeat/{0}".format(MY_MAC),
                           json.dumps({"ts": int(time.time() * 1000)}))
        except Exception as e:
            print("[WARN] Heartbeat fallo: {0}".format(e))
        time.sleep(HEARTBEAT_T)

def key_file_time():
    # Días desde Epoch
    return str(int(time.time() // (60 * 60 * 24)))

def on_connect(client, userdata, flags, rc):
    print(f"[MQTT] Conectado al broker con código {rc}")
    client.subscribe(REQUEST_TOPIC)

def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode())
        if not isinstance(payload, dict):
            print(f"[WARN] Payload no es objeto JSON: {payload!r}")
            return
        responder = payload.get("target", "").upper()
        controller_mac = payload.get("controller_mac", "").upper()
        watch_id = payload.get("watch_id", "")
        session_id = payload.get("session_id", 42)
    except json.JSONDecodeError as e:
        print(f"[WARN] Payload no es JSON válido: {e}")
        return
    except Exception as e:
        print(f"[WARN] Error parseando payload: {e}")
        return

    if responder != MY_MAC:
        # silencioso — no imprimimos ignorados para no saturar el log
        return
    if not controller_mac:
        print("[WARN] Petición sin controller_mac, descartada")
        return
    
    # TEST LOCKS
    # if random.random() < 0.5:  # 50% de probabilidad de rechazo
    #     print(f"[DEBUG] FORZANDO BUSY (simulado), rechazando petición de {watch_id}/{controller_mac}")
    #     try:
    #         client.publish(ACK_TOPIC, json.dumps({"ready": False, "reason": "busy"}))
    #     except Exception as e:
    #         print(f"[ERROR] No se pudo publicar NACK: {e}")
    #     return

    # ¿Estamos libres para aceptar una sesión nueva?
    if not busy_lock.acquire(blocking=False):
        print(f"[MQTT] Ocupado, rechazando petición de {watch_id}/{controller_mac}")
        try:
            client.publish(ACK_TOPIC, json.dumps({"ready": False, "reason": "busy"}))
        except Exception as e:
            print(f"[ERROR] No se pudo publicar NACK: {e}")
        return

    # ACK inmediato — liberamos el loop MQTT y lanzamos el ranging en background
    print(f"[MQTT] Petición aceptada de {watch_id}/{controller_mac}, session_id={session_id}")
    try:
        client.publish(ACK_TOPIC, json.dumps({"ready": True}))
    except Exception as e:
        print(f"[ERROR] No se pudo publicar ACK: {e}")
        busy_lock.release()
        return

    # Disparar el subprocess en un thread y volver inmediatamente
    threading.Thread(
        target=_run_ranging_and_release,
        args=(controller_mac,watch_id,session_id),
        daemon=True
    ).start()

# Ejecuta la sesión de ranging y libera el busy_lock al terminar.
def _run_ranging_and_release(controller_mac, watch_id, session_id):
    try:
        _run_ranging(controller_mac,watch_id,session_id)
    except Exception as e:
        print(f"[ERROR] Worker: {e}")
    finally:
        busy_lock.release()

def _run_ranging(controller_mac, watch_id, session_id):
    cmd = [
        VENV_PYTHON, "run_fira_twr.py",
        "-p", SERIAL_PORT,
        "--mac", MY_MAC,
        "--dest-mac", controller_mac,
        "--session", str(session_id),
        "--controlee",
        #"--time", "4"
        "--time", "2"
    ]
    print(cmd)
    os.makedirs("data", exist_ok=True)
    filename = f"data/{key_file_time()}.1.tsv"

    result = subprocess.run(cmd, capture_output=True, text=True)
    output = result.stdout.splitlines()
    if result.stderr:
        print("[WARN] STDERR:", result.stderr.strip())

    # Parsear bloques
    blocks, current_block = [], []
    for line in output:
        line = line.strip()
        if line.startswith("# Ranging Data:"):
            if current_block:
                blocks.append(current_block)
            current_block = [line]
        elif current_block:
            current_block.append(line)
    if current_block:
        blocks.append(current_block)

    ok_count = not_ok_count = 0
    status_summary = {}

    with open(filename, "a") as datafile:
        if os.stat(filename).st_size == 0:
            #datafile.write("timestamp\tdistance_cm\trssi_dbm\tcontroller_mac\n")
            datafile.write("timestamp\tdistance_cm\trssi_dbm\twatch_id\tcontroller_mac\tsession_id\n")
        for block in blocks:
            status = next((l for l in block if "status:" in l), "status: <missing>")
            status_val = status.split(":", 1)[1].strip() if ":" in status else "?"
            status_summary[status_val] = status_summary.get(status_val, 0) + 1

            if "Ok" in status:
                dist_line = next((l for l in block if "distance:" in l), "")
                rssi_line = next((l for l in block if "rssi:" in l), "")
                try:
                    distance  = float(dist_line.split(":")[1].replace("cm","").strip())
                    rssi      = float(rssi_line.split(":")[1].replace("dBm","").strip())
                    timestamp = datetime.now().isoformat()
                    #datafile.write(f"{timestamp}\t{distance}\t{rssi}\t{controller_mac}\n")
                    datafile.write(f"{timestamp}\t{distance}\t{rssi}\t{watch_id}\t{controller_mac}\t{session_id}\n")
                    ok_count += 1
                except Exception as e:
                    print(f"[WARN] Error procesando bloque válido: {e}")
            else:
                not_ok_count += 1

    print(f"\n[END] Sesión con {watch_id}/{controller_mac} completada.")
    print(f"[INFO] Archivo: {filename}")
    print(f"[INFO] Mediciones OK: {ok_count}, no OK: {not_ok_count}")
    print(f"[INFO] Resumen de status: {status_summary}\n")

# --- MAIN ---
client = mqtt.Client()
client.on_connect = on_connect
client.on_message = on_message

print(f"[MQTT] Conectando a {MQTT_BROKER}:{MQTT_PORT}...")
try:
    client.will_set(
        "uwb/anchor_heartbeat/{0}".format(MY_MAC),
        json.dumps({"ts": 0, "status": "offline"}),
        qos=1,
        retain=False
    )
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=10)
    #client.connect(MQTT_BROKER, MQTT_PORT, 60)
    threading.Thread(target=_heartbeat_loop, args=(client,), daemon=True).start()
    client.loop_forever()
except Exception as e:
    print(f"[ERROR] No se pudo conectar al broker MQTT: {e}")
