import json
import os
import sqlite3
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

DB = "/data/tani.db"
MQTT_HOST = "mqtt"
MQTT_PORT = 8883
MQTT_USER = "sensoradmin"
MQTT_PASSWORD = os.environ.get("MQTT_PASSWORD")
TOPIC = "kebun/+/sensor"


def simpan_data(data):
    node = str(data["node"])
    nomor = int(node[1:])

    if not node.startswith("N") or not 1 <= nomor <= 50:
        raise ValueError("Identitas node tidak valid")

    suhu = float(data["suhu"])
    kelembapan = float(data.get("kelembapan", data.get("kelembapan_udara")))
    waktu = data.get("waktu") or datetime.now(timezone.utc).isoformat()

    zona = "ABCD"[min((nomor - 1) // 13, 3)]

    con = sqlite3.connect(DB, timeout=10)

    try:
        con.execute(
            """INSERT OR IGNORE INTO node
               (id_node, zona, keterangan, baterai)
               VALUES (?, ?, ?, ?)""",
            (node, zona, f"Node sensor MQTT {node}", 100)
        )

        con.execute(
            """INSERT INTO pembacaan
               (id_node, waktu, suhu, kelembapan_udara,
                kelembapan_tanah, cahaya)
               VALUES (?, ?, ?, ?, NULL, NULL)""",
            (node, waktu, suhu, kelembapan)
        )

        con.commit()
    finally:
        con.close()


def saat_terhubung(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("Terhubung ke broker MQTT.", flush=True)
        client.subscribe(TOPIC, qos=1)
        print(f"Berlangganan topik: {TOPIC}", flush=True)
    else:
        print(f"Koneksi MQTT gagal: {reason_code}", flush=True)


def saat_pesan(client, userdata, message):
    try:
        data = json.loads(message.payload.decode("utf-8"))
        simpan_data(data)
        print(
            f"Data tersimpan: {data['node']} | "
            f"Suhu: {data['suhu']} | "
            f"Kelembapan: {data['kelembapan']}",
            flush=True
        )
    except Exception as error:
        print(f"Gagal memproses pesan: {error}", flush=True)


if not MQTT_PASSWORD:
    raise SystemExit("MQTT_PASSWORD belum diatur.")

client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    client_id="gateway-mqtt-bridge"
)

client.username_pw_set(MQTT_USER, MQTT_PASSWORD)
client.tls_set(ca_certs="/certs/ca.crt")
client.on_connect = saat_terhubung
client.on_message = saat_pesan

print("Memulai MQTT Gateway Bridge...", flush=True)
client.connect(MQTT_HOST, MQTT_PORT, 60)
client.loop_forever()
