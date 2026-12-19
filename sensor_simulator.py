import argparse
import json
import os
import random
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

parser = argparse.ArgumentParser(description="Simulasi 50 node sensor kebun pintar")
parser.add_argument("--nodes", type=int, default=50)
parser.add_argument("--duration", type=int, default=60)
parser.add_argument("--interval", type=float, default=2)
args = parser.parse_args()

if not 1 <= args.nodes <= 50:
    raise SystemExit("Jumlah node harus antara 1 sampai 50.")

username = "sensoradmin"
password = os.environ.get("MQTT_PASSWORD")

if not password:
    raise SystemExit("Variabel MQTT_PASSWORD belum diatur.")

client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    client_id="simulator-50-node"
)
client.username_pw_set(username, password)
client.tls_set(ca_certs="/certs/ca.crt")

print("Menghubungkan ke broker MQTT...")
client.connect("mqtt", 8883, 60)
client.loop_start()

total = 0
berhasil = 0
gagal = 0
pesan_pending = []

print(f"Simulasi dimulai: {args.nodes} node, durasi {args.duration} detik")

try:
    mulai = time.monotonic()

    while time.monotonic() - mulai < args.duration:
        for nomor in range(1, args.nodes + 1):
            if time.monotonic() - mulai >= args.duration:
                break

            data = {
                "node": f"N{nomor:02d}",
                "suhu": round(random.uniform(24, 35), 2),
                "kelembapan": round(random.uniform(45, 90), 2),
                "waktu": datetime.now(timezone.utc).isoformat()
            }

            hasil = client.publish(
                f"kebun/{data['node']}/sensor",
                json.dumps(data),
                qos=1
            )

            pesan_pending.append(hasil)
            total += 1

            if hasil.rc == mqtt.MQTT_ERR_SUCCESS:
                berhasil += 1
            else:
                gagal += 1

        print(
            f"Pesan terkirim: {total} | "
            f"Berhasil: {berhasil} | Gagal: {gagal}"
        )
        time.sleep(args.interval)

    durasi_pengiriman = time.monotonic() - mulai

    print("\nPengiriman selesai.")
    print("Menunggu konfirmasi pesan dari broker...")

    mulai_konfirmasi = time.monotonic()

    for pesan in pesan_pending:
        try:
            pesan.wait_for_publish(timeout=30)
        except RuntimeError:
            pass

    durasi_konfirmasi = time.monotonic() - mulai_konfirmasi
    terkonfirmasi = sum(pesan.is_published() for pesan in pesan_pending)

finally:
    client.loop_stop()
    client.disconnect()

print("\n=== HASIL SIMULASI SENSOR ===")
print(f"Jumlah node                  : {args.nodes}")
print(f"Total pesan                  : {total}")
print(f"Berhasil publish             : {berhasil}")
print(f"Gagal publish                : {gagal}")
print(f"Pesan terkonfirmasi broker   : {terkonfirmasi}")
print(f"Durasi pengiriman            : {durasi_pengiriman:.1f} detik")
print(f"Durasi konfirmasi            : {durasi_konfirmasi:.1f} detik")
print(f"Total durasi                 : {durasi_pengiriman + durasi_konfirmasi:.1f} detik")
