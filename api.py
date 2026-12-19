#!/usr/bin/env python3
"""API Gateway Smart Farming - praktikum Sistem Operasi Kelas C.

Menerima data dari node sensor (disimulasikan), menyimpannya, dan mengendalikan aktuator
(pompa dan katup irigasi). Hanya memakai pustaka standar Python. Setiap permintaan
dilayani satu thread (ThreadingHTTPServer), sehingga dapat diamati dengan ps/htop.

Endpoint:
  GET  /api/status                  informasi gateway (PID, jumlah thread)
  GET  /api/node                    daftar node beserta pembacaan terakhir
  GET  /api/data?node=N01&limit=20  riwayat pembacaan sebuah node
  POST /api/sensor                  kirim pembacaan, JSON {"node","suhu","kelembapan_udara","kelembapan_tanah","cahaya"}
  GET  /api/aktuator                status pompa dan katup
  POST /api/aktuator                ubah aktuator, JSON {"id": "POMPA-A", "aksi": "nyala|mati|buka|tutup"}
"""
import json
import os
import socket
import sqlite3
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

DB = os.environ.get("TANI_DB", "/data/tani.db")
HOST = os.environ.get("TANI_HOST", "0.0.0.0")
PORT = int(os.environ.get("TANI_PORT", "5000"))
DELAY_MS = int(os.environ.get("TANI_DELAY_MS", "10"))  # simulasi waktu proses per permintaan
KENDALI_LOCK = threading.Lock()                        # satu perintah aktuator pada satu waktu
AKSI = {"pompa": {"nyala": "nyala", "mati": "mati"}, "katup": {"buka": "terbuka", "tutup": "tertutup"}}


def db():
    con = sqlite3.connect(DB, timeout=10)
    con.row_factory = sqlite3.Row
    return con


def sekarang():
    return datetime.now().isoformat(timespec="seconds")


class Handler(BaseHTTPRequestHandler):
    server_version = "GatewayTani/1.0"

    def kirim(self, kode, data):
        body = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(kode)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print(f"{self.address_string()} {fmt % args}", flush=True)

    def baca_json(self):
        panjang = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(panjang) or b"{}")

    def do_GET(self):
        url = urlparse(self.path)
        q = parse_qs(url.query)
        time.sleep(DELAY_MS / 1000)
        if url.path == "/api/status":
            return self.kirim(200, {"layanan": "Gateway Smart Farming", "host": socket.gethostname(),
                                    "pid": os.getpid(), "thread_aktif": threading.active_count(),
                                    "thread_ini": threading.current_thread().name, "waktu": sekarang()})
        con = db()
        try:
            if url.path == "/api/node":
                rows = []
                for n in con.execute("SELECT * FROM node ORDER BY id_node"):
                    d = dict(n)
                    last = con.execute("SELECT waktu, suhu, kelembapan_udara, kelembapan_tanah, cahaya "
                                       "FROM pembacaan WHERE id_node=? ORDER BY id DESC LIMIT 1",
                                       (n["id_node"],)).fetchone()
                    d["terakhir"] = dict(last) if last else None
                    d["perlu_siram"] = bool(
                        last and last["kelembapan_tanah"] is not None
                        and last["kelembapan_tanah"] < 30
                    )
                    rows.append(d)
                return self.kirim(200, rows)
            if url.path == "/api/data":
                node = q.get("node", ["N01"])[0]
                limit = min(int(q.get("limit", ["20"])[0]), 500)
                rows = [dict(r) for r in con.execute(
                    "SELECT waktu, suhu, kelembapan_udara, kelembapan_tanah, cahaya FROM pembacaan "
                    "WHERE id_node=? ORDER BY id DESC LIMIT ?", (node, limit))]
                return self.kirim(200, {"node": node, "data": rows})
            if url.path == "/api/aktuator":
                return self.kirim(200, [dict(r) for r in con.execute("SELECT * FROM aktuator ORDER BY id_aktuator")])
        finally:
            con.close()
        self.kirim(404, {"galat": "Endpoint tidak dikenal"})

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            data = self.baca_json()
        except ValueError:
            return self.kirim(400, {"galat": "Body harus JSON"})
        if path == "/api/sensor":
            try:
                nilai = (data["node"], sekarang(), float(data["suhu"]), float(data["kelembapan_udara"]),
                         float(data["kelembapan_tanah"]), int(data["cahaya"]))
            except (KeyError, ValueError, TypeError):
                return self.kirim(400, {"galat": "Wajib: node, suhu, kelembapan_udara, kelembapan_tanah, cahaya"})
            con = db()
            try:
                if not con.execute("SELECT 1 FROM node WHERE id_node=?", (nilai[0],)).fetchone():
                    return self.kirim(404, {"galat": "Node tidak dikenal"})
                con.execute("INSERT INTO pembacaan (id_node, waktu, suhu, kelembapan_udara, kelembapan_tanah, "
                            "cahaya) VALUES (?,?,?,?,?,?)", nilai)
                con.commit()
            finally:
                con.close()
            return self.kirim(201, {"pesan": "Data diterima", "node": nilai[0]})
        if path == "/api/aktuator":
            ida, aksi = data.get("id", ""), data.get("aksi", "")
            with KENDALI_LOCK:  # critical section: baca status lalu ubah (Pertemuan 6-7)
                con = db()
                try:
                    a = con.execute("SELECT * FROM aktuator WHERE id_aktuator=?", (ida,)).fetchone()
                    if not a:
                        return self.kirim(404, {"galat": "Aktuator tidak dikenal"})
                    baru = AKSI[a["jenis"]].get(aksi)
                    if not baru:
                        return self.kirim(400, {"galat": f"Aksi untuk {a['jenis']}: {', '.join(AKSI[a['jenis']])}"})
                    time.sleep(0.05)  # simulasi waktu relai bekerja
                    con.execute("UPDATE aktuator SET status=?, diubah=? WHERE id_aktuator=?", (baru, sekarang(), ida))
                    con.execute("INSERT INTO log_kendali (id_aktuator, aksi) VALUES (?,?)", (ida, aksi))
                    con.commit()
                finally:
                    con.close()
            return self.kirim(200, {"pesan": "Perintah dijalankan", "id": ida, "status": baru})
        self.kirim(404, {"galat": "Endpoint tidak dikenal"})


if __name__ == "__main__":
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Gateway Smart Farming berjalan di http://{HOST}:{PORT} (PID {os.getpid()}), DB={DB}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
