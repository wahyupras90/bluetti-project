#!/usr/bin/env python3
"""
automation.py — Bluetti Elite 200 V2 Automation
v3.3 - masuk malam ~90% supaya semalaman minimal 80% (cadangan PLN padam), PLN padam siang pun AC ON, batas siang ikut prakiraan matahari
v3.2 - A2 selalu aktif, deteksi data basi, kalibrasi SOC tiap 7 hari (A8)
"""

import os
import json
import time
import logging
import threading
import urllib.request
from datetime import datetime
import paho.mqtt.client as mqtt

# ================================================================
# KONFIGURASI
# ================================================================
MQTT_BROKER  = "127.0.0.1"
MQTT_PORT    = 1883
DEVICE_NAME  = "PR200V2-2551110318791"

TOPIC_SOC    = f"bluetti/state/{DEVICE_NAME}/total_battery_percent"
TOPIC_PV     = f"bluetti/state/{DEVICE_NAME}/dc_input_power"
TOPIC_AC_OUT = f"bluetti/state/{DEVICE_NAME}/ac_output_power"
TOPIC_GRID_V = f"bluetti/state/{DEVICE_NAME}/ac_input_voltage"
TOPIC_AC_ON  = f"bluetti/state/{DEVICE_NAME}/ac_output_on"
TOPIC_CMD    = f"bluetti/command/{DEVICE_NAME}/ac_output_on"

LOG_FILE       = os.path.expanduser("~/bluetti_log.txt")
LAST_RULE_FILE = os.path.expanduser("~/bluetti_last_rule.txt")
PAUSE_FLAG     = "/tmp/automation_paused"

DEBOUNCE_SEC   = 120
STALE_SEC      = 300   # data lebih tua dari ini dianggap basi
GRID_NORMAL_V  = 180   # PLN rumah kadang 190-200 V; saat padam terbaca 0
GRID_STABIL_SEC = 180  # PLN harus stabil selama ini sebelum AC dimatikan lagi (A7/A8), cegah hidup-mati berulang
GRID_PADAM_SEC = 10    # PLN harus mati selama ini sebelum dianggap padam; kedipan diabaikan
A6_RESUME_SOC  = 45    # setelah A2, A6 baru boleh ON lagi di SOC ini

# Kalibrasi SOC (A8): AC ditahan OFF siang hari sampai baterai penuh
CALIB_FILE     = os.path.expanduser("~/bluetti_last_calibration.txt")
CALIB_START_FILE = os.path.expanduser("~/bluetti_calibration_start.txt")
CALIB_DAYS     = 7      # persen mulai meleset sekitar 4 hari sesudah penuh
CALIB_TRY_DAYS = 3     # belum penuh setelah 3 hari: berhenti, coba lagi minggu berikutnya
CALIB_HOLD_SEC = 1800  # SOC harus bertahan 100% selama ini

# Cadangan malam minimal 80%. Baterai turun sendiri ~4% semalam, sisanya cadangan untuk prakiraan meleset.
NIGHT_SOC      = 90    # AC OFF di SOC ini pada sore/malam
DAY_MIN_SOC    = 50    # batas terendah siang hari walaupun prakiraan cerah
DAY_ON_GAP     = 10    # AC baru ON lagi bila SOC sekian persen di atas batas siang
DAY_ON_MIN     = 55
WH_PER_PCT     = 25    # Wh panel untuk menaikkan SOC 1% (data Nov-Des 2026)
KWH_PER_IRR    = 0.715 # panel 715 Wp
BATAS_FILE     = "/tmp/bluetti_batas.txt"  # dibaca chart_server.py
FORECAST_URL   = ("https://api.open-meteo.com/v1/forecast?latitude=-7.88&longitude=110.31"
                  "&hourly=shortwave_radiation&timezone=Asia%2FJakarta&forecast_days=1")
# Bagian prakiraan yang benar-benar masuk baterai sejak jam itu sampai sore (data Nov-Des 2026, sisi hati-hati)
FORECAST_REAL  = [(6, .60), (8, .57), (10, .52), (12, .45), (13, .40), (14, .25), (15, .12), (16, .05), (18, 0)]
# W/m2 per jam bila prakiraan tidak bisa diambil: anggap hari berawan
IRR_BERAWAN    = {6: 20, 7: 110, 8: 250, 9: 380, 10: 470, 11: 520, 12: 520, 13: 460, 14: 360, 15: 240, 16: 120, 17: 30}

# ================================================================
# LOGGING
# ================================================================
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__)

# ================================================================
# STATE & TIMERS
# ================================================================
state = {
    "soc": None, "pv": None, "ac_out": None, "grid_v": None, "ac_on": None,
}

_updated = {}  # waktu terakhir tiap data diterima
_mulai = None  # waktu evaluasi pertama

_last_trigger = {f"A{i}": float("-inf") for i in ["2", "3", "4s", "5", "6", "7", "8"]}
_a6_triggered = False
_forecast = (None, {})  # (tanggal, {jam: W/m2})
_a2_lock = False
_grid_outage = False
_stale_logged = False
_calib_date = None
_calib_start = None   # hari pertama percobaan kalibrasi yang belum berhasil
_timers = {"A2": None, "A4": None, "GRID": None, "PADAM": None, "CALIB": None}

def now_sec(): return time.monotonic()  # tidak terpengaruh lompatan jam NTP
def ac_is_on(): return state["ac_on"] == "ON"
def ac_is_off(): return state["ac_on"] == "OFF"  # None = belum diketahui, bukan OFF
def debounce_ok(rule): return (now_sec() - _last_trigger[rule]) > DEBOUNCE_SEC
def is_fresh(key): return key in _updated and (now_sec() - _updated[key]) <= STALE_SEC
def is_paused(): return os.path.exists(PAUSE_FLAG)

def is_time_range(start_str, end_str):
    now_str = datetime.now().strftime("%H:%M")
    if start_str <= end_str:
        return start_str <= now_str < end_str
    return start_str <= now_str or now_str < end_str

def check_timer(rule, condition, duration_sec):
    if condition:
        if _timers[rule] is None:
            _timers[rule] = now_sec()
        if (now_sec() - _timers[rule]) >= duration_sec:
            return True
    else:
        _timers[rule] = None
    return False

def reset_timers():
    """Buang hitungan timer selain A2 (saat pause / data basi)."""
    for rule in _timers:
        if rule != "A2": _timers[rule] = None

def log_warning(msg):
    log.warning(msg)
    try:
        with open(LOG_FILE, "a") as f:
            f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] WARN {msg}\n\n")
    except OSError as e:
        log.warning(f"File log error: {e}")

def read_date(path):
    try:
        with open(path) as f:
            return datetime.strptime(f.read().strip(), "%Y-%m-%d").date()
    except (OSError, ValueError):
        return None

def write_date(path, value):
    try:
        with open(path, "w") as f: f.write(f"{value or ''}\n")
    except OSError as e:
        log.warning(f"File kalibrasi error: {e}")

def load_calibration():
    global _calib_date, _calib_start
    _calib_date = read_date(CALIB_FILE)  # None = belum tercatat, perlu kalibrasi
    _calib_start = read_date(CALIB_START_FILE)

def save_calibration():
    global _calib_date, _calib_start
    today = datetime.now().date()
    if _calib_date == today: return
    _calib_date, _calib_start = today, None
    log.info("Kalibrasi SOC 100% tercatat")
    write_date(CALIB_FILE, today)
    write_date(CALIB_START_FILE, None)

def start_calibration():
    """Catat hari pertama percobaan; tersimpan di berkas agar tahan restart."""
    global _calib_start
    if _calib_start is None:
        _calib_start = datetime.now().date()
        write_date(CALIB_START_FILE, _calib_start)

def calibration_due():
    today = datetime.now().date()
    if _calib_date and 0 <= (today - _calib_date).days < CALIB_DAYS: return False
    # Tiap minggu sejak hari pertama: 3 hari mencoba, 4 hari istirahat
    return _calib_start is None or (today - _calib_start).days % 7 < CALIB_TRY_DAYS

def fetch_forecast():
    """Ambil prakiraan radiasi hari ini; gagal = pakai yang terakhir untuk tanggal yang sama."""
    global _forecast
    with urllib.request.urlopen(FORECAST_URL, timeout=15) as r:
        h = json.load(r)["hourly"]
    irr = {int(t[11:13]): float(v) for t, v in zip(h["time"], h["shortwave_radiation"]) if v is not None}
    if all(j in irr for j in range(6, 18)):
        _forecast = (datetime.strptime(h["time"][0][:10], "%Y-%m-%d").date(), irr)

def forecast_loop():
    while True:
        try:
            fetch_forecast()
        except Exception as e:
            log.warning(f"Prakiraan gagal diambil: {e}")
        time.sleep(1800)

def day_floor():
    """SOC terendah sekarang supaya sisa matahari masih cukup mengisi ke NIGHT_SOC."""
    now = datetime.now()
    jam = now.hour + now.minute / 60
    if not 6 <= jam < 18: return NIGHT_SOC
    irr = _forecast[1] if _forecast[0] == now.date() else IRR_BERAWAN
    sisa = irr[now.hour] * (1 - now.minute / 60) + sum(irr[j] for j in range(now.hour + 1, 18))
    for (a, p), (b, q) in zip(FORECAST_REAL, FORECAST_REAL[1:]):
        if a <= jam < b:
            nyata = p + (q - p) * (jam - a) / (b - a)
    return round(min(NIGHT_SOC, max(DAY_MIN_SOC, NIGHT_SOC - sisa * KWH_PER_IRR * nyata / WH_PER_PCT)))

def write_batas(val):
    try:
        with open(BATAS_FILE, "w") as f: f.write(str(val))
    except OSError: pass

def write_log(rule_id, rule_name, detail_lines, action):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    header = f"[{ts}] {rule_id} {rule_name}"
    log.info(header)
    for line in detail_lines: log.info(f"  {line}")
    log.info(f"  → {action}")
    try:
        with open(LOG_FILE, "a") as f:
            f.write(f"{header}\n" + "\n".join([f"  {l}" for l in detail_lines]) + f"\n  → {action}\n\n")
        with open(LAST_RULE_FILE, "w") as f:
            f.write(f"{rule_id} {rule_name} {datetime.now().strftime('%H:%M')}\n")
    except Exception as e:
        log.warning(f"File log error: {e}")

_client = None
def send_ac(value):
    # state["ac_on"] hanya berubah dari laporan perangkat, supaya perintah
    # yang hilang diulang setelah debounce.
    if _client:
        _client.publish(TOPIC_CMD, value)
        log.info(f"  CMD → AC {value}")

def trigger(rule_id, name, details, action, val):
    write_log(rule_id, name, details, action)
    send_ac(val)
    _last_trigger[rule_id] = now_sec()

# ================================================================
# EVALUASI RULE
# ================================================================
def check_rules():
    global _a6_triggered, _a2_lock, _grid_outage, _stale_logged, _mulai
    if _mulai is None: _mulai = now_sec()
    soc = state["soc"]

    # Peringatan data basi dicatat lebih dulu, supaya tidak tertutup oleh A2
    basi = not (is_fresh("soc") and is_fresh("ac_on"))
    # Tenggang STALE_SEC sejak mulai, karena data pertama butuh waktu untuk masuk
    if basi and not _stale_logged and not is_paused() and now_sec() - _mulai > STALE_SEC:
        _stale_logged = True
        log_warning(f"DATA BASI > {STALE_SEC // 60} menit — rule ditahan, cek Bluetooth/MQTT")
    elif _stale_logged and not basi:
        _stale_logged = False
        log_warning("Data normal kembali")

    # 1. PROTEKSI ABSOLUT — tetap aktif saat pause, jam salah, atau status AC belum diketahui
    if check_timer("A2", soc is not None and soc <= 40, 30):
        if not ac_is_off() and debounce_ok("A2"):
            _a6_triggered = False; _a2_lock = True
            if _stale_logged:  # tetap dicoba, tanpa memenuhi log
                send_ac("OFF"); _last_trigger["A2"] = now_sec()
            else:
                trigger("A2", "BATT LOW", [f"SOC={soc:.0f}% stabil 30s"], "AC OFF", "OFF")
        return

    if is_paused():
        reset_timers()
        return
    if datetime.now().year < 2026:
        log.warning("JAM TIDAK VALID — belum sync NTP, otomasi dibekukan")
        reset_timers()
        return

    if basi:
        reset_timers()
        return

    grid = state["grid_v"] if is_fresh("grid_v") else None
    is_malam = is_time_range("15:30", "06:00")

    if soc >= A6_RESUME_SOC: _a2_lock = False
    # Mulai dihitung di 100%, lalu turun ke 99% masih dianggap penuh
    if check_timer("CALIB", soc >= (100 if _timers["CALIB"] is None else 99), CALIB_HOLD_SEC): save_calibration()

    grid_stabil = check_timer("GRID", grid is not None and grid >= GRID_NORMAL_V, GRID_STABIL_SEC)
    padam = check_timer("PADAM", grid is not None and grid < 150, GRID_PADAM_SEC)
    if padam: _grid_outage = True
    elif grid_stabil: _grid_outage = False

    # 2. PLN PADAM (siang maupun malam): baterai menyala sampai A2
    if padam and soc >= 41:
        if ac_is_off() and not _a2_lock and debounce_ok("A6"):
            _a6_triggered = True
            trigger("A6", "GRID DOWN", [f"GRID={grid:.0f}V", f"SOC={soc:.0f}%"], "AC ON", "ON")
        return

    if grid_stabil and _a6_triggered:
        if not is_malam or ac_is_off():
            _a6_triggered = False  # sudah OFF, atau PLN pulih siang: rule siang yang berlaku
        else:
            if debounce_ok("A7"):
                trigger("A7", "GRID UP", [f"GRID={grid:.0f}V stabil {GRID_STABIL_SEC}s"], "AC OFF", "OFF")
            return

    if is_malam and soc <= NIGHT_SOC:
        if ac_is_on() and debounce_ok("A5") and grid_stabil:
            trigger("A5", "NIGHT OFF", [f"SOC={soc:.0f}% <= {NIGHT_SOC}%"], "AC OFF", "OFF")
        return

    # KALIBRASI MINGGUAN: tahan AC OFF sampai penuh; dilewati saat PLN padam
    if not is_malam and calibration_due() and grid is not None and not _grid_outage:
        start_calibration()
        check_timer("A4", False, 600)
        if ac_is_on() and debounce_ok("A8"):
            trigger("A8", "CALIBRATE", [f"SOC={soc:.0f}% → 100%"], "AC OFF", "OFF")
        return

    # 3. FASE SIANG: pakai baterai selama sisa matahari masih cukup untuk mengisi lagi
    if is_malam or _grid_outage:
        check_timer("A4", False, 300)
        return
    batas = day_floor()
    if check_timer("A4", ac_is_on() and soc <= batas, 300):
        if debounce_ok("A4s"):
            trigger("A4s", "DAY OFF", [f"SOC={soc:.0f}% <= batas {batas}% selama 5m"], "AC OFF", "OFF")
    elif ac_is_off() and soc >= min(100, max(batas + DAY_ON_GAP, DAY_ON_MIN)) and debounce_ok("A3"):
        trigger("A3", "DAY ON", [f"SOC={soc:.0f}% (batas {batas}%)"], "AC ON", "ON")

# ================================================================
# MQTT CALLBACKS
# ================================================================
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        client.subscribe([(TOPIC_SOC,0), (TOPIC_PV,0), (TOPIC_AC_OUT,0), (TOPIC_GRID_V,0), (TOPIC_AC_ON,0)])
        log.info(f"Connected & Subscribed to {DEVICE_NAME}")

def on_message(client, userdata, msg):
    # Hanya menyimpan data; rule dievaluasi berkala di main()
    try:
        payload = msg.payload.decode().strip()
        if msg.topic == TOPIC_AC_ON:
            key, val = "ac_on", payload.upper()
            if val not in ("ON", "OFF"): return
        else:
            key = {TOPIC_SOC: "soc", TOPIC_PV: "pv", TOPIC_AC_OUT: "ac_out", TOPIC_GRID_V: "grid_v"}.get(msg.topic)
            val = float(payload)
            if key == "soc" and not 0 <= val <= 100: return   # pembacaan rusak (pernah 12338%), pakai nilai terakhir
    except ValueError:
        return
    if key is None: return
    state[key] = val
    _updated[key] = now_sec()

def main():
    global _client
    log.info("BLUETTI AUTOMATION v3.3")
    load_calibration()
    _client = mqtt.Client()
    _client.on_connect, _client.on_message = on_connect, on_message
    _client.connect(MQTT_BROKER, MQTT_PORT, 60)
    _client.loop_start()
    threading.Thread(target=forecast_loop, daemon=True).start()
    n = 0
    while True:
        check_rules()
        if n % 30 == 0: write_batas(day_floor())
        n += 1
        time.sleep(2)

if __name__ == "__main__":
    main()
