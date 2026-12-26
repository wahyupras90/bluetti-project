#!/usr/bin/env python3
"""
chart_server.py — Bluetti Dashboard (satu halaman: status, kendali, grafik, kesehatan)
Port    : 8080
Service : chart.service
"""

import bisect, gzip, os, csv, json, re, subprocess, threading, urllib.request
from datetime import datetime, timedelta
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
import paho.mqtt.client as mqtt

DC_PI_W = 5  # perkiraan beban Pi di port DC; Bluetti melaporkannya 0 W
CSV_FILE      = "/tmp/bluetti_history.csv"
CSV_DISK      = os.path.expanduser("~/bluetti_history.csv")
LOG_FILE      = os.path.expanduser("~/bluetti_log.txt")
LAST_RULE_FILE= os.path.expanduser("~/bluetti_last_rule.txt")
CALIB_FILE    = os.path.expanduser("~/bluetti_last_calibration.txt")
PAUSE_FLAG    = "/tmp/automation_paused"
DEVICE_NAME   = "PR200V2-2551110318791"
PORT          = 8080
STALE_SEC     = 90
TIME_BALANCE_W= 10

TOPIC_SOC    = f"bluetti/state/{DEVICE_NAME}/total_battery_percent"
TOPIC_PV     = f"bluetti/state/{DEVICE_NAME}/dc_input_power"
TOPIC_AC_OUT = f"bluetti/state/{DEVICE_NAME}/ac_output_power"
TOPIC_GRID_V = f"bluetti/state/{DEVICE_NAME}/ac_input_voltage"
TOPIC_AC_ON  = f"bluetti/state/{DEVICE_NAME}/ac_output_on"
TOPIC_CHG    = f"bluetti/state/{DEVICE_NAME}/total_battery_charge_time"
TOPIC_DCHG   = f"bluetti/state/{DEVICE_NAME}/total_battery_discharge_time"
TOPIC_CMD    = f"bluetti/command/{DEVICE_NAME}/ac_output_on"


def get_system_info():
    """Baca CPU, suhu, RAM, disk, uptime dari sistem."""
    info = {}
    try:
        # Suhu CPU
        with open("/sys/class/thermal/thermal_zone0/temp") as f:
            info["temp"] = round(int(f.read().strip()) / 1000, 1)
    except: info["temp"] = None

    try:
        # CPU usage (baca dua kali selisih 0.5 detik)
        import time
        def read_cpu():
            with open("/proc/stat") as f:
                line = f.readline()
            vals = list(map(int, line.split()[1:]))
            idle = vals[3]
            total = sum(vals)
            return idle, total
        i1, t1 = read_cpu()
        time.sleep(0.5)
        i2, t2 = read_cpu()
        info["cpu"] = round((1 - (i2-i1)/(t2-t1)) * 100, 1)
    except: info["cpu"] = None

    try:
        # RAM
        mem = {}
        with open("/proc/meminfo") as f:
            for line in f:
                k, v = line.split(":")
                mem[k.strip()] = int(v.strip().split()[0])
        total_mb = mem["MemTotal"] // 1024
        avail_mb = mem["MemAvailable"] // 1024
        used_mb  = total_mb - avail_mb
        info["ram_used"] = used_mb
        info["ram_total"] = total_mb
        info["ram_pct"]  = round(used_mb / total_mb * 100)
    except: info["ram_used"] = info["ram_total"] = info["ram_pct"] = None

    try:
        # Disk
        import os
        st = os.statvfs(os.path.expanduser("~"))
        total_gb = round(st.f_blocks * st.f_frsize / 1e9, 1)
        free_gb  = round(st.f_bavail * st.f_frsize / 1e9, 1)
        used_gb  = round(total_gb - free_gb, 1)
        info["disk_used"]  = used_gb
        info["disk_total"] = total_gb
        info["disk_pct"]   = round(used_gb / total_gb * 100)
    except: info["disk_used"] = info["disk_total"] = info["disk_pct"] = None

    try:
        # Uptime
        with open("/proc/uptime") as f:
            secs = float(f.read().split()[0])
        d = int(secs // 86400)
        h = int((secs % 86400) // 3600)
        m = int((secs % 3600) // 60)
        info["uptime"] = f"{d}d {h}h {m}m" if d > 0 else f"{h}h {m}m"
    except: info["uptime"] = None

    return info

# ================================================================
# MQTT STATE
# ================================================================
state = {
    "soc":None,"pv":None,"ac_out":None,"grid_v":None,
    "ac_on":None,"chg_time":None,"last_ts":None,"mqtt_ok":False,
}
state_lock = threading.Lock()
_mqtt_client = None

def on_connect(client, userdata, flags, rc):
    with state_lock: state["mqtt_ok"] = (rc == 0)
    if rc == 0:
        client.subscribe([(t,0) for t in [
            TOPIC_SOC,TOPIC_PV,TOPIC_AC_OUT,TOPIC_GRID_V,
            TOPIC_AC_ON,TOPIC_CHG,TOPIC_DCHG,
            f"bluetti/state/{DEVICE_NAME}/dc_output_on",
            f"bluetti/state/{DEVICE_NAME}/dc_output_power"
        ]])

def on_disconnect(client, userdata, rc):
    with state_lock: state["mqtt_ok"] = False

def on_message(client, userdata, msg):
    t = msg.topic; p = msg.payload.decode().strip()
    with state_lock:
        try:
            v = float(p)
            if t==TOPIC_SOC:    state["soc"]      = v
            elif t==TOPIC_PV:   state["pv"]       = v
            elif t==TOPIC_AC_OUT: state["ac_out"] = v
            elif t==TOPIC_GRID_V: state["grid_v"] = v
            elif t in (TOPIC_CHG,TOPIC_DCHG): state["chg_time"] = int(v)
            elif t.endswith("/dc_output_power"):
                try: state["dc_out"] = float(p)
                except: pass
        except ValueError:
            if t==TOPIC_AC_ON: state["ac_on"] = p.upper()
            elif t.endswith("/dc_output_on"): state["dc_on"] = p.upper()
        state["last_ts"] = __import__("time").time()

def mqtt_thread():
    global _mqtt_client
    _mqtt_client = mqtt.Client()
    _mqtt_client.on_connect = on_connect
    _mqtt_client.on_message = on_message
    _mqtt_client.on_disconnect = on_disconnect
    import time
    while True:
        try:
            _mqtt_client.connect("127.0.0.1", 1883, 60)
            _mqtt_client.loop_forever()
        except Exception:
            time.sleep(5)

# ================================================================
# HELPERS
# ================================================================
_svc_cache = {}

def service_info(name):
    import time as _time
    c = _svc_cache.get(name)
    if not c or _time.time() - c[0] > 10:
        c = _svc_cache[name] = (_time.time(), _service_info(name))
    return c[1]

def _service_info(name):
    try:
        r = subprocess.run(["systemctl","is-active",name],capture_output=True,text=True,timeout=3)
        active = r.stdout.strip() == "active"
        uptime = ""
        if active:
            r2 = subprocess.run(["systemctl","show",name,"--property=ActiveEnterTimestamp"],
                                 capture_output=True,text=True,timeout=3)
            ts_str = r2.stdout.strip().split("=",1)[-1].strip()
            parts = ts_str.split()
            if len(parts)>=3:
                try:
                    started = datetime.strptime(f"{parts[1]} {parts[2]}","%Y-%m-%d %H:%M:%S")
                    d = datetime.now()-started
                    h,m = int(d.total_seconds()//3600), int((d.total_seconds()%3600)//60)
                    uptime = f"{h}h {m}m"
                except: pass
        return active, uptime
    except: return False, ""

_today_cache = {"ts": 0, "val": {}}

def get_today():
    """Ringkasan hari ini (kWh panel, kWh terpakai, tren SOC per jam), dihitung paling sering tiap 60 detik."""
    import time as _time
    if _time.time() - _today_cache["ts"] > 60:
        now  = datetime.now()
        hour = (now - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
        rows  = read_rows(min(midnight, now - timedelta(hours=1)))
        today = [r for r in rows if r["ts"] >= midnight.strftime("%Y-%m-%d")]
        last  = [r for r in rows if r["ts"] >= hour and r["soc"] is not None]
        trend = None
        if len(last) > 1:
            t = [datetime.strptime(r["ts"], "%Y-%m-%d %H:%M:%S") for r in (last[0], last[-1])]
            jam = (t[1] - t[0]).total_seconds() / 3600
            if jam >= 0.25: trend = round((last[-1]["soc"] - last[0]["soc"]) / jam, 1)
        _today_cache["val"] = {
            "pv":   sum(r["pv"] or 0 for r in today) / 60 / 1000,
            "load": sum(r["ac_out"] + DC_PI_W for r in today) / 60 / 1000,
            "trend": trend,
        }
        _today_cache["ts"] = _time.time()
    return _today_cache["val"]

def read_batas():
    """Batas SOC yang sedang dipakai automation.py; None bila berkas belum ada."""
    try:
        with open("/tmp/bluetti_batas.txt") as f: return int(f.read())
    except (OSError, ValueError):
        return None

def calibration_days():
    try:
        with open(CALIB_FILE) as f:
            return (datetime.now().date() - datetime.strptime(f.read().strip(), "%Y-%m-%d").date()).days
    except (OSError, ValueError):
        return None

def get_status():
    import time as _time
    with state_lock:
        s = dict(state)
    now = datetime.now().strftime("%H:%M:%S")
    last_ts = s["last_ts"]
    if last_ts:
        elapsed = _time.time() - last_ts
        fresh   = elapsed < STALE_SEC
        last_upd= f"{int(elapsed)}s ago" if elapsed < 60 else f"{int(elapsed//60)}m ago"
    else:
        fresh, last_upd = False, "never"

    bt_active, bt_uptime = service_info("bluetti")
    auto_active, _       = service_info("automation")
    paused = os.path.exists(PAUSE_FLAG)

    # TIME REM
    time_rem = "--"; time_rem_dir = 0
    if s["chg_time"] is not None and s["pv"] is not None and s["ac_out"] is not None:
        mins = s["chg_time"]
        h, m = mins//60, mins%60
        ts   = f"{h}h {m}m" if h>0 else f"{m}m"
        diff = s["pv"] - s["ac_out"]
        if diff > TIME_BALANCE_W:
            time_rem = f"{ts} ↑"; time_rem_dir = 1
        elif diff < -TIME_BALANCE_W:
            time_rem = f"{ts} ↓"; time_rem_dir = -1

    # Absorbed PV hari ini dari CSV
    absorbed_pct = None; pv_today = None; today = {}
    try:
        today = get_today(); pv_today = today["pv"]
        w = get_weather()
        if w and w.get("today",{}).get("pv_est"):
            pv_est_total = w["today"]["pv_est"]
            absorbed_pct = min(round(pv_today / pv_est_total * 100), 100) if pv_est_total > 0 else None
    except: pass

    # Log terakhir
    last_rule = "--"
    try:
        if os.path.exists(LAST_RULE_FILE):
            with open(LAST_RULE_FILE) as f: last_rule = f.read().strip() or "--"
    except: pass

    # Log tail
    log_lines = []
    try:
        if os.path.exists(LOG_FILE):
            with open(LOG_FILE) as f: lines = f.readlines()
            log_lines = [l.rstrip() for l in lines[-60:]]
    except: pass

    return {
        "time": now,
        "soc":  s["soc"], "pv": s["pv"], "ac_out": s["ac_out"],
        "grid_v": s["grid_v"], "ac_on": s["ac_on"], "dc_on": s.get("dc_on","OFF"), "dc_out": s.get("dc_out",0), "total_out": (s.get("ac_out") or 0) + s.get("dc_out",0),
        "time_rem": time_rem, "time_rem_dir": time_rem_dir,
        "mqtt_ok": s["mqtt_ok"], "fresh": fresh, "last_upd": last_upd,
        "bt_active": bt_active, "bt_uptime": bt_uptime,
        "auto_active": auto_active, "auto_paused": paused,
        "last_rule": last_rule,
        "log": log_lines,
        "est_a2": calc_est_a2(),
        "weather": get_weather(),
        "absorbed_pct": absorbed_pct,
        "pv_today": round(pv_today, 2) if pv_today is not None else None,
        "load_today": round(today["load"], 2) if today else None,
        "soc_trend": today.get("trend"),
        "events": load_rules(72)[-8:][::-1],
        "calibration_days": calibration_days(),
        "batas": read_batas(),
        "degradation": load_degradation(),
        "forecast_irr": (get_weather() or {}).get("today", {}).get("irr_now"),
    }


LAT = -7.884277
LON = 110.311251
_weather_cache = {"data": None, "ts": 0}
WEATHER_CACHE_SEC = 900

def get_weather():
    """Prakiraan terakhir dari cache; diperbarui weather_thread()."""
    return _weather_cache["data"]

def weather_thread():
    import time as _time
    while True:
        ok = fetch_weather()
        _time.sleep(WEATHER_CACHE_SEC if ok else 60)

def fetch_weather():
    import time as _time
    now = _time.time()
    try:
        url = (f"https://api.open-meteo.com/v1/forecast"
               f"?latitude={LAT}&longitude={LON}"
               f"&daily=weathercode,shortwave_radiation_sum"
               f"&hourly=shortwave_radiation,weathercode,temperature_2m"
               f"&timezone=Asia%2FJakarta&forecast_days=2")
        with urllib.request.urlopen(url, timeout=5) as r:
            d = json.loads(r.read())
        daily = d.get("daily", {})
        codes = daily.get("weathercode", [None, None])
        rad   = daily.get("shortwave_radiation_sum", [None, None])
        def wcode_to_icon(c, is_night=False):
            if c is None: return "?"
            if c == 0:    return "🌙" if is_night else "☀️"
            if c <= 2:    return "🌙" if is_night else "🌤️"
            if c <= 48:   return "⛅"
            if c <= 67:   return "🌧️"
            return "⛈️"
        def rad_to_kwh(r_val):
            if r_val is None: return None
            # Trina 715W: 715W per 1000 W/m², daily shortwave_radiation_sum dalam MJ/m²
            # 1 MJ/m² = 277.78 Wh/m²
            wh_m2 = r_val * 277.78
            est_wh = wh_m2 * 0.715
            return round(est_wh / 1000, 1)
        # Ambil irr jam sekarang dan +1 jam
        hourly_times = d.get("hourly", {}).get("time", [])
        hourly_irr   = d.get("hourly", {}).get("shortwave_radiation", [])
        hourly_wcode = d.get("hourly", {}).get("weathercode", [])
        from datetime import datetime as _dt
        now_str  = _dt.now().strftime("%Y-%m-%dT%H:00")
        nxt_str  = _dt.now().replace(minute=0,second=0,microsecond=0)
        from datetime import timedelta as _td
        nxt_str  = (_dt.now().replace(minute=0,second=0,microsecond=0) + _td(hours=1)).strftime("%Y-%m-%dT%H:00")
        irr_now  = hourly_irr[hourly_times.index(now_str)]  if now_str in hourly_times else None
        irr_next = hourly_irr[hourly_times.index(nxt_str)]  if nxt_str in hourly_times else None

        # Bangun irr_today dan irr_tomorrow per jam
        from datetime import datetime as _dt2
        today_str = _dt2.now().strftime("%Y-%m-%d")
        tomorrow_str = (_dt2.now() + __import__("datetime").timedelta(days=1)).strftime("%Y-%m-%d")

        def wcode_for_hour(t_str):
            # Ambil weathercode harian sebagai icon per jam (simplifikasi)
            return wcode_to_icon(codes[0] if codes else None)

        irr_today = []
        irr_tomorrow = []
        for idx2, t in enumerate(hourly_times):
            if idx2 >= len(hourly_irr): break
            irr_val = round(hourly_irr[idx2], 1)
            h = int(t[11:13])
            h_icon = wcode_to_icon(hourly_wcode[idx2] if idx2 < len(hourly_wcode) else None)
            if t.startswith(today_str):
                irr_today.append({"h": h, "irr": irr_val, "icon": h_icon})
            elif t.startswith(tomorrow_str):
                irr_tomorrow.append({"h": h, "irr": irr_val, "icon": h_icon})

        # Hitung avg IRR per hari (jam 06-17)
        hourly_temp = d.get("hourly", {}).get("temperature_2m", [])
        def avg_irr(day_str):
            vals = [hourly_irr[i] for i,t in enumerate(hourly_times)
                    if t.startswith(day_str) and 6 <= int(t[11:13]) <= 17
                    and i < len(hourly_irr)]
            return round(sum(vals)/len(vals), 1) if vals else None
        def max_temp(day_str):
            vals = [hourly_temp[i] for i,t in enumerate(hourly_times)
                    if t.startswith(day_str) and i < len(hourly_temp)]
            return round(max(vals), 1) if vals else None

        def temp_now():
            idx = hourly_times.index(now_str) if now_str in hourly_times else None
            return round(hourly_temp[idx], 1) if idx is not None and idx < len(hourly_temp) else None

        avg_irr_today    = avg_irr(today_str)
        avg_irr_tomorrow = avg_irr(tomorrow_str)
        temp_today       = temp_now()
        temp_tomorrow    = max_temp(tomorrow_str)

        # Icon TODAY: hourly jam sekarang
        _idx_now = hourly_times.index(now_str) if now_str in hourly_times else None
        icon_now = wcode_to_icon(hourly_wcode[_idx_now] if _idx_now is not None and _idx_now < len(hourly_wcode) else codes[0] if codes else None, is_night=(_dt.now().hour < 6 or _dt.now().hour >= 18))

        # Trend irr tomorrow vs today
        if avg_irr_today and avg_irr_tomorrow:
            irr_trend = '↑' if avg_irr_tomorrow > avg_irr_today else '↓' if avg_irr_tomorrow < avg_irr_today else '→'
        else:
            irr_trend = ''

        # Estimasi sisa kWh hari ini (jam sekarang+1 sampai 17:00)
        from datetime import datetime as _dt3
        now_h = _dt3.now().hour
        rem_irr = [hourly_irr[i] for i,t in enumerate(hourly_times)
                   if t.startswith(today_str) and now_h < int(t[11:13]) <= 17
                   and i < len(hourly_irr)]
        rem_kwh = round(sum(r * 0.715 / 1000 for r in rem_irr), 2) if rem_irr else None

        result = {
            "today":    {"icon": icon_now, "pv_est": rad_to_kwh(rad[0] if rad else None),
                         "temp": temp_today, "irr_now": round((irr_now + irr_next) / 2, 1) if (datetime.now().minute >= 30 and irr_now is not None and irr_next is not None) else irr_now, "rem_kwh": rem_kwh},
            "tomorrow": {"icon": wcode_to_icon(codes[1] if len(codes)>1 else None), "pv_est": rad_to_kwh(rad[1] if len(rad)>1 else None),
                         "temp": temp_tomorrow, "avg_irr": avg_irr_tomorrow, "irr_trend": irr_trend},
            "irr_now": irr_now, "irr_next": irr_next,
            "irr_today": irr_today, "irr_tomorrow": irr_tomorrow,
        }
        _weather_cache["data"] = result
        _weather_cache["ts"]   = now
        return result
    except:
        return None

def calc_est_a2():
    if not os.path.exists(CSV_FILE): return None
    try:
        cutoff = datetime.now() - timedelta(minutes=10)
        rows = []
        with open(CSV_FILE) as f:
            for row in csv.DictReader(f):
                try:
                    ts  = datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")
                    soc = float(row["soc"]) if row.get("soc") else None
                    if ts >= cutoff and soc is not None:
                        rows.append((ts, soc))
                except: continue
        if len(rows) < 2: return None
        rate = (rows[0][1] - rows[-1][1]) / ((rows[-1][0] - rows[0][0]).total_seconds() / 60)
        if rate <= 0: return None
        mins = (rows[-1][1] - 40) / rate
        return max(0, int(mins))
    except:
        return None

# ================================================================
# CHART DATA
# ================================================================
def read_rows(cutoff):
    """Baris history sejak cutoff, dari disk + RAM, urut waktu dan tanpa duplikat.
    Timestamp dibandingkan sebagai teks: jauh lebih cepat daripada strptime di Pi 3."""
    cut = cutoff.strftime("%Y-%m-%d %H:%M:%S")
    rows = {}
    for path in (CSV_DISK, CSV_FILE):
        try:
            with open(path) as f:
                for line in f:
                    if line < cut or not line[:1].isdigit(): continue
                    c = line.rstrip().split(",")
                    try:
                        soc = float(c[1]) if c[1] else None
                        if soc is not None and not 0 <= soc <= 100: soc = None  # pembacaan rusak
                        rows[c[0]] = {
                            "ts": c[0], "soc": soc,
                            "pv": float(c[2]) if c[2] else None,
                            "ac_out": float(c[7] if len(c) > 7 and c[7] else c[3] or 0),
                        }
                    except (IndexError, ValueError): continue
        except OSError: continue
    return [rows[k] for k in sorted(rows)]

def load_csv(hours):
    return read_rows(datetime.now() - timedelta(hours=hours))

def load_rules(hours):
    if not os.path.exists(LOG_FILE): return []
    cutoff = datetime.now() - timedelta(hours=hours)
    events = []; today = datetime.now().strftime("%Y-%m-%d")
    pat = re.compile(r'^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}|\d{2}:\d{2}:\d{2})\]\s+(A\d+[a-z]?)\s+(.+)$')
    try:
        with open(LOG_FILE) as f:
            for line in f:
                if events and "info" not in events[-1] and line.startswith("  "):
                    events[-1]["info"] = line.strip()
                m = pat.match(line.rstrip())
                if not m: continue
                ts_str, rule_id, name = m.groups()
                try:
                    # Support format lama (HH:MM:SS) dan baru (YYYY-MM-DD HH:MM:SS)
                    if len(ts_str) == 8:
                        ts = datetime.strptime(f"{today} {ts_str}", "%Y-%m-%d %H:%M:%S")
                        if ts > datetime.now(): continue
                    else:
                        ts = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                    if ts < cutoff: continue
                    events.append({
                        "rule": rule_id,
                        "label": f"{rule_id} {name}",
                        "ts": ts.strftime("%Y-%m-%d %H:%M:%S"), "time": ts.strftime("%H:%M"),
                    })
                except: continue
    except: pass
    return events

def calc_summary(rows):
    pv   = sum(r["pv"]     for r in rows if r["pv"]     is not None)/60/1000
    load = sum((r.get("total_out") or r.get("ac_out") or 0) + DC_PI_W for r in rows)/60/1000
    return {"pv":round(pv,3),"load":round(load,3),"diff":round(pv-load,3)}


def load_degradation():
    """Baca bluetti_degradation.json."""
    deg_file = os.path.expanduser("~/bluetti_degradation.json")
    if not os.path.exists(deg_file):
        return None
    try:
        with open(deg_file) as f:
            data = json.load(f)
        latest  = data.get("latest", {})
        history = data.get("history", [])
        if not latest:
            return None
        baseline = history[0]["cap_eff_wh"] if history else latest["cap_eff_wh"]
        deg_pct  = round((1 - latest["cap_eff_wh"] / baseline) * 100, 1) if baseline else 0
        return {
            "last_wh":   latest["cap_eff_wh"],
            "last_date": latest["timestamp"][:16],
            "baseline":  baseline,
            "deg_pct":   deg_pct,
            "health_pct": latest.get("health_pct"),
            "avg_load_w": latest.get("avg_load_w"),
            "count":     len(history),
            "recent": [{"date": h["timestamp"][:10], "a": h["soc_start"], "b": h["soc_end"], "wh": h["cap_eff_wh"]} for h in history[-8:][::-1]],
        }
    except:
        return None

def downsample(rows, max_points=300):
    """Rata-rata per kelompok, supaya puncak singkat tidak hilang atau muncul acak."""
    if len(rows) <= max_points:
        return rows
    step = len(rows) / max_points
    out = []
    for i in range(max_points):
        part = rows[int(i * step):int((i + 1) * step)]
        r = {"ts": part[0]["ts"]}
        for k in ("soc", "pv", "ac_out"):
            v = [p[k] for p in part if p[k] is not None]
            r[k] = round(sum(v) / len(v), 1) if v else None
        out.append(r)
    return out

def get_chart(hours, label):
    rows = load_csv(hours)
    s    = calc_summary(rows)
    rows = downsample(rows)
    stamps = [r["ts"] for r in rows]
    rules = load_rules(hours)
    for r in rules:
        r["i"] = max(0, min(bisect.bisect_left(stamps, r["ts"]), len(stamps) - 1))
    return {
        "labels": [t[11:16] if hours <= 24 else f"{t[8:10]}/{t[5:7]} {t[11:16]}" for t in stamps],
        "soc":    [r["soc"] for r in rows],
        "pv":     [r["pv"]  for r in rows],
        "ac_out": [r["ac_out"] for r in rows],
        "rules":  rules, "summary": s,
        "period": label, "count": len(rows),
    }


# ================================================================
# HTML
# ================================================================
HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Home Bluetti</title>
<script src="/static/chart.min.js" defer></script>
<script src="/static/hammer.min.js" defer></script>
<script src="/static/zoom.min.js" defer></script>
<style>
/* Warna = arti: kuning matahari, hijau baterai, biru beban, merah hanya masalah. */
:root{color-scheme:light;--bg:#e9eee9;--card:#fff;--line:#dbe2db;--ink:#15201a;--dim:#55635a;--sun:#9a5b00;--sunf:#f2a51f;--bat:#13764a;--load:#1f5fae;--bad:#b3261e;--soft:#f3f6f2;--shade:0 1px 2px rgb(20 40 30/.08)}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#0b110e;--card:#141c18;--line:#26322b;--ink:#e8efe9;--dim:#9badA2;--sun:#ffc24b;--sunf:#ffc24b;--bat:#4fd08c;--load:#86bcff;--bad:#ff8f85;--soft:#1a2520;--shade:none}}
*{box-sizing:border-box;margin:0}[hidden]{display:none!important}
body{background:var(--bg);color:var(--ink);font:15px/1.4 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;font-variant-numeric:tabular-nums}
main{max-width:1180px;margin:0 auto;padding:12px 12px 36px;display:grid;gap:12px}
section{background:var(--card);border-radius:14px;padding:16px;min-width:0;box-shadow:var(--shade)}
h1{font-size:17px}h2{font-size:16px}small{font-size:13px}.dim{color:var(--dim)}.bad{color:var(--bad)!important}.sun{color:var(--sun)}.bat{color:var(--bat)}.load{color:var(--load)}
.head{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:12px}
#warn{background:var(--bad);color:var(--card);font-weight:600}
/* Panel utama: selalu gelap supaya garis aliran energi terbaca */
#s-now{background:#0f2a20;color:#eef6f0;padding:14px 14px 16px;box-shadow:none}
#s-now .dim{color:#a9c4b5}#s-now .top{display:flex;justify-content:space-between;align-items:baseline;gap:10px}
#flow{display:block;width:100%;max-width:470px;margin:4px auto 0}
#flow text{fill:#eef6f0;font-family:inherit}#flow .l{font-size:12.5px;fill:#a9c4b5}#flow .v{font-size:18px;font-weight:700}
#flow .p{fill:none;stroke:#2a4a3c;stroke-width:3}#flow .n{fill:#183a2d;stroke:#3a5f4e;stroke-width:2}
#flow .i{fill:none;stroke:#a9c4b5;stroke-width:2;stroke-linecap:round;stroke-linejoin:round}
#flow .f{fill:none;stroke-width:4;stroke-linecap:round;stroke-dasharray:3 13;display:none}
#flow .on .f{display:block;animation:go var(--d,1.4s) linear infinite}@keyframes go{to{stroke-dashoffset:-16}}
#flow .on .n{stroke:var(--c)}#flow .on .i{stroke:var(--c)}#flow .f{stroke:var(--c)}
#g-pv{--c:#ffc24b}#g-ac,#g-dc{--c:#86bcff}#g-pln{--c:#dfeae3}#g-pln.off{--c:#ff8f85}#g-pln.off .n,#g-pln.off .i{stroke:var(--c)}#g-pln.off .v{fill:var(--c)}
#state{text-align:center;font-size:16px;font-weight:600;margin-top:2px}#state2{text-align:center;display:block}
.act{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:14px}
button{font:inherit;font-weight:600;min-height:44px;padding:8px 12px;border-radius:10px;border:1px solid var(--line);background:var(--soft);color:var(--ink);cursor:pointer}
button:focus-visible,summary:focus-visible{outline:2px solid var(--load);outline-offset:2px}button:disabled{opacity:.55;cursor:default}
.act button{min-height:50px;background:#183a2d;border-color:#3a5f4e;color:#eef6f0}.act button.main{background:#4fd08c;border-color:#4fd08c;color:#082015}
button.main{background:var(--bat);border-color:var(--bat);color:var(--card)}button.danger{color:var(--bad);border-color:var(--bad)}
/* Angka lengkap */
.num{display:grid;grid-template-columns:repeat(2,1fr);gap:1px;background:var(--line);padding:0;overflow:hidden}
.num div{background:var(--card);padding:12px 14px;min-width:0}.num span{display:block;font-size:13px;color:var(--dim)}.num b{display:block;font-size:21px;line-height:1.25}.num small{display:block;color:var(--dim);line-height:1.3}
/* Cuaca */
.wx{display:grid;grid-template-columns:1fr 1fr;gap:16px}.wx>div{display:flex;flex-direction:column}.wx h3{font-size:14px;color:var(--dim);font-weight:600}
.wx .t{display:flex;align-items:center;gap:8px;margin:4px 0 6px}.wx svg{width:38px;height:38px;flex:none}.wx .t b{font-size:21px;line-height:1.1;display:block}
.wx p{font-size:14px}.wx p:last-of-type{margin-bottom:10px}.hrs{display:flex;align-items:flex-end;gap:2px;height:56px;margin-top:auto;border-bottom:1px solid var(--line)}
.hrs i{flex:1;background:var(--sunf);border-radius:2px 2px 0 0;min-height:1px}.hrs .past{opacity:.35}.hl{display:flex;justify-content:space-between;font-size:12px;color:var(--dim)}
table{width:100%;border-collapse:collapse;font-size:14px}th{font-weight:600;color:var(--dim);font-size:13px}td,th{padding:6px 4px;border-top:1px solid var(--line);text-align:right}td:first-child,th:first-child{text-align:left}tr:first-child th{border-top:0}
.seg{display:flex;gap:4px;background:var(--soft);padding:4px;border-radius:12px}.seg button{border:0;background:none;padding:4px 10px;min-height:40px;white-space:nowrap}.seg button[aria-pressed=true]{background:var(--card);box-shadow:0 1px 3px rgb(0 0 0/.25)}
@media (prefers-color-scheme:dark){.seg button[aria-pressed=true]{background:#2d3d34}}
.cv{position:relative;height:330px}.cv canvas{touch-action:pan-y!important}#cmsg{position:absolute;inset:0;display:grid;place-items:center;text-align:center;color:var(--dim)}
.hint{font-size:13px;color:var(--dim);text-align:center;margin-top:4px}@media (hover:hover){.hint{display:none}}
.cv canvas{-webkit-user-select:none;user-select:none;-webkit-touch-callout:none}.leg{display:flex;flex-wrap:wrap;gap:2px 6px}.leg button{border:0;background:none;padding:4px 8px;font-size:14px}.leg button[aria-pressed=false]{opacity:.5;text-decoration:line-through}.leg i{display:inline-block;width:14px;height:3px;vertical-align:middle;margin-right:6px;background:currentColor}
dl{display:grid;grid-template-columns:auto 1fr;gap:0}dt,dd{padding:7px 0;border-top:1px solid var(--line);margin:0}dt{color:var(--dim)}dd{font-weight:600;text-align:right;padding-left:12px}dl>:nth-child(-n+2){border-top:0}
.note{font-size:14px;color:var(--dim);margin-top:10px}
.ev{list-style:none;padding:0}.ev li{display:grid;grid-template-columns:92px 1fr;gap:8px;padding:8px 0;border-top:1px solid var(--line)}.ev li:first-child{border-top:0}.ev time{color:var(--dim);font-size:14px}.ev small{display:block;color:var(--dim)}
summary{cursor:pointer;font-weight:600;padding:12px 0 4px;min-height:44px;color:var(--load)}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:13px/1.5 ui-monospace,Menlo,Consolas,monospace;max-height:320px;overflow:auto}
dialog{margin:auto;border:0;border-radius:14px;background:var(--card);color:var(--ink);padding:20px;width:min(92vw,360px)}dialog::backdrop{background:rgb(0 0 0/.55)}dialog p{margin:8px 0 18px}dialog div{display:flex;gap:10px}dialog button{flex:1}
@media (max-width:899px){.col{display:contents}#s-now{order:1}#s-num{order:2}#s-wx{order:3}#s-chart{order:4}#s-ev{order:5}#s-health{order:6}#s-pi{order:7}#warn{order:0}#perseg{width:100%}#perseg button{flex:1;padding:4px 0;font-size:clamp(12.5px,3.8vw,15px)}}
@media (min-width:900px){main{grid-template-columns:minmax(0,5fr) minmax(0,7fr);align-items:start;padding:18px}#warn{grid-column:1/-1}.col{display:grid;gap:12px}.duo{display:grid;grid-template-columns:1fr 1fr;gap:12px;align-items:start}}
@media (max-width:899px){.duo{display:contents}}
@media (prefers-reduced-motion:reduce){#flow .on .f{animation:none;stroke-dasharray:none;opacity:.6}}
</style>
</head>
<body>
<svg width="0" height="0" style="position:absolute" aria-hidden="true"><defs>
<g id="w-cerah" fill="none" stroke="var(--sunf)" stroke-width="2.4" stroke-linecap="round"><circle cx="20" cy="20" r="7" fill="var(--sunf)"/><path d="M20 5v4M20 31v4M5 20h4M31 20h4M9.4 9.4l2.8 2.8M27.8 27.8l2.8 2.8M30.6 9.4l-2.8 2.8M12.2 27.8l-2.8 2.8"/></g>
<path id="w-malam" d="M27 24.5A11.5 11.5 0 0 1 16 9a11.5 11.5 0 1 0 14.5 14.6 11 11 0 0 1-3.5.9z" fill="var(--sunf)"/>
<path id="awan" d="M12 29a6.5 6.5 0 0 1-.6-13A9 9 0 0 1 28.500 14.600 7.300 7.300 0 0 1 28 29z" fill="var(--dim)"/>
<g id="w-sebagian"><circle cx="27" cy="13" r="6.500" fill="var(--sunf)"/><use href="#awan"/></g><use id="w-awan" href="#awan"/>
<g id="w-hujan"><use href="#awan" y="-5"/><path d="M14 28l-2 6M21 28l-2 6M28 28l-2 6" stroke="var(--load)" stroke-width="2.400" stroke-linecap="round"/></g>
<g id="w-petir"><use href="#awan" y="-5"/><path d="M22 25l-5 7h5l-3 6" stroke="var(--sunf)" stroke-width="2.600" fill="none" stroke-linejoin="round" stroke-linecap="round"/></g>
</defs></svg>
<main>
<section id="warn" role="alert" hidden></section>
<div class="col">
<section id="s-now">
 <div class="top"><h1>Home Bluetti</h1><small class="dim" id="upd">Connecting to Pi…</small></div>
 <svg id="flow" viewBox="0 0 360 286" role="img" aria-label="Power flow between solar, grid, battery and loads">
  <g id="g-pv"><path class="p" d="M44 84V106Q44 118 56 118H120"/><path class="f" d="M44 84V106Q44 118 56 118H120"/><circle class="n" cx="44" cy="54" r="29"/><path class="i" d="M31 65l4-21h18l4 21zM33 54.500h22M44 44v21"/><text class="l" x="82" y="46">Solar</text><text class="v" x="82" y="67" id="pv">--</text></g>
  <g id="g-pln"><path class="p" d="M316 84V106Q316 118 304 118H240" stroke-dasharray="2 7"/><circle class="n" cx="316" cy="54" r="29"/><path class="i" d="M318 40l-9 15h7l-2 13 9-15h-7z"/><text class="l" x="278" y="46" text-anchor="end">Grid</text><text class="v" x="278" y="67" text-anchor="end" id="grid">--</text></g>
  <g id="g-ac"><path class="p" d="M120 168H56Q44 168 44 180V202"/><path class="f" d="M120 168H56Q44 168 44 180V202"/><circle class="n" cx="44" cy="232" r="29"/><path class="i" d="M31 232l13-12 13 12M35 229v14h18v-14M41 243v-8h6v8"/><text class="l" x="82" y="228">AC load</text><text class="v" x="82" y="249" id="ac">--</text></g>
  <g id="g-dc"><path class="p" d="M240 168H304Q316 168 316 180V202"/><path class="f" d="M240 168H304Q316 168 316 180V202"/><circle class="n" cx="316" cy="232" r="29"/><path class="i" d="M310 219v7M322 219v7M306 226h20v5a10 10 0 0 1-20 0zM316 241v6"/><text class="l" x="278" y="228" text-anchor="end">DC load</text><text class="v" x="278" y="249" text-anchor="end" id="dc">--</text></g>
  <circle cx="180" cy="143" r="63" fill="#0f2a20" stroke="#2a4a3c" stroke-width="11"/>
  <circle id="ring" cx="180" cy="143" r="63" fill="none" stroke="#4fd08c" stroke-width="11" stroke-linecap="round" pathLength="100" stroke-dasharray="0 100" transform="rotate(-90 180 143)"/>
  <path id="tick" d="M180 71V89" stroke="#fff" stroke-width="3"/>
  <text x="180" y="153" text-anchor="middle" style="font-size:40px;font-weight:700" id="soc">--</text><text class="l" x="180" y="174" text-anchor="middle">percent</text>
 </svg>
 <p id="state">Loading battery data…</p><small class="dim" id="state2"></small>
 <div class="act"><button id="b-ac" disabled>Loading…</button><button id="b-auto" disabled>Loading…</button></div>
 <p id="actmsg" role="status" hidden style="margin-top:10px"></p>
</section>
<section id="s-num" class="num"></section>
<section id="s-wx"><div class="wx" id="wx">Loading weather…</div>
 <details><summary>Hourly solar forecast</summary><table id="wt"></table></details></section>
</div>
<div class="col">
<section id="s-chart"><div class="head"><h2>Battery and power history</h2><div class="seg" id="perseg"><button data-h="1" aria-pressed="false">1H</button><button data-h="6" aria-pressed="false">6H</button><button data-h="24" aria-pressed="true">1D</button><button data-h="168" aria-pressed="false">7D</button><button data-h="720" aria-pressed="false">30D</button></div></div>
 <div class="cv"><canvas id="cv" role="img" aria-label="Chart of battery percent, solar power and load"></canvas><div id="cmsg">Loading chart…</div></div>
 <p class="hint">Touch and slide to read values. Pinch to zoom.</p>
 <div class="leg" id="leg"><button class="bat" data-i="0" aria-pressed="true"><i></i>Battery</button><button class="sun" data-i="1" aria-pressed="true"><i></i>Solar</button><button class="load" data-i="2" aria-pressed="true"><i></i>Load</button><button id="b-zoom" class="dim" hidden>Reset zoom</button></div>
 <p class="note" id="sum"></p></section>
<div class="duo">
<section id="s-ev"><h2>Automation events</h2><ul class="ev" id="ev"></ul><details id="d-log"><summary>Full log</summary><pre id="log"></pre></details></section>
<section id="s-health"><h2 style="margin-bottom:6px">Battery health</h2><dl id="health"></dl><p class="note" id="hnote"></p><details><summary>Measurement history</summary><table id="ht"></table></details></section>
</div>
<section id="s-pi"><div class="head" style="flex-wrap:nowrap"><h2>Raspberry Pi and connections</h2><button class="danger" id="b-reboot">Reboot Pi</button></div><dl id="sys"><dt>Reading Pi status…</dt><dd></dd></dl></section>
</div>
</main>
<dialog id="dlg"><h2 id="dt"></h2><p id="dp"></p><div><button id="dn">Cancel</button><button id="dy" class="main"></button></div></dialog>
<script>
const INIT=/*INIT*/null;
const $=id=>document.getElementById(id),css=v=>getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const nf=(v,d=0)=>v==null?'--':Number(v).toLocaleString('en-US',{minimumFractionDigits:d,maximumFractionDigits:d});
const W=v=>v==null?'--':nf(v)+' W',sg=(v,d=0)=>(v>0?'+':'')+nf(v,d);
const dur=t=>t.replace(/[↑↓]/g,'').trim().replace(/(\d)([dhm])\b/g,(_,n,u)=>n+u);
const CUACA={'☀️':['clear','cerah'],'🌙':['clear night','malam'],'🌤️':['partly cloudy','sebagian'],'⛅':['cloudy','awan'],'🌧️':['rain','hujan'],'⛈️':['thunderstorm','petir']};
const cua=i=>CUACA[i]||['','awan'];
const ATURAN={A2:'AC off, battery at 40%',A3:'AC on, daytime',A4s:'AC off, saving for the night',A5:'AC off, night',A6:'AC on, grid outage',A7:'AC off, grid restored',A8:'AC off, calibrating',A1:'AC on, morning',A1b:'AC on, morning'};
const info=t=>(t||'').replace('selama','for').replace('batas','limit').replace('stabil','stable for');
let S=null,waitAc=null,chart=null,rules=[],hours=24,req=0;
const el=(t,x,c)=>{const e=document.createElement(t);if(x!=null)e.textContent=x;if(c)e.className=c;return e;};
function ask(t,p,y,danger){return new Promise(ok=>{$('dt').textContent=t;$('dp').textContent=p;$('dy').textContent=y;$('dy').className=danger?'danger':'main';const d=$('dlg');d.returnValue='';$('dy').onclick=()=>d.close('y');$('dn').onclick=()=>d.close('');d.onclose=()=>ok(d.returnValue==='y');d.showModal();});}
const post=(u,b)=>fetch(u,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b||{})}).then(r=>{if(!r.ok)throw 0;});
function msg(t){$('actmsg').hidden=!t;$('actmsg').textContent=t||'';}
function warn(t){$('warn').hidden=!t;$('warn').textContent=t||'';}
function rows(e,l){e.replaceChildren(...l.flatMap(([a,b,c])=>[el('dt',a),el('dd',b,c)]));}
function table(e,h,l){const r=(x,t)=>{const q=el('tr');q.append(...x.map(v=>el(t,v)));return q;};e.replaceChildren(r(h,'th'),...l.map(x=>r(x,'td')));}
async function poll(){
 try{const r=await fetch('/api/status',{signal:AbortSignal.timeout(12000)});if(!r.ok)throw 0;S=await r.json();draw();}
 catch(e){$('upd').textContent='Pi not responding';warn('The Pi is not responding. Values below may be out of date. Retrying automatically.');}
 setTimeout(poll,5000);}
const DC_PI_W=5; // perkiraan beban Pi di port DC: Bluetti melaporkannya 0 W
function draw(){
 const s=S,dcEst=s.dc_on==='ON'&&!(s.dc_out>0),dc=dcEst?DC_PI_W:(s.dc_out||0),dcT=s.dc_on==='ON'?(dcEst?'~':'')+W(dc):'off',out=(s.ac_out||0)+dc,net=Math.round((s.pv||0)-out),on=s.ac_on==='ON',known=on||s.ac_on==='OFF',mati=s.grid_v!=null&&s.grid_v<50;
 $('upd').textContent=s.time+', '+(s.fresh?'live':'stale');
 warn(s.last_upd==='never'?'The Pi just started. Waiting for the first data from Bluetti.':!s.fresh?'Bluetti stopped sending data. The Pi will reconnect within a few minutes.':!s.auto_active?'The automation service is down. AC is not being controlled.':'');
 $('soc').textContent=nf(s.soc);$('ring').setAttribute('stroke-dasharray',(s.soc||0)+' 100');$('ring').setAttribute('stroke',s.soc<=40?'#ff8f85':'#4fd08c');
 $('tick').hidden=s.batas==null;if(s.batas!=null)$('tick').setAttribute('transform',`rotate(${s.batas*3.6} 180 143)`);
 const fl=(id,w,act)=>{const g=$(id);g.classList.toggle('on',act);g.style.setProperty('--d',Math.max(.35,1.6-w/500)+'s');};
 fl('g-pv',s.pv||0,s.pv>0);fl('g-ac',s.ac_out||0,on&&s.ac_out>0);fl('g-dc',dc,dc>0);$('g-pln').setAttribute('class',mati?'off':s.grid_v!=null?'on':'');
 $('pv').textContent=W(s.pv);$('ac').textContent=on?W(s.ac_out):known?'Off':'--';$('dc').textContent=dcT==='off'?'Off':dcT;$('grid').textContent=s.grid_v==null?'--':mati?'Outage':nf(s.grid_v)+' V';
 const rem=s.time_rem&&s.time_rem!=='--'?dur(s.time_rem):'';
 $('state').textContent=net>10?'Charging '+W(net):net<-10?'Discharging '+W(-net):'Battery idle';
 $('state2').textContent=mati?'Grid outage: AC turns off at 40%':s.batas==null?'':(on?'AC turns off at ':'White mark: AC is held below ')+s.batas+'%';
 if(waitAc){if(s.ac_on===waitAc.v){msg('AC is now '+(on?'on.':'off.'));waitAc=null;}else if(Date.now()>waitAc.t){msg('Bluetti did not respond. Try again, or check the Bluetti connection below.');waitAc=null;}}
 $('b-ac').disabled=!known||!!waitAc;$('b-ac').textContent=waitAc?'Sending…':on?'Turn AC off':'Turn AC on';$('b-ac').className=on?'':'main';
 $('b-auto').disabled=false;$('b-auto').textContent=s.auto_paused?'Resume automation':'Pause automation';
 const irr=s.forecast_irr,eff=irr>20&&s.pv>0?Math.round(s.pv/(irr*.715)*100):null,tr=s.soc_trend;
 const N=[['Net',sg(net)+' W',net>10?'into battery':net<-10?'out of battery':'balanced',net>10?'bat':net<-10?'load':''],
  ['Battery trend',tr==null?'--':sg(tr,1)+'%/h','average over the last hour',tr>0?'bat':''],
  [net>10?'Full in':'Time left',rem||'--',rem?'estimated by Bluetti':'battery is idle'],
  ['Total load',W(out),'AC '+(on?W(s.ac_out):'off')+', DC '+dcT+(dcEst?' (estimate)':''),'load'],
  ['Solar today',nf(s.pv_today,1)+' kWh',s.absorbed_pct==null?'':s.absorbed_pct+'% of forecast','sun'],
  ['Used today',nf(s.load_today,1)+' kWh','includes ~5 W for the Pi','load'],
  ['Solar efficiency',eff==null?'--':eff+'%',eff==null?'no sun yet':'versus forecast right now','sun'],
  ['Grid',mati?'Outage':s.grid_v==null?'--':nf(s.grid_v,1)+' V',mati?'running on battery':s.grid_v<198?'slightly low':'normal',mati?'bad':''],
  ['Automation',!s.auto_active?'Down':s.auto_paused?'Paused':'Running',s.auto_paused?'only the 40% cutoff works':'controls AC by itself',!s.auto_active||s.auto_paused?'bad':'bat'],
  ['AC limit now',s.batas==null?'--':s.batas+'%','follows the remaining sun']];
 $('s-num').replaceChildren(...N.map(([a,b,c,k])=>{const d=el('div');d.append(el('span',a),el('b',b,k),el('small',c));return d;}));
 wx();health();events();
 const l=$('log'),b=l.scrollHeight-l.scrollTop-l.clientHeight<30;l.textContent=(s.log||[]).join('\n')||'The log is empty.';if(b)l.scrollTop=l.scrollHeight;
}
function wx(){
 const w=S.weather;if(!w){$('wx').textContent='Forecast unavailable. Retrying automatically.';return;}
 const now=new Date().getHours(),day=a=>(a||[]).filter(x=>x.h>=6&&x.h<=17);
 const card=(nm,d,hrs,t,l)=>{const c=el('div');const [nmC,ic]=cua(d.icon);c.append(el('h3',nm));const r=el('div',null,'t');r.innerHTML=`<svg viewBox="0 0 40 40" aria-hidden="true"><use href="#w-${ic}"/></svg>`;const q=el('div');q.append(el('b',nf(d.temp,1)+'°C'),el('small',nmC,'dim'));r.append(q);c.append(r,...l.map(x=>el('p',x)));
  const g=el('div',null,'hrs');g.append(...hrs.map(x=>{const i=el('i');i.style.height=Math.min(100,x.irr/10)+'%';if(t&&x.h<now)i.className='past';return i;}));const f=el('div',null,'hl');f.append(el('span','06'),el('span','12'),el('span','17'));c.append(g,f);return c;};
 const t=w.today,m=w.tomorrow,ht=day(w.irr_today),hm=day(w.irr_tomorrow);
 $('wx').replaceChildren(card('Today',t,ht,true,['Forecast '+nf(t.pv_est,1)+' kWh',t.rem_kwh>0?nf(t.rem_kwh,1)+' kWh still to come':'Received '+nf(S.pv_today,1)+' kWh','Sunlight '+nf(t.irr_now)+' W/m²']),
  card('Tomorrow',m,hm,false,['Forecast '+nf(m.pv_est,1)+' kWh',m.irr_trend==='↑'?'Brighter than today':m.irr_trend==='↓'?'Dimmer than today':'Similar to today','Average '+nf(m.avg_irr)+' W/m²']));
 const k=x=>x?nf(x.irr*.715/1000,2)+' kWh, '+cua(x.icon)[0]:'--';
 table($('wt'),['Hour','Today','Tomorrow'],ht.map((x,i)=>[String(x.h).padStart(2,'0')+':00',k(x),k(hm[i])]));
}
const tgl=d=>d.slice(8,10)+'/'+d.slice(5,7);
function health(){
 const g=S.degradation,c=S.calibration_days,L=[];
 if(g){const n=g.deg_pct;L.push(['Measured capacity',nf(g.last_wh)+' Wh'],['Versus new (2,048 Wh)',nf(g.last_wh/20.48)+'%'],['First measurement',nf(g.baseline)+' Wh'],['Change since then',(n>0?'down ':'up ')+nf(Math.abs(n),1)+'%'],['Measured on',g.last_date.slice(0,10).split('-').reverse().join('-')],['Load when measured',W(g.avg_load_w)],['Measurements',nf(g.count)]);
  table($('ht'),['Date','Battery','Capacity'],(g.recent||[]).map(x=>[tgl(x.date),nf(x.a)+' to '+nf(x.b)+'%',nf(x.wh)+' Wh']));}
 L.push(['Last full charge',c==null?'not recorded':c===0?'today':c===1?'yesterday':c+' days ago'],['Next calibration',c==null||c>=7?'next daytime':c===6?'tomorrow':'in '+(7-c)+' days']);
 rows($('health'),L);
 $('hnote').textContent=(c>=4?'Not fully charged for '+c+' days, so the percentage may read higher than the real charge. ':'')+'Measurements are accurate to about 8%, so small changes do not mean the battery is wearing out.';
}
function events(){
 const E=(S.events||[]).map(e=>{const l=el('li'),d=el('div',ATURAN[e.rule]||e.label);d.append(el('small',e.rule+(e.info?', '+info(e.info):'')));l.append(el('time',tgl(e.ts)+' '+e.time),d);return l;});
 $('ev').replaceChildren(...(E.length?E:[el('li','No events in the last 3 days.')]));
}
$('b-ac').onclick=async()=>{const v=S.ac_on==='ON'?'OFF':'ON';
 if(!await ask(v==='ON'?'Turn AC on?':'Turn AC off?',v==='ON'?'The house will run on the battery.':'Loads running on the battery will be disconnected from Bluetti.',v==='ON'?'Turn on':'Turn off',v==='OFF'))return;
 try{await post('/api/action',{type:'ac',value:v});waitAc={v,t:Date.now()+20000};msg('Command sent, waiting for Bluetti…');draw();}catch(e){msg('Could not send the command to the Pi.');}};
$('b-auto').onclick=async()=>{const p=S.auto_paused;
 if(!await ask(p?'Resume automation?':'Pause automation?',p?'AC will be controlled automatically again.':'AC will not turn on by itself during a grid outage. The 40% cutoff keeps working.',p?'Resume':'Pause',!p))return;
 try{await post('/api/action',{type:p?'resume':'pause'});S.auto_paused=!p;msg('');draw();}catch(e){msg('Could not send the command to the Pi.');}};
$('b-reboot').onclick=async()=>{if(!await ask('Reboot Pi?','Automation and this page will stop for about 1 minute.','Reboot',true))return;
 try{await post('/api/reboot');warn('The Pi is rebooting. This page will reconnect by itself.');}catch(e){warn('Could not send the reboot command.');}};
async function sys(){if(document.hidden)return;try{const d=await(await fetch('/api/system')).json();
 rows($('sys'),[['Bluetti (Bluetooth)',S&&S.bt_active?'connected '+dur(S.bt_uptime):'disconnected',S&&!S.bt_active?'bad':''],['Data broker (MQTT)',S&&S.mqtt_ok?'connected':'disconnected',S&&!S.mqtt_ok?'bad':''],['Last data',S?S.last_upd:'--'],['CPU',nf(d.cpu)+'%'],['Temperature',nf(d.temp,1)+'°C',d.temp>70?'bad':''],['Memory',`${d.ram_used} of ${d.ram_total} MB`],['SD card',`${nf(d.disk_used,1)} of ${nf(d.disk_total,1)} GB`],['Pi uptime',dur(d.uptime)]]);}
 catch(e){rows($('sys'),[['Could not read Pi status, retrying','']]);}}
$('d-log').ontoggle=()=>{$('log').scrollTop=1e9;};
const marks={id:'marks',afterDatasetsDraw(c){const a=c.chartArea,x=c.scales.x,k=c.ctx;k.save();k.strokeStyle=k.fillStyle=css('--dim');k.font='11px system-ui';k.textAlign='center';let last=-99;
 for(const r of rules){if(r.i<x.min||r.i>x.max)continue;const p=x.getPixelForValue(r.i);k.globalAlpha=.45;k.setLineDash([3,3]);k.beginPath();k.moveTo(p,a.top);k.lineTo(p,a.bottom);k.stroke();if(p-last>24){k.globalAlpha=1;k.fillText(r.rule,p,a.top-5);last=p;}}k.restore();
 const t=c.tooltip&&c.tooltip.getActiveElements()[0];if(t){k.save();k.strokeStyle=css('--ink');k.globalAlpha=.7;k.lineWidth=1.5;k.beginPath();k.moveTo(t.element.x,a.top);k.lineTo(t.element.x,a.bottom);k.stroke();k.restore();}}};
// Sentuh: geser satu jari = baca angka. Saat di-zoom: geser = pindah, tahan dulu = baca angka.
let scrub=false,hold=null,tx=0,ty=0;
const zoomed=()=>!$('b-zoom').hidden;
function readAt(px){const c=chart;if(!c)return;const x=c.scales.x,i=Math.max(x.min,Math.min(x.max,Math.round(x.getValueForPixel(px-$('cv').getBoundingClientRect().left))));
 const act=c.data.datasets.map((_,k)=>k).filter(k=>c.isDatasetVisible(k)).map(k=>({datasetIndex:k,index:i}));c.setActiveElements(act);c.tooltip.setActiveElements(act,{x:x.getPixelForValue(i),y:0});c.update('none');}
function readOff(){scrub=false;clearTimeout(hold);if(chart&&chart.tooltip.getActiveElements().length){chart.setActiveElements([]);chart.tooltip.setActiveElements([],{x:0,y:0});chart.update('none');}}
$('cv').addEventListener('touchstart',e=>{clearTimeout(hold);if(e.touches.length>1){readOff();return;}
 tx=e.touches[0].clientX;ty=e.touches[0].clientY;scrub=false;hold=setTimeout(()=>{scrub=true;readAt(tx);},zoomed()?350:120);},{passive:true});
$('cv').addEventListener('touchmove',e=>{if(e.touches.length>1)return;const t=e.touches[0],dx=Math.abs(t.clientX-tx),dy=Math.abs(t.clientY-ty);
 if(!scrub){if(dx<6&&dy<6)return;clearTimeout(hold);if(zoomed()){if(dx>=dy){if(e.cancelable)e.preventDefault();chart.pan({x:t.clientX-tx},undefined,'none');tx=t.clientX;ty=t.clientY;}return;}if(dy>dx)return;scrub=true;}
 if(e.cancelable)e.preventDefault();readAt(t.clientX);},{passive:false});
for(const n of['touchend','touchcancel'])$('cv').addEventListener(n,()=>{clearTimeout(hold);scrub=false;});
document.addEventListener('touchstart',e=>{if(e.target!==$('cv'))readOff();},{passive:true});
$('cv').addEventListener('contextmenu',e=>e.preventDefault());
async function load(){
 const id=++req,m=$('cmsg');if(!chart){m.hidden=false;m.textContent='Loading chart…';}
 try{const r=await fetch('/api/chart?hours='+hours,{signal:AbortSignal.timeout(30000)});const d=await r.json();if(id!==req)return;
  if(!d.labels.length){if(chart){chart.destroy();chart=null;}m.hidden=false;m.textContent='No data in this range yet. The logger writes every minute.';$('sum').textContent='';return;}
  m.hidden=true;rules=hours<=24?d.rules:[];build(d);const q=d.summary;
  $('sum').textContent=`Solar ${nf(q.pv,1)} kWh, used ${nf(q.load,1)} kWh. `+(q.diff>=0?`The other ${nf(q.diff,1)} kWh was stored or lost in conversion.`:`The missing ${nf(-q.diff,1)} kWh came from the battery.`);
 }catch(e){if(id===req){m.hidden=!!chart;m.textContent='Could not load the chart. Pick a range to try again.';}}}
function build(d){
 Chart.Tooltip.positioners.atas=function(it,p){return it.length?{x:it[0].element.x,y:this.chart.chartArea.top}:false;};
 const vis=[...$('leg').querySelectorAll('[data-i]')].map(b=>b.getAttribute('aria-pressed')==='true');if(chart)chart.destroy();$('b-zoom').hidden=true;
 const ds=(l,v,c,y,i)=>({label:l,data:v,borderColor:css(c),backgroundColor:css(c)+'2b',fill:i<2,borderWidth:2,pointRadius:0,tension:.15,yAxisID:y,hidden:!vis[i]}),tk={color:css('--dim'),font:{size:12}},gr={color:css('--line')};
 chart=new Chart($('cv'),{type:'line',plugins:[marks],data:{labels:d.labels,datasets:[ds('Battery',d.soc,'--bat','p',0),ds('Solar',d.pv,'--sun','w',1),ds('Load',d.ac_out,'--load','w',2)]},
  options:{animation:false,events:['mousemove','mouseout'],responsive:true,maintainAspectRatio:false,layout:{padding:{top:16}},interaction:{mode:'index',intersect:false},
  plugins:{legend:{display:false},tooltip:{position:'atas',caretSize:0,callbacks:{label:i=>` ${i.dataset.label}: ${nf(i.raw)}${i.datasetIndex?' W':'%'}`,afterBody:i=>rules.filter(r=>Math.abs(r.i-i[0].dataIndex)<=1).map(r=>r.time+' '+(ATURAN[r.rule]||r.label))}},
   zoom:{pan:{enabled:matchMedia('(hover:hover)').matches,mode:'x',threshold:15},limits:{x:{minRange:10}},zoom:{wheel:{enabled:true,speed:.08,modifierKey:'ctrl'},pinch:{enabled:true},mode:'x',onZoom:()=>{$('b-zoom').hidden=false;}}}},
  scales:{x:{ticks:{...tk,maxTicksLimit:innerWidth<600?5:8,maxRotation:0},grid:{display:false}},w:{stack:'s',stackWeight:3,min:0,suggestedMax:100,ticks:{...tk,maxTicksLimit:5,callback:v=>nf(v)+' W'},grid:gr},p:{stack:'s',stackWeight:2,min:0,max:100,offset:true,ticks:{...tk,stepSize:50,callback:v=>v+'%'},grid:gr}}}});}
$('perseg').onclick=e=>{const b=e.target.closest('button');if(!b)return;hours=+b.dataset.h;$('perseg').querySelectorAll('button').forEach(x=>x.setAttribute('aria-pressed',x===b));load();};
$('leg').onclick=e=>{const b=e.target.closest('[data-i]');if(!b)return;const v=b.getAttribute('aria-pressed')!=='true';b.setAttribute('aria-pressed',v);if(chart)chart.setDatasetVisibility(+b.dataset.i,v),chart.update();};
$('b-zoom').onclick=()=>{chart.resetZoom();$('b-zoom').hidden=true;readOff();};
matchMedia('(prefers-color-scheme:dark)').addEventListener('change',load);
if(INIT){S=INIT;draw();setTimeout(poll,3000);}else poll();
sys();setInterval(sys,10000);addEventListener('DOMContentLoaded',load);setInterval(()=>{if(!document.hidden&&!zoomed()&&!(chart&&chart.tooltip.getActiveElements().length))load();},300000);
</script>
</body>
</html>
"""

# ================================================================
# ACTION HANDLER
# ================================================================
def do_action(body):
    try:
        data = json.loads(body)
        t = data.get("type")
        if t == "ac" and _mqtt_client and data.get("value") in ("ON","OFF"):
            _mqtt_client.publish(TOPIC_CMD, data["value"])
        elif t == "pause":
            open(PAUSE_FLAG,"w").close()
        elif t == "resume":
            try: os.remove(PAUSE_FLAG)
            except: pass
    except: pass

# ================================================================
# HTTP HANDLER
# ================================================================
class Handler(BaseHTTPRequestHandler):
    def send_body(self, b, ctype, cache="no-store"):
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", cache)
        if len(b) > 1000 and "gzip" in self.headers.get("Accept-Encoding", ""):
            b = gzip.compress(b, 5)
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers(); self.wfile.write(b)

    def do_GET(self):
        if self.path in ("/","/index.html"):
            awal = json.dumps(get_status()).replace("<", "\\u003c")
            self.send_body(HTML.replace("/*INIT*/null", awal).encode("utf-8"), "text/html;charset=utf-8")

        elif self.path.startswith("/static/"):
            fname = os.path.basename(self.path)  # tanpa '..': jangan sampai berkas lain terbaca
            fpath = os.path.expanduser(f'~/static/{fname}')
            if os.path.isfile(fpath):
                with open(fpath,'rb') as body: data=body.read()
                self.send_body(data, 'application/javascript', 'max-age=604800')
            else:
                self.send_response(404)
                self.end_headers()
            return
        elif self.path == "/api/status":
            b = json.dumps(get_status()).encode("utf-8")
            self.send_body(b, "application/json")

        elif self.path == "/api/system":
            b = json.dumps(get_system_info()).encode("utf-8")
            self.send_body(b, "application/json")

        elif self.path.startswith("/api/chart"):
            from urllib.parse import urlparse,parse_qs
            qs    = parse_qs(urlparse(self.path).query)
            hours = int(qs.get("hours",["24"])[0])
            label = qs.get("label",["1D"])[0]
            b     = json.dumps(get_chart(hours,label)).encode("utf-8")
            self.send_body(b, "application/json")

        else:
            self.send_response(404); self.end_headers()

    def do_POST(self):
        # Hanya JSON: situs lain di browser tidak bisa memencet tombol ini diam-diam
        if self.headers.get("Content-Type","").split(";")[0] != "application/json":
            self.send_response(415); self.end_headers(); return
        if self.path == "/api/reboot":
            import subprocess
            subprocess.Popen(["sudo","reboot"])
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.end_headers()
            self.wfile.write(b'{"ok":true}')
            return

        if self.path == "/api/action":
            length = int(self.headers.get("Content-Length",0))
            body   = self.rfile.read(length)
            do_action(body)
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.end_headers()
            self.wfile.write(b'{"ok":true}')
        else:
            self.send_response(404); self.end_headers()

    def log_message(self,*args): pass

# ================================================================
# MAIN
# ================================================================
if __name__ == "__main__":
    threading.Thread(target=weather_thread, daemon=True).start()
    t = threading.Thread(target=mqtt_thread, daemon=True)
    t.start()
    import time; time.sleep(1.5)
    print(f"Bluetti Dashboard :  http://0.0.0.0:{PORT}")
    ThreadingHTTPServer.request_queue_size = 64  # bawaan 5: browser yang membuka banyak sambungan tertahan
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
