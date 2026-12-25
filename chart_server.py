#!/usr/bin/env python3
"""
chart_server.py — Bluetti Dashboard (satu halaman: status, kendali, grafik, kesehatan)
Port    : 8080
Service : chart.service
"""

import bisect, os, csv, json, re, subprocess, threading, urllib.request
from datetime import datetime, timedelta
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
import paho.mqtt.client as mqtt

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
def service_info(name):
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

_pv_cache = {"ts": 0, "val": None}

def get_pv_today():
    """kWh panel hari ini, dihitung ulang paling sering tiap 60 detik."""
    import time as _time
    if _time.time() - _pv_cache["ts"] > 60:
        midnight = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        _pv_cache["val"] = sum(r["pv"] or 0 for r in read_rows(midnight)) / 60 / 1000
        _pv_cache["ts"] = _time.time()
    return _pv_cache["val"]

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
    absorbed_pct = None; pv_today = None
    try:
        pv_today = get_pv_today()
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
    import time as _time
    now = _time.time()
    if _weather_cache["data"] and (now - _weather_cache["ts"]) < WEATHER_CACHE_SEC:
        return _weather_cache["data"]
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
    load = sum((r.get("total_out") or r.get("ac_out") or 0) for r in rows)/60/1000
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
<html lang="id">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>Bluetti rumah</title>
<script src="/static/chart.min.js" defer></script>
<script src="/static/hammer.min.js" defer></script>
<script src="/static/zoom.min.js" defer></script>
<style>
/* Warna = arti: kuning matahari, hijau baterai, biru beban rumah. Merah hanya untuk masalah. */
:root{color-scheme:light dark;
 --bg:#f3f4f1;--card:#fff;--line:#dcdfd8;--ink:#1c211d;--dim:#5c665e;
 --sun:#a86400;--bat:#1f7a4d;--load:#2b62a8;--bad:#b3261e;--track:#e4e7e0;--btn:#1f7a4d;--btnink:#fff}
@media (prefers-color-scheme:dark){:root{
 --bg:#121512;--card:#1b1f1b;--line:#303630;--ink:#e9ece7;--dim:#a0aaa1;
 --sun:#efb040;--bat:#5cc48c;--load:#7fb0ee;--bad:#ff8a80;--track:#2b312b;--btn:#5cc48c;--btnink:#0d1a12}}
*{box-sizing:border-box;margin:0}
body{background:var(--bg);color:var(--ink);font:15px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;font-variant-numeric:tabular-nums}
main{max-width:1120px;margin:0 auto;padding:16px 16px 40px;display:grid;gap:14px}
header{display:flex;justify-content:space-between;align-items:baseline;gap:12px}
h1{font-size:18px}h2{font-size:15px;margin-bottom:10px}
.dim{color:var(--dim)}.bad{color:var(--bad)}small{font-size:13px}
section{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px;min-width:0}
#warn{border-color:var(--bad);color:var(--bad);font-weight:600}
[hidden]{display:none!important}
.soc{display:flex;align-items:baseline;gap:12px;flex-wrap:wrap}
.soc b{font-size:60px;line-height:1;letter-spacing:-2px}
.bar{position:relative;height:12px;border-radius:6px;background:var(--track);margin:14px 0 4px;overflow:hidden}
.bar i{display:block;height:100%;background:var(--bat);transition:width .4s}
.bar u{position:absolute;left:var(--b,90%);top:0;bottom:0;width:2px;background:var(--ink);opacity:.55}
.mark{position:relative;height:18px;font-size:12px;color:var(--dim)}.mark span{position:absolute;right:calc(100% - var(--b,90%));white-space:nowrap}
.flow{display:grid;grid-template-columns:repeat(4,1fr);border-top:1px solid var(--line);margin-top:12px;padding-top:12px;gap:8px}
.flow div{min-width:0}.flow span{display:block;font-size:13px;color:var(--dim)}.flow b{font-size:19px;white-space:nowrap}
.sun{color:var(--sun)}.bat{color:var(--bat)}.load{color:var(--load)}
button{font:inherit;font-weight:600;min-height:44px;padding:8px 14px;border-radius:8px;border:1px solid var(--line);background:var(--card);color:var(--ink);cursor:pointer}
button:hover{border-color:var(--dim)}button:focus-visible,summary:focus-visible{outline:2px solid var(--load);outline-offset:2px}
button:disabled{opacity:.55;cursor:default}
button.main{background:var(--btn);color:var(--btnink);border-color:var(--btn)}
button.danger{color:var(--bad);border-color:var(--bad)}
.ctl{display:grid;grid-template-columns:1fr 1fr;gap:14px 16px;align-items:center}
.ctl p{min-width:0}.ctl button{width:100%}.ctl strong{display:block}
.seg{display:flex;gap:6px;flex-wrap:wrap}@media (max-width:899px){#perseg{width:100%}#perseg button{padding:6px 2px}}.seg button{flex:1;padding:6px 8px;white-space:nowrap}
.seg button[aria-pressed=true]{background:var(--ink);color:var(--card);border-color:var(--ink)}
.head{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:10px}.head h2{margin:0}
.cv{position:relative;height:330px}.cv canvas{touch-action:pan-y!important}
#cmsg{position:absolute;inset:0;display:grid;place-items:center;text-align:center;color:var(--dim)}
.leg{display:flex;gap:4px 8px;flex-wrap:wrap;margin-top:6px}
.leg button{border:0;background:none;padding:4px 8px;font-size:14px}.leg button[aria-pressed=false]{opacity:.5;text-decoration:line-through}
.leg i{display:inline-block;width:14px;height:3px;vertical-align:middle;margin-right:6px;background:currentColor}
dl{display:grid;grid-template-columns:1fr auto;gap:7px 14px}dt{color:var(--dim)}dd{margin:0;font-weight:600;text-align:right}
.note{margin-top:12px;font-size:14px;color:var(--dim)}
.hrs{display:flex;align-items:flex-end;gap:3px;height:84px;margin-top:12px}
.hrs div{flex:1;background:var(--sun);border-radius:2px 2px 0 0;min-height:2px}.hrs .past{opacity:.35}
.hl{display:flex;justify-content:space-between;font-size:12px;color:var(--dim);margin-top:4px}
details{border-top:1px solid var(--line);padding:4px 0}details:first-of-type{border-top:0}
summary{cursor:pointer;font-weight:600;padding:10px 0;min-height:44px}
pre{white-space:pre-wrap;overflow-wrap:anywhere;font:13px/1.55 ui-monospace,Menlo,Consolas,monospace;max-height:320px;overflow:auto;padding-bottom:8px}
dialog{margin:auto;border:1px solid var(--line);border-radius:10px;background:var(--card);color:var(--ink);padding:20px;width:min(92vw,360px)}
dialog::backdrop{background:rgb(0 0 0/.5)}dialog p{margin:8px 0 18px}dialog div{display:flex;gap:10px}dialog button{flex:1}
@media (min-width:900px){main{grid-template-columns:minmax(0,5fr) minmax(0,7fr);align-items:start}
 header,#warn{grid-column:1/-1}.col{display:grid;gap:14px}.cv{height:400px}}
@media (max-width:899px){.col{display:contents}#s-now{order:1}#s-ctl{order:2}#s-chart{order:3}#s-sun{order:4}#s-health{order:5}#s-more{order:6}header{order:-2}#warn{order:-1}}
@media (max-width:420px){.flow{grid-template-columns:1fr 1fr}}
@media (prefers-reduced-motion:reduce){*{transition:none!important}}
</style>
</head>
<body>
<main>
<header><h1>Bluetti rumah</h1><small class="dim" id="upd">Menghubungi Pi…</small></header>
<section id="warn" role="alert" hidden></section>

<div class="col">
<section id="s-now">
  <div class="soc"><b id="soc">--%</b><span id="state" class="dim">Memuat data baterai…</span></div>
  <div class="bar"><i id="socbar" style="width:0"></i><u></u></div>
  <div class="mark"><span id="batas"></span></div>
  <div class="flow">
    <div><span>Panel surya</span><b class="sun" id="pv">--</b></div>
    <div><span>Beban AC</span><b class="load" id="ac">--</b></div>
    <div><span>Beban DC</span><b class="load" id="dc">--</b></div>
    <div><span>PLN</span><b id="grid">--</b></div>
  </div>
</section>

<section id="s-ctl"><div class="ctl">
  <p><strong id="acst">Keluaran AC</strong><small class="dim" id="rule">Aturan terakhir: --</small></p>
  <button id="b-ac" disabled>Memuat…</button>
  <p><strong id="autost">Otomasi</strong><small class="dim" id="autonote">Mengatur AC sesuai baterai dan PLN</small></p>
  <button id="b-auto" disabled>Memuat…</button>
</div><p class="note" id="actmsg" role="status" hidden></p></section>

<section id="s-sun">
  <div class="head"><h2>Perkiraan matahari</h2><div class="seg" id="dayseg"><button data-d="today" aria-pressed="true">Hari ini</button><button data-d="tomorrow" aria-pressed="false">Besok</button></div></div>
  <p id="suntxt" class="dim">Memuat prakiraan…</p>
  <div class="hrs" id="hrs"></div><div class="hl"><span>06:00</span><span>12:00</span><span>17:00</span></div>
</section>
</div>

<div class="col">
<section id="s-chart">
  <div class="head"><h2>Riwayat baterai dan daya</h2>
  <div class="seg" id="perseg"><button data-h="6" aria-pressed="false">6 jam</button><button data-h="24" aria-pressed="true">1 hari</button><button data-h="168" aria-pressed="false">7 hari</button><button data-h="720" aria-pressed="false">30 hari</button></div></div>
  <div class="cv"><canvas id="cv" role="img" aria-label="Grafik persen baterai, daya panel, dan beban"></canvas><div id="cmsg">Memuat grafik…</div></div>
  <div class="leg" id="leg"><button class="bat" data-i="0" aria-pressed="true"><i></i>Baterai</button><button class="sun" data-i="1" aria-pressed="true"><i></i>Panel</button><button class="load" data-i="2" aria-pressed="true"><i></i>Beban</button><button id="b-zoom" class="dim" hidden>Kembalikan zoom</button></div>
  <p class="note" id="sum"></p>
</section>

<section id="s-health">
  <h2>Kesehatan baterai</h2>
  <dl id="health"><dt>Memuat pengukuran…</dt><dd></dd></dl>
  <p class="note" id="hnote"></p>
</section>

<section id="s-more">
  <details id="d-log"><summary>Log otomasi</summary><pre id="log">Memuat log…</pre></details>
  <details id="d-sys"><summary>Kondisi Raspberry Pi</summary><dl id="sys"><dt>Membaca kondisi Pi…</dt><dd></dd></dl><p style="margin:14px 0 6px"><button class="danger" id="b-reboot">Reboot Pi</button></p></details>
</section>
</div>
</main>

<dialog id="dlg"><h2 id="dt"></h2><p id="dp"></p><div><button id="dn">Batal</button><button id="dy" class="main"></button></div></dialog>

<script>
const $=id=>document.getElementById(id), css=v=>getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const nf=(v,d=0)=>v==null?'--':Number(v).toLocaleString('id-ID',{minimumFractionDigits:d,maximumFractionDigits:d});
const W=v=>v==null?'--':nf(v)+' W';
const dur=t=>t.replace(/[↑↓]/g,'').trim().replace(/(\d)([dhm])\b/g,(_,n,u)=>n+{d:' hari',h:' jam',m:' menit'}[u]);
const CUACA={'☀️':'cerah','🌙':'malam cerah','🌤️':'cerah berawan','⛅':'berawan','🌧️':'hujan','⛈️':'hujan petir'};
let S=null, day='today', waitAc=null, chart=null, rules=[], hours=24, req=0;

function ask(t,p,y,danger){return new Promise(ok=>{$('dt').textContent=t;$('dp').textContent=p;$('dy').textContent=y;
  $('dy').className=danger?'danger':'main';const d=$('dlg');d.returnValue='';
  $('dy').onclick=()=>d.close('y');$('dn').onclick=()=>d.close('');d.onclose=()=>ok(d.returnValue==='y');d.showModal();});}
const post=(u,b)=>fetch(u,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b||{})}).then(r=>{if(!r.ok)throw 0;});
function msg(t,bad){const m=$('actmsg');m.hidden=!t;m.textContent=t||'';m.classList.toggle('bad',!!bad);}
function rows(el,list){el.replaceChildren(...list.flatMap(([a,b])=>{const t=document.createElement('dt'),d=document.createElement('dd');t.textContent=a;d.textContent=b;return[t,d];}));}

async function poll(){
  try{const r=await fetch('/api/status',{signal:AbortSignal.timeout(12000)});if(!r.ok)throw 0;S=await r.json();draw();}
  catch(e){$('upd').textContent='Pi tidak menjawab';warn('Pi tidak menjawab. Angka di bawah mungkin sudah lama. Halaman mencoba lagi sendiri.');}
  setTimeout(poll,5000);
}
function warn(t){$('warn').hidden=!t;$('warn').textContent=t||'';}
function draw(){
  const s=S,out=(s.ac_out||0)+(s.dc_out||0),net=(s.pv||0)-out;
  $('upd').textContent='Diperbarui '+s.time;
  warn(!s.fresh?'Data dari Bluetti berhenti masuk. Watchdog di Pi akan menyambungkan ulang dalam beberapa menit.':!s.auto_active?'Layanan otomasi mati. AC tidak diatur otomatis.':'');
  $('soc').textContent=s.soc==null?'--%':nf(s.soc)+'%';
  $('soc').className=s.soc!=null&&s.soc<=40?'bad':'';
  $('socbar').style.width=(s.soc||0)+'%';
  if(s.batas!=null){document.documentElement.style.setProperty('--b',s.batas+'%');$('batas').textContent='AC ditahan mulai '+s.batas+'%';}
  const rem=s.time_rem&&s.time_rem!=='--'?dur(s.time_rem):'';
  $('state').textContent=net>10?'Mengisi '+W(net)+(rem?', penuh sekitar '+rem+' lagi':''):net<-10?'Terpakai '+W(-net)+(rem?', sisa sekitar '+rem:''):'Diam, tidak mengisi dan tidak terpakai';
  $('pv').textContent=W(s.pv);$('ac').textContent=s.ac_on==='ON'?W(s.ac_out):'Mati';$('dc').textContent=s.dc_on==='ON'?W(s.dc_out):'Mati';
  $('grid').textContent=s.grid_v==null?'--':s.grid_v<50?'Padam':nf(s.grid_v)+' V';$('grid').className=s.grid_v!=null&&s.grid_v<50?'bad':'';
  const on=s.ac_on==='ON',known=on||s.ac_on==='OFF';
  $('acst').textContent='Keluaran AC '+(known?(on?'menyala':'mati'):'belum terbaca');
  $('rule').textContent='Aturan terakhir: '+s.last_rule;
  if(waitAc){if(s.ac_on===waitAc.v){msg('AC sudah '+(on?'menyala.':'mati.'));waitAc=null;}
    else if(Date.now()>waitAc.t){msg('Bluetti belum mengikuti perintah. Coba lagi, atau cek sambungan Bluetooth di log.',true);waitAc=null;}}
  $('b-ac').disabled=!known||!!waitAc;$('b-ac').textContent=waitAc?'Mengirim…':on?'Matikan AC':'Nyalakan AC';$('b-ac').className=on?'':'main';
  $('autost').textContent=!s.auto_active?'Otomasi mati':s.auto_paused?'Otomasi dijeda':'Otomasi berjalan';
  $('autonote').textContent=s.auto_paused?'Hanya batas aman 40% yang tetap bekerja':'Mengatur AC sesuai baterai dan PLN';
  $('b-auto').disabled=false;$('b-auto').textContent=s.auto_paused?'Lanjutkan':'Jeda otomasi';
  sun();health();
  const l=$('log'),b=l.scrollHeight-l.scrollTop-l.clientHeight<30;l.textContent=(s.log||[]).join('\n')||'Log masih kosong.';if(b)l.scrollTop=l.scrollHeight;
}
function sun(){
  const w=S.weather;if(!w){$('suntxt').textContent='Prakiraan cuaca belum bisa diambil. Dicoba lagi otomatis.';$('hrs').replaceChildren();return;}
  const t=day==='today',d=w[day],c=CUACA[d.icon]||'';
  $('suntxt').textContent=t?`Masuk ${nf(S.pv_today,1)} kWh dari perkiraan ${nf(d.pv_est,1)} kWh.`+(d.rem_kwh>0?` Sisa sekitar ${nf(d.rem_kwh,1)} kWh.`:'')+` Sekarang ${c}, ${nf(d.temp,1)}°C.`
    :`Perkiraan ${nf(d.pv_est,1)} kWh, ${c}, suhu tertinggi ${nf(d.temp,1)}°C.`;
  const h=(t?w.irr_today:w.irr_tomorrow).filter(x=>x.h>=6&&x.h<=17),now=new Date().getHours();
  $('hrs').replaceChildren(...h.map(x=>{const e=document.createElement('div');e.style.height=Math.min(100,x.irr/10)+'%';e.title=`${x.h}:00, ${nf(x.irr)} W/m², ${CUACA[x.icon]||''}`;if(t&&x.h<now)e.className='past';return e;}));
}
function health(){
  const g=S.degradation,c=S.calibration_days;
  const L=[];
  if(g)L.push(['Kapasitas terukur',nf(g.last_wh)+' Wh'],['Dibanding baru (2.048 Wh)',nf(g.last_wh/20.48)+'%'],['Tanggal ukur',g.last_date.slice(0,10).split('-').reverse().join('-')]);
  L.push(['Terakhir penuh (kalibrasi)',c==null?'belum tercatat':c===0?'hari ini':c+' hari lalu']);
  rows($('health'),L);
  $('hnote').textContent=(c!=null&&c>=4?'Sudah '+c+' hari tidak penuh, jadi angka persen bisa terbaca lebih tinggi dari isi sebenarnya. ':'')
    +'Kapasitas diukur dari listrik yang keluar, belum ditambah rugi inverter. Ukuran baru muncul bila AC menyala minimal 25 menit tanpa matahari.';
}

$('dayseg').onclick=e=>{const b=e.target.closest('button');if(!b)return;day=b.dataset.d;press($('dayseg'),b);if(S)sun();};
function press(box,b){box.querySelectorAll('button').forEach(x=>x.setAttribute('aria-pressed',x===b));}
$('b-ac').onclick=async()=>{const v=S.ac_on==='ON'?'OFF':'ON';
  if(!await ask(v==='ON'?'Nyalakan AC?':'Matikan AC?',v==='ON'?'Beban rumah akan memakai baterai.':'Beban yang memakai baterai akan terputus dari Bluetti.',v==='ON'?'Nyalakan':'Matikan',v==='OFF'))return;
  try{await post('/api/action',{type:'ac',value:v});waitAc={v,t:Date.now()+20000};msg('Perintah dikirim, menunggu Bluetti…');draw();}catch(e){msg('Perintah gagal dikirim ke Pi.',true);}};
$('b-auto').onclick=async()=>{const p=S.auto_paused;
  if(!await ask(p?'Lanjutkan otomasi?':'Jeda otomasi?',p?'AC kembali diatur otomatis.':'AC tidak menyala sendiri saat PLN padam. Batas aman 40% tetap bekerja.',p?'Lanjutkan':'Jeda',!p))return;
  try{await post('/api/action',{type:p?'resume':'pause'});S.auto_paused=!p;msg('');draw();}catch(e){msg('Perintah gagal dikirim ke Pi.',true);}};
$('b-reboot').onclick=async()=>{if(!await ask('Reboot Pi?','Otomasi dan halaman ini berhenti sekitar 1 menit.','Reboot',true))return;
  try{await post('/api/reboot');warn('Pi sedang reboot. Halaman tersambung lagi sendiri.');}catch(e){warn('Perintah reboot gagal dikirim.');}};
let st=null;async function sys(){try{const d=await(await fetch('/api/system')).json();
  rows($('sys'),[['CPU',nf(d.cpu)+'%'],['Suhu',nf(d.temp,1)+'°C'],['Memori',`${d.ram_used} dari ${d.ram_total} MB`],['Kartu SD',`${nf(d.disk_used,1)} dari ${nf(d.disk_total,1)} GB`],['Menyala',dur(d.uptime)]]);}
  catch(e){rows($('sys'),[['Kondisi Pi gagal dibaca, dicoba lagi',''] ]);}}
$('d-sys').ontoggle=e=>{clearInterval(st);if(e.target.open){sys();st=setInterval(sys,5000);}};
$('d-log').ontoggle=()=>{$('log').scrollTop=1e9;};

const marks={id:'marks',afterDatasetsDraw(c){const a=c.chartArea,x=c.scales.x,k=c.ctx;k.save();k.strokeStyle=k.fillStyle=css('--dim');k.font='11px system-ui';k.textAlign='center';let last=-99;
  for(const r of rules){if(r.i<x.min||r.i>x.max)continue;const p=x.getPixelForValue(r.i);k.globalAlpha=.45;k.setLineDash([3,3]);k.beginPath();k.moveTo(p,a.top);k.lineTo(p,a.bottom);k.stroke();
    if(p-last>24){k.globalAlpha=1;k.fillText(r.rule,p,a.top-5);last=p;}}k.restore();}};
async function load(){
  const id=++req,m=$('cmsg');m.hidden=false;m.textContent='Memuat grafik…';
  try{const r=await fetch('/api/chart?hours='+hours,{signal:AbortSignal.timeout(30000)});const d=await r.json();if(id!==req)return;
    if(!d.labels.length){if(chart){chart.destroy();chart=null;}m.textContent='Belum ada data di rentang ini. Pencatat menulis tiap menit.';$('sum').textContent='';return;}
    m.hidden=true;rules=hours<=24?d.rules:[];build(d);const q=d.summary;
    $('sum').textContent=`Panel ${nf(q.pv,1)} kWh, terpakai ${nf(q.load,1)} kWh. `+(q.diff>=0?`Selisih ${nf(q.diff,1)} kWh tersimpan di baterai atau hilang sebagai rugi alat.`:`Kekurangan ${nf(-q.diff,1)} kWh diambil dari baterai.`);
  }catch(e){if(id===req){m.hidden=false;m.textContent='Grafik gagal dimuat. Pilih rentang lagi untuk mencoba ulang.';}}
}
function build(d){
  const vis=[...$('leg').querySelectorAll('[data-i]')].map(b=>b.getAttribute('aria-pressed')==='true');
  if(chart)chart.destroy();$('b-zoom').hidden=true;
  const ds=(l,v,c,y,i)=>({label:l,data:v,borderColor:css(c),backgroundColor:css(c)+'22',fill:i<2,borderWidth:2,pointRadius:0,tension:.15,yAxisID:y,hidden:!vis[i]});
  const tk={color:css('--dim'),font:{size:12}},gr={color:css('--line')};
  chart=new Chart($('cv'),{type:'line',plugins:[marks],data:{labels:d.labels,datasets:[ds('Baterai',d.soc,'--bat','p',0),ds('Panel',d.pv,'--sun','w',1),ds('Beban',d.ac_out,'--load','w',2)]},
   options:{animation:false,responsive:true,maintainAspectRatio:false,layout:{padding:{top:16}},interaction:{mode:'index',intersect:false},
    plugins:{legend:{display:false},tooltip:{callbacks:{label:i=>` ${i.dataset.label}: ${nf(i.raw)}${i.datasetIndex?' W':'%'}`,afterBody:i=>rules.filter(r=>Math.abs(r.i-i[0].dataIndex)<=1).map(r=>r.time+' '+r.label)}},
     zoom:{pan:{enabled:true,mode:'x',threshold:15},limits:{x:{minRange:10}},zoom:{wheel:{enabled:true,speed:.08,modifierKey:'ctrl'},pinch:{enabled:true},mode:'x',onZoom:()=>{$('b-zoom').hidden=false;}}}},
    scales:{x:{ticks:{...tk,maxTicksLimit:innerWidth<600?5:8,maxRotation:0},grid:{display:false}},
     w:{stack:'s',stackWeight:3,min:0,suggestedMax:100,ticks:{...tk,maxTicksLimit:5,callback:v=>nf(v)+' W'},grid:gr},
     p:{stack:'s',stackWeight:2,min:0,max:100,offset:true,ticks:{...tk,stepSize:50,callback:v=>v+'%'},grid:gr}}}});
}
$('perseg').onclick=e=>{const b=e.target.closest('button');if(!b)return;hours=+b.dataset.h;press($('perseg'),b);load();};
$('leg').onclick=e=>{const b=e.target.closest('[data-i]');if(!b)return;const v=b.getAttribute('aria-pressed')!=='true';b.setAttribute('aria-pressed',v);if(chart)chart.setDatasetVisibility(+b.dataset.i,v),chart.update();};
$('b-zoom').onclick=()=>{chart.resetZoom();$('b-zoom').hidden=true;};
matchMedia('(prefers-color-scheme:dark)').addEventListener('change',load);
poll();addEventListener('DOMContentLoaded',load);setInterval(()=>{if(!document.hidden&&$('b-zoom').hidden)load();},300000);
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
    def do_GET(self):
        if self.path in ("/","/index.html"):
            b = HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type","text/html;charset=utf-8")
            self.send_header("Content-Length",str(len(b)))
            self.end_headers(); self.wfile.write(b)

        elif self.path.startswith("/static/"):
            fname = os.path.basename(self.path)  # tanpa '..': jangan sampai berkas lain terbaca
            fpath = os.path.expanduser(f'~/static/{fname}')
            if os.path.isfile(fpath):
                with open(fpath,'rb') as body: data=body.read()
                self.send_response(200)
                self.send_header('Content-Type','application/javascript')
                self.send_header('Cache-Control','max-age=604800')
                self.send_header('Content-Length',str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send_response(404)
                self.end_headers()
            return
        elif self.path == "/api/status":
            b = json.dumps(get_status()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(b)))
            self.end_headers(); self.wfile.write(b)

        elif self.path == "/api/system":
            b = json.dumps(get_system_info()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(b)))
            self.end_headers(); self.wfile.write(b)

        elif self.path.startswith("/api/chart"):
            from urllib.parse import urlparse,parse_qs
            qs    = parse_qs(urlparse(self.path).query)
            hours = int(qs.get("hours",["24"])[0])
            label = qs.get("label",["1D"])[0]
            b     = json.dumps(get_chart(hours,label)).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(b)))
            self.end_headers(); self.wfile.write(b)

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
    t = threading.Thread(target=mqtt_thread, daemon=True)
    t.start()
    import time; time.sleep(1.5)
    print(f"Bluetti Dashboard :  http://0.0.0.0:{PORT}")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
