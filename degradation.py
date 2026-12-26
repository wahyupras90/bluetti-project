#!/usr/bin/env python3
"""
degradation.py — Bluetti Battery Degradation Tracker
Hitung kapasitas efektif baterai dari window discharge bersih

Cron tiap jam:
  0 * * * * /home/wahyu/bluetti-desalvo/bin/python /home/wahyu/degradation.py

Syarat (24 jam terakhir), siang maupun malam:
  - AC ON terus, tanpa celah data > 3 menit
  - SOC turun >= 10% dan minimal 25 titik
  - baterai penuh (>= 99%) minimal 60 menit, paling lama 30 jam sebelum penurunan itu
  - energi baterai = keluaran (termasuk perkiraan 5 W untuk Pi) - solar; solar <= 60% keluaran
"""

import os, csv
from datetime import datetime, timedelta

CSV_FILE   = os.path.expanduser("~/bluetti_history.csv")
CSV_RAM    = "/tmp/bluetti_history.csv"
DEG_FILE   = os.path.expanduser("~/bluetti_degradation.csv")
WINDOW_MIN = 1440
MIN_POINTS = 25
MIN_DROP   = 10     # SOC turun minimal 10%, supaya pembulatan persen kecil pengaruhnya
FULL_SOC   = 99     # dianggap penuh
FULL_TITIK = 60     # penuh minimal 60 menit (dalam 6 jam); menyentuh 99% sebentar tidak membetulkan persen
FULL_JAM   = 30     # ukur paling lama 30 jam sesudah penuh; lewat dari itu persen meleset (data Des 2026)
MAX_SOLAR  = 0.6    # solar paling banyak 60% dari keluaran
DC_PI_W    = 5      # perkiraan beban Pi di port DC; Bluetti melaporkannya 0 W (turun ~3% per malam saat AC mati)
BLUETTI_NOMINAL = 2048  # Wh kapasitas nominal Elite 200 V2

def ensure_header():
    if not os.path.exists(DEG_FILE):
        with open(DEG_FILE, "w", newline="") as f:
            csv.writer(f).writerow([
                "date","time","eff_capacity_wh",
                "avg_load_w","soc_start","soc_end",
                "duration_min","valid_points"
            ])

def load_window():
    """Baca 24 jam terakhir + 30 jam sebelumnya (mencari kapan penuh) dari history CSV (RAM + disk)."""
    cutoff = datetime.now() - timedelta(minutes=WINDOW_MIN, hours=FULL_JAM)
    rows = []
    seen = set()
    for path in [CSV_FILE, CSV_RAM]:
        if not os.path.exists(path): continue
        try:
            with open(path) as f:
                for row in csv.DictReader(f):
                    try:
                        ts = datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")
                        if ts < cutoff: continue
                        if row["timestamp"] in seen: continue
                        seen.add(row["timestamp"])
                        soc    = float(row["soc"]) if row.get("soc") else None
                        pv     = float(row["pv"]) if row.get("pv") else None
                        ac_out = float(row.get("total_out") or row.get("ac_out") or 0)
                        ac_on  = row.get("ac_on","").upper()
                        dc_pi  = 0 if float(row.get("dc_out") or 0) > 0 else DC_PI_W
                        rows.append({"ts": ts, "soc": soc, "pv": pv, "ac_out": ac_out, "ac_on": ac_on, "dc_pi": dc_pi})
                    except: continue
        except: pass
    rows.sort(key=lambda r: r["ts"])
    return rows

def _segmen(rows):
    """Deret AC ON tanpa celah > 3 menit; loncatan SOC >= 3% per titik memutus deret (hitungan persen meleset, bukan energi)."""
    seg = []
    for r in rows:
        ok = r["soc"] is not None and r["pv"] is not None and r["ac_out"] > 10
        if seg and (not ok or (r["ts"] - seg[-1]["ts"]).total_seconds() > 180 or abs(r["soc"] - seg[-1]["soc"]) >= 3):
            yield seg
            seg = []
        if ok: seg.append(r)
    if seg: yield seg

def _turun(seg):
    """(awal, akhir) penurunan SOC terbesar, dihitung dari pergantian persen ke pergantian persen."""
    best, i = None, 0
    for j in range(1, len(seg)):
        if seg[j]["soc"] >= seg[i]["soc"]:
            i = j                      # puncak terakhir
        elif best is None or seg[i]["soc"] - seg[j]["soc"] > seg[best[0]]["soc"] - seg[best[1]]["soc"]:
            best = (i, j)
    return best and seg[best[0] + 1:best[1] + 1]

def validate_window(rows, now=None):
    """Cari penurunan SOC terbesar dalam 24 jam; energi baterai = keluaran dikurangi solar."""
    if not rows:
        return False, "tidak ada data", {}
    awal = (now or datetime.now()) - timedelta(minutes=WINDOW_MIN)
    penuh = [r["ts"] for r in rows if r["soc"] is not None and r["soc"] >= FULL_SOC]
    penuh = [p for i, p in enumerate(penuh) if i + 1 >= FULL_TITIK and p - penuh[i + 1 - FULL_TITIK] <= timedelta(hours=6)]
    if not penuh:
        return False, f"baterai belum penuh 1 jam dalam {FULL_JAM} jam terakhir, persen tidak bisa dipercaya", {}
    calon = [t for t in map(_turun, _segmen([r for r in rows if r["ts"] >= awal])) if t and len(t) >= MIN_POINTS
             and any(timedelta(0) <= t[0]["ts"] - p <= timedelta(hours=FULL_JAM) for p in penuh)]
    if not calon:
        return False, "tidak ada penurunan SOC yang cukup panjang", {}
    best = max(calon, key=lambda t: t[0]["soc"] - t[-1]["soc"])
    soc_start, soc_end = best[0]["soc"], best[-1]["soc"]
    delta_soc = soc_start - soc_end
    if delta_soc < MIN_DROP:
        return False, f"SOC hanya turun {delta_soc:.0f}% (min {MIN_DROP}%)", {}

    keluar = solar = 0.0
    for p, q in zip(best, best[1:]):
        jam = (q["ts"] - p["ts"]).total_seconds() / 3600
        keluar += ((p["ac_out"] + q["ac_out"]) / 2 + p["dc_pi"]) * jam
        solar  += (p["pv"] + q["pv"]) / 2 * jam
    if solar > keluar * MAX_SOLAR:
        return False, f"solar terlalu besar ({solar:.0f} dari {keluar:.0f} Wh)", {}
    duration_h = (best[-1]["ts"] - best[0]["ts"]).total_seconds() / 3600
    bersih = keluar - solar
    return True, "OK", {
        "eff_capacity": round(bersih / (delta_soc / 100)),
        "avg_load": round(bersih / duration_h, 1),      # beban bersih dari baterai
        "soc_start": soc_start, "soc_end": soc_end,
        "delta_soc": delta_soc,
        "duration_min": round(duration_h * 60),
        "valid_points": len(best),
    }

def already_logged_today():
    """Cek apakah sudah ada pengukuran hari ini."""
    if not os.path.exists(DEG_FILE):
        return False
    today = datetime.now().strftime("%Y-%m-%d")
    try:
        with open(DEG_FILE) as f:
            for row in csv.DictReader(f):
                if row.get("date") == today:
                    return True
    except: pass
    return False

def get_baseline():
    """Ambil pengukuran pertama sebagai baseline."""
    if not os.path.exists(DEG_FILE):
        return None
    try:
        with open(DEG_FILE) as f:
            rows = list(csv.DictReader(f))
        if rows:
            return float(rows[0]["eff_capacity_wh"])
    except: pass
    return None

def main():
    now = datetime.now()
    print(f"[{now.strftime('%H:%M:%S')}] degradation check")

    ensure_header()

    # Hanya satu pengukuran per hari
    if already_logged_today():
        print("  sudah ada pengukuran hari ini, skip")
        return

    rows = load_window()
    valid, reason, stats = validate_window(rows)

    if not valid:
        print(f"  window tidak valid: {reason}")
        return

    # Simpan ke CSV
    with open(DEG_FILE, "a", newline="") as f:
        csv.writer(f).writerow([
            now.strftime("%Y-%m-%d"),
            now.strftime("%H:%M"),
            stats["eff_capacity"],
            stats["avg_load"],
            stats["soc_start"],
            stats["soc_end"],
            stats["duration_min"],
            stats["valid_points"],
        ])

    # Hitung degradasi vs baseline
    baseline = get_baseline()
    if baseline:
        deg_pct = (1 - stats["eff_capacity"] / baseline) * 100
        deg_str = f"{deg_pct:+.1f}% vs baseline {baseline:.0f}Wh"
    else:
        deg_str = "baseline (pengukuran pertama)"

    print(f"  ✓ kapasitas efektif: {stats['eff_capacity']} Wh")
    print(f"  ✓ beban rata-rata  : {stats['avg_load']} W")
    print(f"  ✓ SOC {stats['soc_start']}% → {stats['soc_end']}%")
    print(f"  ✓ {deg_str}")

    # Simpan ke JSON untuk dashboard
    import json as _json
    json_file = os.path.expanduser("~/bluetti_degradation.json")
    health_pct = round(stats["eff_capacity"] / 2048 * 100, 1)
    result = {
        "timestamp": now.isoformat(),
        "soc_start": stats["soc_start"], "soc_end": stats["soc_end"],
        "delta_soc": stats["delta_soc"], "duration_h": round(stats["duration_min"]/60, 2),
        "avg_load_w": stats["avg_load"], "energy_wh": round(stats["avg_load"] * stats["duration_min"]/60, 1),
        "cap_eff_wh": stats["eff_capacity"], "nominal_wh": 2048,
        "health_pct": health_pct, "count": stats["valid_points"]
    }
    history = []
    if os.path.exists(json_file):
        try:
            with open(json_file) as f: history = _json.load(f).get("history", [])
        except: pass
    history.append(result)
    with open(json_file, "w") as f:
        _json.dump({"latest": result, "history": history}, f, indent=2)
    print(f"  ✓ JSON tersimpan ({len(history)} pengukuran)")

if __name__ == "__main__":
    main()
