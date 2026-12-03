#!/usr/bin/env python3
"""
Stromverbrauch-App — Janitza UMG 96-PQ-L via Modbus TCP.

Architektur (ein Container):
  - Sammel-Thread: liest alle POLL_SECONDS (Default 60 s) den kumulativen
    Wirkenergie-Zaehler "active energy sum, consumed" und schreibt
    (Zeitstempel, Zaehlerstand, Delta) in eine SQLite-Datenbank.
  - HTTP-Server: Seite mit Perioden-Dropdown + serverseitig gerendertes
    SVG-Balkendiagramm. Keine externen Assets/CDNs.

Registerquellen (offizielle Janitza-Liste, Doc. 2.061.072.0.a, 11/2020):
  - Standard block "Energy, type double": 6012 = active energy sum, consumed
    (double = 64 Bit IEEE 754, 4 Register, Big-Endian)
  - Fallback block "Energy, type float":  5006 = active energy sum, consumed
    (float = 32 Bit IEEE 754, 2 Register, Big-Endian)
  Double hat Vorrang (Praezision bei grossen Zaehlerstaenden).

Sicherheit: ausschliesslich Modbus FC 0x03 (Read Holding Registers).
Es werden niemals Schreibfunktionen gesendet.
"""
import html
import json
import os
import socket
import sqlite3
import struct
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

# ---------------- Konfiguration (Env) ----------------
MODBUS_HOST = os.environ.get("MODBUS_HOST", "192.168.142.56")
MODBUS_PORT = int(os.environ.get("MODBUS_PORT", "502"))
MODBUS_UNIT = int(os.environ.get("MODBUS_UNIT", "1"))
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "60"))
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "8080"))
APP_VERSION = os.environ.get("APP_VERSION", "0.3.23")
DATA_DIR = os.environ.get("DATA_DIR", "/data")
DB_PATH = os.path.join(DATA_DIR, "energy.db")
DOUBLE_REG = int(os.environ.get("ENERGY_DOUBLE_REG", "6012"))   # double, 4 regs
FLOAT_REG = int(os.environ.get("ENERGY_FLOAT_REG", "5006"))     # float, 2 regs
READ_TIMEOUT = 5.0
# Netzgrenzen (EN 50160 / VDE-AR-N 4100, 230 V ±10 %, 50 Hz ±1 %)
LIMIT_U_MIN = float(os.environ.get("LIMIT_U_MIN", "207"))
LIMIT_U_MAX = float(os.environ.get("LIMIT_U_MAX", "253"))
LIMIT_F_MIN = float(os.environ.get("LIMIT_F_MIN", "49.5"))
LIMIT_F_MAX = float(os.environ.get("LIMIT_F_MAX", "50.5"))
# Kosten & Standby-Waechter (Nachts: Poolpumpe / Frostschutz Gewaechshaus = Normalbetrieb,
# daher Standardmaessig DEAKTIVIERT; Alarm erst bei konfigurierter Grenze)
EUR_PER_KWH = float(os.environ.get("EUR_PER_KWH", "0.35"))
NIGHT_POWER_LIMIT_W = float(os.environ.get("NIGHT_POWER_LIMIT_W", "0"))  # 0 = aus
NIGHT_START_HOUR = int(os.environ.get("NIGHT_START_HOUR", "2"))
NIGHT_END_HOUR = int(os.environ.get("NIGHT_END_HOUR", "5"))
# Wettervergleich (Open-Meteo, nur ausgehender GET mit Koordinaten; 0/0 = deaktiviert)
EV_MIN_KW = float(os.environ.get("EV_MIN_KW", "3.4"))
EV_MIN_A = float(os.environ.get("EV_MIN_A", "14"))
# Nachtlast-Regel gilt nur fuer die bestehende Datenbasis (Nutzerangaben), nicht unbegrenzt.
EV_NIGHT_RULE_UNTIL = datetime(2026, 12, 4)
EV_MIN_MIN = int(os.environ.get("EV_MIN_MIN", "30"))
EV_MAX_GAP = int(os.environ.get("EV_MAX_GAP", "10"))
WX_LAT = float(os.environ.get("WX_LAT", "0"))
WX_LON = float(os.environ.get("WX_LON", "0"))

_tid = 0
_tid_lock = threading.Lock()


def next_tid():
    global _tid
    with _tid_lock:
        _tid = (_tid + 1) & 0xFFFF
        return _tid


# ---------------- Modbus TCP (nur lesend, FC 0x03) ----------------
def modbus_read(host, port, unit, addr, count):
    """FC 0x03 Read Holding Registers. Gibt Liste von 16-Bit-Registern zurueck."""
    tid = next_tid()
    pdu = struct.pack(">BHH", 0x03, addr, count)
    frame = struct.pack(">HHHB", tid, 0, len(pdu) + 1, unit) + pdu
    s = socket.create_connection((host, port), timeout=READ_TIMEOUT)
    s.settimeout(READ_TIMEOUT)
    try:
        s.sendall(frame)
        head = b""
        while len(head) < 7:
            c = s.recv(7 - len(head))
            if not c:
                raise ConnectionError("Verbindung geschlossen (MBAP)")
            head += c
        rtid, _proto, length, _unit = struct.unpack(">HHHB", head)
        rest = b""
        need = length - 1
        while len(rest) < need:
            c = s.recv(need - len(rest))
            if not c:
                raise ConnectionError("Verbindung geschlossen (PDU)")
            rest += c
        if rtid != tid:
            raise ValueError("Transaktions-ID-Abweichung")
        fc = rest[0]
        if fc & 0x80:
            raise RuntimeError(f"Modbus-Ausnahme Code {rest[1] if len(rest) > 1 else 0}")
        bc = rest[1]
        data = rest[2:2 + bc]
        if len(data) < bc:
            raise ValueError(f"Antwort zu kurz: {len(data)}/{bc} Bytes")
        return list(struct.unpack(f">{bc // 2}H", data))
    finally:
        s.close()


def read_energy_wh():
    """
    Liest den kumulativen Bezugs-Zaehler in Wh.
    Versucht zuerst double (6012), bei Modbus-Ausnahme float (5006).
    Rueckgabe: (wert_wh, quelle)
    """
    try:
        regs = modbus_read(MODBUS_HOST, MODBUS_PORT, MODBUS_UNIT, DOUBLE_REG, 4)
        val = struct.unpack(">d", struct.pack(">4H", *regs))[0]
        if val != val or val < 0:  # NaN / unplausibel
            raise ValueError("double-Wert unplausibel")
        return val, "double:6012"
    except RuntimeError:
        # z.B. Illegal Data Address: Firmware kennt den Double-Block nicht
        pass
    regs = modbus_read(MODBUS_HOST, MODBUS_PORT, MODBUS_UNIT, FLOAT_REG, 2)
    val = struct.unpack(">f", struct.pack(">2H", *regs))[0]
    if val != val or val < 0:
        raise ValueError("float-Wert unplausibel")
    return val, "float:5006"


# ---------------- Datenbank ----------------
def db():
    con = sqlite3.connect(DB_PATH, timeout=10)
    con.execute("PRAGMA journal_mode=WAL")
    return con


def init_db():
    os.makedirs(DATA_DIR, exist_ok=True)
    con = db()
    con.executescript(
        """
        CREATE TABLE IF NOT EXISTS readings(
            id INTEGER PRIMARY KEY,
            ts REAL NOT NULL,            -- Epoche (s)
            counter_wh REAL NOT NULL,    -- kumulativer Zaehler (Wh)
            delta_wh REAL,               -- Verbrauch seit letztem Messpunkt (Wh)
            source TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_readings_ts ON readings(ts);
        CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS monthly_wh(
            ym TEXT PRIMARY KEY,          -- 'YYYY-MM'
            wh REAL NOT NULL,             -- Monatsverbrauch laut Geraetespeicher (Wh)
            source TEXT,
            updated REAL
        );
        CREATE TABLE IF NOT EXISTS quality(
            ts REAL PRIMARY KEY,
            u1 REAL, u2 REAL, u3 REAL,
            i1 REAL, i2 REAL, i3 REAL,
            p REAL, f REAL, thd_u REAL
        );
        CREATE TABLE IF NOT EXISTS events(
            id INTEGER PRIMARY KEY,
            ts_start REAL, ts_end REAL,
            kind TEXT, direction TEXT,     -- 'below'|'above'
            extrem REAL, last_value REAL,
            closed INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS ev_sessions(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_start REAL, ts_end REAL, kwh REAL, avg_kw REAL,
            max_a REAL, phases INTEGER, status TEXT DEFAULT 'auto'
        );
        CREATE TABLE IF NOT EXISTS weather(
            ymd TEXT PRIMARY KEY,          -- 'YYYY-MM-DD'
            tmin REAL, tmean REAL, tmax REAL,
            fetched REAL
        );
        """
    )
    for col in ("kind TEXT DEFAULT 'unknown'", "jump_kw REAL DEFAULT 0", "phase_idx INTEGER DEFAULT 0", "judged_at REAL", "base_kw REAL"):
        try:
            con.execute(f"ALTER TABLE ev_sessions ADD COLUMN {col}")
        except sqlite3.OperationalError:
            pass
    con.commit()
    con.close()


def set_meta(k, v):
    con = db()
    con.execute("INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))
    con.commit()
    con.close()


def get_meta(k, default=""):
    con = db()
    row = con.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    con.close()
    return row[0] if row else default


# ---------------- Sammel-Thread ----------------
def collector_loop():
    last_counter = None
    last_source = None
    # Vorhandener Letztwert als Basis (Neustart-fest)
    con = db()
    row = con.execute("SELECT counter_wh, source FROM readings ORDER BY ts DESC LIMIT 1").fetchone()
    con.close()
    if row:
        last_counter, last_source = row[0], row[1]

    while True:
        err = None
        try:
            wh, source = read_energy_wh()
            now = time.time()
            delta = None
            if last_counter is not None:
                if last_source != source:
                    # Quellenwechsel: Zaehlerbasis neu setzen, kein Delta
                    delta = None
                elif wh >= last_counter - 0.5:
                    delta = wh - last_counter
                else:
                    # Zaehler-Reset (Gerät zurückgesetzt): Delta = neuer Stand
                    delta = wh
            con = db()
            con.execute(
                "INSERT INTO readings(ts, counter_wh, delta_wh, source) VALUES(?,?,?,?)",
                (now, wh, delta, source),
            )
            con.commit()
            con.close()
            last_counter, last_source = wh, source
            set_meta("last_ok", str(int(now)))
            set_meta("source", source)
            set_meta("last_error", "")
            print(f"{datetime.now().isoformat(timespec='seconds')} poll ok: {wh/1000:.3f} kWh gesamt, "
                  f"Delta {(delta or 0)/1000:.4f} kWh, Quelle {source}", flush=True)
            # Netzqualitaet (separat, damit Energiezähler nicht davon abhängt)
            try:
                try:
                    q = read_quality()
                except (ValueError, ConnectionError):
                    time.sleep(1.0)          # Gerat kurz verschnaufen lassen
                    q = read_quality()
                con = db()
                if time.time() - float(get_meta("ev_detect_at", "0")) > 900:
                    try:
                        detect_ev_sessions()
                        set_meta("ev_detect_at", str(time.time()))
                    except Exception as e:
                        print(f"{datetime.now().isoformat(timespec='seconds')} ev-detect FEHLER: {type(e).__name__}: {e}", flush=True)
                con.execute("INSERT INTO quality(ts,u1,u2,u3,i1,i2,i3,p,f,thd_u) VALUES(?,?,?,?,?,?,?,?,?,?)",
                            (now, q["u1"], q["u2"], q["u3"], q["i1"], q["i2"], q["i3"], q["p"], q["f"], q["thd_u"]))
                con.commit()
                con.close()
                check_anomalies(q, now)
            except Exception as e:
                set_meta("quality_error", f"{datetime.now(timezone.utc).isoformat()} {type(e).__name__}: {e}")
        except Exception as e:  # Netzwerk/Modbus-Fehler: Protokoll + Retry
            err = f"{type(e).__name__}: {e}"
            set_meta("last_error", f"{datetime.now(timezone.utc).isoformat()} {err}")
            print(f"{datetime.now().isoformat(timespec='seconds')} poll FEHLER: {err}", flush=True)
        time.sleep(max(10, POLL_SECONDS))


# ---------------- Monats-Historie aus Geraetespeicher (Backfill) ----------------
# Offizieller Janitza-Monatsspeicher "active energy (consumed), max. monthly value":
# Double 6248.. (gerades Jahr) / 6296.. (ungerades Jahr), Fallback Float 5124/5148.
def read_double_block(addr, n):
    regs = modbus_read(MODBUS_HOST, MODBUS_PORT, MODBUS_UNIT, addr, 4 * n)
    return [struct.unpack(">d", struct.pack(">4H", *regs[4 * i:4 * i + 4]))[0] for i in range(n)]


def read_float_block(addr, n):
    regs = modbus_read(MODBUS_HOST, MODBUS_PORT, MODBUS_UNIT, addr, 2 * n)
    return [struct.unpack(">f", struct.pack(">2H", regs[2 * i], regs[2 * i + 1]))[0] for i in range(n)]


def monthly_backfill_once():
    """Liest den 24-Monats-Speicher und schreibt ihn in die DB.
    Zyklus-Regel: im geraden Jahr = (gerade=tz. Jahr, ungerade=Vorjahr),
    im ungeraden Jahr = (ungerade=tz. Jahr, gerade=Vorjahr).
    Der laufende Monat wird ebenfalls importiert: das Geraet zaehlt ihn
    live, und er enthaelt damit auch die Zeit vor dem App-Start.
    Kuenftige Slots (rollierendes 24-Monatsfenster) werden uebersprungen."""
    y = datetime.now().year
    if y % 2 == 0:
        even_year, odd_year = y, y - 1
    else:
        odd_year, even_year = y, y - 1
    try:
        ev, od, src = read_double_block(6248, 12), read_double_block(6296, 12), "monthly:double"
    except RuntimeError:
        ev, od, src = read_float_block(5124, 12), read_float_block(5148, 12), "monthly:float"
    now = time.time()
    cur_ym = datetime.now().strftime("%Y-%m")
    n = 0
    con = db()
    for m in range(12):
        for year, wh in ((even_year, ev[m]), (odd_year, od[m])):
            ym = f"{year}-{m + 1:02d}"
            if wh and wh > 0 and ym <= cur_ym:
                con.execute(
                    "INSERT INTO monthly_wh(ym, wh, source, updated) VALUES(?,?,?,?) "
                    "ON CONFLICT(ym) DO UPDATE SET wh=excluded.wh, source=excluded.source, updated=excluded.updated",
                    (ym, wh, src, now),
                )
                n += 1
    con.commit()
    con.close()
    print(f"{datetime.now().isoformat(timespec='seconds')} monthly backfill: {n} Monate importiert ({src}, Jahre {even_year}/{odd_year})", flush=True)
    set_meta("monthly_backfill_at", str(int(now)))


def backup_once():
    """Konsistente DB-Kopie (SQLite-Backup-API) nach DATA_DIR/backups, 14 Generationen."""
    import sqlite3 as s3
    bdir = os.path.join(DATA_DIR, "backups")
    os.makedirs(bdir, exist_ok=True)
    dst_path = os.path.join(bdir, f"energy-{datetime.now().strftime('%Y-%m-%d')}.db")
    src = db()
    dst = s3.connect(dst_path)
    src.backup(dst)
    dst.close()
    src.close()
    files = sorted(f for f in os.listdir(bdir) if f.startswith("energy-") and f.endswith(".db"))
    for old in files[:-14]:
        os.remove(os.path.join(bdir, old))
    set_meta("backup_at", str(int(time.time())))
    print(f"{datetime.now().isoformat(timespec='seconds')} db backup: {dst_path} ({os.path.getsize(dst_path)//1024} KB, {min(14, len(files))} Generationen)", flush=True)


def retention_once():
    """Ausmisten: Roh-Minutendaten 400 Tage (Jahresvergleich+Heatmap+EV-Fenster),
    Monatsarchive/Wetter bleiben (klein). Vor dem Loeschen immer Backup."""
    cutoff = time.time() - 400 * 86400
    con = db()
    n = 0
    for tab, col in (("readings", "ts"), ("quality", "ts"), ("events", "ts_start")):
        cur = con.execute(f"DELETE FROM {tab} WHERE {col} < ?", (cutoff,))
        n += cur.rowcount if cur.rowcount > 0 else 0
    con.commit()
    con.close()
    if n:
        print(f"{datetime.now().isoformat(timespec='seconds')} retention: {n} Roh-Daetze >400 Tage geloescht", flush=True)


def backup_loop():
    while True:
        try:
            backup_once()
            retention_once()
        except Exception as e:
            print(f"{datetime.now().isoformat(timespec='seconds')} backup FEHLER: {type(e).__name__}: {e}", flush=True)
        time.sleep(24 * 3600)


def monthly_backfill_loop():
    while True:
        try:
            monthly_backfill_once()
        except Exception as e:
            print(f"{datetime.now().isoformat(timespec='seconds')} monthly backfill FEHLER: {type(e).__name__}: {e}", flush=True)
        time.sleep(12 * 3600)


# ---------------- E-Auto: Lade-Session-Erkennung (aus quality: Leistung + Phasen) ----------------
def _med(v):
    """Median einer Werteliste."""
    v = sorted(v)
    n = len(v)
    return v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2.0


def detect_ev_sessions():
    """Laeuft ueber die quality-Minuten: anhaltende, flache Leistung >= EV_MIN_KW
    mit hohen Phasenstroemen = Lade-Session. Nutzer-Status bleibt erhalten."""
    now = time.time()
    con = db()
    rows = con.execute(
        "SELECT ts, p, i1, i2, i3 FROM quality WHERE ts >= ? AND p IS NOT NULL ORDER BY ts",
        (now - 45 * 86400,)).fetchall()
    runs, cur = [], None
    for ts, p, i1, i2, i3 in rows:
        amps = [a for a in (i1, i2, i3) if a is not None]
        hot = p >= EV_MIN_KW * 1000 and (max(amps) if amps else 0) >= EV_MIN_A
        if hot:
            if cur and ts - cur["ts_end"] <= EV_MAX_GAP * 60:
                cur["ts_end"] = ts
                cur["ps"].append(p)
                cur["kwh"] += p / 60000.0
                cur["maxa"] = max(cur["maxa"], max(amps))
                cur["phases"] = max(cur["phases"], sum(1 for a in amps if a >= EV_MIN_A))
                cur["a"][0].append(i1 or 0); cur["a"][1].append(i2 or 0); cur["a"][2].append(i3 or 0)
            else:
                if cur:
                    runs.append(cur)
                cur = {"ts_start": ts, "ts_end": ts, "ps": [p], "kwh": p / 60000.0,
                       "maxa": max(amps) if amps else 0.0,
                       "phases": sum(1 for a in amps if a >= EV_MIN_A),
                       "a": [[i1 or 0], [i2 or 0], [i3 or 0]]}
    if cur:
        runs.append(cur)
    keep = []
    for r in runs:
        # Kern: Minuten >= 70% des gelaetteten Spitzenniveaus (trennt Ladeblock
        # von angehaengtem Heizungs-/Abendlast-Schwanz)
        ps = r["ps"]
        sm = [sum(ps[max(0, i - 5):i + 6]) / len(ps[max(0, i - 5):i + 6]) for i in range(len(ps))]
        core = [i for i, x in enumerate(ps) if x >= 0.7 * max(sm)]
        if core:
            a, b = core[0], core[-1]
            if b - a + 1 >= EV_MIN_MIN and (a > 0 or b < len(ps) - 1):
                r["ts_start"] = r["ts_start"] + a * 60
                r["ts_end"] = r["ts_start"] + (b - a) * 60
                r["ps"] = ps[a:b + 1]
                r["a"] = [x[a:b + 1] for x in r["a"]]
        mins = (r["ts_end"] - r["ts_start"]) / 60 + 1
        if mins < EV_MIN_MIN:
            continue
        m = sum(r["ps"]) / len(r["ps"])
        sd = (sum((x - m) ** 2 for x in r["ps"]) / len(r["ps"])) ** 0.5
        if m <= 0 or sd / m > 0.25:
            continue
        r["avg_kw"] = m / 1000.0
        amps = [max(x) for x in r["a"]]
        r["maxa"] = max(amps)
        r["phases"] = sum(1 for x in amps if x >= EV_MIN_A)
        keep.append(r)
    # Grundlast-Basis je betroffenem Tag (Median der Minutenleistung):
    # E-Auto-kWh = Leistung UEBER der Grundlast, der Rest bleibt beim Haus.
    day_ps = {}
    for ts, p, _i1, _i2, _i3 in rows:
        day_ps.setdefault(datetime.fromtimestamp(ts).strftime("%Y-%m-%d"), []).append(p)
    for r in keep:
        day = datetime.fromtimestamp(r["ts_start"]).strftime("%Y-%m-%d")
        base = _med(day_ps.get(day, [0.0]))
        r["kwh"] = sum(max(0.0, x - base) for x in r["ps"]) / 60000.0
        r["base_kw"] = base / 1000.0
    old = {round(s[0]): s[1] for s in con.execute("SELECT ts_start, status FROM ev_sessions").fetchall()}
    con.execute("DELETE FROM ev_sessions")
    wxmin = {ymd: tmin for ymd, tmin in con.execute("SELECT ymd, tmin FROM weather").fetchall()}
    for r in keep:
        # Sprunghoehe: Median der ersten 5 Minuten gegen die 10 Minuten vorher
        pre = [p for ts, p, *_ in rows if r["ts_start"] - 2700 <= ts < r["ts_start"] - 900]
        jump = (sorted(r["ps"][:5])[len(r["ps"][:5]) // 2] - (sorted(pre)[len(pre) // 2] if pre else r.get("base_kw", 0) * 1000)) / 1000.0
        net_kw = r["avg_kw"] - r.get("base_kw", 0.0)
        start_dt = datetime.fromtimestamp(r["ts_start"])
        ymd = start_dt.strftime("%Y-%m-%d")
        tmin_d = wxmin.get(ymd)
        night = start_dt.hour >= 20 or start_dt.hour < 7
        edges = sum(1 for i in range(1, len(r["ps"])) if abs(r["ps"][i] - r["ps"][i - 1]) > 800)
        # Klassifikation
        if (start_dt.hour >= 23 or start_dt.hour < 6) and start_dt < EV_NIGHT_RULE_UNTIL:
            kind = "night"   # Datenbasis: vor dem Stichtag startet nachts kein Lader (Familie schlaeft)
        elif net_kw >= 8.0 and r["phases"] >= 2 and jump >= 1.5:
            kind = "ev"
        elif net_kw >= 3.2 and r["phases"] == 1 and r["maxa"] >= 15 and jump >= 1.5 and edges <= 3:
            kind = "ev"
        elif (net_kw >= 0.5 and r["phases"] == 1 and r["maxa"] <= 15.5
              and tmin_d is not None and tmin_d <= 3.0
              and (net_kw < 2.2 or night or edges >= 4)):
            kind = "heater"
        else:
            kind = "unknown"
        st = "auto"
        for k, v in old.items():
            if abs(k - r["ts_start"]) <= 90:
                st = v
                break
        if kind in ("heater", "night") and st == "auto":
            st = "rejected"   # Hauslast/Nachtlast, kein Ladevorgang
        meds = [_med(x) for x in r["a"]]
        pidx = meds.index(max(meds)) + 1 if max(meds) >= 5 else 0
        con.execute("INSERT INTO ev_sessions(ts_start,ts_end,kwh,avg_kw,max_a,phases,status,kind,jump_kw,phase_idx,base_kw) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (r["ts_start"], r["ts_end"], round(r["kwh"], 2), round(r["avg_kw"], 2),
                     round(r["maxa"], 1), r["phases"], st, kind, round(jump, 2), pidx, round(r.get("base_kw", 0.0), 3)))
    # Pumpen-Phasen-Erkennung: flache 0,6-1,6 kW-Nachtlaeufe, Phase mit dem Strom
    pump_counts = {}
    runs2, cur2 = [], None
    for ts, p, i1, i2, i3 in rows:
        ok = p is not None and 600 <= p <= 1600
        if ok:
            if cur2 and ts - cur2["ts_end"] <= 10 * 60:
                cur2["ts_end"] = ts; cur2["ps"].append(p)
                cur2["a"][0].append(i1 or 0); cur2["a"][1].append(i2 or 0); cur2["a"][2].append(i3 or 0)
            else:
                if cur2:
                    runs2.append(cur2)
                cur2 = {"ts_start": ts, "ts_end": ts, "ps": [p],
                        "a": [[i1 or 0], [i2 or 0], [i3 or 0]]}
    if cur2:
        runs2.append(cur2)
    for r in runs2:
        if (r["ts_end"] - r["ts_start"]) / 60 + 1 < 30:
            continue
        m = sum(r["ps"]) / len(r["ps"])
        sd = (sum((x - m) ** 2 for x in r["ps"]) / len(r["ps"])) ** 0.5
        if m <= 0 or sd / m > 0.25:
            continue
        st_dt = datetime.fromtimestamp(r["ts_start"])
        if not (st_dt.hour >= 20 or st_dt.hour < 7):
            continue
        meds = [_med(x) for x in r["a"]]
        pidx = meds.index(max(meds)) + 1
        pump_counts[pidx] = pump_counts.get(pidx, 0) + 1
    pump_top = max(pump_counts.items(), key=lambda kv: kv[1]) if pump_counts else None
    con.commit()
    con.close()
    if pump_top:
        set_meta("pump_phase", f"L{pump_top[0]}:{pump_top[1]}")


def ev_day_map():
    """kWh je Tag aus bestaetigten/auto Sessions (Session beginnt am Tag)."""
    con = db()
    rows = con.execute("SELECT ts_start, kwh FROM ev_sessions WHERE status != 'rejected'").fetchall()
    con.close()
    m = {}
    for ts, kwh in rows:
        d = datetime.fromtimestamp(ts).strftime("%Y-%m-%d")
        m[d] = m.get(d, 0.0) + kwh
    return m


def ev_minute_set():
    """Minuten-Timestamps (//60) aller Nicht-verworfenen Sessions."""
    con = db()
    rows = con.execute("SELECT ts_start, ts_end FROM ev_sessions WHERE status != 'rejected'").fetchall()
    con.close()
    s = set()
    for a, b in rows:
        m = int(a // 60)
        while m <= int(b // 60):
            s.add(m)
            m += 1
    return s


# ---------------- Wettervergleich (nur empfangen: Open-Meteo Archiv-API) ----------------
def fetch_weather():
    """Holt taegliche Temperatur-Min/-Mittel/-Max aus dem Open-Meteo-Archiv (HTTPS GET,
    ohne Schluessel). Es werden NUR die konfigurierten Koordinaten uebertragen, keine
    Messdaten. Speichert in weather(ymd, tmin, tmean, tmax)."""
    if not WX_LAT or not WX_LON:
        return
    from datetime import timedelta
    import urllib.request
    end = datetime.now().strftime("%Y-%m-%d")
    start = (datetime.now() - timedelta(days=400)).strftime("%Y-%m-%d")
    url = (f"https://archive-api.open-meteo.com/v1/archive?latitude={WX_LAT}&longitude={WX_LON}"
           f"&start_date={start}&end_date={end}"
           f"&daily=temperature_2m_min,temperature_2m_mean,temperature_2m_max&timezone=Europe%2FBerlin")
    with urllib.request.urlopen(url, timeout=20) as r:
        data = json.load(r)
    d = data.get("daily") or {}
    days = d.get("time") or []
    con = db()
    n = 0
    for i, ymd in enumerate(days):
        tmin = (d.get("temperature_2m_min") or [None] * len(days))[i]
        tmean = (d.get("temperature_2m_mean") or [None] * len(days))[i]
        tmax = (d.get("temperature_2m_max") or [None] * len(days))[i]
        if tmean is None:
            continue
        con.execute("INSERT INTO weather(ymd,tmin,tmean,tmax,fetched) VALUES(?,?,?,?,?) "
                    "ON CONFLICT(ymd) DO UPDATE SET tmin=excluded.tmin, tmean=excluded.tmean, "
                    "tmax=excluded.tmax, fetched=excluded.fetched",
                    (ymd, tmin, tmean, tmax, time.time()))
        n += 1
    con.commit()
    con.close()
    set_meta("weather_at", str(int(time.time())))
    print(f"{datetime.now().isoformat(timespec='seconds')} weather geladen: {n} Tage ({start}..{end})", flush=True)


def weather_loop():
    if not WX_LAT or not WX_LON:
        return
    while True:
        try:
            fetch_weather()
        except Exception as e:
            print(f"{datetime.now().isoformat(timespec='seconds')} weather FEHLER: {type(e).__name__}: {e}", flush=True)
        time.sleep(24 * 3600)


# ---------------- Netzqualitaet: Lesen, Extremwerte, Anomalien ----------------
def _f(regs, addr, base):
    """Float ab Registeradresse `addr` innerhalb eines ab `base` gelesenen Blocks.
    Ein Register pro Adresse: Index = addr - base (float belegt 2 aufeinanderfolgende)."""
    i = addr - base
    return struct.unpack(">f", struct.pack(">2H", regs[i], regs[i + 1]))[0]


def read_quality():
    """Liest dokumentierte Messwerte (float-Block ab 1000, THD/Frequenz ab 1214)."""
    regs = modbus_read(MODBUS_HOST, MODBUS_PORT, MODBUS_UNIT, 1000, 34)   # 1000..1033
    u1, u2, u3 = _f(regs, 1000, 1000), _f(regs, 1002, 1000), _f(regs, 1004, 1000)
    i1, i2, i3 = _f(regs, 1012, 1000), _f(regs, 1014, 1000), _f(regs, 1016, 1000)
    p = _f(regs, 1026, 1000)
    time.sleep(0.05)
    regs2 = modbus_read(MODBUS_HOST, MODBUS_PORT, MODBUS_UNIT, 1214, 14)  # 1214..1227
    thd_u = (_f(regs2, 1214, 1214) + _f(regs2, 1216, 1214) + _f(regs2, 1218, 1214)) / 3.0
    f = _f(regs2, 1226, 1214)
    return dict(u1=u1, u2=u2, u3=u3, i1=i1, i2=i2, i3=i3, p=p, f=f, thd_u=thd_u)


def read_device_extremes():
    """Persistente Geraet-Extremwerte: 3000..3020 max, 4000..4020 min (seit Reset).
    Robust: paarweise Einzelreads (2 Register), damit kurze Antworten nicht stören."""
    names = ["U L1-N", "U L2-N", "U L3-N", "U L1-L2", "U L2-L3", "U L3-L1",
             "I L1", "I L2", "I L3", "I Summe", "Frequenz"]

    def read_block(base):
        out = {}
        for n in names:
            try:
                regs = modbus_read(MODBUS_HOST, MODBUS_PORT, MODBUS_UNIT, base, 2)
                out[n] = round(_f(regs, base, base), 3)
            except Exception:
                out[n] = None
            time.sleep(0.15)  # Gerat nicht mit Burst-Reads treffen
            base += 2
        return out

    data = {"max": read_block(3000), "min": read_block(4000), "ts": time.time()}
    set_meta("device_extremes", json.dumps(data))
    print(f"{datetime.now().isoformat(timespec='seconds')} device extremes geladen", flush=True)


def check_anomalies(q, ts):
    """Vergleicht mit den konfigurierten Grenzen, fuehrt die Event-Tabelle."""
    monitored = [
        ("Spannung L1-N", q["u1"], LIMIT_U_MIN, LIMIT_U_MAX),
        ("Spannung L2-N", q["u2"], LIMIT_U_MIN, LIMIT_U_MAX),
        ("Spannung L3-N", q["u3"], LIMIT_U_MIN, LIMIT_U_MAX),
        ("Frequenz", q["f"], LIMIT_F_MIN, LIMIT_F_MAX),
    ]
    # Standby-Waechter: Leistung in der Nachtstunde ueber Grenzwert (nur wenn aktiviert).
    # Ausserhalb des Fensters wird ein offenes Event geschlossen (val=0).
    if NIGHT_POWER_LIMIT_W > 0:
        hour = datetime.fromtimestamp(ts).hour
        in_night = NIGHT_START_HOUR <= hour < NIGHT_END_HOUR
        monitored.append(("Nachtverbrauch (Pumpe?)", q["p"] if in_night else 0.0, 0.0, NIGHT_POWER_LIMIT_W))
    con = db()
    for kind, val, lo, hi in monitored:
        if val is None:
            continue
        direction = "below" if val < lo else ("above" if val > hi else None)
        row = con.execute("SELECT id, extrem FROM events WHERE kind=? AND closed=0", (kind,)).fetchone()
        if direction:
            ext = val
            if row:
                ext = min(row[1], val) if direction == "below" else max(row[1], val)
                con.execute("UPDATE events SET ts_end=?, extrem=?, last_value=? WHERE id=?",
                            (ts, ext, val, row[0]))
            else:
                con.execute("INSERT INTO events(ts_start,ts_end,kind,direction,extrem,last_value,closed) "
                            "VALUES(?,?,?,?,?,?,0)", (ts, ts, kind, direction, val, val))
                print(f"{datetime.now().isoformat(timespec='seconds')} ANOMALIE {kind} {direction}: {val}", flush=True)
        elif row:
            st = con.execute("SELECT ts_start FROM events WHERE id=?", (row[0],)).fetchone()[0]
            con.execute("UPDATE events SET closed=1, ts_end=?, last_value=? WHERE id=?", (ts, val, row[0]))
            print(f"{datetime.now().isoformat(timespec='seconds')} Anomalie beendet {kind} "
                  f"(Dauer {int(ts - st)}s)", flush=True)
    con.commit()
    con.close()


def quality_snapshot():
    con = db()
    last = con.execute("SELECT ts,u1,u2,u3,i1,i2,i3,p,f,thd_u FROM quality ORDER BY ts DESC LIMIT 1").fetchone()
    events = con.execute("SELECT ts_start,ts_end,kind,direction,extrem,last_value,closed FROM events "
                         "ORDER BY ts_start DESC LIMIT 30").fetchall()
    con.close()
    return {
        "last": dict(zip(["ts", "u1", "u2", "u3", "i1", "i2", "i3", "p", "f", "thd_u"], last)) if last else None,
        "events": [dict(zip(["ts_start", "ts_end", "kind", "direction", "extrem", "last_value", "closed"], e))
                   for e in events],
        "extremes": json.loads(get_meta("device_extremes", "{}")),
    }


# ---------------- Themen (hell/dunkel) fuer SVG-Diagramme ----------------
def de(v, dec=2):
    """Zahl im deutschen Format: Komma als Dezimal-, Punkt als Tausendertrennzeichen."""
    s = f"{v:,.{dec}f}"
    return s.replace(".", "\x00").replace(",", ".").replace("\x00", ",")


def theme(dark):
    if dark:
        return {"bg": "#16181d", "grid": "#2a2d34", "txt": "#a8adb8", "title": "#e8eaf0",
                "sub": "#7d828c", "bar": "#5aa2f0", "bar2": "#4a4f58", "val": "#c8ccd4",
                "empty": "#3a3f47", "c0": (166, 44, 38), "c1": (246, 214, 106), "ev": "#a86bd0", "ma3": "#4ecdc4"}
    return {"bg": "#ffffff", "grid": "#e6e6e6", "txt": "#666666", "title": "#222222",
            "sub": "#888888", "bar": "#2f7ed8", "bar2": "#c8ccd2", "val": "#333333",
            "empty": "#cfcfcf", "c0": (217, 57, 47), "c1": (252, 222, 90), "ev": "#8e44ad", "ma3": "#0e8f86"}


# ---------------- Leistung (Lastgang) & Heatmap ----------------
def power_series_24h():
    """Letzte 24 h aus quality: 48 Halbstunden-Mittel der Wirkleistung (kW)."""
    now = time.time()
    start = now - 86400
    con = db()
    rows = con.execute("SELECT ts, p FROM quality WHERE ts >= ? AND p IS NOT NULL", (start,)).fetchall()
    con.close()
    sums, cnts = [0.0] * 48, [0] * 48
    for ts, p in rows:
        i = min(47, max(0, int((ts - start) // 1800)))
        sums[i] += p
        cnts[i] += 1
    vals = [round(sums[i] / cnts[i] / 1000.0, 3) if cnts[i] else None for i in range(48)]
    labels = [datetime.fromtimestamp(start + i * 1800).strftime("%H:%M") for i in range(48)]
    return labels, vals


def power_stats():
    """Spitzenleistung (24 h), Grundlast (Nachtminimum 7 Tage), Ø-Leistung (24 h)."""
    now = time.time()
    con = db()
    rows24 = con.execute("SELECT p FROM quality WHERE ts >= ? AND p IS NOT NULL", (now - 86400,)).fetchall()
    peak = max((p for (p,) in rows24), default=None)
    avg24 = (sum(p for (p,) in rows24) / len(rows24)) if rows24 else None
    rows7 = con.execute(
        "SELECT ts, p FROM quality WHERE ts >= ? AND p IS NOT NULL", (now - 7 * 86400,)).fetchall()
    con.close()
    evm = ev_minute_set()
    grund, grund_when = None, None
    by_h = {}
    for ts, p in rows7:
        dt = datetime.fromtimestamp(ts)
        if int(ts // 60) in evm:
            continue
        if NIGHT_START_HOUR <= dt.hour < NIGHT_END_HOUR:
            by_h.setdefault((dt.strftime("%Y-%m-%d"), dt.hour), []).append(p)
    if by_h:
        per = {k: sum(v) / len(v) for k, v in by_h.items()}
        (day, hr), grund = min(per.items(), key=lambda kv: kv[1])
        grund_when = f"{day} {hr:02d} h"
    return {"peak": round(peak / 1000.0, 2) if peak is not None else None,
            "avg24": round(avg24 / 1000.0, 2) if avg24 is not None else None,
            "grundlast": round(grund / 1000.0, 2) if grund is not None else None,
            "grundlast_when": grund_when}


def svg_power(labels, vals, stats, dark=False):
    """Linien-Diagramm der Leistung (kW) ueber die letzten 24 h."""
    th = theme(dark)
    W, H = 920, 360
    ml, mr, mt, mb = 62, 18, 42, 46
    pw, ph = W - ml - mr, H - mt - mb
    pts = [(i, v) for i, v in enumerate(vals) if v is not None]
    vmax = max([v for _, v in pts] + [1.0]) * 1.15

    def X(i):
        return ml + (i + 0.5) * pw / 48

    def Y(v):
        return mt + ph - (v / vmax) * ph

    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="system-ui,Segoe UI,Arial" font-size="12">']
    parts.append(f'<rect width="{W}" height="{H}" fill="{th["bg"]}"/>')
    parts.append(f'<text x="{ml}" y="24" font-size="16" font-weight="600" fill="{th["title"]}">Leistung letzte 24 h (kW, Halbstunden-Mittel)</text>')
    g = 0.0
    step = vmax / 4
    while g <= vmax:
        y = Y(g)
        parts.append(f'<line x1="{ml}" y1="{y:.1f}" x2="{W - mr}" y2="{y:.1f}" stroke="{th["grid"]}"/>')
        parts.append(f'<text x="{ml - 8}" y="{y + 4:.1f}" text-anchor="end" fill="{th["txt"]}">{de(g, 1)}</text>')
        g += step
    if pts:
        poly = " ".join(f"{X(i):.1f},{Y(v):.1f}" for i, v in pts)
        area = f"{X(pts[0][0]):.1f},{mt + ph:.1f} " + poly + f" {X(pts[-1][0]):.1f},{mt + ph:.1f}"
        parts.append(f'<polygon points="{area}" fill="{th["bar"]}" opacity="0.18"/>')
        parts.append(f'<polyline points="{poly}" fill="none" stroke="{th["bar"]}" stroke-width="2"/>')
        if stats.get("peak") is not None:
            pi, pv = max(pts, key=lambda t: t[1])
            parts.append(f'<circle cx="{X(pi):.1f}" cy="{Y(pv):.1f}" r="4" fill="#e05555"/>')
            parts.append(f'<text x="{X(pi):.1f}" y="{Y(pv) - 8:.1f}" text-anchor="middle" fill="#e05555" font-size="11">Spitze {de(pv, 2)}</text>')
    for i in range(0, 48, 4):
        parts.append(f'<text x="{X(i):.1f}" y="{mt + ph + 16}" text-anchor="middle" fill="{th["txt"]}" font-size="10">{labels[i]}</text>')
    note = []
    if stats.get("avg24") is not None:
        note.append(f"Ø 24 h: {de(stats['avg24'], 2)} kW")
    if stats.get("peak") is not None:
        note.append(f"Spitzenleistung: {de(stats['peak'], 2)} kW")
    if stats.get("grundlast") is not None:
        note.append(f"Grundlast {NIGHT_START_HOUR:02d}–{NIGHT_END_HOUR:02d} h (7 T, ohne E-Auto): {de(stats['grundlast'], 2)} kW"
                    + (f" ({stats['grundlast_when']})" if stats.get("grundlast_when") else ""))
    parts.append(f'<text x="{ml + pw / 2:.0f}" y="{H - 6}" text-anchor="middle" fill="{th["sub"]}">{" · ".join(note)}</text>')
    parts.append("</svg>")
    return "".join(parts)


def _full_days_by_hour(rows):
    by_day = {}
    for ts, d in rows:
        dt = datetime.fromtimestamp(ts)
        by_day.setdefault(dt.date(), set()).add(dt.hour)
    return by_day


def heatmap_months():
    """Alle Monate mit Messdaten, neueste zuerst."""
    con = db()
    rows = con.execute("SELECT ts, delta_wh FROM readings WHERE delta_wh IS NOT NULL AND delta_wh >= 0").fetchall()
    con.close()
    return sorted({datetime.fromtimestamp(ts).strftime("%Y-%m") for ts, _ in rows}, reverse=True)


def heatmap_series(ym="all"):
    """Ø kWh je (Wochentag, Stunde). ym='all' = alle vollen Tage, sonst nur 'YYYY-MM'."""
    con = db()
    rows = con.execute("SELECT ts, delta_wh FROM readings WHERE delta_wh IS NOT NULL AND delta_wh >= 0").fetchall()
    con.close()
    evm = ev_base_map()
    sums, cnts = {}, {}
    by_day = _full_days_by_hour(rows)
    days = [d for d, hs in by_day.items() if len(hs) >= 20 and (ym == "all" or d.strftime("%Y-%m") == ym)]
    dsel = set(days)
    for ts, d in rows:
        dt = datetime.fromtimestamp(ts)
        if dt.date() in dsel:
            base = evm.get(int(ts // 60))
            if base:  # Ladezeit: Hausanteil ist die Grundlast selbst (nicht die Ladung)
                d = min(d, base * 1000.0 / 60.0)
            k = (dt.weekday(), dt.hour)
            sums[k] = sums.get(k, 0.0) + d * 60.0 / 1000.0  # kWh je Stunde
            cnts[k] = cnts.get(k, 0) + 1
    counts = {}
    for d in days:
        counts[d.weekday()] = counts.get(d.weekday(), 0) + 1
    grid = []
    for wd in range(7):
        row = []
        for h in range(24):
            n = cnts.get((wd, h), 0)
            row.append(round(sums[(wd, h)] / n, 2) if n else None)
        grid.append(row)
    return grid, counts


def svg_heatmap(grid, counts, dark=False, label="Ganzes Jahr"):
    """Heatmap Wochentag x Stunde: eingefaerbte Zellen (Ø kWh)."""
    th = theme(dark)
    W, H = 920, 372
    ml, mr, mt, mb = 56, 12, 66, 44
    pw, ph = W - ml - mr, H - mt - mb
    cw, ch = pw / 24, ph / 7
    flat = [v for row in grid for v in row if v is not None]
    vmax = max(flat) if flat else 1.0
    names = ["Mo", "Di", "Mi", "Do", "Fr", "Sa", "So"]

    def color(v):
        t = 0.0 if not vmax else min(1.0, v / vmax)
        t = t ** 0.85
        r = int(th["c0"][0] + (th["c1"][0] - th["c0"][0]) * t)
        g = int(th["c0"][1] + (th["c1"][1] - th["c0"][1]) * t)
        b = int(th["c0"][2] + (th["c1"][2] - th["c0"][2]) * t)
        return f"#{r:02x}{g:02x}{b:02x}"

    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="system-ui,Segoe UI,Arial" font-size="12" shape-rendering="crispEdges">']
    parts.append(f'<rect width="{W}" height="{H}" fill="{th["bg"]}"/>')
    nd = (f" (Ø über {min(counts.values())} {'voller Tag' if min(counts.values()) == 1 else 'volle Tage'} je Wochentag)" if counts else "")
    parts.append(f'<text x="{ml}" y="24" font-size="16" font-weight="600" fill="{th["title"]}">Wann verbraucht das Haus? kWh je Wochentag × Stunde · {html.escape(label)}{nd}</text>')
    c0s = "rgb(%d,%d,%d)" % th["c0"]; c1s = "rgb(%d,%d,%d)" % th["c1"]
    lx = W - 250
    parts.append(f'<text x="{lx - 6}" y="{mt - 12}" text-anchor="end" fill="{th["txt"]}" font-size="10">niedrig</text>')
    parts.append(f'<rect x="{lx}" y="{mt - 20}" width="110" height="10" fill="{c0s}" stroke="{th["grid"]}" stroke-width="0.7"/>')
    steps = 11
    for i in range(1, steps):
        t = i / (steps - 1)
        r = int(th["c0"][0] + (th["c1"][0] - th["c0"][0]) * t)
        g = int(th["c0"][1] + (th["c1"][1] - th["c0"][1]) * t)
        b = int(th["c0"][2] + (th["c1"][2] - th["c0"][2]) * t)
        parts.append(f'<rect x="{lx + i * 110 / steps:.1f}" y="{mt - 20}" width="{110 / steps:.1f}" height="10" fill="rgb({r},{g},{b})"/>')
    parts.append(f'<text x="{lx + 116}" y="{mt - 12}" fill="{th["txt"]}" font-size="10">hoch (max {de(vmax)} kWh)</text>')
    if not flat:
        parts.append(f'<text x="{W / 2:.0f}" y="{H / 2:.0f}" text-anchor="middle" fill="{th["sub"]}">Keine vollen Tage (≥20 h) im gewählten Zeitraum – die Heatmap wächst mit.</text>')
    for wd in range(7):
        parts.append(f'<text x="{ml - 8}" y="{mt + wd * ch + ch / 2 + 4:.1f}" text-anchor="end" fill="{th["txt"]}">{names[wd]}</text>')
        for h in range(24):
            v = grid[wd][h]
            x, y = ml + h * cw, mt + wd * ch
            fill = color(v) if v is not None else th["empty"]
            parts.append(f'<rect x="{x:.2f}" y="{y:.2f}" width="{cw:.2f}" height="{ch:.2f}" fill="{fill}" stroke="{th["grid"]}" stroke-width="0.7"/>')
    for h in range(0, 24, 2):
        parts.append(f'<text x="{ml + h * cw + cw / 2:.1f}" y="{mt + ph + 16}" text-anchor="middle" fill="{th["txt"]}" font-size="10">{h:02d}</text>')
    parts.append(f'<text x="{ml + pw / 2:.0f}" y="{H - 6}" text-anchor="middle" fill="{th["sub"]}">Rot = niedrig · Gelb = hoch · Grau = keine Daten · Nachtspitzen können Poolpumpe/Gewächshaus (Frostschutz) sein</text>')
    parts.append("</svg>")
    return "".join(parts)


# ---------------- Verbrauch vs. Temperatur: Streudiagramm ----------------
def tempcorr_series():
    """Volle Tage (>=20 h) mit Wetterpaarung: (ymd, kwh, tmean, tmin)."""
    con = db()
    rows = con.execute("SELECT ts, delta_wh FROM readings WHERE delta_wh IS NOT NULL AND delta_wh >= 0").fetchall()
    wx = {ymd: (tmin, tmean) for ymd, tmin, tmean, _ in con.execute("SELECT ymd, tmin, tmean, tmax FROM weather").fetchall()}
    con.close()
    by_day, sums = {}, {}
    for ts, d in rows:
        dt = datetime.fromtimestamp(ts)
        by_day.setdefault(dt.date(), set()).add(dt.hour)
        sums[dt.date()] = sums.get(dt.date(), 0.0) + d / 1000.0
    evm = ev_day_map()
    out = []
    for d, hs in sorted(by_day.items()):
        ymd = d.strftime("%Y-%m-%d")
        if len(hs) >= 20 and ymd in wx and wx[ymd][1] is not None:
            out.append((ymd, round(sums[d], 2), wx[ymd][1], wx[ymd][0], round(evm.get(ymd, 0.0), 2)))
    return out


def _quadfit(pts):
    """Kleinst-Quadrate-Parabel y = a x^2 + b x + c. None wenn unterbestimmt."""
    S = [sum(p[1] ** k for p in pts) for k in range(5)]
    T = [sum(p[2] * p[1] ** k for p in pts) for k in range(3)]
    m = [[S[4], S[3], S[2], T[2]], [S[3], S[2], S[1], T[1]], [S[2], S[1], S[0], T[0]]]
    for i in range(3):  # Gauss mit Spaltenpivot
        p = max(range(i, 3), key=lambda r: abs(m[r][i]))
        if abs(m[p][i]) < 1e-12:
            return None
        m[i], m[p] = m[p], m[i]
        for r in range(3):
            if r != i:
                f = m[r][i] / m[i][i]
                for c in range(i, 4):
                    m[r][c] -= f * m[i][c]
    return m[0][3] / m[0][0], m[1][3] / m[1][1], m[2][3] / m[2][2]


def svg_tempcorr(series, dark=False):
    """Streudiagramm Tages-kWh gegen Tagesmittel- (dunkel) und Tiefsttemperatur (hell)."""
    th = theme(dark)
    W, H = 920, 460
    ml, mr, mt, mb = 62, 24, 46, 62
    pw, ph = W - ml - mr, H - mt - mb
    n = len(series)
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="system-ui,Segoe UI,Arial" font-size="12">']
    parts.append(f'<rect width="{W}" height="{H}" fill="{th["bg"]}"/>')
    parts.append(f'<text x="{ml}" y="24" font-size="16" font-weight="600" fill="{th["title"]}">Verbrauch ↔ Außentemperatur (Punkt = voller Tag)</text>')
    if n < 2:
        parts.append(f'<text x="{W / 2:.0f}" y="{H / 2:.0f}" text-anchor="middle" fill="{th["sub"]}">Zu wenige volle Tage mit Wetterpaarung – die Ansicht wächst mit den Daten.</text>')
        parts.append('</svg>')
        return "".join(parts)
    xs = [p[2] for p in series] + [p[3] for p in series if p[3] is not None]
    ys = [p[1] for p in series]
    xlo, xhi = min(xs) - 1.5, max(xs) + 1.5
    yhi = max(ys) * 1.15
    def X(t): return ml + (t - xlo) / (xhi - xlo) * pw
    def Y(v): return mt + ph - v / yhi * ph
    # Frostschutzzone < 2 °C
    if xlo < 2.0:
        parts.append(f'<rect x="{ml}" y="{mt}" width="{X(2.0) - ml:.1f}" height="{ph}" fill="{th["grid"]}" opacity="0.45"/>')
        parts.append(f'<line x1="{X(2.0):.1f}" y1="{mt}" x2="{X(2.0):.1f}" y2="{mt + ph}" stroke="{th["sub"]}" stroke-dasharray="4 3"/>')
        parts.append(f'<text x="{X(2.0) - 6:.1f}" y="{mt + 14}" text-anchor="end" fill="{th["sub"]}" font-size="10">Frostschutzzone &lt; 2 °C</text>')
    # Achsen
    for g in range(int(xlo // 5 * 5), int(xhi) + 5, 5):
        parts.append(f'<line x1="{X(g):.1f}" y1="{mt}" x2="{X(g):.1f}" y2="{mt + ph}" stroke="{th["grid"]}"/>')
        parts.append(f'<text x="{X(g):.1f}" y="{mt + ph + 16}" text-anchor="middle" fill="{th["txt"]}">{de(g, 0)}°</text>')
    ystep = 1.0
    while yhi / ystep > 8:
        ystep *= 2
    g = 0.0
    while g <= yhi:
        parts.append(f'<line x1="{ml}" y1="{Y(g):.1f}" x2="{ml + pw}" y2="{Y(g):.1f}" stroke="{th["grid"]}"/>')
        parts.append(f'<text x="{ml - 8}" y="{Y(g) + 4:.1f}" text-anchor="end" fill="{th["txt"]}">{de(g, 0 if ystep >= 1 else 1)}</text>')
        g += ystep
    parts.append(f'<line x1="{ml}" y1="{mt + ph}" x2="{ml + pw}" y2="{mt + ph}" stroke="{th["sub"]}"/>')
    parts.append(f'<line x1="{ml}" y1="{mt}" x2="{ml}" y2="{mt + ph}" stroke="{th["sub"]}"/>')
    parts.append(f'<text x="{ml + pw / 2:.0f}" y="{H - 14}" text-anchor="middle" fill="{th["sub"]}">Außentemperatur (°C)</text>')
    parts.append(f'<text x="16" y="{mt + ph / 2:.0f}" fill="{th["sub"]}" transform="rotate(-90 16 {mt + ph / 2:.0f})" text-anchor="middle">Tagesverbrauch (kWh)</text>')
    # Parabel-Fit an Mitteltemperatur, nur im beobachteten Bereich
    fit = _quadfit([(p[0], p[2], max(0.0, p[1] - p[4])) for p in series]) if n >= 5 else None
    if fit:
        a, b, c = fit
        pts = []
        steps = 60
        tlo, thi = min(p[2] for p in series), max(p[2] for p in series)
        for i in range(steps + 1):
            t = tlo + (thi - tlo) * i / steps
            v = a * t * t + b * t + c
            pts.append(f"{X(t):.1f},{Y(max(0.0, v)):.1f}")
        parts.append(f'<polyline points="{" ".join(pts)}" fill="none" stroke="#e8820c" stroke-width="2.5"/>')
        if a > 0:
            vx = -b / (2 * a)
            if tlo <= vx <= thi:
                vy = a * vx * vx + b * vx + c
                parts.append(f'<circle cx="{X(vx):.1f}" cy="{Y(vy):.1f}" r="6" fill="none" stroke="#e8820c" stroke-width="2"/>')
                parts.append(f'<text x="{X(vx) + 10:.1f}" y="{Y(vy) - 8:.1f}" fill="#e8820c" font-size="11">Minimum bei {de(vx, 1)} °C</text>')
    # Punkte: Haus (ohne E-Auto) · Tiefsttemperatur hell · E-Auto-Tage zusaetzlich lila (gesamt)
    for ymd, kwh, tmean, tmin, evk in series:
        house = max(0.0, kwh - evk)
        if tmin is not None:
            parts.append(f'<circle cx="{X(tmin):.1f}" cy="{Y(house):.1f}" r="3.5" fill="{th["bar2"]}" opacity="0.85"/>')
        parts.append(f'<circle cx="{X(tmean):.1f}" cy="{Y(house):.1f}" r="4.5" fill="{th["bar"]}"/>')
        if evk > 0:
            parts.append(f'<circle cx="{X(tmean):.1f}" cy="{Y(kwh):.1f}" r="5.5" fill="{th["ev"]}" opacity="0.9"/>')
    leg = f'● = Haus (Ø-Temp) · ○ = Haus (Tiefsttemp) · lila = inkl. E-Auto · Kurve = Fit Haus (ab 5 Tagen)'
    if fit:
        a, b, c = fit
        def term(v, suf, dec):
            return f"{'−' if v < 0 else '+'} {de(abs(v), dec)}{suf}"
        leg += f' · kWh = {de(a, 3)}·T² {term(b, "·T", 2)} {term(c, "", 2)}'
    parts.append(f'<text x="{ml + pw / 2:.0f}" y="{H - 34}" text-anchor="middle" fill="{th["sub"]}">{n} volle Tage · {leg}</text>')
    parts.append('</svg>')
    return "".join(parts)


# ---------------- Wettervergleich: Diagramm ----------------
def weather_series(days=90):
    """Letzte N Wettertage: Tagesmittel-Temperatur + Tages-kWh (Balken nur, wo
    Verbrauchsdaten existieren – die App sammelt live ab ihrem Start)."""
    from datetime import timedelta
    con = db()
    rows = con.execute("SELECT ts, delta_wh FROM readings WHERE delta_wh IS NOT NULL AND delta_wh >= 0").fetchall()
    wx = con.execute("SELECT ymd, tmean, tmin FROM weather ORDER BY ymd").fetchall()
    con.close()
    per_day = {}
    for ts, d in rows:
        k = datetime.fromtimestamp(ts).strftime("%Y-%m-%d")
        per_day[k] = per_day.get(k, 0.0) + d / 1000.0
    start = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    return [(ymd, round(per_day[ymd], 2) if ymd in per_day else None, tmean, tmin)
            for ymd, tmean, tmin in wx if ymd >= start]


def svg_weather(series, dark=False, ev=None):
    """Balken = kWh/Tag, Linie = Tagesmittel-Temperatur (°C, rechte Achse)."""
    th = theme(dark)
    W, H = 920, 360
    ml, mr, mt, mb = 62, 56, 42, 54
    pw, ph = W - ml - mr, H - mt - mb
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="system-ui,Segoe UI,Arial" font-size="12">']
    parts.append(f'<rect width="{W}" height="{H}" fill="{th["bg"]}"/>')
    if not series:
        cfg = "Wettervergleich ist deaktiviert – WX_LAT/WX_LON in der App-Konfiguration setzen." \
            if (not WX_LAT or not WX_LON) else "Wetterdaten werden geladen – bitte etwas Geduld (1×/Tag)."
        parts.append(f'<text x="{W / 2:.0f}" y="{H / 2:.0f}" text-anchor="middle" fill="{th["sub"]}">{cfg}</text>')
        parts.append("</svg>")
        return "".join(parts)
    parts.append(f'<text x="{ml}" y="24" font-size="16" font-weight="600" fill="{th["title"]}">Verbrauch vs. Außentemperatur, 90 Tage (Balken kWh · Linie Ø-Temperatur °C)</text>')
    kwh_vals = [v for _, v, _, _ in series if v is not None]
    t_vals = [t for _, _, t, _ in series if t is not None]
    kmax = max(kwh_vals + [1.0]) * 1.2
    tmin = min(t_vals + [0.0]); tmax = max(t_vals + [1.0])
    tspan = max(1.0, tmax - tmin)
    t_lo, t_hi = tmin - 0.15 * tspan, tmax + 0.15 * tspan

    def Yk(v):
        return mt + ph - (v / kmax) * ph

    def Yt(v):
        return mt + ph - ((v - t_lo) / (t_hi - t_lo)) * ph

    # Gitter + linke Achse kWh, rechte Achse °C
    g = 0.0
    step = max(0.5, kmax / 4)
    while g <= kmax:
        y = Yk(g)
        parts.append(f'<line x1="{ml}" y1="{y:.1f}" x2="{W - mr}" y2="{y:.1f}" stroke="{th["grid"]}"/>')
        parts.append(f'<text x="{ml - 8}" y="{y + 4:.1f}" text-anchor="end" fill="{th["txt"]}">{de(g, 0)}</text>')
        g += step
    g = t_lo
    step = (t_hi - t_lo) / 4
    while g <= t_hi:
        parts.append(f'<text x="{W - mr + 8}" y="{Yt(g) + 4:.1f}" fill="{th["txt"]}">{de(g, 0)}°</text>')
        g += step
    n = len(series)
    bw = pw / n
    bar_w = max(4, bw * 0.6)
    pts = []
    hdd = 0.0
    ndays_kwh = 0
    # Hausverbrauch (kWh - E-Auto) als zentriertes 3-Tage-Mittel fuer die Trendkurve
    house_v = []
    for i, (ymd, kwh, tmean, tmin_d) in enumerate(series):
        e = (ev[i] if ev and i < len(ev) and ev[i] else 0.0)
        house_v.append(max(0.0, kwh - e) if kwh is not None else None)
    def c3(vals):
        out = []
        for i in range(len(vals)):
            w = vals[max(0, i - 1):i + 2]
            out.append(sum(w) / len(w) if len(w) == 3 and all(x is not None for x in w) else None)
        return out
    ma3 = c3(house_v)
    for i, (ymd, kwh, tmean, tmin_d) in enumerate(series):
        cx = ml + i * bw + bw / 2
        if kwh:
            ndays_kwh += 1
            x = cx - bar_w / 2
            e = (ev[i] if ev and i < len(ev) and ev[i] else 0.0)
            house = max(0.0, kwh - e)
            parts.append(f'<rect x="{x:.1f}" y="{Yk(house):.1f}" width="{bar_w:.1f}" height="{mt + ph - Yk(house):.1f}" rx="2" fill="{th["bar"]}"/>')
            if e > 0:
                parts.append(f'<rect x="{x:.1f}" y="{Yk(kwh):.1f}" width="{bar_w:.1f}" height="{Yk(house) - Yk(kwh):.1f}" rx="2" fill="{th["ev"]}"/>')
        if tmean is not None:
            pts.append(f"{cx:.1f},{Yt(tmean):.1f}")
            hdd += max(0.0, 18.0 - tmean)
        if i % max(1, n // 12) == 0:
            parts.append(f'<text x="{cx:.1f}" y="{mt + ph + 16}" text-anchor="middle" fill="{th["txt"]}" font-size="9" transform="rotate(30 {cx:.1f} {mt + ph + 16})">{ymd[8:10]}.{ymd[5:7]}.</text>')
    if len(pts) > 1:
        parts.append(f'<polyline points="{" ".join(pts)}" fill="none" stroke="#e8820c" stroke-width="2.5"/>')
    mpts = [f"{ml + i * bw + bw / 2:.1f},{Yk(v):.1f}" for i, v in enumerate(ma3) if v is not None]
    if len(mpts) > 1:
        parts.append(f'<polyline points="{" ".join(mpts)}" fill="none" stroke="{th["ma3"]}" stroke-width="2.2"/>')
    parts.append(f'<text x="{ml + pw / 2:.0f}" y="{H - 6}" text-anchor="middle" fill="{th["sub"]}">{n} Tage Temperatur · {ndays_kwh} Tage mit Verbrauchsbalken · grüne Linie: Hausverbrauch 3-Tage-Mittel (zentriert) · Heizgradtage (18-°C-Basis): {de(hdd, 0)} · Quelle: Open-Meteo</text>')
    parts.append("</svg>")
    return "".join(parts)


# ---------------- Aggregation ----------------
def period_series(period, year=None):
    """
    Zusammenfuehrung mit fester Prioritaetsregel:
      - laufender Monat: Live-Deltas (60 s)
      - abgeschlossene Monate: Geraetearchiv monthly_wh (authoritativ),
        sonst Live (z.B. Monate ausserhalb des 24-Monats-Geraetefensters)
      - Jahr = Summe der Monatsquellen, niemals Doppelzaehlung
      - Tag/Woche: ausschliesslich Live
    Liefert (labels, values_kWh, cards).
    """
    con = db()
    rows = con.execute(
        "SELECT ts, delta_wh FROM readings WHERE delta_wh IS NOT NULL AND delta_wh >= 0 ORDER BY ts"
    ).fetchall()
    monthly = {ym: wh / 1000.0 for ym, wh in
               con.execute("SELECT ym, wh FROM monthly_wh").fetchall()}
    con.close()

    now = datetime.now()
    cur_ym = now.strftime("%Y-%m")
    evm = ev_day_map()
    live_month, live_day, live_week = {}, {}, {}
    for ts, delta in rows:
        dt = datetime.fromtimestamp(ts)  # lokale Zeit gemaess TZ
        ym = dt.strftime("%Y-%m")
        live_month[ym] = live_month.get(ym, 0.0) + delta / 1000.0
        k_day = dt.strftime("%Y-%m-%d")
        live_day[k_day] = live_day.get(k_day, 0.0) + delta / 1000.0
        iso = dt.isocalendar()
        k_w = f"{iso[0]}-W{iso[1]:02d}"
        live_week[k_w] = live_week.get(k_w, 0.0) + delta / 1000.0

    ev_day = {k: round(v, 2) for k, v in evm.items()}
    ev_month, ev_week, ev_year = {}, {}, {}
    for d, v in evm.items():
        ev_month[d[:7]] = ev_month.get(d[:7], 0.0) + v
        ev_year[d[:4]] = ev_year.get(d[:4], 0.0) + v
        try:
            iso = datetime.strptime(d, "%Y-%m-%d").isocalendar()
            k_w = f"{iso[0]}-W{iso[1]:02d}"
            ev_week[k_w] = ev_week.get(k_w, 0.0) + v
        except ValueError:
            pass
    ev_series = None
    if period == "day":
        keys = sorted(live_day.keys())[-14:]
        labels = [k[8:10] + "." + k[5:7] + "." for k in keys]
        values = [round(live_day[k], 2) for k in keys]
        ev_series = [ev_day.get(k, 0.0) for k in keys]
    elif period == "week":
        keys = sorted(live_week.keys())[-12:]
        labels = [k.replace("-", "/") for k in keys]
        values = [round(live_week[k], 2) for k in keys]
        ev_series = [round(ev_week.get(k, 0.0), 2) for k in keys]
    elif period == "month":
        yy = int(year) if year else now.year
        mn = ["Jan", "Feb", "Mar", "Apr", "Mai", "Jun",
              "Jul", "Aug", "Sep", "Okt", "Nov", "Dez"]
        labels, values = [], []
        for m in range(1, 13):
            k = f"{yy}-{m:02d}"
            v = monthly.get(k, live_month.get(k, 0.0))
            if v > 0:
                labels.append(mn[m - 1])
                values.append(round(v, 2))
        ev_series = [round(ev_month.get(f"{yy}-{m:02d}", 0.0), 2) for m in range(1, 13)]
        ev_series = [ev_series[m - 1] for m in range(1, 13)
                     if monthly.get(f"{yy}-{m:02d}", live_month.get(f"{yy}-{m:02d}", 0.0)) > 0]
    else:  # year
        merged = {}
        for ym, v in monthly.items():
            merged[ym[:4]] = merged.get(ym[:4], 0.0) + v
        for ym, v in live_month.items():
            if ym not in monthly:
                merged[ym[:4]] = merged.get(ym[:4], 0.0) + v
        keys = sorted(merged.keys())
        labels = keys
        values = [round(merged[k], 1) for k in keys]
        ev_series = [round(ev_year.get(k, 0.0), 1) for k in keys]

    iso_now = now.isocalendar()
    year_card = sum(v for ym, v in monthly.items() if ym[:4] == str(now.year)) + \
        sum(v for ym, v in live_month.items() if ym[:4] == str(now.year) and ym not in monthly)
    cards = {
        "tag": round(live_day.get(now.strftime("%Y-%m-%d"), 0.0), 2),
        "woche": round(live_week.get(f"{iso_now[0]}-W{iso_now[1]:02d}", 0.0), 2),
        "monat": round(monthly.get(cur_ym, live_month.get(cur_ym, 0.0)), 2),
        "jahr": round(year_card, 2),
    }
    cards["ev_tag"] = round(evm.get(now.strftime("%Y-%m-%d"), 0.0), 2)
    cards["ev_woche"] = round(ev_week.get(f"{iso_now[0]}-W{iso_now[1]:02d}", 0.0), 2)
    cards["ev_monat"] = round(ev_month.get(cur_ym, 0.0), 2)
    cards["ev_jahr"] = round(ev_year.get(str(now.year), 0.0), 2)
    for key in ("tag", "woche", "monat", "jahr"):
        cards["haus_" + key] = round(max(0.0, cards[key] - cards["ev_" + key]), 2)
    if ev_series is not None and any(ev_series):
        cards["ev_series"] = ev_series
    # Prognose (Hochrechnung laufendes Jahr)
    doy = now.timetuple().tm_yday
    if doy > 0 and year_card > 0:
        cards["prognose"] = round(year_card / doy * 365, 1)
    # Kosten (EUR) je Kennzahl
    if EUR_PER_KWH > 0:
        cards["eur_per_kwh"] = EUR_PER_KWH
        cards["eur_tag"] = round(cards["tag"] * EUR_PER_KWH, 2)
        cards["eur_woche"] = round(cards["woche"] * EUR_PER_KWH, 2)
        cards["eur_monat"] = round(cards["monat"] * EUR_PER_KWH, 2)
        cards["eur_jahr"] = round(cards["jahr"] * EUR_PER_KWH, 2)
        if "prognose" in cards:
            cards["eur_prognose"] = round(cards["prognose"] * EUR_PER_KWH, 2)
    # Vergleich Vorjahr bei Monatsansicht (labels-aligned, leer wenn nicht vorhanden)
    if period == "month":
        yy = int(year) if year else now.year
        prev = []
        for m in range(1, 13):
            k = f"{yy - 1}-{m:02d}"
            v = monthly.get(k, live_month.get(k, 0.0))
            prev.append(round(v, 2) if v > 0 else None)
        cards["prev_year"] = yy - 1
        cards["prev_values"] = prev
    return labels, values, cards


def available_years():
    con = db()
    ys = {ym[:4] for (ym,) in con.execute("SELECT ym FROM monthly_wh")}
    for (ts,) in con.execute("SELECT ts FROM readings").fetchall():
        ys.add(datetime.fromtimestamp(ts).strftime("%Y"))
    con.close()
    ys.add(str(datetime.now().year))
    return sorted(ys)


# ---------------- Tagesverlauf (Stundenprofil) ----------------
def day_profile(avg_days=7):
    """Stuendige kWh-Kurven: heute, gestern, Ø der letzten avg_days vorhandenen Tage.
    Datenbasis: 60-s-Deltas der App (Stundenhistorie vor App-Start existiert nicht)."""
    from datetime import timedelta
    con = db()
    rows = con.execute(
        "SELECT ts, delta_wh FROM readings WHERE delta_wh IS NOT NULL AND delta_wh >= 0").fetchall()
    con.close()
    by_day = {}
    for ts, d in rows:
        dt = datetime.fromtimestamp(ts)
        arr = by_day.setdefault(dt.date(), [0.0] * 24)
        arr[dt.hour] += d / 1000.0
    today = datetime.now().date()
    cur = by_day.get(today, [0.0] * 24)
    yv = by_day.get(today - timedelta(days=1))
    prev = []
    for i in range(1, avg_days + 1):
        d = today - timedelta(days=i)
        if d in by_day:
            prev.append(by_day[d])
    avg = [round(sum(a[h] for a in prev) / len(prev), 3) for h in range(24)] if prev else [0.0] * 24
    return cur, yv, avg, len(prev)


def svg_day_profile(cur, yv, avg, ndays, avg_days, dark=False):
    th = theme(dark)
    W, H = 920, 380
    ml, mr, mt, mb = 62, 18, 56, 46
    pw, ph = W - ml - mr, H - mt - mb
    vmax = max(max(cur), max(yv) if yv else 0.0, max(avg) if avg else 0.0, 0.2) * 1.2

    def y(v):
        return mt + ph - (v / vmax) * ph

    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="system-ui,Segoe UI,Arial" font-size="12">']
    parts.append(f'<rect width="{W}" height="{H}" fill="{th["bg"]}"/>')
    parts.append(f'<text x="{ml}" y="22" font-size="16" font-weight="600" fill="{th["title"]}">Stromverbrauch heute vs. gestern · Ø {avg_days} Tage (kWh je Stunde)</text>')
    # Legende
    parts.append(f'<rect x="{ml}" y="30" width="10" height="10" fill="{th["bar"]}"/><text x="{ml + 14}" y="39" fill="{th["txt"]}">Heute</text>')
    if yv:
        parts.append(f'<rect x="{ml + 66}" y="30" width="10" height="10" fill="{th["bar2"]}"/><text x="{ml + 80}" y="39" fill="{th["txt"]}">Gestern</text>')
    parts.append(f'<line x1="{ml + (150 if yv else 66)}" y1="35" x2="{ml + (180 if yv else 96)}" y2="35" stroke="#e8820c" stroke-width="2.5"/>'
                 f'<text x="{ml + (186 if yv else 102)}" y="39" fill="{th["txt"]}">Ø {avg_days} Tage ({ndays} Tage Daten)</text>')

    # Gitter + Y-Beschriftung
    g = 0.0
    step = max(0.1, vmax / 5)
    while g <= vmax:
        yy = y(g)
        parts.append(f'<line x1="{ml}" y1="{yy:.1f}" x2="{W - mr}" y2="{yy:.1f}" stroke="{th["grid"]}"/>')
        parts.append(f'<text x="{ml - 8}" y="{yy + 4:.1f}" text-anchor="end" fill="{th["txt"]}">{de(g, 1)}</text>')
        g += step

    slot = pw / 24
    bw = 9 if yv else 18
    for h in range(24):
        cx = ml + h * slot + slot / 2
        if cur[h] > 0:
            x = cx - (bw + (1 if yv else 0)) if yv else cx - bw / 2
            parts.append(f'<rect x="{x:.1f}" y="{y(cur[h]):.1f}" width="{bw}" height="{mt + ph - y(cur[h]):.1f}" rx="2" fill="{th["bar"]}"/>')
        if yv and yv[h] > 0:
            x = cx + (1 if yv else 0)
            parts.append(f'<rect x="{x:.1f}" y="{y(yv[h]):.1f}" width="{bw}" height="{mt + ph - y(yv[h]):.1f}" rx="2" fill="{th["bar2"]}"/>')
        if h % 2 == 0:
            parts.append(f'<text x="{cx:.1f}" y="{mt + ph + 16}" text-anchor="middle" fill="{th["txt"]}" font-size="10">{h:02d}</text>')

    # Ø-Linie
    pts = " ".join(f"{ml + h * slot + slot / 2:.1f},{y(avg[h]):.1f}" for h in range(24))
    parts.append(f'<polyline points="{pts}" fill="none" stroke="#e8820c" stroke-width="2.5"/>')
    parts.append(f'<text x="{ml + pw / 2:.0f}" y="{H - 6}" text-anchor="middle" fill="{th["sub"]}">Stunde des Tages (lokale Zeit)</text>')
    parts.append("</svg>")
    return "".join(parts)


def ev_base_map():
    """Minuten-Timestamp (//60) -> Grundlast-kW-Basis der zugeordneten Session."""
    con = db()
    rows = con.execute(
        "SELECT ts_start, ts_end, avg_kw, kwh, base_kw FROM ev_sessions WHERE status != 'rejected'").fetchall()
    con.close()
    m = {}
    for a, b, avg, kwh, base in rows:
        if base is None:  # Altdaten: Basis aus Brutto-/Nettodifferenz schaetzen
            hrs = max(0.5, (b - a) / 3600.0)
            base = max(0.0, (avg or 0.0) - (kwh or 0.0) / hrs)
        mk = int(a // 60)
        while mk <= int(b // 60):
            m[mk] = base
            mk += 1
    return m


def svg_chart(period, labels, values, year=None, prev_values=None, prev_year=None, dark=False, ev=None):
    """Serverseitig gerendertes Balkendiagramm (SVG, keine JS-Libs)."""
    th = theme(dark)
    titles = {"day": "Stromverbrauch je Tag (kWh)", "week": "Stromverbrauch je Woche (kWh)",
              "month": f"Stromverbrauch je Monat {year or datetime.now().year} (kWh)",
              "year": "Stromverbrauch je Jahr (kWh)"}
    W, H = 920, 360
    ml, mr, mt, mb = 62, 18, 42, 54
    pw, ph = W - ml - mr, H - mt - mb
    all_vals = list(values) + [v for v in (prev_values or []) if v]
    vmax = max(all_vals) if all_vals else 1.0
    vmax = max(vmax * 1.15, 1.0)

    def nice_step(x):
        for m in (1, 2, 5):
            for e in range(0, 10):
                if m * 10 ** e >= x:
                    return m * 10 ** e
        return x

    step = nice_step(vmax / 4)
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="system-ui,Segoe UI,Arial" font-size="12">']
    parts.append(f'<rect width="{W}" height="{H}" fill="{th["bg"]}"/>')
    title = html.escape(titles[period])
    if prev_values and prev_year:
        title += f" · Vergleich {prev_year}"
    parts.append(f'<text x="{ml}" y="24" font-size="16" font-weight="600" fill="{th["title"]}">{title}</text>')
    if prev_values and prev_year:
        parts.append(f'<rect x="{W - 250}" y="14" width="10" height="10" fill="{th["bar"]}"/>'
                     f'<text x="{W - 236}" y="23" fill="{th["txt"]}">{year}</text>')
        parts.append(f'<rect x="{W - 180}" y="14" width="10" height="10" fill="{th["bar2"]}"/>'
                     f'<text x="{W - 166}" y="23" fill="{th["txt"]}">{prev_year}</text>')

    # Gitternetz + Y-Achse
    g = 0.0
    while g <= vmax:
        y = mt + ph - (g / vmax) * ph
        parts.append(f'<line x1="{ml}" y1="{y:.1f}" x2="{W - mr}" y2="{y:.1f}" stroke="{th["grid"]}"/>')
        parts.append(f'<text x="{ml - 8}" y="{y + 4:.1f}" text-anchor="end" fill="{th["txt"]}">{de(g, 0 if step >= 1 else 1)}</text>')
        g += step

    n = len(values)
    if n:
        bw = pw / n
        paired = bool(prev_values)
        bar_w = max(10, bw * (0.30 if paired else 0.62))
        for i, v in enumerate(values):
            cx = ml + i * bw + bw / 2
            x = cx - bar_w - 1 if paired else cx - bar_w / 2
            e = (ev[i] if ev and i < len(ev) and ev[i] else 0.0)
            house = max(0.0, v - e)
            hgt = (house / vmax) * ph
            y = mt + ph - hgt
            parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_w:.1f}" height="{hgt:.1f}" rx="3" fill="{th["bar"]}"/>')
            if e > 0:
                eh = (e / vmax) * ph
                parts.append(f'<rect x="{x:.1f}" y="{y - eh:.1f}" width="{bar_w:.1f}" height="{eh:.1f}" rx="3" fill="{th["ev"]}"/>')
            ytop = mt + ph - (v / vmax) * ph
            parts.append(f'<text x="{x + bar_w / 2:.1f}" y="{ytop - 5:.1f}" text-anchor="middle" fill="{th["val"]}" font-size="10">{de(v, 2)}</text>')
            if paired:
                pv = prev_values[i] if i < len(prev_values) else None
                if pv:
                    xp = cx + 1
                    hp = (pv / vmax) * ph
                    yp = mt + ph - hp
                    parts.append(f'<rect x="{xp:.1f}" y="{yp:.1f}" width="{bar_w:.1f}" height="{hp:.1f}" rx="3" fill="{th["bar2"]}"/>')
            # X-Labels (bei vielen Balken ausduennen)
            skip = max(1, n // 14)
            if i % skip == 0:
                parts.append(f'<text x="{cx:.1f}" y="{mt + ph + 16}" text-anchor="middle" fill="{th["txt"]}" font-size="10" transform="rotate(30 {cx:.1f} {mt + ph + 16})">{html.escape(labels[i])}</text>')
    if ev and any(ev):
        parts.append(f'<rect x="{W - 150}" y="14" width="10" height="10" fill="{th["ev"]}"/>'
                     f'<text x="{W - 136}" y="23" fill="{th["txt"]}">E-Auto</text>')
    parts.append(f'<text x="{ml + pw / 2:.0f}" y="{H - 6}" text-anchor="middle" fill="{th["sub"]}">kWh in lokaler Zeitzone · lila Anteil = E-Auto (erkannt/bestaetigt)</text>')
    parts.append("</svg>")
    return "".join(parts)


# ---------------- HTML ----------------
PAGE = """<!doctype html>
<html lang="de"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Stromverbrauch — UMG 96-PQ-L</title>
<style>
 :root{--bg:#f5f6f8;--fg:#222;--card:#fff;--muted:#777;--sel-bg:#fff;--sel-fg:#222;--sel-bd:#ccc;--th:#777;--b1:#ddd;--b2:#eee;--eu:#0a7a2a;--err:#b00;--ok:#2a8620;--bad:#b00;--sh:0 1px 3px rgba(0,0,0,.08)}
 body.dark{--bg:#0f1115;--fg:#d5d9e0;--card:#1b1e24;--muted:#8a8f99;--sel-bg:#22262d;--sel-fg:#d5d9e0;--sel-bd:#3a3f47;--th:#8a8f99;--b1:#3a3f47;--b2:#2a2d34;--eu:#5cc46a;--err:#ff7a6e;--ok:#4caf50;--bad:#ff7a6e;--sh:0 1px 3px rgba(0,0,0,.5)}
 body.light{--bg:#f5f6f8;--fg:#222;--card:#fff;--muted:#777;--sel-bg:#fff;--sel-fg:#222;--sel-bd:#ccc;--th:#777;--b1:#ddd;--b2:#eee;--eu:#0a7a2a;--err:#b00;--ok:#2a8620;--bad:#b00;--sh:0 1px 3px rgba(0,0,0,.08)}
 @media(prefers-color-scheme:dark){:root{--bg:#0f1115;--fg:#d5d9e0;--card:#1b1e24;--muted:#8a8f99;--sel-bg:#22262d;--sel-fg:#d5d9e0;--sel-bd:#3a3f47;--th:#8a8f99;--b1:#3a3f47;--b2:#2a2d34;--eu:#5cc46a;--err:#ff7a6e;--ok:#4caf50;--bad:#ff7a6e;--sh:0 1px 3px rgba(0,0,0,.5)}}
 body{font-family:system-ui,Segoe UI,Arial,sans-serif;background:var(--bg);color:var(--fg);margin:0}
 .wrap{max-width:980px;margin:0 auto;padding:24px 16px}
 h1{font-size:22px;margin:0 0 4px}
 .sub{color:var(--muted);font-size:13px;margin-bottom:18px}
 .cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-bottom:18px}
 .card{background:var(--card);border-radius:10px;padding:14px 16px;box-shadow:var(--sh)}
 .card .v{font-size:22px;font-weight:700}
 .card .eu{font-size:12px;color:var(--eu);margin-top:2px}
 .card .evsub{font-size:12px;color:#8e44ad;margin-top:2px}
 .evbulk{margin:8px 0}
 .evbtn{font-size:16px;padding:10px 16px;margin:4px 8px 4px 0;border-radius:8px;border:1px solid var(--sel-bd);background:var(--sel-bg);color:var(--fg);min-height:44px;min-width:44px}
 .evbtn.ok{color:var(--ok)} .evbtn.bad{color:var(--bad)}
 table.ev button{font-size:16px;padding:10px 16px;min-height:44px;min-width:48px;border-radius:8px;border:1px solid var(--sel-bd);background:var(--sel-bg);color:var(--fg)}
 .card .l{font-size:12px;color:var(--muted)}
 .panel{background:var(--card);border-radius:10px;padding:16px;box-shadow:var(--sh)}
 select{font-size:15px;padding:6px 10px;border-radius:8px;border:1px solid var(--sel-bd);background:var(--sel-bg);color:var(--sel-fg)}
 .row{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:12px}
 img{width:100%;height:auto}
 .status{font-size:12px;color:var(--muted);margin-top:10px}
 .err{color:var(--err)}
 .ok{color:var(--ok)}
 .open,.bad{color:var(--bad)}
 @media(max-width:640px){.cards{grid-template-columns:repeat(2,1fr)}}
</style></head>
<body><div class="wrap">
 <h1>&#9889; Stromverbrauch</h1>
 <div class="sub">Janitza UMG 96-PQ-L &middot; Modbus TCP &middot; Datenpunkt alle 60&nbsp;s &middot; App-Version <b>__VERSION__</b></div>
 <div class="cards">
  <div class="card"><div class="v" id="c-tag">–</div><div class="eu" id="c-tag-eu"></div><div class="evsub" id="c-tag-ev" style="display:none"></div><div class="l">Heute (kWh)</div></div>
  <div class="card"><div class="v" id="c-woche">–</div><div class="eu" id="c-woche-eu"></div><div class="evsub" id="c-woche-ev" style="display:none"></div><div class="l">Diese Woche (kWh)</div></div>
  <div class="card"><div class="v" id="c-monat">–</div><div class="eu" id="c-monat-eu"></div><div class="evsub" id="c-monat-ev" style="display:none"></div><div class="l">Dieser Monat (kWh)</div></div>
  <div class="card"><div class="v" id="c-jahr">–</div><div class="eu" id="c-jahr-eu"></div><div class="evsub" id="c-jahr-ev" style="display:none"></div><div class="l">Dieses Jahr (kWh)</div></div>
  <div class="card" id="c-prog" style="display:none"><div class="v" id="c-prognose">–</div><div class="eu" id="c-prog-eu"></div><div class="l" id="c-prog-l">Prognose (kWh)</div></div>
 </div>
 <div class="panel">
  <div class="row">
   <label for="p"><b>Periode:</b></label>
   <select id="p" onchange="onPeriod()">
    <option value="day" selected>Tag (14 Tage)</option>
    <option value="week">Woche (12 Wochen)</option>
    <option value="month">Monat</option>
    <option value="year">Jahr (alle Jahre)</option>
    <option value="profile">Tagesverlauf (Stunden)</option>
    <option value="power">Leistung (24 h)</option>
    <option value="heatmap">Heatmap (Woche × Stunde)</option>
    <option value="weather">Wettervergleich (Tag)</option>
    <option value="tempcorr">Verbrauch ↔ Temperatur</option>
   </select>
   <label for="hm" id="hml" style="display:none"><b>Heatmap:</b></label>
   <select id="hm" onchange="load()" style="display:none">
    <option value="all">Ganzes Jahr</option>
   </select>
   <label for="theme"><b>Theme:</b></label>
   <select id="theme" onchange="setTheme(this.value)">
    <option value="auto" selected>Auto</option>
    <option value="dark">Dunkel</option>
    <option value="light">Hell</option>
   </select>
   <label for="y" id="yl" style="display:none"><b>Jahr:</b></label>
   <select id="y" onchange="load()" style="display:none"></select>
   <label for="avg" id="avgl" style="display:none"><b>Ø über:</b></label>
   <select id="avg" onchange="load()" style="display:none">
    <option value="7" selected>7 Tage</option>
    <option value="14">14 Tage</option>
    <option value="30">30 Tage</option>
   </select>
  </div>
  <img id="chart" alt="Balkendiagramm">
  <div class="status" id="status"></div>
 </div>
 <div class="panel" id="evpanel" style="display:none;margin-top:16px">
  <div id="evhead" style="cursor:pointer;user-select:none"><b id="evtitle">E-Auto-Ladevorgänge</b> <span id="evarrow">▾</span> <span class="status">Automatik: flache Leistung ≥ 3,4 kW über ≥ 30 min mit ≥ 14 A Phasenstrom · Heizung/Nachtlast wird automatisch aussortiert · Kopf anklicken zum Ein-/Ausklappen</span></div>
  <div id="evbody">
  <div class="status" id="evlegend"></div>
  <div class="status" id="evstats"></div>
  <div class="evbulk">
   <label style="margin-right:10px"><input type="checkbox" id="evshowall" onchange="loadEv()"> bewertete zeigen</label>
   <button class="evbtn ok" data-act="confirm_all">✓ Alle bestätigen</button>
   <button class="evbtn bad" data-act="reject_all">✗ Alle verwerfen</button>
   <button class="evbtn" data-act="reset_all">↺ Zurücksetzen</button>
  </div>
  <table class="ev" id="evtab"></table>
  </div>
 </div>
 <div class="panel" style="margin-top:16px">
  <b>Netzqualität</b>
  <span class="status" id="qts"></span>
  <div class="cards" style="margin-top:10px">
   <div class="card"><div class="v" id="q-u">–</div><div class="l">Spannung L1/L2/L3 (V)</div></div>
   <div class="card"><div class="v" id="q-f">–</div><div class="l">Frequenz (Hz)</div></div>
   <div class="card"><div class="v" id="q-thd">–</div><div class="l">THD-U (Ø, %)</div></div>
   <div class="card"><div class="v" id="q-p">–</div><div class="l">Leistung (W)</div></div>
  </div>
  <div style="font-size:12px;color:#777" id="q-extrem"></div>
  <table class="ev" id="evtable">
   <thead><tr><th>Zeit</th><th>Größe</th><th>Art</th><th>Extrem</th><th>Dauer</th><th>Status</th></tr></thead>
   <tbody></tbody>
  </table>
 </div>
</div>
<style>
 table.ev{width:100%;border-collapse:collapse;font-size:12px;margin-top:10px}
 table.ev th{color:var(--th);text-align:left;font-weight:600;padding:4px 6px;border-bottom:1px solid var(--b1)}
 table.ev td{padding:4px 6px;border-bottom:1px solid var(--b2)}
</style>
<script>
function fmtTs(t){var d=new Date(t*1000);return d.toLocaleString('de-DE',{day:'2-digit',month:'2-digit',year:'2-digit',hour:'2-digit',minute:'2-digit'});}
function fmtDur(s){if(s==null)return '–';s=Math.round(s);if(s<90)return s+' s';if(s<5400)return Math.round(s/60)+' min';if(s<172800)return (s/3600).toFixed(1)+' h';return (s/86400).toFixed(1)+' d';}
function loadQuality(){
 fetch('/api/quality').then(r=>r.json()).then(s=>{
  var l=s.last||{};
  document.getElementById('qts').textContent = l.ts? (' zuletzt '+fmtTs(l.ts)) : ' noch keine Messwerte';
  document.getElementById('q-u').innerHTML = [l.u1,l.u2,l.u3].map(function(v){
    if(v==null)return '–';
    var bad = v<window.ULOX||v>window.UHI;
    return '<span class="'+(bad?'bad':'')+'">'+Math.round(v).toLocaleString('de-DE')+'</span>';
  }).join(' / ');
  document.getElementById('q-f').innerHTML = l.f==null?'–':'<span class="'+(l.f<window.FLOX||l.f>window.FHI?'bad':'')+'">'+l.f.toLocaleString('de-DE',{minimumFractionDigits:2,maximumFractionDigits:2})+'</span>';
  document.getElementById('q-thd').textContent = l.thd_u==null?'–':l.thd_u.toLocaleString('de-DE',{minimumFractionDigits:1,maximumFractionDigits:1});
  document.getElementById('q-p').textContent = l.p==null?'–':Math.round(l.p).toLocaleString('de-DE');
  var ex=s.extremes||{};
  if(ex.max){
   function fv(v){return (v==null)?'–':v;}
   document.getElementById('q-extrem').innerHTML='Gerät (seit letztem Reset): &nbsp; U L1-N min <b>'+fv(ex.min['U L1-N'])+'</b> / max <b>'+fv(ex.max['U L1-N'])+'</b> V &nbsp;·&nbsp; Frequenz min <b>'+fv(ex.min['Frequenz'])+'</b> / max <b>'+fv(ex.max['Frequenz'])+'</b> Hz &nbsp;·&nbsp; I L1 max <b>'+fv(ex.max['I L1'])+'</b> A';
  }
  var tb=document.querySelector('#evtable tbody'); tb.innerHTML='';
  (s.events||[]).slice(0,15).forEach(function(e){
   var dur=(e.ts_end-e.ts_start);
   var st=e.closed?'<span class=ok>beendet</span>':'<span class=open>aktiv</span>';
   tb.innerHTML+='<tr><td>'+fmtTs(e.ts_start)+'</td><td>'+e.kind+'</td><td>'+(e.direction==='below'?'unter':'über')+' Grenzwert</td><td>'+e.extrem.toLocaleString('de-DE',{minimumFractionDigits:2,maximumFractionDigits:2})+'</td><td>'+fmtDur(dur)+'</td><td>'+st+'</td></tr>';
  });
  if(!tb.innerHTML) tb.innerHTML='<tr><td colspan=6 style="color:#777">Keine Vorkommnisse – Netz im Grenzbereich (seit App-Start)</td></tr>';
 });
}
window.ULOX=207; window.UHI=253; window.FLOX=49.5; window.FHI=50.5; window.NIGHTL=0; window.NS=2; window.NE=5;
function pwpeak(pw){return pw.peak!=null?(fmtDe2(pw.peak)+' kW ('+(pw.avg24!=null?('Ø 24 h '+fmtDe2(pw.avg24)+' kW'):'–')+')'):'–';}
fetch('/api/envlimits').then(r=>r.json()).then(x=>{window.ULOX=x.u_min;window.UHI=x.u_max;window.FLOX=x.f_min;window.FHI=x.f_max;window.NIGHTL=x.night_limit_w;window.NS=x.night_start;window.NE=x.night_end;}).catch(()=>{});
function fmtDe(v){return Number(v).toLocaleString('de-DE',{maximumFractionDigits:2});}
function fmtDe2(v){return Number(v).toLocaleString('de-DE',{minimumFractionDigits:2,maximumFractionDigits:2});}
function onPeriod(){
  var p=document.getElementById('p').value;
  document.getElementById('yl').style.display=(p==='month')?'inline':'none';
  document.getElementById('y').style.display=(p==='month')?'inline':'none';
  document.getElementById('avgl').style.display=(p==='profile')?'inline':'none';
  document.getElementById('avg').style.display=(p==='profile')?'inline':'none';
  document.getElementById('hml').style.display=(p==='heatmap')?'inline':'none';
  document.getElementById('hm').style.display=(p==='heatmap')?'inline':'none';
  load();
}
function sysDark(){return window.matchMedia&&window.matchMedia('(prefers-color-scheme: dark)').matches;}
function themePref(){return localStorage.getItem('sv-theme')||'auto';}
function isDark(){var p=themePref();return p==='dark'||(p==='auto'&&sysDark());}
function applyTheme(){var p=themePref();document.body.classList.toggle('dark',p==='dark');document.body.classList.toggle('light',p==='light');}
function setTheme(v){localStorage.setItem('sv-theme',v);applyTheme();load();}
function load(){
  var p=document.getElementById('p').value, t=Date.now();
  var y=document.getElementById('y').value||'';
  var a=document.getElementById('avg').value||'7';
  var hm=document.getElementById('hm').value||'all';
  var extra=(p==='month'?'&year='+y:'')+(p==='profile'?'&avg='+a:'')+(p==='heatmap'?'&ym='+hm:'')+(isDark()?'&dark=1':'');
  document.getElementById('chart').src='/chart.svg?period='+p+extra+'&ts='+t;
  fetch('/api/status?period='+p+'&year='+y+'&t='+t).then(r=>r.json()).then(s=>{
    var c=s.cards||{};
    document.getElementById('c-tag').textContent=(c.tag!=null?fmtDe(c.tag):'–');
    document.getElementById('c-woche').textContent=(c.woche!=null?fmtDe(c.woche):'–');
    document.getElementById('c-monat').textContent=(c.monat!=null?fmtDe(c.monat):'–');
    document.getElementById('c-jahr').textContent=(c.jahr!=null?fmtDe(c.jahr):'–');
    function eu(id,v){document.getElementById(id).textContent=(v!=null)?('≈ '+v.toLocaleString('de-DE',{minimumFractionDigits:2,maximumFractionDigits:2})+' €'):'';}
    eu('c-tag-eu',c.eur_tag); eu('c-woche-eu',c.eur_woche); eu('c-monat-eu',c.eur_monat); eu('c-jahr-eu',c.eur_jahr);
    function evsub(id,ev,haus){var el=document.getElementById(id);if(ev&&ev>0){el.style.display='block';el.textContent='E-Auto '+fmtDe(ev)+' · Haus '+fmtDe(haus)+' kWh';}else{el.style.display='none';}}
    evsub('c-tag-ev',c.ev_tag,c.haus_tag); evsub('c-woche-ev',c.ev_woche,c.haus_woche); evsub('c-monat-ev',c.ev_monat,c.haus_monat); evsub('c-jahr-ev',c.ev_jahr,c.haus_jahr);
    if(c.prognose!=null){
      document.getElementById('c-prog').style.display='block';
      document.getElementById('c-prognose').textContent=fmtDe(c.prognose);
      document.getElementById('c-prog-l').textContent='Prognose '+new Date().getFullYear()+' (kWh)';
      eu('c-prog-eu',c.eur_prognose);
    } else { document.getElementById('c-prog').style.display='none'; }
    var st='Datenstand: '+(s.last_ok?('Zeitstempel '+s.last_ok):'noch kein Messpunkt')+
           (s.source?(' &middot; Quelle '+s.source):'');
    if(p==='power'&&s.power){
      var pw=s.power;
      st+='<br>Spitzenleistung '+(pwpeak(pw))+ ' · Grundlast (7 T, nachts) '+(pw.grundlast!=null?fmtDe2(pw.grundlast)+' kW':'–')+
          (pw.grundlast_when?(' am '+pw.grundlast_when):'')+
          ' · <span style="color:#888">Standby-Wächter: '+(window.NIGHTL>0?('Grenze '+window.NIGHTL+' W ('+window.NS+'–'+window.NE+' h)'):'aus (Poolpumpe/Frostschutz = Normalbetrieb)')+'</span>';
    }
    if(s.last_error) st+=' &middot; <span class=err>letzter Fehler: '+s.last_error+'</span>';
    document.getElementById('status').innerHTML=st;
    if(p==='weather'){
      fetch('/api/weather').then(r=>r.json()).then(w=>{
        var t='Wetter: '+(w.configured?(w.days+' Tage geladen'+(w.fetched_at?(' · zuletzt '+new Date(w.fetched_at*1000).toLocaleString('de-DE')):' · erste Lieferung in Kürze')):'deaktiviert – WX_LAT/WX_LON in der App-Konfiguration setzen');
        document.getElementById('status').innerHTML+='<br>'+t;
      });
    }
  });
}
function initHm(){
  fetch('/api/heatmapmonths').then(r=>r.json()).then(ms=>{
    var sel=document.getElementById('hm'), cur=sel.value||'all';
    sel.innerHTML='<option value="all">Ganzes Jahr</option>'+ms.map(m=>'<option value="'+m+'">'+m.slice(5,7)+'.'+m.slice(0,4)+'</option>').join('');
    if(cur) sel.value=cur;
  });
}
function initYears(){
  fetch('/api/years').then(r=>r.json()).then(ys=>{
    var sel=document.getElementById('y');
    sel.innerHTML=ys.slice().reverse().map(y=>'<option>'+y+'</option>').join('');
    if(ys.length) sel.value=ys[ys.length-1];
  });
}
initYears(); initHm(); applyTheme(); loadEv(); loadEvStats();
function toggleEv(){
  var open=localStorage.getItem('ev-collapsed')==='1';
  localStorage.setItem('ev-collapsed',open?'0':'1');
  applyEvCollapse();
}
function applyEvCollapse(){
  var c=localStorage.getItem('ev-collapsed')==='1';
  document.getElementById('evbody').style.display=c?'none':'block';
  document.getElementById('evarrow').textContent=c?'▸':'▾';
}
document.getElementById('evhead').addEventListener('click',toggleEv);
function loadEv(){
  var all=document.getElementById('evshowall')&&document.getElementById('evshowall').checked;
  fetch('/api/ev'+(all?'?all=1':'')).then(r=>r.json()).then(rows=>{
    var p=document.getElementById('evpanel');
    var offen=rows.filter(function(e){return e.status==='auto';}).length;
    if(!rows.length&&!all){p.style.display='none';return;}
    p.style.display='block';
    document.getElementById('evtitle').textContent = offen>0?('E-Auto-Ladevorgänge: '+offen+' zu bewerten'):'E-Auto-Ladevorgänge';
    if(offen>0)localStorage.setItem('ev-collapsed','0');
    applyEvCollapse();
    if(!rows.length){document.getElementById('evtab').innerHTML='<tr><td>Keine offenen Ladevorgaenge – alles bewertet.</td></tr>';return;}
    var evs=rows.filter(function(e){return e.kind==='ev';});
    var pc={}; evs.forEach(function(e){if(e.phase&&e.phase!=='?')pc[e.phase]=(pc[e.phase]||0)+1;});
    var wbx=Object.keys(pc).sort(function(a,b){return pc[b]-pc[a];})[0]||'?';
    var pump=getMetaPump();
    document.getElementById('evlegend').textContent='Wallbox-Kabel ≈ '+wbx+' · Pumpe ≈ '+pump;
    document.getElementById('evtab').innerHTML='<tr><th>Start</th><th>Ende</th><th>kWh</th><th>Ø kW</th><th>Phase(n)</th><th>Art</th><th>Status</th><th></th></tr>'+
      rows.map(function(e){
        var st=e.status==='confirmed'?'<span class="ok">bestätigt</span>':(e.status==='rejected'?'verworfen':'<span class="bad">offen</span>');
        var kind=e.kind==='ev'?'E-Auto':(e.kind==='heater'?'Heizung':(e.kind==='night'?'Nachtlast':'?'));
        var btn=e.status==='auto'?'<button data-id="'+e.id+'" data-act="confirm">✓</button> <button data-id="'+e.id+'" data-act="reject">✗</button>':'<button data-id="'+e.id+'" data-act="reset" title="Bewertung aufheben">↺</button>';
        return '<tr><td>'+e.start+'</td><td>'+e.end+'</td><td>'+fmtDe2(e.kwh)+'</td><td>'+fmtDe2(e.kw)+'</td><td>'+(e.phases>=2?e.phases+'ph':e.phase)+'</td><td>'+kind+'</td><td>'+st+'</td><td>'+btn+'</td></tr>';
      }).join('');
  });
}
function loadEvStats(){
  fetch('/api/evstats').then(r=>r.json()).then(rows=>{
    var names={ev:'E-Auto',heater:'Heizung',night:'Nachtlast',unknown:'?'};
    var byKind={};
    rows.forEach(function(r){byKind[r.kind]=byKind[r.kind]||{};byKind[r.kind][r.status]=r.n;});
    var parts=Object.keys(names).filter(function(k){return byKind[k];}).map(function(k){
      var b=byKind[k];
      return names[k]+' ✓'+(b.confirmed||0)+' ✗'+(b.rejected||0)+(b.auto?(' offen:'+b.auto):'');
    });
    document.getElementById('evstats').textContent = parts.length?('Bewertungen (30 T): '+parts.join(' · ')):'';
  });
}
function getMetaPump(){
  fetch('/api/pumpphase').then(r=>r.json()).then(d=>{document.getElementById('evlegend').dataset.pump=d.pump;});
  return document.getElementById('evlegend').dataset.pump||'?';
}
function evAct(id,action){
  fetch('/ev',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:id,action:action})})
   .then(function(){loadEv();loadEvStats();load();});
}
document.getElementById('evtab').addEventListener('click',function(ev){
  var t=ev.target;
  if(t.dataset&&t.dataset.act){evAct(parseInt(t.dataset.id,10),t.dataset.act);}
});
document.querySelector('.evbulk').addEventListener('click',function(ev){
  var t=ev.target;
  if(t.dataset&&t.dataset.act){evBulk(t.dataset.act);}
});
function evBulk(action){
  if(action==='reset_all'&&!confirm('Alle Sessions und Status zurücksetzen? Die Liste wird neu aufgebaut (alles "offen").'))return;
  fetch('/ev',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({all:true,action:action})})
   .then(function(){loadEv();loadEvStats();load();});
}
document.getElementById('theme').value=themePref();
load(); loadQuality();
var mmdark=window.matchMedia&&window.matchMedia('(prefers-color-scheme: dark)');
if(mmdark&&mmdark.addEventListener){mmdark.addEventListener('change',function(){if(themePref()==='auto')load();});}
setInterval(()=>{load(); initYears(); initHm(); loadQuality(); loadEv(); loadEvStats();},60000);
</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # leise
        pass

    def _send(self, code, ctype, body):
        if isinstance(body, str):
            body = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        u = urlparse(self.path)
        if u.path == "/ev":
            try:
                ln = int(self.headers.get("Content-Length", 0))
                data = json.loads(self.rfile.read(ln) or b"{}")
                sid, act = int(data.get("id", 0)), data.get("action", "")
                if act == "reset" and sid:
                    con = db()
                    con.execute("UPDATE ev_sessions SET status='auto', judged_at=NULL WHERE id=?", (sid,))
                    con.commit()
                    con.close()
                    self._send(200, "application/json", '{"ok":true}')
                    return
                if act == "reset_all":
                    con = db()
                    con.execute("DELETE FROM ev_sessions")
                    con.commit()
                    con.close()
                    set_meta("ev_detect_at", "0")
                    self._send(200, "application/json", '{"ok":true}')
                    return
                st = {"confirm": "confirmed", "reject": "rejected",
                      "confirm_all": "confirmed", "reject_all": "rejected"}.get(act)
                if not st:
                    self._send(400, "application/json", '{"error":"bad action"}')
                    return
                con = db()
                if data.get("all"):
                    con.execute("UPDATE ev_sessions SET status=?, judged_at=? WHERE status='auto' AND kind NOT IN ('heater','night')", (st, time.time()))
                else:
                    con.execute("UPDATE ev_sessions SET status=?, judged_at=? WHERE id=?", (st, time.time(), sid))
                con.commit()
                con.close()
                self._send(200, "application/json", '{"ok":true}')
            except Exception as e:
                self._send(500, "application/json", json.dumps({"error": type(e).__name__}))
        else:
            self._send(404, "application/json", '{"error":"unknown"}')

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        try:
            if u.path == "/":
                self._send(200, "text/html; charset=utf-8", PAGE.replace("__VERSION__", APP_VERSION))
            elif u.path == "/healthz":
                self._send(200, "text/plain", "ok")
            elif u.path == "/chart.svg":
                p = q.get("period", ["day"])[0]
                yr = q.get("year", [None])[0]
                dark = q.get("dark", ["0"])[0] == "1"
                if p == "profile":
                    nd = int(q.get("avg", ["7"])[0] or 7)
                    cur, yv, avg, n = day_profile(nd)
                    self._send(200, "image/svg+xml; charset=utf-8", svg_day_profile(cur, yv, avg, n, nd, dark))
                    return
                if p == "power":
                    labels, vals = power_series_24h()
                    self._send(200, "image/svg+xml; charset=utf-8", svg_power(labels, vals, power_stats(), dark))
                    return
                if p == "heatmap":
                    ym = q.get("ym", ["all"])[0]
                    grid, counts = heatmap_series(ym)
                    lbl = "Ganzes Jahr" if ym == "all" else (ym[5:7] + "." + ym[:4])
                    self._send(200, "image/svg+xml; charset=utf-8", svg_heatmap(grid, counts, dark, lbl))
                    return
                if p == "tempcorr":
                    self._send(200, "image/svg+xml; charset=utf-8", svg_tempcorr(tempcorr_series(), dark))
                    return
                if p == "weather":
                    ws = weather_series()
                    evm = ev_day_map()
                    self._send(200, "image/svg+xml; charset=utf-8",
                               svg_weather(ws, dark, [round(evm.get(d, 0.0), 2) for d, _, _, _ in ws]))
                    return
                labels, values, cards = period_series(p, yr)
                self._send(200, "image/svg+xml; charset=utf-8",
                           svg_chart(p, labels, values, yr,
                                     cards.get("prev_values") if p == "month" else None,
                                     cards.get("prev_year") if p == "month" else None,
                                     dark, cards.get("ev_series")))
            elif u.path == "/api/day":
                import urllib.parse as up
                from datetime import timedelta
                qs = up.parse_qs(u.query or {})
                ymd = (qs.get("ymd") or [""])[0]
                try:
                    d0 = datetime.strptime(ymd, "%Y-%m-%d")
                except ValueError:
                    self._send(400, "application/json", '{"error":"ymd=YYYY-MM-DD noetig"}')
                    return
                a, b = d0.timestamp(), (d0 + timedelta(days=1)).timestamp()
                con = db()
                rows = con.execute(
                    "SELECT ts, p, i1, i2, i3 FROM quality WHERE ts >= ? AND ts < ? AND p IS NOT NULL ORDER BY ts",
                    (a, b)).fetchall()
                sess = con.execute(
                    "SELECT ts_start, ts_end, kwh, avg_kw, kind, status FROM ev_sessions WHERE ts_end >= ? AND ts_start < ?",
                    (a, b)).fetchall()
                con.close()
                # 10-Minuten-Mittel: P kW + Phasenstroeme
                out = []
                for ts, p, i1, i2, i3 in rows:
                    key = int(ts // 600)
                    if not out or out[-1][0] != key:
                        out.append([key, [], [], [], []])
                    out[-1][1].append(p); out[-1][2].append(i1); out[-1][3].append(i2); out[-1][4].append(i3)
                series = [[datetime.fromtimestamp(k * 600).strftime("%H:%M"),
                           round(sum(v1) / len(v1) / 1000, 2),
                           round(max(x for x in v2 if x is not None), 1) if any(v2) else None,
                           round(max(x for x in v3 if x is not None), 1) if any(v3) else None,
                           round(max(x for x in v4 if x is not None), 1) if any(v4) else None]
                          for k, v1, v2, v3, v4 in out]
                self._send(200, "application/json", json.dumps({
                    "ymd": ymd, "minuten": len(rows),
                    "sessions": [[datetime.fromtimestamp(s).strftime("%H:%M"),
                                  datetime.fromtimestamp(e).strftime("%H:%M"), k, kw, kd, st]
                                 for s, e, k, kw, kd, st in sess],
                    "p_kw_i1_i2_i3": series}))
            elif u.path == "/api/evstats":
                con = db()
                rows = con.execute(
                    "SELECT kind, status, COUNT(*) FROM ev_sessions WHERE ts_end >= ? GROUP BY kind, status",
                    (time.time() - 30 * 86400,)).fetchall()
                con.close()
                self._send(200, "application/json", json.dumps(
                    [{"kind": k, "status": s, "n": n} for k, s, n in rows]))
            elif u.path == "/api/pumpphase":
                raw = get_meta("pump_phase", "")
                self._send(200, "application/json", json.dumps({"pump": raw.split(":")[0] if raw else "?"}))
            elif u.path == "/api/ev":
                con = db()
                show_all = "all=1" in (u.query or "")
                q = ("SELECT id, ts_start, ts_end, kwh, avg_kw, phases, status, kind, phase_idx FROM ev_sessions "
                     "WHERE ts_end >= ? AND NOT (status='rejected' AND kind IN ('heater','night'))")
                args = [time.time() - 14 * 86400]
                if not show_all:
                    q += " AND NOT (status IN ('confirmed','rejected') AND (judged_at IS NULL OR judged_at < ?))"
                    args.append(time.time() - 300)
                rows = con.execute(q + " ORDER BY ts_start DESC", args).fetchall()
                con.close()
                self._send(200, "application/json", json.dumps([
                    {"id": r[0],
                     "start": datetime.fromtimestamp(r[1]).strftime("%d.%m. %H:%M"),
                     "end": datetime.fromtimestamp(r[2]).strftime("%H:%M"),
                     "kwh": r[3], "kw": r[4], "phases": r[5], "status": r[6], "kind": r[7],
                     "phase": (f"L{r[8]}" if r[8] else "?")} for r in rows]))
            elif u.path == "/api/heatmapmonths":
                self._send(200, "application/json", json.dumps(heatmap_months()))
            elif u.path == "/api/years":
                self._send(200, "application/json", json.dumps(available_years()))
            elif u.path == "/api/quality":
                self._send(200, "application/json", json.dumps(quality_snapshot()))
            elif u.path == "/api/envlimits":
                self._send(200, "application/json", json.dumps(
                    {"u_min": LIMIT_U_MIN, "u_max": LIMIT_U_MAX,
                     "f_min": LIMIT_F_MIN, "f_max": LIMIT_F_MAX,
                     "night_limit_w": NIGHT_POWER_LIMIT_W,
                     "night_start": NIGHT_START_HOUR, "night_end": NIGHT_END_HOUR,
                     "eur_per_kwh": EUR_PER_KWH}))
            elif u.path == "/api/weather":
                con = db()
                n = con.execute("SELECT COUNT(*) FROM weather").fetchone()[0]
                con.close()
                self._send(200, "application/json", json.dumps(
                    {"configured": bool(WX_LAT and WX_LON), "days": n,
                     "fetched_at": get_meta("weather_at", "")}))
            elif u.path == "/api/status":
                p = q.get("period", ["day"])[0]
                _, _, cards = period_series(p, q.get("year", [None])[0])
                payload = {
                    "cards": cards,
                    "version": APP_VERSION,
                    "last_ok": get_meta("last_ok"),
                    "source": get_meta("source"),
                    "last_error": get_meta("last_error"),
                }
                if p == "power":
                    payload["power"] = power_stats()
                self._send(200, "application/json", json.dumps(payload))
            elif u.path == "/api/data":
                p = q.get("period", ["day"])[0]
                labels, values, cards = period_series(p, q.get("year", [None])[0])
                self._send(200, "application/json",
                           json.dumps({"period": p, "labels": labels, "values": values, "cards": cards}))
            else:
                self._send(404, "text/plain", "not found")
        except Exception as e:
            self._send(500, "text/plain", f"interner Fehler: {e}")


def main():
    init_db()
    try:
        read_device_extremes()
    except Exception as e:
        print(f"device extremes FEHLER: {e}", flush=True)
    threading.Thread(target=collector_loop, daemon=True).start()
    threading.Thread(target=monthly_backfill_loop, daemon=True).start()
    threading.Thread(target=backup_loop, daemon=True).start()
    threading.Thread(target=weather_loop, daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), Handler)
    print(f"Stromverbrauch-App: Port {LISTEN_PORT}, Modbus {MODBUS_HOST}:{MODBUS_PORT} Unit {MODBUS_UNIT}, Poll {POLL_SECONDS}s, DB {DB_PATH}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
