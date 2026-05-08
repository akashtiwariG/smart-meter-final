#!/usr/bin/env python3
"""
PowerHouse Backend v3  —  Home RPi
===================================
Matches Arduino: bedroom/pzem1/voltage, bedroom/light1/status, etc.
Control topics:   bedroom/light1 (ON/OFF)

WHAT'S FIXED vs original:
  • Connects to UTILITY MQTT broker (separate client) to receive pricing signals
  • Publishes this house's aggregate totals to utility broker every 10 s
  • Adds /api/grid_pricing endpoint (called by loadGridPricing() in the UI)
  • /api/status now returns signal + mdl (used by the home UI status bar)
  • SSE pushes pricing_update events so the UI reacts immediately
  • DR status is persisted to disk so UI never flashes offline on server restart
"""
from flask import Flask, jsonify, send_from_directory, request, Response
from flask_cors import CORS
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
import paho.mqtt.client as mqtt
import os, time, json, threading, queue
from datetime import datetime, timezone

# ─── HOME INFLUX CONFIG ──────────────────────────────────
INFLUXDB_URL    = "http://localhost:8086"
INFLUXDB_TOKEN  = "WS1V7OOOlxrXfswG2ps55dgVrpd1tjV97R5OLuawOT0j714b7lJPOcNYMeFwKVx-LgOrgVBwqBTl4W4We9Lt8w=="
INFLUXDB_ORG    = "Smart_Home"
INFLUXDB_BUCKET = "Sensordata"

# ─── LOCAL (HOME) MQTT ───────────────────────────────────
MQTT_BROKER  = "localhost"
MQTT_PORT    = 1883
MQTT_USER    = ""
MQTT_PASS    = ""

# ─── UTILITY RPi MQTT ────────────────────────────────────
# Set UTILITY_MQTT_BROKER to the IP of your utility Raspberry Pi.
# The utility RPi is the central MQTT broker; this home RPi connects
# to it to receive pricing signals and to publish its total consumption.
UTILITY_MQTT_BROKER = "rpi2.local"   # ← CHANGE to your utility RPi IP
UTILITY_MQTT_PORT   = 1883
UTILITY_MQTT_USER   = "homsc2"
UTILITY_MQTT_PASS   = "rpi24"

# ─── THIS HOUSE ──────────────────────────────────────────
# Unique identifier for this home on the utility grid.
# The utility dashboard will show this ID.
HOUSE_ID = "home1"                       # ← CHANGE to a unique name

# ─── MISC ────────────────────────────────────────────────
DISCOVERY_RANGE      = "-30d"
HOUSE_PUBLISH_EVERY  = 10               # seconds between house-total publishes
# ─────────────────────────────────────────────────────────

ROOM_META = {
    "bedroom" : {"name":"Bedroom",     "icon":"🛏️",  "color":"#4f8cff"},
    "kitchen" : {"name":"Kitchen",     "icon":"🍳",   "color":"#f97316"},
    "living"  : {"name":"Living Room", "icon":"🛋️",  "color":"#8b5cf6"},
    "bathroom": {"name":"Bathroom",    "icon":"🚿",   "color":"#06b6d4"},
    "study"   : {"name":"Study Room",  "icon":"💻",   "color":"#10b981"},
    "garage"  : {"name":"Garage",      "icon":"🔧",   "color":"#f59e0b"},
}
AUTO_COLORS   = ["#4f8cff","#f97316","#8b5cf6","#10b981","#f59e0b","#06b6d4","#ef4444","#14b8a6"]
NISL_KEYWORDS = ["ac","geyser","pump","heater","motor","ev","microwave","boiler"]
# Channels permanently hidden from the UI and API (will never appear in rooms or schedule)
# light1/2/3 = old channel names replaced by load1/2/3
HIDDEN_CHANNELS = {"socket", "light1", "light2", "light3"}
CHAN_ICONS     = {
    "light1":"💡","light2":"💡","light3":"💡","light":"💡",
    "fan":"🌀","ac":"❄️","geyser":"🔥",
    "pump":"💧","tv":"📺","heater":"🔥","motor":"⚙️","ev":"⚡",
}

STATIC_DIR = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__, static_folder=STATIC_DIR)
CORS(app)

# ══ InfluxDB ══════════════════════════════════════════════
_influx_client = None
_query_api     = None
_write_api     = None
_influx_ok     = False

def _connect_influx():
    global _influx_client, _query_api, _influx_ok
    try:
        _influx_client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
        _query_api = _influx_client.query_api()
        _write_api = _influx_client.write_api(write_options=SYNCHRONOUS)
        h = _influx_client.health()
        _influx_ok = (h.status == "pass")
        print(f"{'✓' if _influx_ok else '✗'} InfluxDB {h.status}  {INFLUXDB_URL}")
    except Exception as e:
        _influx_ok = False
        print(f"✗ InfluxDB: {e}")

_connect_influx()

def _check_influx_live():
    global _influx_ok
    if _influx_client is None:
        _influx_ok = False
        return False
    try:
        h = _influx_client.health()
        _influx_ok = (h.status == "pass")
    except Exception:
        _influx_ok = False
    return _influx_ok

def flux(q):
    if not _query_api:
        return []
    try:
        return _query_api.query(q, org=INFLUXDB_ORG)
    except Exception as e:
        print(f"  ⚠ Flux: {e}")
        return []

# ══ SHARED STATE ═════════════════════════════════════════
_mqtt_ok       = False
_relay_states  = {}   # { "bedroom": {"light1":"ON"} }
_live_sensors  = {}   # { "bedroom::pzem1": {voltage,current,power,...,ts} }
_last_seen     = {}   # { "bedroom": timestamp }
_sse_queues    = []

# ── AC controller states tracked from MQTT ──────────────────
_ac_states     = {}
# Pairing: { "bedroom::relay": "ac_living" }
_ac_pairings   = {}

# ── Load scheduling settings saved from UI ──────────────────
_load_settings: dict = {}
LOAD_SETTINGS_FILE  = os.path.join(os.path.dirname(os.path.abspath(__file__)), "load_settings.json")
DELETED_ROOMS_FILE  = os.path.join(os.path.dirname(os.path.abspath(__file__)), "deleted_rooms.json")
CUSTOM_ROOMS_FILE   = os.path.join(os.path.dirname(os.path.abspath(__file__)), "custom_rooms.json")

_deleted_rooms: set  = set()   # device IDs permanently hidden
_custom_rooms:  dict = {}      # { "device_id": {"name":…,"icon":…,"color":…} }

def _load_deleted_rooms():
    global _deleted_rooms
    try:
        if os.path.exists(DELETED_ROOMS_FILE):
            with open(DELETED_ROOMS_FILE) as f:
                _deleted_rooms = set(json.load(f))
            print(f"✓ Deleted rooms loaded: {_deleted_rooms}")
    except Exception as e:
        print(f"⚠ Could not read deleted_rooms: {e}")

def _save_deleted_rooms():
    try:
        with open(DELETED_ROOMS_FILE, "w") as f:
            json.dump(list(_deleted_rooms), f, indent=2)
    except Exception as e:
        print(f"⚠ Could not save deleted_rooms: {e}")

def _load_custom_rooms():
    global _custom_rooms
    try:
        if os.path.exists(CUSTOM_ROOMS_FILE):
            with open(CUSTOM_ROOMS_FILE) as f:
                _custom_rooms = json.load(f)
            print(f"✓ Custom rooms loaded: {list(_custom_rooms.keys())}")
    except Exception as e:
        print(f"⚠ Could not read custom_rooms: {e}")

def _save_custom_rooms():
    try:
        with open(CUSTOM_ROOMS_FILE, "w") as f:
            json.dump(_custom_rooms, f, indent=2)
    except Exception as e:
        print(f"⚠ Could not save custom_rooms: {e}")

def _load_settings_from_disk():
    global _load_settings
    try:
        if os.path.exists(LOAD_SETTINGS_FILE):
            with open(LOAD_SETTINGS_FILE, "r") as f:
                _load_settings = json.load(f)
            print(f"✓ Loaded {len(_load_settings)} load settings from {LOAD_SETTINGS_FILE}")
        else:
            print(f"  No saved load settings yet ({LOAD_SETTINGS_FILE})")
    except Exception as e:
        print(f"⚠ Could not read load settings: {e}")

def _save_settings_to_disk():
    try:
        with open(LOAD_SETTINGS_FILE, "w") as f:
            json.dump(_load_settings, f, indent=2)
    except Exception as e:
        print(f"⚠ Could not save load settings to disk: {e}")

# ── Pricing received from utility ──
_current_pricing = {}

# ── Utility PIL (Power Import Limit) — set by utility operator per house ──
# This is a FIXED constant from the utility company, separate from ToU MDL.
# Per the DR algorithm paper: PIL_available = utility_PIL - NSL_power
_utility_pil_kw: float = 4.5          # default 4.5 kW until utility sets it
UTILITY_PIL_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "utility_pil.json")

def _load_utility_pil():
    global _utility_pil_kw
    try:
        if os.path.exists(UTILITY_PIL_FILE):
            with open(UTILITY_PIL_FILE) as f:
                data = json.load(f)
            _utility_pil_kw = float(data.get("utility_pil_kw", 4.5))
            print(f"✓ Utility PIL loaded: {_utility_pil_kw} kW")
    except Exception as e:
        print(f"⚠ Could not load utility PIL: {e}")

def _save_utility_pil():
    try:
        with open(UTILITY_PIL_FILE, "w") as f:
            json.dump({"utility_pil_kw": _utility_pil_kw}, f)
    except Exception as e:
        print(f"⚠ Could not save utility PIL: {e}")

# ── DR scheduler status (published by dr_schedule.py to dr/status) ──
_dr_status: dict = {}   # last retained dr/status payload

# ── DR status disk cache — survives server restarts ──────────
DR_STATUS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dr_status_cache.json")

def _load_dr_status_from_disk():
    """Load last known DR status from disk so UI doesn't flash offline on restart."""
    try:
        if os.path.exists(DR_STATUS_FILE):
            with open(DR_STATUS_FILE, "r") as f:
                data = json.load(f)
            # Only load if it looks like a valid dr/status payload
            if isinstance(data, dict) and isinstance(data.get("loads"), list):
                _dr_status.update(data)
                print(f"✓ Loaded DR status cache ({len(data.get('loads',[]))} loads)")
            else:
                print(f"⚠ DR status cache invalid (missing/bad loads field) — ignoring")
    except Exception as e:
        print(f"⚠ Could not read DR status cache: {e}")

def _save_dr_status_to_disk():
    """Persist latest DR status to disk."""
    try:
        with open(DR_STATUS_FILE, "w") as f:
            json.dump(dict(_dr_status), f)
    except Exception as e:
        print(f"⚠ Could not save DR status cache: {e}")

# ══ LOCAL MQTT (home broker — subscribes to room sensors) ══
_mc = mqtt.Client(client_id=f"powerhouse_{int(time.time())}")

def _on_conn(c, ud, flags, rc):
    global _mqtt_ok
    _mqtt_ok = (rc == 0)
    if rc == 0:
        c.subscribe("#")
        print(f"✓ Local MQTT {MQTT_BROKER}:{MQTT_PORT}")
    else:
        print(f"✗ Local MQTT rc={rc}")

def _on_disconn(c, ud, rc):
    global _mqtt_ok
    _mqtt_ok = False

def _on_msg(c, ud, msg):
    """Handle messages from the local (home) broker."""
    try:
        raw   = msg.payload.decode("utf-8", errors="ignore").strip()
        parts = msg.topic.split("/")

        # ── Guard: dr/* and utility/* topics are NOT room devices ────
        if msg.topic == "dr/status":
            try:
                parsed = json.loads(raw)
                # Validate before wiping — must have a loads list
                # If parse fails or loads is wrong type, keep old cache intact
                if isinstance(parsed.get("loads"), list):
                    _dr_status.clear()
                    _dr_status.update(parsed)
                    _save_dr_status_to_disk()
                else:
                    # Partial/legacy payload — merge without clearing
                    _dr_status.update(parsed)
            except Exception:
                pass
            return

        if msg.topic == "dr/log":
            return

        if parts[0] in ("dr", "utility", "scheduler", "$SYS"):
            return

        if len(parts) < 2:
            return

        device = parts[0]
        _last_seen[device] = time.time()

        # relay status: bedroom/light1/status
        if len(parts) == 3 and parts[2] == "status":
            ch = parts[1]
            if device not in _relay_states:
                _relay_states[device] = {}
            _relay_states[device][ch] = raw
            _push({"type":"relay","device":device,"channel":ch,"state":raw})

        # pzem sensor: bedroom/pzem1/voltage
        if len(parts) == 3 and parts[1].startswith("pzem"):
            pzem, field = parts[1], parts[2]
            if field in ("voltage","current","power","energy","frequency","pf","online"):
                key = f"{device}::{pzem}"
                if key not in _live_sensors:
                    _live_sensors[key] = {"device":device,"pzem":pzem}
                if field == "online":
                    _live_sensors[key]["online"] = raw in ("YES","1","true","True")
                else:
                    try:
                        _live_sensors[key][field] = float(raw)
                    except Exception:
                        pass
                _live_sensors[key]["ts"] = time.time()
                if field in ("power","current","voltage"):
                    _push({"type":"sensor","device":device,"pzem":pzem,
                           "field":field,"value":_live_sensors[key].get(field,0),
                           "ts":time.time()})

                # ── Auto-seed relay state for matching load ──────────────────
                # pzem1 → load1, pzem2 → load2, pzem3 → load3
                # So the load button appears immediately when pzem data arrives
                # even before the ESP32 has published a load/status message.
                pzem_num = pzem.replace("pzem","")
                if pzem_num.isdigit():
                    load_ch = f"load{pzem_num}"
                    if device not in _relay_states:
                        _relay_states[device] = {}
                    if load_ch not in _relay_states[device]:
                        _relay_states[device][load_ch] = "OFF"   # default until real status arrives

        # total: bedroom/total/power
        if len(parts) == 3 and parts[1] == "total":
            field = parts[2]
            key   = f"{device}::total"
            if key not in _live_sensors:
                _live_sensors[key] = {"device":device,"pzem":"total"}
            try:
                _live_sensors[key][field] = float(raw)
            except Exception:
                pass
            _live_sensors[key]["ts"] = time.time()

        # alert/protection
        if len(parts) == 2 and parts[1] in ("alert","protection"):
            if "TRIPPED" in raw:
                _push({"type":"alert","device":device,"msg":raw})

        # ── AC controller status: ac_living/ac/power etc. ──
        if len(parts) == 3 and parts[1] == "ac":
            field = parts[2]
            if device not in _ac_states:
                _ac_states[device] = {}
            _ac_states[device][field] = raw
            _ac_states[device]["ts"]  = time.time()
            _push({"type":"ac_state","device":device,"field":field,"value":raw})

        # ── AC controller temperature / humidity / room_temp ──
        if len(parts) == 2 and parts[1] in ("temperature","humidity","room_temp","status"):
            if device in _ac_states:
                _ac_states[device][parts[1]] = raw
                _ac_states[device]["ts"] = time.time()
            if parts[1] == "status" and device in _ac_states:
                _ac_states[device]["online"] = (raw.upper() == "ONLINE")

    except Exception as e:
        print(f"  ⚠ _on_msg: {e}")

def _push(data):
    dead = []
    for q in _sse_queues:
        try:
            q.put_nowait(data)
        except Exception:
            dead.append(q)
    for q in dead:
        try:
            _sse_queues.remove(q)
        except Exception:
            pass

def _mqtt_loop():
    if MQTT_USER:
        _mc.username_pw_set(MQTT_USER, MQTT_PASS)
    _mc.on_connect    = _on_conn
    _mc.on_disconnect = _on_disconn
    _mc.on_message    = _on_msg
    _mc.reconnect_delay_set(1, 30)
    try:
        _mc.connect(MQTT_BROKER, MQTT_PORT, 60)
        _mc.loop_forever(retry_first_connection=True)
    except Exception as e:
        print(f"  ⚠ Local MQTT: {e}")

threading.Thread(target=_mqtt_loop, daemon=True).start()

# ══ UTILITY MQTT (connects to utility RPi broker) ══════════
_util_mqtt_ok = False
_util_mc = mqtt.Client(client_id=f"home_util_{HOUSE_ID}_{int(time.time())}")

def _on_util_conn(c, ud, flags, rc):
    global _util_mqtt_ok
    _util_mqtt_ok = (rc == 0)
    if rc == 0:
        c.subscribe("utility/pricing/current",      qos=1)
        c.subscribe(f"utility/{HOUSE_ID}/pil",      qos=1)  # PIL set by utility operator
        print(f"✓ Utility MQTT {UTILITY_MQTT_BROKER}:{UTILITY_MQTT_PORT}")
    else:
        print(f"✗ Utility MQTT rc={rc} (will retry)")

def _on_util_disconn(c, ud, rc):
    global _util_mqtt_ok
    _util_mqtt_ok = False
    if rc != 0:
        print(f"⚠ Utility MQTT disconnected rc={rc}")

def _on_util_msg(c, ud, msg):
    """Handle messages from the utility broker (pricing + PIL signals)."""
    global _current_pricing, _utility_pil_kw
    try:
        topic = msg.topic
        raw   = msg.payload.decode("utf-8", errors="ignore").strip()

        if topic == "utility/pricing/current":
            d = json.loads(raw)
            _current_pricing = d
            print(f"  ⚡ Pricing update: {d.get('signal','?')} @ ₹{d.get('price_rs','?')}/kWh")
            _push({"type": "pricing_update", **d})
            # Bridge to local broker so dr_schedule.py receives it
            _mc.publish("utility/pricing/current", raw, qos=1, retain=True)
            print(f"  ↪ Bridged pricing to local broker (dr_schedule.py notified)")

        elif topic == f"utility/{HOUSE_ID}/pil":
            # Utility operator set our PIL via MQTT — save it and notify DR scheduler
            pil_kw = float(raw)
            if pil_kw > 0:
                _utility_pil_kw = pil_kw
                _save_utility_pil()
                print(f"  ⚡ Utility PIL received via MQTT: {pil_kw} kW — saved")
                # Notify DR scheduler immediately
                _mc.publish("dr/settings_updated", "utility_pil", qos=1)
                _push({"type": "pil_update", "utility_pil_kw": pil_kw})

    except Exception as e:
        print(f"  ⚠ _on_util_msg: {e}")

def _util_mqtt_loop():
    if UTILITY_MQTT_USER:
        _util_mc.username_pw_set(UTILITY_MQTT_USER, UTILITY_MQTT_PASS)
    _util_mc.on_connect    = _on_util_conn
    _util_mc.on_disconnect = _on_util_disconn
    _util_mc.on_message    = _on_util_msg
    _util_mc.reconnect_delay_set(5, 120)
    try:
        _util_mc.connect(UTILITY_MQTT_BROKER, UTILITY_MQTT_PORT, 60)
        _util_mc.loop_forever(retry_first_connection=True)
    except Exception as e:
        print(f"  ⚠ Utility MQTT: {e}")

threading.Thread(target=_util_mqtt_loop, daemon=True).start()

# ══ HOUSE TOTAL PUBLISHER ══════════════════════════════════
def _publish_house_totals():
    """Background thread: publish aggregated house power to utility broker."""
    while True:
        time.sleep(HOUSE_PUBLISH_EVERY)
        if not _util_mqtt_ok:
            continue
        try:
            total_w   = 0.0
            total_a   = 0.0
            total_kwh = 0.0
            voltages  = []
            pfs       = []

            for key, sens in _live_sensors.items():
                pzem = sens.get("pzem", "")
                if pzem == "total":
                    total_w   = max(total_w,   sens.get("power",   0.0))
                    total_a   = max(total_a,   sens.get("current", 0.0))
                    total_kwh = max(total_kwh, sens.get("energy",  0.0))
                    continue
                if pzem.startswith("pzem"):
                    total_w   += sens.get("power",   0.0)
                    total_a   += sens.get("current", 0.0)
                    total_kwh += sens.get("energy",  0.0)
                    v = sens.get("voltage", 0.0)
                    p = sens.get("pf",      0.0)
                    if v > 0: voltages.append(v)
                    if p > 0: pfs.append(p)

            avg_v  = sum(voltages) / len(voltages) if voltages else 0.0
            avg_pf = sum(pfs)      / len(pfs)      if pfs      else 0.0
            freq   = next((s.get("frequency", 0) for s in _live_sensors.values()
                           if s.get("frequency", 0) > 0), 0.0)

            pub = _util_mc.publish
            pub(f"{HOUSE_ID}/total/power",    f"{total_w:.2f}",   qos=0)
            pub(f"{HOUSE_ID}/total/current",  f"{total_a:.3f}",   qos=0)
            pub(f"{HOUSE_ID}/total/energy",   f"{total_kwh:.3f}", qos=0)
            if avg_v  > 0: pub(f"{HOUSE_ID}/pzem1/voltage",   f"{avg_v:.1f}",  qos=0)
            if avg_pf > 0: pub(f"{HOUSE_ID}/pzem1/pf",        f"{avg_pf:.3f}", qos=0)
            if freq   > 0: pub(f"{HOUSE_ID}/pzem1/frequency", f"{freq:.1f}",   qos=0)

            for dev, channels in _relay_states.items():
                for ch, state in channels.items():
                    pub(f"{HOUSE_ID}/{ch}/status", state, qos=0)

        except Exception as e:
            print(f"  ⚠ _publish_house_totals: {e}")

threading.Thread(target=_publish_house_totals, daemon=True).start()

# ══ Discovery ═════════════════════════════════════════════
_color_i = 0

def _meta(dev):
    global _color_i
    if dev in _custom_rooms:          # UI-added rooms take priority
        return _custom_rooms[dev].copy()
    if dev in ROOM_META:
        return ROOM_META[dev].copy()
    c = AUTO_COLORS[_color_i % len(AUTO_COLORS)]
    _color_i += 1
    return {"name": dev.replace("_"," ").title(), "icon":"🏠", "color": c}

def _icon(ch):
    lo = ch.lower()
    for k, v in CHAN_ICONS.items():
        if k in lo:
            return v
    return "🔌"

def _nisl(ch):
    return any(k in ch.lower() for k in NISL_KEYWORDS)

def _discover_devices():
    devices = set()
    q1 = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: {DISCOVERY_RANGE})
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> keep(columns: ["device"])
  |> distinct(column: "device")
  |> limit(n: 100)
"""
    for t in flux(q1):
        for r in t.records:
            v = r.get_value()
            if v and str(v).strip():
                devices.add(str(v).strip())

    if not devices:
        q2 = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: {DISCOVERY_RANGE})
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> last()
  |> limit(n: 200)
"""
        for t in flux(q2):
            for r in t.records:
                d = r.values.get("device")
                if d:
                    devices.add(str(d).strip())

    for k in _live_sensors:
        devices.add(k.split("::")[0])
    for d in _relay_states:
        devices.add(d)
    result = sorted(d for d in devices if d and d not in _deleted_rooms)
    print(f"  → Devices: {result}")
    return result

def _discover_pzems(device):
    pzems = set()
    q = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: {DISCOVERY_RANGE})
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> filter(fn: (r) => r["device"] == "{device}")
  |> keep(columns: ["pzem"])
  |> distinct(column: "pzem")
  |> limit(n: 20)
"""
    for t in flux(q):
        for r in t.records:
            v = r.get_value()
            if v and str(v).strip():
                pzems.add(str(v).strip())
    if not pzems:
        q2 = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: {DISCOVERY_RANGE})
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> filter(fn: (r) => r["device"] == "{device}")
  |> last()
  |> limit(n: 50)
"""
        for t in flux(q2):
            for r in t.records:
                p = r.values.get("pzem")
                if p:
                    pzems.add(str(p).strip())
    for k in _live_sensors:
        parts = k.split("::")
        if parts[0] == device and len(parts) == 2 and parts[1].startswith("pzem"):
            pzems.add(parts[1])
    pzems.discard("total")
    return sorted(pzems) if pzems else ["pzem1"]

def _discover_channels(device):
    channels = set()
    q = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: {DISCOVERY_RANGE})
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> filter(fn: (r) => r["device"] == "{device}")
  |> keep(columns: ["channel"])
  |> distinct(column: "channel")
  |> limit(n: 20)
"""
    for t in flux(q):
        for r in t.records:
            v = r.get_value()
            if v and str(v).strip():
                channels.add(str(v).strip())
    if not channels:
        q2 = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: {DISCOVERY_RANGE})
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> filter(fn: (r) => r["device"] == "{device}")
  |> filter(fn: (r) => exists r["channel"])
  |> last()
  |> limit(n: 50)
"""
        for t in flux(q2):
            for r in t.records:
                ch = r.values.get("channel")
                if ch:
                    channels.add(str(ch).strip())

    # Always add channels seen in live MQTT relay states
    for ch in _relay_states.get(device, {}):
        channels.add(ch)

    # ── AUTO-DETECT: if still no channels, infer load1/2/3 from PZEM count ──
    # This handles fresh devices that haven't sent relay status messages yet.
    # Number of PZEMs = number of physical push buttons = number of loads.
    if not channels:
        pzems = _discover_pzems(device)
        for i, _ in enumerate(pzems, start=1):
            channels.add(f"load{i}")

    # ── Also sync: if we know pzem count, ensure matching loads exist ──
    # e.g. device has pzem1+pzem2+pzem3 → ensure load1+load2+load3 are present
    # This fills in any gaps (e.g. load2/status never published but pzem2 exists)
    pzems = _discover_pzems(device)
    load_channels = {ch for ch in channels if ch.startswith("load")}
    for i, _ in enumerate(pzems, start=1):
        load_channels.add(f"load{i}")
    # Replace any old 'lightN' that slipped through with 'loadN'
    final = set()
    for ch in channels:
        if ch.startswith("light") and ch[5:].isdigit():
            final.add("load" + ch[5:])   # light1 → load1
        else:
            final.add(ch)
    final.update(load_channels)

    return sorted(final)

# ══ Routes ════════════════════════════════════════════════
@app.route("/")
def index():
    return send_from_directory(STATIC_DIR, "PowerHouse.html")

@app.route("/api/debug")
def api_debug():
    q = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -2h)
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> last()
  |> limit(n: 60)
"""
    rows = []
    for tbl in flux(q):
        for rec in tbl.records:
            rows.append({
                "field": rec.get_field(), "value": rec.get_value(),
                "time": str(rec.get_time()),
                "tags": {k:v for k,v in rec.values.items()
                         if not k.startswith("_") and k not in ("result","table")},
            })
    online_status = {dev: (time.time()-ts)<30 for dev,ts in _last_seen.items()}
    return jsonify({
        "influx_ok":_influx_ok,"mqtt_ok":_mqtt_ok,
        "util_mqtt_ok": _util_mqtt_ok,
        "house_id": HOUSE_ID,
        "utility_broker": UTILITY_MQTT_BROKER,
        "bucket":INFLUXDB_BUCKET,"org":INFLUXDB_ORG,
        "relay_states":_relay_states,"live_sensors":_live_sensors,
        "online_status":online_status,"row_count":len(rows),"rows":rows[:30],
        "current_pricing": _current_pricing,
    })

@app.route("/api/status")
def api_status():
    influx_live   = _check_influx_live()
    online_status = {dev:(time.time()-ts)<30 for dev,ts in _last_seen.items()}
    resp = {
        "mqtt":    _mqtt_ok,
        "influx":  influx_live,
        "devices_online": online_status,
        "ts":      datetime.now(timezone.utc).isoformat(),
    }
    if _current_pricing:
        resp["signal"] = _current_pricing.get("signal", "YELLOW")
        resp["mdl"]    = float(_current_pricing.get("mdl_kw", 4.0))
    return jsonify(resp)

@app.route("/api/rooms")
def api_rooms():
    devices = _discover_devices()
    rooms   = {}
    for dev in devices:
        meta     = _meta(dev)
        pzems    = _discover_pzems(dev)
        channels = _discover_channels(dev)
        online   = (time.time() - _last_seen.get(dev, 0)) < 60
        loads    = []
        for ch in channels:
            if ch in HIDDEN_CHANNELS:
                continue
            state   = _relay_states.get(dev, {}).get(ch, "OFF")
            skey    = f"{dev}::{ch}"
            saved   = _load_settings.get(skey, {})
            default_type = "nisl" if _nisl(ch) else "isl"

            # ── Auto-infer PZEM from channel name ────────────────────────────
            # If device has 1:1 PZEMs per load (pzem2 exists for load2) use it
            # directly. If fewer PZEMs than loads (e.g. 2 loads, 1 PZEM) fall
            # back to pzem1 and let the UI split the shared reading.
            ch_num       = ch[4:] if ch.startswith("load") and ch[4:].isdigit() else ""
            ideal_pzem   = f"pzem{ch_num}" if ch_num else ""
            # Use ideal mapping only if that pzem was actually discovered
            if ideal_pzem and ideal_pzem in pzems:
                auto_pzem = ideal_pzem
                shared    = False          # each load has its own PZEM
            else:
                auto_pzem = pzems[0] if pzems else "pzem1"
                shared    = True           # multiple loads share one PZEM

            # ── Pull live watt ────────────────────────────────────────────────
            live_key  = f"{dev}::{auto_pzem}"
            live_sens = _live_sensors.get(live_key, {})
            raw_w     = live_sens.get("power", 0)
            # When shared, split equally among ON loads (best estimate)
            if shared:
                on_count = sum(1 for ld in loads if ld.get("state") == "ON"
                               and ld.get("type") != "nins") or 1
                live_w = round(raw_w / on_count, 1) if raw_w else 0
            else:
                live_w = round(raw_w, 1)

            # Use saved watt always — never auto_watt=0 when OFF.
            # If watt=0 is returned while load is OFF, the DR scheduler sees
            # a "settings change" (old.watt != 0) and resets run_intervals_done,
            # making a completed load appear unfinished and turning it back ON.
            auto_watt = round(live_w) if (state == "ON" and live_w > 5) else None

            entry = {
                "id":    ch,
                "name":  saved.get("name") or ch.replace("_"," ").replace("-"," ").title(),
                "icon":  saved.get("icon") or _icon(ch),
                "state": state,
                "type":  saved.get("type") or default_type,
                "watt":  saved.get("watt") or auto_watt or 60,
                "lit":   saved.get("lit",  "00:00"),
                "ldt":   saved.get("ldt",  "23:55"),
                "lct":   saved.get("lct",  60),
                "pzem":  saved.get("pzem") or auto_pzem,
                "shared_pzem": shared,     # tells UI whether to divide or not
                "live_w": live_w,
            }
            if entry["type"] == "insl":
                entry["setTemp"]      = saved.get("setTemp",      24.0)
                entry["tolerance"]    = saved.get("tolerance",     1.0)
                entry["acType"]       = saved.get("acType",   "cooling")
                entry["acController"] = saved.get("acController",    "")
            loads.append(entry)
        rooms[dev] = {
            "id":     dev,
            "name":   meta["name"],
            "icon":   meta["icon"],
            "color":  meta["color"],
            "pzems":  pzems,
            "loads":  loads,
            "online": online,
        }
    return jsonify(rooms)

# ── DELETE a room permanently ─────────────────────────────────────────────────
@app.route("/api/rooms/<dev>", methods=["DELETE"])
def api_room_delete(dev):
    _deleted_rooms.add(dev)
    _save_deleted_rooms()
    # Remove from custom rooms too if it was there
    if dev in _custom_rooms:
        del _custom_rooms[dev]
        _save_custom_rooms()
    return jsonify({"ok": True, "deleted": dev})

# ── RESTORE one or all deleted rooms ─────────────────────────────────────────
@app.route("/api/rooms/<dev>/restore", methods=["POST"])
def api_room_restore(dev):
    if dev == "__all__":
        _deleted_rooms.clear()
    else:
        _deleted_rooms.discard(dev)
    _save_deleted_rooms()
    return jsonify({"ok": True, "restored": dev})

# ── ADD a new room (pure UI label — will appear once device sends MQTT data) ──
@app.route("/api/rooms", methods=["POST"])
def api_room_add():
    body   = request.get_json(force=True, silent=True) or {}
    dev    = str(body.get("id", "")).strip().lower().replace(" ", "_")
    name   = str(body.get("name", "")).strip()
    icon   = str(body.get("icon", "🏠")).strip()
    color  = str(body.get("color", "#4f8cff")).strip()
    if not dev:
        return jsonify({"ok": False, "error": "id required"}), 400
    if not name:
        name = dev.replace("_", " ").title()
    _custom_rooms[dev] = {"name": name, "icon": icon, "color": color}
    _deleted_rooms.discard(dev)          # un-delete if it was deleted before
    _save_custom_rooms()
    _save_deleted_rooms()
    return jsonify({"ok": True, "id": dev, "name": name})

# ── LIST deleted rooms (for the restore UI) ───────────────────────────────────
@app.route("/api/rooms/deleted", methods=["GET"])
def api_rooms_deleted():
    result = []
    for dev in sorted(_deleted_rooms):
        meta = _custom_rooms.get(dev) or ROOM_META.get(dev) or {}
        result.append({
            "id":    dev,
            "name":  meta.get("name", dev.replace("_"," ").title()),
            "icon":  meta.get("icon", "🏠"),
            "color": meta.get("color", "#4f8cff"),
        })
    return jsonify(result)

@app.route("/api/latest")
def api_latest():
    STALE_SECS = 25   # device considered offline if no data in this window
    now = time.time()

    q = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -{STALE_SECS}s)
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> filter(fn: (r) =>
       r._field == "power" or r._field == "current" or
       r._field == "voltage" or r._field == "pf" or
       r._field == "energy" or r._field == "frequency" or
       r._field == "online")
  |> last()
"""
    merged = {}
    for tbl in flux(q):
        for rec in tbl.records:
            dev   = rec.values.get("device","?")
            pzem  = rec.values.get("pzem","pzem1") or "pzem1"
            if pzem == "total":
                continue
            field = rec.get_field()
            val   = rec.get_value()
            key   = f"{dev}::{pzem}"
            if key not in merged:
                merged[key] = {"device":dev,"pzem":pzem}
            if field == "online":
                merged[key]["online"] = val in (True,1,"YES")
            else:
                try:
                    merged[key][field] = round(float(val),3)
                except Exception:
                    pass

    # Merge in-memory live sensors — but only if device was seen recently
    for key, sens in _live_sensors.items():
        pzem = sens.get("pzem","")
        if pzem == "total":
            continue
        dev = sens.get("device", key.split("::")[0])
        last = _last_seen.get(dev, 0)
        if (now - last) > STALE_SECS:
            continue          # device offline — skip stale in-memory data
        if key not in merged:
            merged[key] = dict(sens)
        else:
            merged[key].update(sens)

    # For any device not seen recently, zero out all sensor readings
    # so the dashboard shows — instead of old values
    online_map = {}
    for dev, ts in _last_seen.items():
        online = (now - ts) < STALE_SECS
        online_map[dev] = online
        if not online:
            # zero out every pzem key belonging to this device
            for key in list(merged.keys()):
                if key.startswith(dev + "::"):
                    merged[key] = {"device": dev, "pzem": merged[key].get("pzem","pzem1"), "online": False}

    return jsonify({"sensors": list(merged.values()), "relays": _relay_states, "online": online_map})

@app.route("/api/history")
def api_history():
    device = request.args.get("device","")
    pzem   = request.args.get("pzem","pzem1")
    field  = request.args.get("field","power")
    hours  = max(1,int(request.args.get("hours",24)))
    points = max(1,int(request.args.get("points",48)))
    window = f"{max(1,int(hours*3600/points))}s"
    div    = 1000.0 if field=="power" else 1.0

    df = f'|> filter(fn: (r) => r["device"] == "{device}")' if device else ""
    pf = f'|> filter(fn: (r) => r["pzem"] == "{pzem}")'    if pzem   else ""

    def period(start, stop):
        q = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: {start}, stop: {stop})
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> filter(fn: (r) => r._field == "{field}")
  {df}
  {pf}
  |> aggregateWindow(every: {window}, fn: mean, createEmpty: true)
  |> fill(value: 0.0)
  |> map(fn: (r) => ({{r with _value: if exists r._value then r._value / {div} else 0.0}}))
"""
        vals = [round(float(r.get_value()),3) if r.get_value() is not None else 0.0
                for t in flux(q) for r in t.records]
        return (vals+[0.0]*points)[:points]

    if points == 24:
        labels = [f"{str(i).zfill(2)}h" for i in range(24)]
    else:
        step   = hours*60/points
        labels = [f"{int(i*step//60):02d}:{int(i*step%60):02d}" for i in range(points)]

    return jsonify({
        "labels":    labels,
        "today":     period(f"-{hours}h","now()"),
        "yesterday": period(f"-{hours+24}h",f"-{hours}h"),
        "field":     field,
        "unit":      "kW" if field=="power" else ("A" if field=="current" else "V"),
    })

@app.route("/api/analytics")
def api_analytics():
    """Aggregated analytics — all live from InfluxDB."""
    q_daily = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -7d)
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> filter(fn: (r) => r._field == "power")
  |> aggregateWindow(every: 1d, fn: mean, createEmpty: true)
  |> fill(value: 0.0)
  |> map(fn: (r) => ({{r with _value: if exists r._value then r._value / 1000.0 else 0.0}}))
"""
    daily_by_device = {}
    for tbl in flux(q_daily):
        dev = None
        for rec in tbl.records:
            if dev is None:
                dev = rec.values.get("device","?")
                if dev not in daily_by_device:
                    daily_by_device[dev] = []
            v = rec.get_value() or 0.0
            daily_by_device[dev].append(round(float(v),3))

    q_hourly = f"""
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -24h)
  |> filter(fn: (r) => r._measurement == "energy_monitor")
  |> filter(fn: (r) => r._field == "power")
  |> aggregateWindow(every: 1h, fn: mean, createEmpty: true)
  |> fill(value: 0.0)
  |> map(fn: (r) => ({{r with _value: if exists r._value then r._value / 1000.0 else 0.0}}))
"""
    hourly = [0.0]*24
    for tbl in flux(q_hourly):
        for i, rec in enumerate(tbl.records):
            if i < 24:
                v = rec.get_value() or 0.0
                hourly[i] = round(hourly[i] + float(v), 3)

    live = {}
    for key, sens in _live_sensors.items():
        dev = sens.get("device","?")
        if dev not in live:
            live[dev] = {"power":0,"energy":0,"current":0}
        live[dev]["power"]   += sens.get("power",0)
        live[dev]["energy"]  += sens.get("energy",0)
        live[dev]["current"] += sens.get("current",0)

    return jsonify({
        "daily_by_device": daily_by_device,
        "hourly_power":    hourly,
        "live_by_device":  live,
        "days":            ["Mon","Tue","Wed","Thu","Fri","Sat","Sun"],
    })

@app.route("/api/grid_pricing")
def api_grid_pricing():
    """
    Returns the latest pricing signal received from the utility RPi.
    """
    p = _current_pricing
    current_slot = {
        "slot":     p.get("slot", 0),
        "start":    p.get("valid_from", ""),
        "end":      p.get("valid_until", ""),
        "signal":   p.get("signal",   "YELLOW"),
        "tier":     p.get("tier",     "normal"),
        "price":    p.get("price_rs", 6.5),
        "mdl_kw":   p.get("mdl_kw",  4.0),
    }
    return jsonify({
        "signal":       p.get("signal",      "YELLOW"),
        "tier":         p.get("tier",        "normal"),
        "price_rs":     p.get("price_rs",    6.5),
        "mdl_kw":       p.get("mdl_kw",      4.0),
        "valid_until":  p.get("valid_until", ""),
        "timestamp":    p.get("timestamp",   ""),
        "last_updated": p.get("timestamp",   ""),
        "source":       p.get("source",      "mqtt"),
        "interval_min": p.get("interval_min", 15),
        "slots":        p.get("slots",       []),
        "current_slot": current_slot,
    })

@app.route("/api/ac_controllers")
def api_ac_controllers():
    out = {}
    for dev, state in _ac_states.items():
        online = (time.time() - state.get("ts", 0)) < 60
        out[dev] = {
            "id":         dev,
            "power":      state.get("power",       "OFF"),
            "temperature":state.get("temperature",  24),
            "mode":       state.get("mode",         "COOL"),
            "fan":        state.get("fan",          "AUTO"),
            "swing":      state.get("swing",        "OFF"),
            "brand":      state.get("brand",        ""),
            "room_temp":  state.get("room_temp",    "—"),
            "humidity":   state.get("humidity",     "—"),
            "online":     online,
        }
    return jsonify(out)

@app.route("/api/load_settings", methods=["GET"])
def api_load_settings_get():
    return jsonify(_load_settings)

@app.route("/api/load_settings", methods=["POST"])
def api_load_settings_post():
    d       = request.get_json(force=True, silent=True) or {}
    device  = str(d.get("device",  "")).strip()
    channel = str(d.get("channel", "")).strip()
    if not device or not channel:
        return jsonify({"ok": False, "error": "device and channel are required"}), 400

    key      = f"{device}::{channel}"
    existing = _load_settings.get(key, {})

    ALLOWED = ("watt","lit","ldt","lct","type","name","icon","pzem",
               "setTemp","tolerance","acType","acController")
    for k in ALLOWED:
        if k in d:
            existing[k] = d[k]

    _load_settings[key] = existing
    _save_settings_to_disk()

    print(f"💾 Load settings [{key}]  "
          f"watt={existing.get('watt')}W  "
          f"s={existing.get('lit')}  f={existing.get('ldt')}  "
          f"r={existing.get('lct')}min  type={existing.get('type')}")

    try:
        _mc.publish("dr/settings_updated", key, qos=1)
    except Exception:
        pass

    return jsonify({"ok": True, "key": key, "saved": existing})

@app.route("/api/ac_pairings", methods=["GET"])
def api_ac_pairings_get():
    return jsonify(_ac_pairings)

@app.route("/api/ac_pairings", methods=["POST"])
def api_ac_pairings_post():
    d = request.get_json(force=True)
    node       = d.get("node",       "").strip()
    channel    = d.get("channel",    "").strip()
    controller = d.get("controller", "").strip()
    if not node or not channel:
        return jsonify({"ok": False, "error": "node+channel required"}), 400
    key = f"{node}::{channel}"
    if controller:
        _ac_pairings[key] = controller
    else:
        _ac_pairings.pop(key, None)
    return jsonify({"ok": True, "key": key, "controller": controller})

@app.route("/api/ac_control", methods=["POST"])
def api_ac_control():
    d          = request.get_json(force=True)
    controller = d.get("controller", "").strip()
    command    = d.get("command",    "").strip()
    value      = d.get("value",      "").strip()
    if not controller or not command:
        return jsonify({"ok": False, "error": "controller+command required"}), 400
    allowed = ("power","temp","mode","fan","swing","send","get")
    if command not in allowed:
        return jsonify({"ok": False, "error": f"command must be one of {allowed}"}), 400
    topic = f"{controller}/cmd/{command}"
    if controller not in _ac_states:
        _ac_states[controller] = {}
    if command == "power":
        _ac_states[controller]["power"] = value
    elif command == "temp":
        _ac_states[controller]["temperature"] = value
    elif command == "mode":
        _ac_states[controller]["mode"] = value.upper()
    elif command == "fan":
        _ac_states[controller]["fan"] = value.upper()
    elif command == "swing":
        _ac_states[controller]["swing"] = value
    _push({"type":"ac_state","device":controller,
           "field":command,"value":value})
    if _mqtt_ok:
        _mc.publish(topic, value, qos=1, retain=False)
        return jsonify({"ok": True, "topic": topic, "value": value})
    return jsonify({"ok": False, "simulated": True, "topic": topic,
                    "error": "MQTT offline"})

@app.route("/api/control", methods=["POST"])
def api_control():
    d       = request.get_json(force=True)
    device  = d.get("device","").strip()
    channel = d.get("channel","").strip()
    command = d.get("command","ON").upper()
    if not device or not channel:
        return jsonify({"ok":False,"error":"device+channel required"}),400
    if command not in ("ON","OFF"):
        return jsonify({"ok":False,"error":"ON/OFF only"}),400

    topic = f"{device}/{channel}"
    if device not in _relay_states:
        _relay_states[device] = {}
    _relay_states[device][channel] = command
    _push({"type":"relay","device":device,"channel":channel,"state":command})

    if _mqtt_ok:
        _mc.publish(topic, command, qos=1, retain=False)
        return jsonify({"ok":True,"topic":topic})
    else:
        return jsonify({"ok":False,"simulated":True,"topic":topic,"error":"MQTT offline"})

@app.route("/api/energy_reset", methods=["POST"])
def api_energy_reset():
    d     = request.get_json(force=True)
    device, pzem = d.get("device",""), d.get("pzem","")
    topic = f"{device}/{pzem}/energy_reset" if pzem else f"{device}/energy_reset"
    if _mqtt_ok:
        _mc.publish(topic,"1",qos=1)
    return jsonify({"ok":_mqtt_ok,"topic":topic})

@app.route("/api/stream")
def api_stream():
    q = queue.Queue(maxsize=500)
    _sse_queues.append(q)
    def generate():
        try:
            yield f"data: {json.dumps({'type':'connected'})}\n\n"
            while True:
                try:
                    yield f"data: {json.dumps(q.get(timeout=20))}\n\n"
                except queue.Empty:
                    yield ": ping\n\n"
        except GeneratorExit:
            pass
        finally:
            try:
                _sse_queues.remove(q)
            except Exception:
                pass
    return Response(generate(), mimetype="text/event-stream",
                    headers={"Cache-Control":"no-cache",
                             "X-Accel-Buffering":"no",
                             "Connection":"keep-alive"})

@app.route("/api/schedule_snapshot", methods=["POST"])
def api_schedule_snapshot():
    global _write_api
    if not _write_api or not _influx_ok:
        return jsonify({"ok": False, "error": "InfluxDB not available"}), 503

    d = request.get_json(force=True)
    try:
        pricing  = d.get("pricing", {})
        totals   = d.get("totals",  {})
        price_rs = float(pricing.get("price_rs", 0))
        mdl_kw   = float(pricing.get("mdl_kw",   0))
        signal   = str(pricing.get("signal", "YELLOW"))
        points   = []

        for ld in d.get("loads", []):
            p = (Point("schedule_snapshot")
                 .tag("device",    ld.get("device", "?"))
                 .tag("channel",   ld.get("channel","?"))
                 .tag("load_name", ld.get("name","?"))
                 .tag("load_type", ld.get("type","isl"))
                 .tag("signal",    signal)
                 .field("state",     1 if ld.get("state")=="ON" else 0)
                 .field("live_w",    float(ld.get("live_w",  0)))
                 .field("rated_w",   float(ld.get("watt",    0)))
                 .field("price_rs",  price_rs)
                 .field("mdl_kw",    mdl_kw))
            points.append(p)

        pt = (Point("schedule_snapshot")
              .tag("device",    "TOTAL")
              .tag("channel",   "all")
              .tag("load_name", "TOTAL")
              .tag("load_type", "total")
              .tag("signal",    signal)
              .field("total_w",   float(totals.get("total_w",   0)))
              .field("total_kwh", float(totals.get("total_kwh", 0)))
              .field("avg_v",     float(totals.get("avg_v",     0)))
              .field("avg_pf",    float(totals.get("avg_pf",    0)))
              .field("price_rs",  price_rs)
              .field("mdl_kw",    mdl_kw))
        points.append(pt)

        _write_api.write(bucket=INFLUXDB_BUCKET, org=INFLUXDB_ORG, record=points)
        return jsonify({"ok": True, "points": len(points)})
    except Exception as e:
        print(f"  ⚠ schedule_snapshot: {e}")
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/dr/status")
def api_dr_status():
    """
    Return the latest DR scheduler status published by dr_schedule.py.
    dr_schedule.py publishes to MQTT topic 'dr/status' (retained) every 15 s.
    server.py caches it in _dr_status via _on_msg and serves it here.

    The cache is also persisted to disk (dr_status_cache.json) so that
    server.py restarts never cause a false 'offline' flash in the UI.

    Returns _offline=True when:
      - cache is completely empty (dr_schedule.py has never run)
      - last status timestamp is older than 60 s (scheduler stopped)
    """
    if not _dr_status:
        return jsonify({"_offline": True, "loads": []})

    # Staleness check — dr_schedule.py publishes every 15 s.
    # If last ts > 60 s ago, scheduler has stopped.
    try:
        ts_str = _dr_status.get("ts", "")
        if ts_str:
            from datetime import datetime as _dt2
            ts  = _dt2.fromisoformat(ts_str)
            age = (_dt2.now() - ts).total_seconds()
            if age > 60:
                return jsonify({**_dr_status, "_offline": True,
                                "_reason": f"no update for {int(age)}s"})
    except Exception:
        pass   # ts parse error — serve data as-is

    return jsonify(_dr_status)


@app.route("/api/dr/enable", methods=["POST"])
def api_dr_enable():
    d = request.get_json(force=True, silent=True) or {}
    enabled = bool(d.get("enabled", True))
    payload = "1" if enabled else "0"
    if _mqtt_ok:
        _mc.publish("dr/enable", payload, qos=1, retain=False)
    return jsonify({"ok": _mqtt_ok, "enabled": enabled})


@app.route("/api/dr/trigger", methods=["POST"])
def api_dr_trigger():
    if _mqtt_ok:
        _mc.publish("dr/trigger", "1", qos=1, retain=False)
    return jsonify({"ok": _mqtt_ok})


@app.route("/api/dr/reset", methods=["POST"])
def api_dr_reset():
    d   = request.get_json(force=True, silent=True) or {}
    key = str(d.get("key", "ALL")).strip()
    if _mqtt_ok:
        _mc.publish("dr/reset", key, qos=1, retain=False)
    return jsonify({"ok": _mqtt_ok, "reset": key})


# ── /api/utility_pil  GET / POST ────────────────────────────────
@app.route("/api/utility_pil", methods=["GET"])
def api_utility_pil_get():
    """Return the current Utility PIL (Power Import Limit) for this house."""
    return jsonify({"utility_pil_kw": _utility_pil_kw})

@app.route("/api/utility_pil", methods=["POST"])
def api_utility_pil_post():
    """
    Set the Utility PIL (Power Import Limit) for this house.
    Called by the utility operator from the utility dashboard.
    Body: { "utility_pil_kw": 4.5 }
    The DR scheduler reads this at /api/utility_pil and uses it as
    PIL_old (the hard cap from the utility) — NOT the per-slot MDL.
    """
    global _utility_pil_kw
    d = request.get_json(force=True, silent=True) or {}
    try:
        pil = float(d.get("utility_pil_kw", _utility_pil_kw))
        if pil <= 0:
            return jsonify({"ok": False, "error": "utility_pil_kw must be > 0"}), 400
        _utility_pil_kw = pil
        _save_utility_pil()
        print(f"⚡ Utility PIL updated: {_utility_pil_kw} kW")
        # Notify DR scheduler immediately so it re-reads on next cycle
        try:
            _mc.publish("dr/settings_updated", "utility_pil", qos=1)
        except Exception:
            pass
        return jsonify({"ok": True, "utility_pil_kw": _utility_pil_kw})
    except (TypeError, ValueError) as e:
        return jsonify({"ok": False, "error": str(e)}), 400


if __name__ == "__main__":
    _load_settings_from_disk()
    _load_deleted_rooms()           # ← restore permanently deleted rooms list
    _load_custom_rooms()            # ← restore UI-added custom rooms
    _load_utility_pil()             # ← restore utility PIL on restart
    _load_dr_status_from_disk()    # ← restore last DR status so UI is instant
    print("="*60)
    print(f"  PowerHouse v3  →  http://0.0.0.0:5000")
    print(f"  House ID        : {HOUSE_ID}")
    print(f"  Utility broker  : {UTILITY_MQTT_BROKER}:{UTILITY_MQTT_PORT}")
    print(f"  Default PIL     : {_utility_pil_kw} kW  (set via /api/utility_pil)")
    print(f"  Debug           : http://0.0.0.0:5000/api/debug")
    print("="*60)
    app.run(host="0.0.0.0", port=5000, debug=False, threaded=True)
