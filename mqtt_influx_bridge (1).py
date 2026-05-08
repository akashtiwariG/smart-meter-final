#!/usr/bin/env python3
"""
MQTT to InfluxDB Bridge  —  Multi-Room / Multi-Device Version
=============================================================
Stores ALL smart-home data into InfluxDB:
  energy_monitor   — PZEM voltage/current/power/energy/pf/frequency
  ac_environment   — AC controller room temp, humidity, AC state
  relay_status     — relay channel ON/OFF/TRIPPED
  dr_schedule      — DR scheduler cycle decisions + per-load progress
  grid_pricing     — utility pricing/MDL per slot (for bar-chart export)
"""

import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
import json, sys, time, signal

# ============================================================
#  CONFIGURATION
# ============================================================
MQTT_BROKER   = "localhost"
MQTT_PORT     = 1883
MQTT_USERNAME = ""
MQTT_PASSWORD = ""

INFLUXDB_URL    = "http://localhost:8086"
INFLUXDB_TOKEN  = "WS1V7OOOlxrXfswG2ps55dgVrpd1tjV97R5OLuawOT0j714b7lJPOcNYMeFwKVx-LgOrgVBwqBTl4W4We9Lt8w=="
INFLUXDB_ORG    = "Smart_Home"
INFLUXDB_BUCKET = "Sensordata"

LOCATION_TAG = "home"
VERBOSE      = True
# ============================================================

stats      = {"messages": 0, "writes": 0, "errors": 0, "devices": set()}
start_time = time.time()

try:
    influx_client = InfluxDBClient(
        url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
    write_api = influx_client.write_api(write_options=SYNCHRONOUS)
    health = influx_client.health()
    print(f"✓ InfluxDB connected  ({INFLUXDB_URL})  status={health.status}")
except Exception as e:
    print(f"✗ InfluxDB connection failed: {e}")
    sys.exit(1)


# ============================================================
#  Helpers
# ============================================================
def write_point(point: Point):
    try:
        write_api.write(bucket=INFLUXDB_BUCKET, org=INFLUXDB_ORG, record=point)
        stats["writes"] += 1
    except Exception as e:
        stats["errors"] += 1
        print(f"  ⚠️  InfluxDB write error: {e}")

def base(measurement: str, device: str) -> Point:
    stats["devices"].add(device)
    return Point(measurement).tag("device", device).tag("location", LOCATION_TAG)

def vlog(icon, ts, msg):
    if VERBOSE:
        print(f"{icon} [{ts}] {msg}")

def safe_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None

def now_ts():
    from datetime import datetime
    return datetime.utcnow().strftime("%H:%M:%S")


# ============================================================
#  AC buffer — batch fields from multiple topics per publish
# ============================================================
_ac_buf   = {}   # { device: { field: value, "_ts": float } }
AC_FLUSH  = 5    # seconds of silence before flushing

def ac_set(device, field, value):
    if device not in _ac_buf:
        _ac_buf[device] = {}
    _ac_buf[device][field] = value
    _ac_buf[device]["_ts"] = time.time()

def ac_due():
    now = time.time()
    return [d for d, b in _ac_buf.items() if now - b.get("_ts", now) >= AC_FLUSH]

def ac_flush(device):
    buf = _ac_buf.pop(device, {})
    if not buf:
        return
    p = base("ac_environment", device)
    wrote = False
    NUM = {"temperature","humidity","room_temp","ac_setpoint","ac_power_num","ac_swing_num","dht_online"}
    STR = {"ac_power","ac_mode","ac_fan","ac_swing","ac_brand"}
    for f, v in buf.items():
        if f == "_ts":
            continue
        if f in NUM:
            fv = safe_float(v)
            if fv is not None:
                p.field(f, fv); wrote = True
        elif f in STR:
            p.field(f, str(v)); wrote = True
    if wrote:
        write_point(p)
        vlog("❄️ ", now_ts(), f"ac_environment [{device}] written")


# ============================================================
#  Topic router
# ============================================================
def handle_message(topic: str, payload: str):
    parts  = topic.split("/")
    n      = len(parts)
    device = parts[0]
    ts     = now_ts()

    # ── Grid pricing JSON  ──────────────────────────────────
    if topic == "utility/pricing/current":
        try:
            d = json.loads(payload)
            p = (Point("grid_pricing")
                 .tag("location", LOCATION_TAG)
                 .tag("signal",   d.get("signal","YELLOW"))
                 .field("price_rs",     float(d.get("price_rs",  6.5)))
                 .field("mdl_kw",       float(d.get("mdl_kw",   4.0)))
                 .field("slot",         int(d.get("slot",        0)))
                 .field("interval_min", int(d.get("interval_min",15))))
            write_point(p)
            vlog("⚡", ts, f"grid_pricing  {d.get('signal')}  "
                           f"₹{d.get('price_rs')}/kWh  MDL={d.get('mdl_kw')}kW")
        except Exception as e:
            print(f"  ⚠️  grid_pricing: {e}")
        return

    # ── DR cycle log JSON  ──────────────────────────────────
    # dr_schedu.py publishes flat keys: pil_new_kw, pil_old_kw,
    # nsl_w, live_w, price, signal  (no nested "pricing" dict)
    if topic == "dr/log":
        try:
            d = json.loads(payload)
            p = (Point("dr_schedule")
                 .tag("location", LOCATION_TAG)
                 .tag("signal",   d.get("signal", "YELLOW"))
                 .tag("type",     "cycle")
                 .field("cycle",       int(d.get("cycle",       0)))
                 .field("interval",    int(d.get("interval",    0)))
                 .field("pil_new_kw",  float(d.get("pil_new_kw", 0)))
                 .field("pil_old_kw",  float(d.get("pil_old_kw", 0)))
                 .field("nsl_w",       float(d.get("nsl_w",      0)))
                 .field("live_w",      float(d.get("live_w",     0)))
                 .field("price_rs",    float(d.get("price",      6.5))))
            actions = d.get("actions", [])
            if actions:
                p.field("actions_json", json.dumps(actions))
            write_point(p)
            # Per-load action points
            for a in actions:
                lname = a.get("load", "?").replace(" ", "_")
                pa = (Point("dr_schedule")
                      .tag("location", LOCATION_TAG)
                      .tag("load",     lname)
                      .tag("signal",   d.get("signal", "YELLOW"))
                      .tag("type",     "action")
                      .field("cmd",    a.get("cmd", ""))
                      .field("dp",     float(a.get("dp",  0) or 0))
                      .field("cpr",    float(a.get("cpr", 0) or 0))
                      .field("reason", a.get("reason", "")))
                write_point(pa)
            vlog("📅", ts, f"dr/log cycle={d.get('cycle')} "
                           f"PIL {d.get('pil_new_kw')}kW  "
                           f"live={d.get('live_w')}W  actions={len(actions)}")
        except Exception as e:
            print(f"  ⚠️  dr/log: {e}")
        return

    # ── DR status JSON  ─────────────────────────────────────
    if topic == "dr/status":
        try:
            d       = json.loads(payload)
            pricing = d.get("pricing", {})
            p = (Point("dr_schedule")
                 .tag("location", LOCATION_TAG)
                 .tag("type",     "status")
                 .field("live_total_w", float(d.get("live_total_w", 0)))
                 .field("nsl_w",        float(d.get("nsl_w",        0)))
                 .field("sl_on_w",      float(d.get("sl_on_w",      0)))
                 .field("price_rs",     float(pricing.get("price_rs", 6.5)))
                 .field("mdl_kw",       float(pricing.get("mdl_kw",   4.0)))
                 .field("enabled",      1 if d.get("enabled") else 0))
            write_point(p)
            for ld in d.get("loads", []):
                pk = (Point("dr_schedule")
                      .tag("location",  LOCATION_TAG)
                      .tag("device",    ld.get("device","?"))
                      .tag("channel",   ld.get("channel","?"))
                      .tag("load",      ld.get("name","?").replace(" ","_"))
                      .tag("load_type", ld.get("type","isl"))
                      .tag("pzem",      ld.get("pzem","") or "none")
                      .tag("live_src",  ld.get("live_src","rated"))
                      .tag("type",      "load_status")
                      .field("is_on",        1 if ld.get("is_on")      else 0)
                      .field("done",         1 if ld.get("done")       else 0)
                      .field("forced",       1 if ld.get("forced_on")  else 0)
                      .field("progress_pct", float(ld.get("progress_pct", 0)))
                      .field("dp",           float(ld.get("dp",  0) or 0))
                      .field("cpr",          float(ld.get("cpr", 0) or 0))
                      # live_w: actual measured watts (from PZEM) or rated watt
                      # live_src tag shows which source was used ("live" or "rated")
                      .field("live_w",       float(ld.get("live_w", 0) or 0))
                      .field("rated_w",      float(ld.get("watt",   0) or 0)))
                write_point(pk)
        except Exception as e:
            print(f"  ⚠️  dr/status: {e}")
        return

    # ── AC controller state  <device>/ac/<field>  ───────────
    if n == 3 and parts[1] == "ac":
        field = parts[2]
        if field == "power":
            ac_set(device, "ac_power",     payload)
            ac_set(device, "ac_power_num", 1 if payload.upper()=="ON" else 0)
            vlog("❄️ ", ts, f"{device}/ac/power = {payload}")
        elif field == "temperature":
            fv = safe_float(payload)
            if fv is not None:
                ac_set(device, "ac_setpoint", fv)
        elif field == "mode":
            ac_set(device, "ac_mode", payload)
        elif field == "fan":
            ac_set(device, "ac_fan",  payload)
        elif field == "swing":
            ac_set(device, "ac_swing",     payload)
            ac_set(device, "ac_swing_num", 1 if payload.upper()=="ON" else 0)
        elif field == "brand":
            ac_set(device, "ac_brand", payload)
        return

    # ── AC controller env  <device>/temperature|humidity|room_temp  ─
    # Only route to ac_environment if the device has previously published
    # an ac/* topic (i.e. it's a known AC controller).
    # Plain sensor nodes (single_pzem_dht) also publish temperature/humidity
    # and must go to energy_monitor instead — handled further below.
    if n == 2 and parts[1] in ("temperature","humidity","room_temp"):
        fv = safe_float(payload)
        if fv is not None:
            if device in _ac_buf:
                # Known AC controller — buffer for ac_environment
                ac_set(device, parts[1], fv)
                vlog("🌡️ ", ts, f"{device}/{parts[1]} = {payload}  [AC env]")
            else:
                # Plain sensor node (single_pzem_dht) — write to energy_monitor
                p = base("energy_monitor", device).tag("pzem", "pzem")
                p.field(parts[1], fv)
                vlog("🌡️ ", ts, f"{device}/{parts[1]} = {payload}  [sensor]")
                write_point(p)
        return

    if n == 3 and parts[1] == "dht" and parts[2] == "online":
        ac_set(device, "dht_online",
               1 if payload.upper() in ("YES","1","TRUE") else 0)
        return

    # Skip raw sensor node temp (handled separately)
    if n == 3 and parts[0] == "sensor" and parts[2] == "temperature":
        return

    # ── Single PZEM  <device>/pzem/<field>  ─────────────────
    # single_pzem_dht firmware publishes to "pzem" (no number).
    # Store tag as "pzem" (not "pzem1") to match server1.py key.
    if n == 3 and parts[1] == "pzem":
        field = parts[2]
        p = base("energy_monitor", device).tag("pzem", "pzem")
        if field in ("voltage","current","power","energy","frequency","pf"):
            fv = safe_float(payload)
            if fv is not None:
                p.field(field, fv)
                vlog("📊", ts, f"{device}/pzem/{field} = {payload}")
                write_point(p)
        elif field in ("errors","success"):
            try:
                p.field(field, int(payload)); write_point(p)
            except ValueError:
                pass
        elif field == "online":
            p.field("online", 1 if payload.upper()=="YES" else 0)
            write_point(p)
        return

    # ── Multi-PZEM  <device>/pzemN/<field>  ──────────────────
    # Accepts any pzem1, pzem2, pzem3, pzem4 … dynamically.
    # dual_pzem firmware: pzem1+pzem2.  triple_pzem: pzem1+pzem2+pzem3.
    if n == 3 and parts[1].startswith("pzem") and parts[1] != "pzem":
        pz = parts[1]; field = parts[2]
        p = base("energy_monitor", device).tag("pzem", pz)
        if field in ("voltage","current","power","energy","frequency","pf"):
            fv = safe_float(payload)
            if fv is not None:
                p.field(field, fv)
                vlog("📊", ts, f"{device}/{pz}/{field} = {payload}")
                write_point(p)
        elif field == "online":
            p.field("online", 1 if payload.upper()=="YES" else 0)
            write_point(p)
        elif field in ("errors","success"):
            try:
                p.field(field, int(payload)); write_point(p)
            except ValueError:
                pass
        elif field == "energy_reset":
            p.field("energy_reset", 1); write_point(p)
        return

    # ── Totals  <device>/total/<field>  ─────────────────────
    if n == 3 and parts[1] == "total":
        p = base("energy_monitor", device).tag("pzem", "total")
        fv = safe_float(payload)
        if fv is not None:
            p.field(f"total_{parts[2]}", fv)
            vlog("📊", ts, f"{device}/total/{parts[2]} = {payload}")
            write_point(p)
        return

    # ── Relay/light/socket status  <device>/<ch>/status  ────
    if n == 3 and parts[2] == "status":
        ch = parts[1]
        p = (base("relay_status", device)
             .tag("channel", ch)
             .field("status", payload)
             .field("state",  1 if payload.upper()=="ON" else
                              -1 if payload.upper()=="TRIPPED" else 0))
        icon = "💡" if "light" in ch else "🔌" if "socket" in ch else "🔁"
        vlog(icon, ts, f"{device}/{ch} → {payload}")
        write_point(p)
        return

    # ── Protection  ─────────────────────────────────────────
    if n == 2 and parts[1] == "protection":
        tripped = "TRIPPED" in payload.upper()
        p = (base("energy_monitor", device)
             .tag("protection", "tripped" if tripped else "ok")
             .field("protection_status", payload)
             .field("protection_value",  1 if tripped else 0))
        if tripped:
            vlog("🛡️ ", ts, f"{device} PROTECTION TRIPPED: {payload}")
        write_point(p); return

    # ── Alert  ───────────────────────────────────────────────
    if n == 2 and parts[1] == "alert":
        p = (base("energy_monitor", device)
             .tag("alert_type","system").field("alert", payload))
        vlog("⚠️ ", ts, f"{device} ALERT: {payload}")
        write_point(p); return

    # ── Energy reset  ────────────────────────────────────────
    if n == 2 and parts[1] == "energy_reset":
        base("energy_monitor", device).field("all_energy_reset", 1)
        vlog("🔄", ts, f"{device} ALL energy reset"); return

    # ── Device status  ───────────────────────────────────────
    if n == 2 and parts[1] == "status":
        p = base("energy_monitor", device).field("status_msg", payload)
        vlog("ℹ️ ", ts, f"{device}/status: {payload}")
        write_point(p); return

    # anything else — silently ignore


# ============================================================
#  MQTT callbacks
# ============================================================
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print(f"✓ MQTT connected  ({MQTT_BROKER}:{MQTT_PORT})")
        client.subscribe("#")
        print("  → Subscribed to wildcard  #  (all topics)")
    else:
        codes = {1:"bad protocol",2:"bad client id",3:"server unavailable",
                 4:"bad credentials",5:"not authorised"}
        print(f"✗ MQTT connect failed: {codes.get(rc, rc)}")

def on_message(client, userdata, msg):
    stats["messages"] += 1
    try:
        payload = msg.payload.decode("utf-8").strip()
        if payload:
            handle_message(msg.topic, payload)
        for dev in ac_due():
            ac_flush(dev)
    except Exception as e:
        stats["errors"] += 1
        print(f"  ⚠️  Error on topic {msg.topic}: {e}")

def on_disconnect(client, userdata, rc):
    if rc != 0:
        print(f"⚠️  MQTT disconnected unexpectedly (rc={rc}), will auto-reconnect…")


# ============================================================
#  Stats + shutdown
# ============================================================
def print_stats():
    up = int(time.time() - start_time)
    h, m, s = up//3600, (up%3600)//60, up%60
    rate = (stats["writes"] / max(stats["messages"],1)) * 100
    print(f"\n📊 Stats  uptime={h:02d}:{m:02d}:{s:02d}"
          f"  msgs={stats['messages']}  writes={stats['writes']}"
          f"  errors={stats['errors']}  rate={rate:.1f}%"
          f"  devices={sorted(stats['devices'])}")

def _shutdown(sig, frame):
    print("\n🛑 Shutting down…")
    for dev in list(_ac_buf.keys()):
        ac_flush(dev)
    print_stats()
    mqtt_client.disconnect()
    influx_client.close()
    print("✓ Done")
    sys.exit(0)


# ============================================================
#  Main
# ============================================================
def main():
    global mqtt_client
    print("=" * 62)
    print("   Multi-Room MQTT → InfluxDB Bridge  v2")
    print("=" * 62)
    print(f"  MQTT    : {MQTT_BROKER}:{MQTT_PORT}")
    print(f"  InfluxDB: {INFLUXDB_URL}  bucket={INFLUXDB_BUCKET}")
    print(f"  Stores  : energy_monitor · ac_environment")
    print(f"            relay_status · dr_schedule · grid_pricing")
    print("=" * 62)

    signal.signal(signal.SIGINT,  _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    mqtt_client = mqtt.Client(client_id=f"influx_bridge_{int(time.time())}")
    mqtt_client.on_connect    = on_connect
    mqtt_client.on_message    = on_message
    mqtt_client.on_disconnect = on_disconnect

    if MQTT_USERNAME:
        mqtt_client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    mqtt_client.reconnect_delay_set(min_delay=1, max_delay=60)
    try:
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        print("\n🚀 Bridge running — Ctrl+C to stop\n")
        mqtt_client.loop_forever(retry_first_connection=True)
    except Exception as e:
        print(f"✗ Fatal: {e}")
        influx_client.close()
        sys.exit(1)

if __name__ == "__main__":
    main()
