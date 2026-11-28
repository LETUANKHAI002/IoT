"""
mcp_greenhouse_server.py · MCP Server cho AI Agent giám sát, chẩn đoán và điều khiển sâu nhà kính thông minh

Luồng dữ liệu:
    ESP32  ──MQTT publish──▶  Adafruit IO (feeds smart-greenhouse.*)  ──MQTT subscribe──▶  MCP Server
    AI Agent ──gọi Tool──▶  MCP Server  ──MQTT publish lệnh──▶  Adafruit IO  ──▶  ESP32 (relay, ngưỡng)
    MCP Server ──REST API──▶ Adafruit IO (lịch sử dữ liệu để phân tích xu hướng)

Feeds (nhóm "smart-greenhouse" trên Adafruit IO, đúng 10 feed của gói miễn phí):
    temp, humidity, soil, lux          số liệu cảm biến do ESP32 gửi (15 giây một lần)
    pump, fan, light                   trạng thái và lệnh relay ("ON" / "OFF" / số giây tưới)
    mode                               "AUTO" hoặc "MANUAL" theo công tắc gạt trên tủ
    rain-hold                          kênh lệnh của AI: số giờ hoãn tưới, hoặc JSON đổi ngưỡng (firmware 2.0-ai)
    alerts                             cảnh báo ESP32, đề xuất AI, và báo cáo cấu hình "CFG {...}" của ESP32

Ba tầng can thiệp của AI:
    1. Quan sát và chẩn đoán: get_telemetry, get_history, diagnose_greenhouse, get_device_config
    2. Điều chỉnh "bộ não" AUTO: set_thresholds, apply_crop_profile, set_irrigation_hold, set_ai_control
    3. Ra lệnh trực tiếp: control_pump / control_fan / control_light (MANUAL, hoặc AUTO khi bật ai_ctrl)
    run_autopilot gộp cả ba tầng: chẩn đoán, lập kế hoạch, tự thực hiện các việc rủi ro thấp.

Lằn ranh an toàn nằm trong firmware, AI không vượt qua được: ngưỡng luôn bị kẹp trong SAFE_BOUNDS,
bơm luôn có thời gian tự ngắt, quạt cưỡng bức trên 36°C, còi trên 40°C, khóa bơm khi chạy khô.

Cài đặt:  pip install -r requirements.txt
Chạy:     python mcp_greenhouse_server.py            (giao tiếp MCP qua stdio, log in ra stderr)
Kiểm tra: python mcp_greenhouse_server.py --check    (kết nối Adafruit IO, OpenWeatherMap)
Chẩn đoán:python mcp_greenhouse_server.py --diagnose (in báo cáo chẩn đoán rồi thoát)
Khóa bí mật đặt trong file greenhouse.env cạnh file này (xem README).
"""

import json
import logging
import math
import os
import re
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone, timedelta

import paho.mqtt.client as mqtt
import requests
try:
    from mcp.server.fastmcp import FastMCP
except ModuleNotFoundError:  # mcp 2.x đã đổi tên FastMCP
    sys.exit("Can thu vien mcp phien ban 1.x: pip install \"mcp>=1.2,<2\"")

# Windows: ép stderr sang UTF-8 để log tiếng Việt không lỗi khi chạy qua pipe
try:
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

# Log ra stderr: stdout dành riêng cho giao thức MCP (stdio), in ra stdout sẽ làm hỏng kết nối
logging.basicConfig(stream=sys.stderr, level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("greenhouse-mcp")

HERE = os.path.dirname(os.path.abspath(__file__))


# ============================== CẤU HÌNH ==============================
def _load_env_file(path: str) -> None:
    """Đọc file greenhouse.env (dạng KHOA=gia_tri) nằm cạnh file này, nếu có.
    Biến môi trường đặt sẵn được ưu tiên hơn."""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8-sig") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_env_file(os.path.join(HERE, "greenhouse.env"))

AIO_USER = os.getenv("AIO_USERNAME", "YOUR_ADAFRUIT_USER")
AIO_KEY = os.getenv("AIO_KEY", "YOUR_ADAFRUIT_AIO_KEY")
MQTT_BROKER = os.getenv("MQTT_BROKER", "io.adafruit.com")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
FEED_GROUP = os.getenv("FEED_GROUP", "smart-greenhouse")
AIO_REST = os.getenv("AIO_REST", "https://io.adafruit.com/api/v2")
USE_REST_HISTORY = os.getenv("USE_REST_HISTORY", "1" if "adafruit" in MQTT_BROKER else "0") == "1"

WEATHER_API_KEY = os.getenv("OPENWEATHER_API_KEY", "YOUR_OPENWEATHER_API_KEY")
CITY = os.getenv("GREENHOUSE_CITY", "Ho Chi Minh City,VN")
DEFAULT_CROP = os.getenv("GREENHOUSE_CROP", "dua-luoi")

STATE_FILE = os.path.join(HERE, "autopilot_state.json")
LOG_FILE = os.path.join(HERE, "autopilot_log.jsonl")

FEEDS = ["temp", "humidity", "soil", "lux", "pump", "fan", "light", "mode", "rain-hold", "alerts"]
NUMERIC_FEEDS = {"temp": "temperature_c", "humidity": "humidity_percent",
                 "soil": "soil_moisture_percent", "lux": "light_lux"}
ACTUATOR_FEEDS = ("pump", "fan", "light")
PUMP_MANUAL_DEFAULT_S = 60   # khớp firmware: ON không kèm thời gian (MANUAL)
PUMP_MANUAL_MIN_S = 5
PUMP_MANUAL_MAX_S = 600
FAILSAFE_FAN_TEMP = 36
ALARM_TEMP = 40

# Giới hạn an toàn: khớp hàm sanitizeCfg() trong firmware. ESP32 cũng tự kẹp lại lần nữa.
SAFE_BOUNDS = {
    "soil_low": (15, 85), "soil_high": (20, 95),
    "fan_on_t": (22, FAILSAFE_FAN_TEMP), "fan_off_t": (18, 35),
    "fan_on_h": (50, 98), "fan_off_h": (30, 93),
    "lux_low": (0, 30000), "lux_high": (500, 60000),
    "light_start": (0, 23), "light_end": (1, 24),
    "pump_auto_s": (10, 120), "soak_min": (1, 60), "override_min": (5, 240),
}
# Bước thay đổi tối đa mỗi lần set_thresholds (chống AI chỉnh quá tay); hồ sơ cây trồng được miễn
MAX_STEP = {
    "soil_low": 15, "soil_high": 15, "fan_on_t": 5, "fan_off_t": 5, "fan_on_h": 15, "fan_off_h": 15,
    "lux_low": 8000, "lux_high": 15000, "light_start": 3, "light_end": 3, "pump_auto_s": 60, "soak_min": 30,
}
THRESHOLD_KEYS = ["soil_low", "soil_high", "fan_on_t", "fan_off_t", "fan_on_h", "fan_off_h",
                  "lux_low", "lux_high", "light_start", "light_end", "pump_auto_s", "soak_min"]
FIRMWARE_DEFAULTS = {
    "soil_low": 45, "soil_high": 65, "fan_on_t": 35, "fan_off_t": 31, "fan_on_h": 85, "fan_off_h": 70,
    "lux_low": 2000, "lux_high": 6000, "light_start": 6, "light_end": 18, "pump_auto_s": 45, "soak_min": 5,
}

# Hồ sơ cây trồng (giá trị tham khảo cho nhà kính nhỏ vùng nhiệt đới; DLI: mol/m²/ngày)
CROP_PROFILES = {
    "mac-dinh": {
        "name": "Mặc định firmware", "temp_c": (20, 35), "humidity_pct": (50, 85), "soil_pct": (45, 70),
        "lux": (2000, 30000), "dli": (10, 30), "thresholds": dict(FIRMWARE_DEFAULTS),
    },
    "dua-luoi": {
        "name": "Dưa lưới (melon)", "temp_c": (24, 32), "humidity_pct": (60, 75), "soil_pct": (60, 80),
        "lux": (10000, 35000), "dli": (20, 30),
        "thresholds": {"soil_low": 55, "soil_high": 75, "fan_on_t": 32, "fan_off_t": 29, "fan_on_h": 80,
                       "fan_off_h": 70, "lux_low": 5000, "lux_high": 12000, "light_start": 6, "light_end": 18,
                       "pump_auto_s": 45, "soak_min": 10},
    },
    "ca-chua": {
        "name": "Cà chua (tomato)", "temp_c": (21, 29), "humidity_pct": (60, 80), "soil_pct": (60, 80),
        "lux": (10000, 40000), "dli": (20, 30),
        "thresholds": {"soil_low": 55, "soil_high": 75, "fan_on_t": 30, "fan_off_t": 27, "fan_on_h": 85,
                       "fan_off_h": 75, "lux_low": 5000, "lux_high": 12000, "light_start": 6, "light_end": 19,
                       "pump_auto_s": 45, "soak_min": 10},
    },
    "xa-lach": {
        "name": "Xà lách (lettuce)", "temp_c": (16, 24), "humidity_pct": (60, 80), "soil_pct": (65, 85),
        "lux": (6000, 25000), "dli": (12, 17),
        "thresholds": {"soil_low": 60, "soil_high": 80, "fan_on_t": 27, "fan_off_t": 24, "fan_on_h": 85,
                       "fan_off_h": 75, "lux_low": 3000, "lux_high": 8000, "light_start": 6, "light_end": 18,
                       "pump_auto_s": 30, "soak_min": 10},
    },
    "dau-tay": {
        "name": "Dâu tây (strawberry)", "temp_c": (18, 26), "humidity_pct": (60, 75), "soil_pct": (60, 75),
        "lux": (8000, 30000), "dli": (15, 20),
        "thresholds": {"soil_low": 55, "soil_high": 72, "fan_on_t": 28, "fan_off_t": 25, "fan_on_h": 80,
                       "fan_off_h": 70, "lux_low": 4000, "lux_high": 10000, "light_start": 6, "light_end": 18,
                       "pump_auto_s": 30, "soak_min": 15},
    },
    "dua-leo": {
        "name": "Dưa leo (cucumber)", "temp_c": (22, 30), "humidity_pct": (70, 85), "soil_pct": (65, 85),
        "lux": (8000, 30000), "dli": (15, 25),
        "thresholds": {"soil_low": 60, "soil_high": 80, "fan_on_t": 31, "fan_off_t": 28, "fan_on_h": 90,
                       "fan_off_h": 80, "lux_low": 4000, "lux_high": 10000, "light_start": 6, "light_end": 18,
                       "pump_auto_s": 45, "soak_min": 10},
    },
    "ot": {
        "name": "Ớt (chili)", "temp_c": (22, 30), "humidity_pct": (60, 75), "soil_pct": (55, 75),
        "lux": (10000, 40000), "dli": (18, 30),
        "thresholds": {"soil_low": 50, "soil_high": 70, "fan_on_t": 32, "fan_off_t": 29, "fan_on_h": 82,
                       "fan_off_h": 72, "lux_low": 5000, "lux_high": 12000, "light_start": 6, "light_end": 18,
                       "pump_auto_s": 45, "soak_min": 15},
    },
    "rau-thom": {
        "name": "Rau thơm, húng quế (herbs, basil)", "temp_c": (20, 30), "humidity_pct": (50, 70),
        "soil_pct": (50, 70), "lux": (6000, 30000), "dli": (12, 20),
        "thresholds": {"soil_low": 45, "soil_high": 65, "fan_on_t": 31, "fan_off_t": 28, "fan_on_h": 80,
                       "fan_off_h": 70, "lux_low": 3000, "lux_high": 8000, "light_start": 6, "light_end": 18,
                       "pump_auto_s": 30, "soak_min": 10},
    },
}

RISK_ORDER = {"low": 0, "medium": 1, "high": 2}


def topic(key: str) -> str:
    return f"{AIO_USER}/feeds/{FEED_GROUP}.{key}"


# ============================== BỘ ĐỆM DỮ LIỆU ==============================
_lock = threading.Lock()
_state = {
    "temperature_c": None,
    "humidity_percent": None,
    "soil_moisture_percent": None,
    "light_lux": None,
    "actuators": {"pump": None, "fan": None, "light": None},
    "mode": None,
    "rain_hold_hours": 0.0,
    "last_alert": None,
}
_device_cfg: dict | None = None
_device_cfg_at: float | None = None
_cfg_event = threading.Event()
_updated_at: dict[str, float] = {}
_local_hist: dict[str, deque] = {k: deque(maxlen=6000) for k in FEEDS}
_recent_alerts: deque = deque(maxlen=30)
_mqtt_connected = threading.Event()
_client: mqtt.Client | None = None
_throttle_until = 0.0  # Adafruit IO đang giới hạn tốc độ tới thời điểm này


def _feed_key(mqtt_topic: str) -> str | None:
    """'user/feeds/smart-greenhouse.temp' -> 'temp'"""
    if "/feeds/" not in mqtt_topic:
        return None
    name = mqtt_topic.split("/feeds/", 1)[1]
    prefix = FEED_GROUP + "."
    return name[len(prefix):] if name.startswith(prefix) else name


def _num(v) -> float | None:
    try:
        f = float(v)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


# ============================== MQTT ==============================
def _on_connect(client, userdata, flags, reason_code, properties=None):
    rc = getattr(reason_code, "value", reason_code)
    if rc != 0:
        log.error("MQTT từ chối kết nối, mã %s (kiểm tra AIO_USERNAME, AIO_KEY)", reason_code)
        return
    _mqtt_connected.set()
    for key in FEEDS:
        client.subscribe(topic(key), qos=1)
    if "adafruit" in MQTT_BROKER:
        # Adafruit IO báo vượt giới hạn tốc độ (30 điểm/phút) và lỗi qua hai topic riêng
        client.subscribe(f"{AIO_USER}/throttle", qos=0)
        client.subscribe(f"{AIO_USER}/errors", qos=0)
        # Adafruit IO: yêu cầu gửi lại giá trị gần nhất của mỗi feed
        for key in FEEDS:
            if key != "rain-hold":
                client.publish(topic(key) + "/get", "")
    log.info("Đã kết nối MQTT %s và đăng ký %d feed", MQTT_BROKER, len(FEEDS))


def _on_disconnect(client, userdata, *args):
    _mqtt_connected.clear()
    log.warning("Mất kết nối MQTT, paho sẽ tự kết nối lại")


def _parse_cfg_report(payload: str) -> dict | None:
    try:
        return json.loads(payload[4:])
    except (ValueError, IndexError):
        return None


def _on_message(client, userdata, msg):
    global _device_cfg, _device_cfg_at, _throttle_until
    key = _feed_key(msg.topic)
    payload = msg.payload.decode("utf-8", errors="replace").strip()
    if msg.topic.endswith("/throttle") or msg.topic.endswith("/errors"):
        log.warning("Adafruit IO báo: %s", payload)
        m = re.search(r"(\d+) seconds until throttle released", payload)
        with _lock:
            _state["last_broker_warning"] = payload[:200]
            if m:
                _throttle_until = max(_throttle_until, time.time() + int(m.group(1)) + 1)
        return
    if key is None:
        return
    now = time.time()
    with _lock:
        try:
            if key in NUMERIC_FEEDS:
                v = float(payload)
                _state[NUMERIC_FEEDS[key]] = v
                _local_hist[key].append((now, v))
            elif key in ACTUATOR_FEEDS:
                p = payload.upper()
                secs = _num(p) or 0.0       # Slider có thể gửi "120" hoặc "120.0000"
                on = p in ("ON", "1", "TRUE") or secs > 1
                _state["actuators"][key] = on
                _local_hist[key].append((now, "ON" if on else "OFF"))
            elif key == "mode":
                _state["mode"] = payload.upper()
            elif key == "rain-hold":
                if not payload.startswith("{"):  # JSON là lệnh cấu hình, không phải số giờ
                    _state["rain_hold_hours"] = float(payload or 0)
            elif key == "alerts":
                if payload.startswith("CFG {"):
                    cfg = _parse_cfg_report(payload)
                    if cfg is not None:
                        _device_cfg, _device_cfg_at = cfg, now
                        if cfg.get("mode"):
                            _state["mode"] = cfg["mode"]
                        _cfg_event.set()
                    return
                _state["last_alert"] = payload
                _recent_alerts.append((now, payload))
            else:
                return
            _updated_at[key] = now
        except ValueError:
            log.warning("Bỏ qua giá trị không hợp lệ ở feed %s: %r", key, payload)


def start_mqtt() -> mqtt.Client:
    global _client
    client_id = f"greenhouse-mcp-{os.getpid()}-{int(time.time()) % 10000}"
    try:  # paho-mqtt 2.x
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    except AttributeError:  # paho-mqtt 1.x
        client = mqtt.Client(client_id=client_id)
    client.username_pw_set(AIO_USER, AIO_KEY)
    client.on_connect = _on_connect
    client.on_disconnect = _on_disconnect
    client.on_message = _on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.connect_async(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_start()
    _client = client
    return client


def _publish(key: str, value: str) -> tuple[bool, str]:
    if _client is None or not _mqtt_connected.wait(timeout=5):
        return False, "Chưa kết nối được MQTT broker, lệnh chưa được gửi."
    wait = _throttle_until - time.time()
    if wait > 0:  # Adafruit IO đang chặn vì vượt 30 điểm/phút: chờ hết rồi mới gửi để lệnh không bị bỏ
        log.info("Chờ %.0f giây cho Adafruit IO hết giới hạn tốc độ", wait)
        time.sleep(min(wait, 30))
    info = _client.publish(topic(key), value, qos=1)
    try:
        info.wait_for_publish(timeout=5)
    except (RuntimeError, ValueError) as e:
        return False, f"Gửi MQTT lỗi: {e}"
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        return False, f"Gửi MQTT lỗi, mã {info.rc}"
    return True, "ok"


def _alert(text: str) -> None:
    _publish("alerts", text[:250])


def _snapshot() -> dict:
    now = time.time()
    with _lock:
        data = json.loads(json.dumps(_state))
        data["data_age_seconds"] = {k: round(now - t) for k, t in _updated_at.items()}
        data["device_config"] = json.loads(json.dumps(_device_cfg)) if _device_cfg else None
        data["device_config_age_seconds"] = round(now - _device_cfg_at) if _device_cfg_at else None
    data["mqtt_connected"] = _mqtt_connected.is_set()
    return data


def _wait_cfg(timeout: float, accept: tuple) -> dict | None:
    """Chờ báo cáo CFG trả lời đúng lệnh (bỏ qua báo cáo định kỳ đến trùng lúc)."""
    deadline = time.time() + timeout
    while (left := deadline - time.time()) > 0:
        if not _cfg_event.wait(timeout=left):
            return None
        with _lock:
            cfg = dict(_device_cfg or {})
        _cfg_event.clear()
        if cfg.get("src") in accept:
            return cfg
    return None


def _send_config(cmd: dict, wait_s: float = 10) -> tuple[bool, str, dict | None]:
    """Gửi lệnh JSON tới ESP32 qua feed rain-hold và chờ báo cáo CFG trả lời."""
    _cfg_event.clear()
    ok, err = _publish("rain-hold", json.dumps(cmd, separators=(",", ":")))
    if not ok:
        return False, err, None
    is_get = list(cmd) == ["get"]
    cfg = _wait_cfg(wait_s, ("get",) if is_get else ("set", "same", "get"))
    if cfg is None and not is_get:
        # Lệnh hoặc báo cáo có thể bị Adafruit IO bỏ khi vượt giới hạn 30 điểm/phút.
        # Lệnh cấu hình là giá trị tuyệt đối nên gửi lại an toàn (gửi hai lần cũng cho cùng kết quả).
        time.sleep(max(4, min(30, _throttle_until - time.time())))
        _cfg_event.clear()
        if _publish("rain-hold", json.dumps(cmd, separators=(",", ":")))[0]:
            cfg = _wait_cfg(wait_s + 5, ("set", "same", "get"))
    if cfg is not None:
        return True, "ok", cfg
    return True, ("Đã gửi lệnh nhưng chưa nhận được xác nhận từ ESP32 sau "
                  f"{wait_s:g} giây (thiết bị offline, firmware cũ, hoặc Adafruit IO đang giới hạn tốc độ)."), None


def _current_cfg(refresh_if_older_s: float = 900) -> dict | None:
    snap = _snapshot()
    age = snap["device_config_age_seconds"]
    if snap["device_config"] is None or (age is not None and age > refresh_if_older_s):
        ok, _, cfg = _send_config({"get": 1}, wait_s=8)
        if ok and cfg:
            return cfg
    return snap["device_config"]


# ============================== LỊCH SỬ (Adafruit IO REST) ==============================
_hist_cache: dict[tuple, tuple[float, list]] = {}


def _parse_ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def _rest_get(path: str, params: dict) -> object:
    url = f"{AIO_REST}/{AIO_USER}/{path}"
    res = requests.get(url, headers={"X-AIO-Key": AIO_KEY}, params=params, timeout=10)
    res.raise_for_status()
    return res.json()


def _history(key: str, hours: float) -> tuple[list, str]:
    """Trả về ([(epoch, value), ...] tăng dần theo thời gian, nguồn dữ liệu)."""
    hours = max(0.25, min(float(hours), 168))
    ck = (key, round(hours, 2))
    cached = _hist_cache.get(ck)
    if cached and time.time() - cached[0] < 60:
        return cached[1], "cache"
    since = time.time() - hours * 3600
    if USE_REST_HISTORY:
        try:
            feed = f"feeds/{FEED_GROUP}.{key}"
            if key in NUMERIC_FEEDS:
                want = hours * 60 / 120  # khoảng 120 điểm
                res = next((r for r in (1, 5, 10, 30, 60, 120, 240, 480, 960) if r >= want), 960)
                data = _rest_get(f"{feed}/data/chart", {"hours": math.ceil(hours), "resolution": res})
                pts = [(_parse_ts(d[0]), float(d[1])) for d in data.get("data", []) if _num(d[1]) is not None]
            else:
                start = datetime.fromtimestamp(since, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                data = _rest_get(f"{feed}/data", {"start_time": start, "limit": 500,
                                                   "include": "value,created_at"})
                pts = [(_parse_ts(d["created_at"]), str(d["value"]).strip()) for d in data]
            pts = sorted(p for p in pts if p[0] >= since - 60)
            _hist_cache[ck] = (time.time(), pts)
            return pts, "adafruit-rest"
        except Exception as e:  # mạng lỗi, sai khóa...
            log.warning("Không đọc được lịch sử %s từ Adafruit IO: %s", key, str(e).replace(AIO_KEY, "***"))
    with _lock:
        pts = [p for p in _local_hist[key] if p[0] >= since]
    return pts, "mqtt-buffer"


def _stats(pts: list) -> dict | None:
    vals = [(t, v) for t, v in pts if isinstance(v, (int, float))]
    if len(vals) < 2:
        return {"points": len(vals), "last": vals[-1][1] if vals else None} if vals else None
    ts = [t for t, _ in vals]
    ys = [v for _, v in vals]
    n = len(ys)
    mean = sum(ys) / n
    tm = sum(ts) / n
    den = sum((t - tm) ** 2 for t in ts)
    span_h = (ts[-1] - ts[0]) / 3600
    # độ dốc chỉ có nghĩa khi dữ liệu trải đủ dài (ít nhất 15 phút)
    slope_h = (sum((t - tm) * (y - mean) for t, y in vals) / den * 3600) if den and span_h >= 0.25 else None
    sd = math.sqrt(sum((y - mean) ** 2 for y in ys) / n)
    return {"points": n, "first": round(ys[0], 2), "last": round(ys[-1], 2), "min": round(min(ys), 2),
            "max": round(max(ys), 2), "mean": round(mean, 2), "stdev": round(sd, 2),
            "slope_per_hour": None if slope_h is None else round(slope_h, 3), "span_hours": round(span_h, 2)}


def _on_intervals(events: list, end: float) -> list:
    """Danh sách khoảng bật [(start, stop)] từ chuỗi sự kiện ON/OFF."""
    out, start = [], None
    for t, v in events:
        on = str(v).upper() in ("ON", "1", "TRUE") or (_num(v) or 0) > 1
        if on and start is None:
            start = t
        elif not on and start is not None:
            out.append((start, t))
            start = None
    if start is not None:
        out.append((start, end))
    return out


def _value_near(pts: list, t: float, window: float = 600) -> float | None:
    best = None
    for tp, v in pts:
        if isinstance(v, (int, float)) and abs(tp - t) <= window and (best is None or abs(tp - t) < best[0]):
            best = (abs(tp - t), v)
    return best[1] if best else None


def _frac_outside(pts: list, lo: float | None = None, hi: float | None = None) -> float:
    vals = [v for _, v in pts if isinstance(v, (int, float))]
    if not vals:
        return 0.0
    bad = sum(1 for v in vals if (lo is not None and v < lo) or (hi is not None and v > hi))
    return bad / len(vals)


# ============================== THỜI TIẾT ==============================
def _fetch_forecast(hours: int) -> dict:
    steps = max(1, min(16, math.ceil(hours / 3)))  # OpenWeatherMap chia bước 3 giờ
    url = "https://api.openweathermap.org/data/2.5/forecast"
    params = {"q": CITY, "appid": WEATHER_API_KEY, "units": "metric", "cnt": steps, "lang": "vi"}
    res = requests.get(url, params=params, timeout=8)
    res.raise_for_status()
    items = []
    for it in res.json().get("list", []):
        w = it["weather"][0]
        items.append({
            "time": it.get("dt_txt"),
            "epoch": it.get("dt"),
            "temp_c": it["main"]["temp"],
            "humidity_percent": it["main"]["humidity"],
            "rain_probability": it.get("pop", 0),
            "rain_mm_3h": it.get("rain", {}).get("3h", 0),
            "weather": w.get("description"),
            "weather_id": w.get("id"),
        })
    rainy = [i for i in items if i["rain_probability"] >= 0.6 or (i["weather_id"] or 800) < 600]
    first_rain_h = None
    if rainy and rainy[0].get("epoch"):
        first_rain_h = max(0.0, round((rainy[0]["epoch"] - time.time()) / 3600, 1))
    return {"city": CITY, "hours": steps * 3, "rain_expected": bool(rainy), "hours_until_rain": first_rain_h,
            "max_temp_c": max((i["temp_c"] for i in items), default=None), "forecast": items}


def _safe_forecast(hours: int = 12) -> dict:
    try:
        return _fetch_forecast(hours)
    except Exception as e:
        msg = str(e).replace(WEATHER_API_KEY, "***") if WEATHER_API_KEY else str(e)
        return {"error": f"Không lấy được dự báo thời tiết: {msg}"}


# ============================== HỒ SƠ CÂY VÀ NGƯỠNG ==============================
def _profile_key(name: str | None) -> str:
    if not name:
        return DEFAULT_CROP if DEFAULT_CROP in CROP_PROFILES else "dua-luoi"
    n = name.strip().lower()
    if n in CROP_PROFILES:
        return n
    for k, p in CROP_PROFILES.items():
        if n in p["name"].lower() or n.replace(" ", "-") == k:
            return k
    return ""


def _active_profile(cfg: dict | None) -> tuple[str, dict]:
    key = _profile_key(cfg.get("profile") if cfg else None)
    if not key or key == "mac-dinh":
        key = _profile_key(None)
    return key, CROP_PROFILES[key]


def _validate_thresholds(current: dict, changes: dict, enforce_step: bool) -> tuple[dict, list]:
    """Gộp thay đổi vào cấu hình hiện tại, kiểm tra giới hạn an toàn, quan hệ trễ và bước thay đổi."""
    errors = []
    merged = {k: current.get(k, FIRMWARE_DEFAULTS[k]) for k in THRESHOLD_KEYS}
    for k, v in changes.items():
        if v is None:
            continue
        lo, hi = SAFE_BOUNDS[k]
        if not lo <= v <= hi:
            errors.append(f"{k}={v:g} nằm ngoài giới hạn an toàn {lo} đến {hi}")
            continue
        old = current.get(k)
        if enforce_step and old is not None and abs(v - old) > MAX_STEP[k]:
            errors.append(f"{k} đổi từ {old:g} sang {v:g} vượt bước tối đa {MAX_STEP[k]} mỗi lần "
                          "(chỉnh nhiều bước, hoặc đặt allow_large_change=True sau khi người vận hành đồng ý)")
            continue
        merged[k] = v
    checks = [
        (merged["soil_high"] >= merged["soil_low"] + 5, "soil_high phải lớn hơn soil_low ít nhất 5"),
        (merged["fan_off_t"] <= merged["fan_on_t"] - 1, "fan_off_t phải nhỏ hơn fan_on_t ít nhất 1°C"),
        (merged["fan_off_h"] <= merged["fan_on_h"] - 5, "fan_off_h phải nhỏ hơn fan_on_h ít nhất 5"),
        (merged["lux_high"] >= merged["lux_low"] + 500, "lux_high phải lớn hơn lux_low ít nhất 500"),
        (merged["light_end"] > merged["light_start"], "light_end phải sau light_start"),
    ]
    errors += [msg for ok, msg in checks if not ok]
    return merged, errors


def _apply_thresholds(changes: dict, reason: str, enforce_step: bool, profile: str | None = None) -> dict:
    changes = {k: float(v) for k, v in changes.items() if v is not None}
    for k in ("light_start", "light_end", "pump_auto_s", "soak_min"):
        if k in changes:
            changes[k] = float(round(changes[k]))
    cfg = _current_cfg()
    if cfg is None:
        return {"ok": False, "message": "Chưa đọc được cấu hình ESP32 (thiết bị offline hoặc chưa nạp firmware 2.0-ai)."}
    merged, errors = _validate_thresholds(cfg, changes, enforce_step)
    if errors:
        return {"ok": False, "message": "Không đổi ngưỡng: " + "; ".join(errors)}
    diff = {k: v for k, v in changes.items() if cfg.get(k) is None or abs(cfg.get(k) - v) > 1e-6}
    cmd = {k: (int(v) if float(v).is_integer() else v) for k, v in diff.items()}
    if profile:
        cmd["profile"] = profile
    if not cmd:
        return {"ok": True, "message": "Ngưỡng đã đúng như yêu cầu, không cần gửi.", "config": cfg}
    ok, msg, new_cfg = _send_config(cmd)
    if not ok:
        return {"ok": False, "message": msg}
    text = ", ".join(f"{k} {cfg.get(k)}→{v}" for k, v in cmd.items() if k != "profile")
    _alert(f"AI đổi ngưỡng{' (hồ sơ ' + profile + ')' if profile else ''}: {text}. Lý do: {reason}")
    _log_action("set_thresholds", {"changes": cmd, "reason": reason})
    result = {"ok": True, "sent": cmd, "message": msg if new_cfg is None else "ESP32 đã xác nhận ngưỡng mới."}
    if new_cfg:
        result["config"] = {k: new_cfg.get(k) for k in THRESHOLD_KEYS + ["profile", "ai_ctrl", "clamped"]}
        if new_cfg.get("clamped"):
            result["message"] += f" ESP32 đã kẹp lại các khóa: {new_cfg['clamped']}."
    return result


# ============================== NHẬT KÝ VÀ TRẠNG THÁI AUTOPILOT ==============================
def _load_state() -> dict:
    try:
        with open(STATE_FILE, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {"last_fix": {}}


def _save_state(st: dict) -> None:
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as fh:
            json.dump(st, fh, ensure_ascii=False, indent=1)
    except OSError as e:
        log.warning("Không ghi được %s: %s", STATE_FILE, e)


def _log_action(action: str, detail: dict) -> None:
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"time": datetime.now().isoformat(timespec="seconds"), "action": action,
                                 **detail}, ensure_ascii=False) + "\n")
    except OSError:
        pass


# ============================== CHẨN ĐOÁN ==============================
def _collect(hours: float) -> dict:
    cfg = _current_cfg()
    hist, sources = {}, set()
    for key in ("temp", "humidity", "soil", "lux", "pump", "fan", "light"):
        hist[key], src = _history(key, hours)
        sources.add(src)
    lux24, _ = _history("lux", 24)
    with _lock:
        alerts = list(_recent_alerts)
    return {"now": time.time(), "hours": hours, "snapshot": _snapshot(), "cfg": cfg, "hist": hist,
            "lux24": lux24, "alerts": alerts, "weather": _safe_forecast(12), "sources": sorted(sources)}


def _analyze(d: dict) -> dict:
    """Bộ máy chẩn đoán thuần (không gọi mạng) để dễ kiểm thử."""
    now, snap, cfg, hist = d["now"], d["snapshot"], d["cfg"] or {}, d["hist"]
    pkey, prof = _active_profile(cfg)
    th = {k: cfg.get(k, FIRMWARE_DEFAULTS[k]) for k in THRESHOLD_KEYS}
    findings = []

    def add(sev, code, title, evidence, suggestion, fix=None, risk="low"):
        findings.append({"severity": sev, "code": code, "title": title, "evidence": evidence,
                         "suggestion": suggestion, "fix": fix, "risk": risk if fix else None})

    ages = snap.get("data_age_seconds", {})
    sensor_ages = [ages[k] for k in ("temp", "soil", "lux", "humidity") if k in ages]
    last_seen = min(sensor_ages) if sensor_ages else None
    online = last_seen is not None and last_seen < 180

    # 1. Kết nối
    if not snap.get("mqtt_connected"):
        add("critical", "MQTT_DOWN", "MCP Server mất kết nối MQTT",
            "mqtt_connected = false", "Kiểm tra mạng máy tính, AIO_USERNAME và AIO_KEY trong greenhouse.env.")
    if not online and not any(hist.get(k) for k in ("temp", "soil")):
        add("critical", "ESP32_OFFLINE", "Không nhận được số liệu từ ESP32",
            f"dữ liệu cảm biến mới nhất cách đây {last_seen} giây" if last_seen else "chưa có dữ liệu",
            "Kiểm tra nguồn ESP32, Wi-Fi (chấm màu trên màn hình), khóa Adafruit trong firmware.")
    elif not online and last_seen is not None:
        add("warning", "ESP32_STALE", "Số liệu ESP32 bị trễ", f"cách đây {last_seen} giây",
            "ESP32 có thể vừa mất Wi-Fi; nếu kéo dài quá 10 phút hãy kiểm tra tủ.")
    if not cfg:
        add("info", "NO_DEVICE_CONFIG", "Chưa đọc được cấu hình từ ESP32",
            "không có báo cáo CFG", "Nạp firmware 2.0-ai để AI đọc và đổi ngưỡng từ xa.",
            {"tool": "get_device_config", "args": {}}, "low")

    # 2. Cảm biến và cơ cấu chấp hành
    if cfg.get("pump_lock"):
        add("critical", "PUMP_LOCKED", "Bơm đang bị khóa do chạy khô",
            f"{cfg.get('dry_runs')} lần tưới hết giờ mà đất không ẩm lên",
            "Kiểm tra bồn nước, ống, vòi nhỏ giọt. Sau khi người vận hành xác nhận đã xử lý thì mở khóa.",
            {"tool": "unlock_pump", "args": {"reason": "người vận hành đã kiểm tra nguồn nước",
                                             "operator_confirmed": True}}, "high")
    if cfg and not cfg.get("dht_ok", 1):
        add("critical", "DHT_FAIL", "Cảm biến DHT22 không đọc được",
            "dht_ok = 0", "Kiểm tra dây DATA GPIO 4, nguồn 3.3V của module DHT22. Quạt lúc này chỉ còn fail-safe.")
    elif ages.get("temp", 0) > 300 and ages.get("soil", 9999) < 120:
        add("warning", "DHT_STALE", "Nhiệt độ không cập nhật trong khi ẩm đất vẫn cập nhật",
            f"temp cũ {ages.get('temp')} giây", "DHT22 có thể đọc lỗi; kiểm tra dây GPIO 4.")
    if cfg and not cfg.get("lux_ok", 1):
        add("warning", "LUX_FAIL", "Cảm biến ánh sáng BH1750 không đọc được",
            "lux_ok = 0", "Kiểm tra SDA GPIO 21, SCL GPIO 22, địa chỉ I2C 0x23.")
    raw = cfg.get("soil_raw")
    if raw is not None and (raw >= 4000 or raw <= 80):
        add("critical", "SOIL_SENSOR_WIRING", "Cảm biến ẩm đất có dấu hiệu hở hoặc chập",
            f"soil_raw = {raw}", "Kiểm tra dây AOUT vào GPIO 34 và nguồn 3.3V của cảm biến.")

    soil = hist.get("soil", [])
    s_soil = _stats(soil)
    pump_iv = _on_intervals(hist.get("pump", []), now)
    light_iv = _on_intervals(hist.get("light", []), now)
    fan_iv = _on_intervals(hist.get("fan", []), now)

    ineffective = 0
    for st, sp in pump_iv:
        before = _value_near(soil, st, 300)
        after = _value_near(soil, min(sp + 600, now), 600)
        if before is not None and after is not None and after - before < 3:
            ineffective += 1
    if ineffective >= 2:
        add("warning", "PUMP_INEFFECTIVE", "Tưới nhưng độ ẩm đất gần như không tăng",
            f"{ineffective}/{len(pump_iv)} lần tưới, ẩm đất tăng dưới 3 điểm sau 10 phút",
            "Kiểm tra nước trong bồn, ống tắc, hoặc cảm biến cắm quá xa gốc tưới.")
    if s_soil and s_soil.get("points", 0) >= 20 and s_soil.get("stdev", 1) < 0.3 and pump_iv:
        add("warning", "SOIL_FLATLINE", "Ẩm đất đứng yên dù có tưới",
            f"độ lệch chuẩn {s_soil['stdev']} trong {s_soil.get('span_hours')} giờ",
            "Cảm biến ẩm đất có thể bị treo hoặc cắm lỏng.")
    if s_soil and s_soil.get("last") is not None and (s_soil["last"] <= 0 or s_soil["last"] >= 100):
        add("info", "SOIL_CALIBRATION", "Ẩm đất chạm 0% hoặc 100%",
            f"giá trị {s_soil['last']}%", "Hiệu chuẩn lại SOIL_RAW_DRY và SOIL_RAW_WET trong firmware.")

    lux = hist.get("lux", [])
    dark_lamp = 0
    for st, sp in light_iv:
        before = _value_near(lux, st - 60, 300)
        after = _value_near(lux, min(st + 300, sp), 300)
        if before is not None and after is not None and after - before < 50:
            dark_lamp += 1
    if dark_lamp >= 2:
        add("warning", "LIGHT_INEFFECTIVE", "Bật đèn nhưng cảm biến không thấy sáng hơn",
            f"{dark_lamp}/{len(light_iv)} lần bật đèn, lux tăng dưới 50",
            "Kiểm tra bóng đèn, relay K3, hoặc hướng của BH1750.")

    hours = max(d["hours"], 0.25)
    fan_on_min = sum(sp - st for st, sp in fan_iv) / 60
    s_temp = _stats(hist.get("temp", []))
    if fan_on_min > 60 and s_temp and s_temp.get("mean", 0) > th["fan_on_t"]:
        add("warning", "VENTILATION_LIMIT", "Quạt chạy lâu nhưng vẫn nóng",
            f"quạt bật {fan_on_min:.0f} phút, nhiệt trung bình {s_temp['mean']}°C",
            "Quạt đã hết khả năng làm mát: che lưới cắt nắng, mở thêm cửa thông gió, hoặc phun sương.")
    if len(fan_iv) / hours > 6:
        new_off = max(SAFE_BOUNDS["fan_off_t"][0], th["fan_on_t"] - 4)
        add("warning", "FAN_CYCLING", "Quạt bật tắt liên tục (dao động)",
            f"{len(fan_iv)} lần bật trong {hours:g} giờ",
            "Nới rộng khoảng trễ (hysteresis) nhiệt độ để quạt bớt đóng ngắt relay.",
            {"tool": "set_thresholds", "args": {"fan_off_t": new_off}}, "low")
    if len(pump_iv) / hours > 3:
        add("warning", "PUMP_CYCLING", "Bơm bật quá thường xuyên",
            f"{len(pump_iv)} lần tưới trong {hours:g} giờ",
            "Tăng thời gian chờ ngấm và nới khoảng trễ ẩm đất.",
            {"tool": "set_thresholds", "args": {"soak_min": min(60, th["soak_min"] + 10)}}, "low")

    # 3. Vi khí hậu so với cây trồng
    t_lo, t_hi = prof["temp_c"]
    h_lo, h_hi = prof["humidity_pct"]
    s_lo, s_hi = prof["soil_pct"]
    temps, hums = hist.get("temp", []), hist.get("humidity", [])
    if _frac_outside(temps, hi=t_hi) > 0.3:
        fix = None
        if th["fan_on_t"] > t_hi:
            target = max(t_hi, th["fan_on_t"] - 3)
            fix = {"tool": "set_thresholds", "args": {"fan_on_t": target, "fan_off_t": target - 3}}
        add("warning", "TOO_HOT", f"Nhiệt độ vượt mức tối ưu của {prof['name']}",
            f"{_frac_outside(temps, hi=t_hi):.0%} thời gian trên {t_hi}°C",
            "Cho quạt bật sớm hơn; nếu quạt đã chạy liên tục thì cần che nắng.", fix, "low")
    if _frac_outside(temps, lo=t_lo) > 0.3:
        add("info", "TOO_COLD", f"Nhiệt độ thấp hơn mức tối ưu của {prof['name']}",
            f"{_frac_outside(temps, lo=t_lo):.0%} thời gian dưới {t_lo}°C",
            "Hệ thống không có sưởi: tắt quạt sớm hơn, đóng bớt cửa ban đêm.")
    if _frac_outside(hums, hi=h_hi) > 0.4:
        fix = None
        if th["fan_on_h"] > h_hi + 5:
            target = max(h_hi + 5, th["fan_on_h"] - 5)
            fix = {"tool": "set_thresholds", "args": {"fan_on_h": target, "fan_off_h": min(th["fan_off_h"], target - 8)}}
        add("warning", "HUMID", "Ẩm không khí cao kéo dài (nguy cơ nấm bệnh)",
            f"{_frac_outside(hums, hi=h_hi):.0%} thời gian trên {h_hi}%",
            "Tăng thông gió theo độ ẩm.", fix, "low")
    if s_soil and s_soil.get("mean") is not None:
        if s_soil["mean"] < s_lo - 5 and th["soil_low"] < s_lo - 5:
            target = min(s_lo - 5, th["soil_low"] + 10)
            add("warning", "SOIL_DRY", f"Đất khô hơn nhu cầu của {prof['name']}",
                f"ẩm đất trung bình {s_soil['mean']}%, cây cần {s_lo} đến {s_hi}%",
                "Nâng ngưỡng bắt đầu tưới.",
                {"tool": "set_thresholds", "args": {"soil_low": target,
                                                    "soil_high": max(th["soil_high"], target + 15)}}, "low")
        if s_soil["mean"] > s_hi + 5 and th["soil_high"] > s_hi:
            add("warning", "SOIL_WET", f"Đất ẩm quá mức (nguy cơ úng rễ) với {prof['name']}",
                f"ẩm đất trung bình {s_soil['mean']}%, cây cần {s_lo} đến {s_hi}%",
                "Hạ ngưỡng dừng tưới.",
                {"tool": "set_thresholds", "args": {"soil_high": max(th["soil_low"] + 5, s_hi)}}, "low")

    # 4. Ngưỡng firmware lệch hồ sơ cây
    if cfg:
        pt = prof["thresholds"]
        far = [k for k in ("soil_low", "soil_high", "fan_on_t", "lux_low")
               if abs(th[k] - pt[k]) > (500 if k == "lux_low" else 3)]
        if far and cfg.get("profile") != pkey:
            add("info", "PROFILE_MISMATCH", f"Ngưỡng đang chạy chưa theo hồ sơ {prof['name']}",
                ", ".join(f"{k} {th[k]} (hồ sơ {pt[k]})" for k in far),
                "Áp dụng hồ sơ cây trồng để có bộ ngưỡng đồng bộ.",
                {"tool": "apply_crop_profile", "args": {"crop": pkey}}, "medium")

    # 5. Ánh sáng tích lũy trong ngày (DLI ước lượng từ lux, PPFD ≈ lux / 54 với ánh nắng)
    dli = None
    lux24 = [p for p in d.get("lux24", []) if isinstance(p[1], (int, float))]
    if len(lux24) >= 2 and (lux24[-1][0] - lux24[0][0]) >= 12 * 3600:
        dli = 0.0
        for (t1, v1), (t2, v2) in zip(lux24, lux24[1:]):
            dt = min(t2 - t1, 3600)
            dli += (v1 + v2) / 2 / 54 * dt / 1e6
        dli = round(dli * 24 * 3600 / max(1, lux24[-1][0] - lux24[0][0]), 1)
        if dli < prof["dli"][0]:
            fix = None
            if th["light_end"] < 21:
                fix = {"tool": "set_thresholds", "args": {"light_end": min(21, th["light_end"] + 2),
                                                          "lux_low": min(SAFE_BOUNDS["lux_low"][1], th["lux_low"] + 1000)}}
            add("warning" if dli < prof["dli"][0] * 0.7 else "info", "LOW_DLI", "Cây thiếu ánh sáng tích lũy",
                f"DLI ước lượng {dli} mol/m²/ngày, {prof['name']} cần {prof['dli'][0]} đến {prof['dli'][1]}",
                "Kéo dài khung giờ đèn bổ sung và bật đèn sớm hơn khi trời âm u.", fix, "low")

    # 6. Dự báo ẩm đất và thời tiết
    est = {}
    drying = None
    if pump_iv:
        last_stop = max(sp for _, sp in pump_iv)
        dry_pts = [p for p in soil if p[0] > last_stop + 900]
    else:
        dry_pts = soil
    s_dry = _stats(dry_pts)
    if s_dry and s_dry.get("points", 0) >= 5 and s_dry.get("span_hours", 0) >= 0.5 and s_dry.get("slope_per_hour") is not None:
        drying = s_dry["slope_per_hour"]
        est["soil_drying_rate_pct_per_hour"] = round(-drying, 2)
        cur = s_soil.get("last") if s_soil else None
        if drying < -0.05 and cur is not None and cur > th["soil_low"]:
            est["hours_until_auto_watering"] = round((cur - th["soil_low"]) / -drying, 1)
    w = d.get("weather") or {}
    cur_soil = snap.get("soil_moisture_percent")
    hold_h = (cfg.get("hold_min") or 0) / 60 if cfg else snap.get("rain_hold_hours", 0)
    if "error" in w:
        add("info", "WEATHER_UNAVAILABLE", "Không có dự báo thời tiết", w["error"][:120],
            "Kiểm tra OPENWEATHER_API_KEY trong greenhouse.env.")
    elif w.get("rain_expected") and w.get("hours_until_rain") is not None and w["hours_until_rain"] <= 6:
        if cur_soil is not None and cur_soil >= th["soil_low"] - 5 and hold_h < 1:
            hours = int(min(12, max(3, math.ceil(w["hours_until_rain"]) + 3)))
            add("info", "RAIN_COMING", "Sắp mưa, nên hoãn tưới tự động",
                f"mưa dự kiến sau {w['hours_until_rain']} giờ, ẩm đất {cur_soil}%",
                f"Hoãn tưới {hours} giờ để tiết kiệm nước.",
                {"tool": "set_irrigation_hold", "args": {"hours": hours}}, "low")
    if not ("error" in w) and w.get("max_temp_c") and w["max_temp_c"] >= t_hi + 3 and th["fan_on_t"] > t_hi:
        add("info", "HEAT_FORECAST", "Dự báo nắng nóng",
            f"nhiệt độ ngoài trời tới {w['max_temp_c']}°C",
            "Cho quạt chạy sớm hơn trong hôm nay.",
            {"tool": "set_thresholds", "args": {"fan_on_t": max(SAFE_BOUNDS['fan_on_t'][0], t_hi),
                                                "fan_off_t": max(SAFE_BOUNDS['fan_off_t'][0], t_hi - 3)}}, "low")

    # 7. Nguy cơ tức thời
    if cur_soil is not None and cur_soil < th["soil_low"] - 10 and not cfg.get("pump_lock"):
        secs = int(min(180, 30 + (th["soil_low"] - cur_soil) * 4))
        add("warning", "SOIL_CRITICAL", "Đất đang rất khô",
            f"ẩm đất {cur_soil}%, ngưỡng tưới {th['soil_low']}%",
            f"Tưới ngay khoảng {secs} giây.",
            {"tool": "control_pump", "args": {"action": "ON", "duration_seconds": secs}}, "medium")
    cur_t = snap.get("temperature_c")
    if cur_t is not None and cur_t > th["fan_on_t"] and snap.get("actuators", {}).get("fan") is False:
        add("warning", "HOT_FAN_OFF", "Đang nóng mà quạt tắt",
            f"{cur_t}°C, ngưỡng quạt {th['fan_on_t']}°C",
            "Bật quạt thông gió.", {"tool": "control_fan", "args": {"action": "ON"}}, "medium")

    sev_rank = {"critical": 0, "warning": 1, "info": 2}
    findings.sort(key=lambda f: sev_rank[f["severity"]])
    score = 100 - sum({"critical": 30, "warning": 10, "info": 2}[f["severity"]] for f in findings)
    return {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "window_hours": d["hours"],
        "data_sources": d.get("sources"),
        "health_score": max(0, score),
        "device": {"online": online, "last_seen_seconds": last_seen, "mode": snap.get("mode"),
                   "firmware": cfg.get("fw"), "ai_ctrl": cfg.get("ai_ctrl"), "pump_lock": cfg.get("pump_lock"),
                   "rain_hold_min": cfg.get("hold_min")},
        "crop_profile": {"key": pkey, "name": prof["name"], "device_profile": cfg.get("profile")},
        "current": {k: snap.get(k) for k in ("temperature_c", "humidity_percent", "soil_moisture_percent",
                                             "light_lux", "actuators")},
        "thresholds": th,
        "trends": {k: _stats(hist.get(k, [])) for k in ("temp", "humidity", "soil", "lux")},
        "actuator_usage": {name: {"on_count": len(iv), "on_minutes": round(sum(b - a for a, b in iv) / 60, 1)}
                           for name, iv in (("pump", pump_iv), ("fan", fan_iv), ("light", light_iv))},
        "estimates": {**est, "dli_mol_m2_day": dli},
        "weather": None if "error" in w else {k: w.get(k) for k in ("rain_expected", "hours_until_rain", "max_temp_c")},
        "findings": findings,
    }


def _diagnose(hours: float) -> dict:
    return _analyze(_collect(hours))


# ============================== MCP SERVER ==============================
mcp = FastMCP("Smart-Greenhouse-MCP")


@mcp.resource("greenhouse://telemetry")
def telemetry_resource() -> str:
    """Số liệu vi khí hậu, độ ẩm đất, trạng thái relay, chế độ và cấu hình hiện tại của nhà kính."""
    return json.dumps(_snapshot(), ensure_ascii=False, indent=2)


@mcp.resource("greenhouse://weather_forecast")
def weather_resource() -> str:
    """Dự báo thời tiết 12 giờ tới từ OpenWeatherMap."""
    return get_weather_forecast(12)


@mcp.resource("greenhouse://crop_requirements")
def crop_resource() -> str:
    """Ngưỡng vi khí hậu tối ưu của cây đang trồng và các ngưỡng đang chạy trong firmware."""
    return get_crop_requirements()


@mcp.prompt()
def greenhouse_autopilot() -> str:
    """Quy trình để AI tự vận hành nhà kính."""
    return ("Bạn là kỹ sư vận hành nhà kính. Quy trình: 1) gọi diagnose_greenhouse(hours=6); "
            "2) đọc findings theo mức critical, warning, info; 3) với mỗi vấn đề có fix rủi ro thấp, "
            "thực hiện bằng tool tương ứng và ghi rõ lý do; 4) việc rủi ro cao (mở khóa bơm, bật ai_ctrl, "
            "thay đổi ngưỡng lớn) thì gửi request_user_confirmation và chờ người vận hành; "
            "5) tóm tắt cho người dùng: tình trạng, hành động đã làm, việc cần người xử lý.")


@mcp.tool()
def get_telemetry() -> str:
    """Đọc số liệu mới nhất: nhiệt độ, độ ẩm không khí, độ ẩm đất, ánh sáng, trạng thái bơm/quạt/đèn,
    chế độ AUTO/MANUAL, cấu hình ngưỡng đang chạy trên ESP32 (device_config), cảnh báo gần nhất, tuổi dữ liệu."""
    return json.dumps(_snapshot(), ensure_ascii=False, indent=2)


@mcp.tool()
def get_weather_forecast(hours: int = 12) -> str:
    """Dự báo thời tiết cho khu vực nhà kính.
    Args:
        hours: số giờ cần dự báo (3 đến 48). Có rain_expected, hours_until_rain, max_temp_c.
    """
    return json.dumps(_safe_forecast(hours), ensure_ascii=False, indent=2)


@mcp.tool()
def get_crop_requirements() -> str:
    """Hồ sơ cây đang trồng (nhiệt độ, ẩm, ẩm đất, ánh sáng, DLI tối ưu), ngưỡng đang chạy trên ESP32,
    ngưỡng đề xuất của hồ sơ và giới hạn an toàn mà AI không được vượt."""
    cfg = _snapshot()["device_config"]
    key, prof = _active_profile(cfg)
    return json.dumps({
        "active_crop": key, "crop_name": prof["name"],
        "optimal_temperature_c": prof["temp_c"], "optimal_humidity_percent": prof["humidity_pct"],
        "optimal_soil_moisture_percent": prof["soil_pct"], "optimal_light_lux": prof["lux"],
        "target_dli_mol_m2_day": prof["dli"],
        "profile_thresholds": prof["thresholds"],
        "running_thresholds": {k: cfg.get(k) for k in THRESHOLD_KEYS} if cfg else None,
        "safe_bounds": SAFE_BOUNDS, "max_step_per_change": MAX_STEP,
        "hard_failsafe": {"fan_forced_on_above_c": FAILSAFE_FAN_TEMP, "alarm_above_c": ALARM_TEMP,
                          "pump_manual_max_seconds": PUMP_MANUAL_MAX_S, "dry_run_lock_after": 3},
    }, ensure_ascii=False, indent=2)


@mcp.tool()
def list_crop_profiles() -> str:
    """Danh sách hồ sơ cây trồng có sẵn kèm điều kiện tối ưu và bộ ngưỡng của từng hồ sơ."""
    return json.dumps({k: {"name": p["name"], "temp_c": p["temp_c"], "humidity_pct": p["humidity_pct"],
                           "soil_pct": p["soil_pct"], "dli": p["dli"], "thresholds": p["thresholds"]}
                       for k, p in CROP_PROFILES.items()}, ensure_ascii=False, indent=2)


@mcp.tool()
def get_device_config() -> str:
    """Hỏi trực tiếp ESP32 cấu hình đang chạy và tình trạng: ngưỡng, hồ sơ cây, ai_ctrl, khóa bơm,
    số phút hoãn tưới, ghi đè còn lại, tình trạng DHT22 và BH1750, giá trị thô cảm biến đất, RSSI Wi-Fi."""
    ok, msg, cfg = _send_config({"get": 1})
    if not ok or cfg is None:
        return json.dumps({"ok": False, "message": msg, "last_known": _snapshot()["device_config"]},
                          ensure_ascii=False, indent=2)
    return json.dumps({"ok": True, "config": cfg}, ensure_ascii=False, indent=2)


@mcp.tool()
def get_history(feed: str, hours: float = 6) -> str:
    """Lịch sử một feed để xem xu hướng (trend).
    Args:
        feed: temp, humidity, soil, lux, pump, fan hoặc light
        hours: số giờ nhìn lại (0.25 đến 168)
    Trả về thống kê (min, max, trung bình, độ dốc mỗi giờ) và tối đa 48 điểm đã rút gọn;
    với pump/fan/light trả về các khoảng bật."""
    feed = feed.strip().lower()
    if feed not in ("temp", "humidity", "soil", "lux", "pump", "fan", "light"):
        return "feed phải là một trong: temp, humidity, soil, lux, pump, fan, light"
    pts, src = _history(feed, hours)
    if feed in ACTUATOR_FEEDS:
        iv = _on_intervals(pts, time.time())
        return json.dumps({"feed": feed, "source": src, "on_count": len(iv),
                           "on_minutes": round(sum(b - a for a, b in iv) / 60, 1),
                           "intervals": [{"start": datetime.fromtimestamp(a).strftime("%d/%m %H:%M"),
                                          "minutes": round((b - a) / 60, 1)} for a, b in iv[-30:]]},
                          ensure_ascii=False, indent=2)
    step = max(1, len(pts) // 48)
    return json.dumps({"feed": feed, "source": src, "stats": _stats(pts),
                       "points": [[datetime.fromtimestamp(t).strftime("%d/%m %H:%M"), round(v, 1)]
                                  for t, v in pts[::step]]}, ensure_ascii=False)


@mcp.tool()
def diagnose_greenhouse(hours: float = 6) -> str:
    """TỰ CHẨN ĐOÁN toàn hệ thống: kết nối, cảm biến hỏng, bơm hoặc đèn không hiệu quả, quạt dao động,
    vi khí hậu lệch nhu cầu cây, thiếu ánh sáng (DLI), dự báo khi nào cần tưới, mưa và nắng nóng sắp tới.
    Mỗi vấn đề (finding) có severity, bằng chứng, giải pháp và fix gợi ý {tool, args} kèm mức rủi ro,
    để AI thực hiện tiếp bằng tool tương ứng.
    Args:
        hours: khoảng thời gian phân tích, mặc định 6 giờ
    """
    return json.dumps(_diagnose(hours), ensure_ascii=False, indent=2, default=str)


@mcp.tool()
def set_thresholds(reason: str, soil_low: float | None = None, soil_high: float | None = None,
                   fan_on_temp: float | None = None, fan_off_temp: float | None = None,
                   fan_on_humidity: float | None = None, fan_off_humidity: float | None = None,
                   lux_low: float | None = None, lux_high: float | None = None,
                   light_start_hour: int | None = None, light_end_hour: int | None = None,
                   pump_auto_seconds: int | None = None, soak_minutes: int | None = None,
                   allow_large_change: bool = False) -> str:
    """Đổi ngưỡng điều khiển tự động trên ESP32 (lưu vào flash, giữ sau khi mất điện).
    Chỉ truyền các ngưỡng cần đổi. Mỗi lần chỉ được đổi trong bước an toàn (ẩm đất 15 điểm, nhiệt 5°C...);
    allow_large_change=True chỉ dùng khi người vận hành đã đồng ý.
    Args:
        reason: lý do thay đổi (bắt buộc, ghi lên Dashboard)
        soil_low / soil_high: bắt đầu tưới dưới, dừng tưới khi đạt (% ẩm đất)
        fan_on_temp / fan_off_temp: quạt bật trên, tắt dưới (°C, tối đa 36)
        fan_on_humidity / fan_off_humidity: quạt bật khi ẩm không khí trên, tắt khi dưới (%)
        lux_low / lux_high: đèn bổ sung bật dưới, tắt trên (lux)
        light_start_hour / light_end_hour: khung giờ cho phép bật đèn
        pump_auto_seconds: thời gian bơm tối đa mỗi lần ở AUTO (10 đến 120)
        soak_minutes: thời gian chờ nước ngấm giữa hai lần tưới (1 đến 60)
    """
    changes = {"soil_low": soil_low, "soil_high": soil_high, "fan_on_t": fan_on_temp, "fan_off_t": fan_off_temp,
               "fan_on_h": fan_on_humidity, "fan_off_h": fan_off_humidity, "lux_low": lux_low,
               "lux_high": lux_high, "light_start": light_start_hour, "light_end": light_end_hour,
               "pump_auto_s": pump_auto_seconds, "soak_min": soak_minutes}
    if all(v is None for v in changes.values()):
        return "Chưa truyền ngưỡng nào để đổi."
    return json.dumps(_apply_thresholds(changes, reason, enforce_step=not allow_large_change),
                      ensure_ascii=False, indent=2)


@mcp.tool()
def apply_crop_profile(crop: str, reason: str = "") -> str:
    """Áp dụng trọn bộ ngưỡng theo hồ sơ cây trồng (xem list_crop_profiles), ví dụ 'ca-chua', 'xa-lach',
    'dau-tay', 'dua-luoi', 'dua-leo', 'ot', 'rau-thom', 'mac-dinh'. ESP32 lưu tên hồ sơ và hiện trên màn hình."""
    key = _profile_key(crop)
    if not key:
        return f"Không có hồ sơ '{crop}'. Có: {', '.join(CROP_PROFILES)}"
    prof = CROP_PROFILES[key]
    res = _apply_thresholds(dict(prof["thresholds"]), reason or f"áp dụng hồ sơ {prof['name']}",
                            enforce_step=False, profile=key)
    res["crop"] = {"key": key, "name": prof["name"]}
    return json.dumps(res, ensure_ascii=False, indent=2)


@mcp.tool()
def reset_thresholds(reason: str) -> str:
    """Đưa toàn bộ ngưỡng ESP32 về mặc định của firmware (tắt luôn ai_ctrl)."""
    ok, msg, cfg = _send_config({"reset": 1})
    if ok:
        _alert(f"AI đưa ngưỡng về mặc định. Lý do: {reason}")
        _log_action("reset_thresholds", {"reason": reason})
    return json.dumps({"ok": ok, "message": msg, "config": cfg}, ensure_ascii=False, indent=2)


@mcp.tool()
def set_ai_control(enabled: bool, reason: str, override_minutes: int = 30) -> str:
    """Bật hoặc tắt quyền AI ra lệnh relay ngay cả khi tủ ở AUTO (ai_ctrl).
    Khi bật, mỗi lệnh control_pump/fan/light ở AUTO ghi đè thiết bị đó trong override_minutes phút,
    hết thời gian AUTO tự quyết lại. Fail-safe phần cứng vẫn luôn chạy. Nên hỏi người vận hành trước khi bật.
    Args:
        enabled: True để bật, False để tắt
        reason: lý do
        override_minutes: thời gian giữ lệnh của AI ở AUTO (5 đến 240 phút)
    """
    cmd = {"ai_ctrl": 1 if enabled else 0}
    if enabled:
        cmd["override_min"] = int(max(5, min(240, override_minutes)))
    else:
        cmd["clear_override"] = 1
    ok, msg, cfg = _send_config(cmd)
    if ok:
        _alert(f"AI {'BẬT' if enabled else 'TẮT'} quyền điều khiển ở AUTO. Lý do: {reason}")
        _log_action("set_ai_control", {"enabled": enabled, "reason": reason})
    return json.dumps({"ok": ok, "message": msg, "ai_ctrl": cfg.get("ai_ctrl") if cfg else None,
                       "override_min": cfg.get("override_min") if cfg else None}, ensure_ascii=False, indent=2)


@mcp.tool()
def unlock_pump(reason: str, operator_confirmed: bool = False) -> str:
    """Mở khóa bơm sau khi ESP32 khóa do chạy khô. CHỈ gọi khi người vận hành đã xác nhận đã châm nước
    hoặc thông ống (operator_confirmed=True). Nếu chưa, hãy hỏi người dùng hoặc gửi request_user_confirmation."""
    if not operator_confirmed:
        return ("Chưa mở khóa: cần người vận hành xác nhận đã kiểm tra bồn nước và đường ống. "
                "Hãy hỏi người dùng, rồi gọi lại với operator_confirmed=True.")
    ok, msg, cfg = _send_config({"unlock_pump": 1})
    if ok:
        _log_action("unlock_pump", {"reason": reason})
    return json.dumps({"ok": ok, "message": msg, "pump_lock": cfg.get("pump_lock") if cfg else None},
                      ensure_ascii=False, indent=2)


def _control(device: str, label: str, action: str, reason: str, payload: str | None = None) -> str:
    action = action.strip().upper()
    if action not in ("ON", "OFF"):
        return "Tham số action chỉ nhận 'ON' hoặc 'OFF'."
    snap = _snapshot()
    mode = snap.get("mode")
    cfg = snap.get("device_config") or {}
    ai_ctrl = bool(cfg.get("ai_ctrl"))
    if mode == "AUTO" and not ai_ctrl:
        return (f"Không gửi lệnh {label} {action}: tủ đang ở AUTO và chưa bật ai_ctrl nên ESP32 sẽ bỏ qua. "
                "Cách khác: đổi ngưỡng bằng set_thresholds, hoãn tưới bằng set_irrigation_hold, "
                "hoặc xin phép người vận hành rồi gọi set_ai_control(enabled=True).")
    if device == "pump" and action == "ON" and cfg.get("pump_lock") and mode == "AUTO":
        return "Không gửi lệnh: bơm đang bị khóa do chạy khô. Cần người vận hành kiểm tra nước rồi unlock_pump."
    ok, err = _publish(device, payload or action)
    if not ok:
        return err
    detail = f" trong {payload} giây" if payload else ""
    _alert(f"AI: {label} {action}{detail}. Lý do: {reason}")
    _log_action(f"control_{device}", {"action": action, "payload": payload, "reason": reason})
    note = ""
    if device == "pump" and action == "ON":
        default = PUMP_MANUAL_DEFAULT_S if mode != "AUTO" else cfg.get("pump_auto_s", 45)
        note = f" ESP32 sẽ tự ngắt bơm sau {payload or default} giây."
    if mode == "AUTO":
        note += f" Lệnh ghi đè AUTO trong {cfg.get('override_min', 30)} phút, sau đó AUTO tự quyết lại."
    warn = " (Chưa nhận được chế độ từ ESP32, có thể thiết bị đang offline.)" if mode is None else ""
    return f"Đã gửi lệnh {label} = {action}. Lý do: {reason}.{note}{warn}"


@mcp.tool()
def control_pump(action: str, reason: str, duration_seconds: int = 0) -> str:
    """Bật hoặc tắt bơm tưới nhỏ giọt. Hiệu lực ở MANUAL, hoặc ở AUTO khi đã bật ai_ctrl.
    Args:
        action: 'ON' hoặc 'OFF'
        reason: lý do AI quyết định, ví dụ 'đất 38%, không có mưa trong 12 giờ tới'
        duration_seconds: thời gian tưới khi action là ON, từ 5 đến 600 giây; 0 dùng mặc định.
            Gợi ý: đất hơi khô 30 đến 60 giây, đất rất khô 120 đến 180 giây.
    """
    payload = None
    if action.strip().upper() == "ON" and duration_seconds:
        payload = str(max(PUMP_MANUAL_MIN_S, min(PUMP_MANUAL_MAX_S, int(duration_seconds))))
    return _control("pump", "Bơm tưới", action, reason, payload)


@mcp.tool()
def control_fan(action: str, reason: str) -> str:
    """Bật hoặc tắt quạt thông gió (MANUAL, hoặc AUTO khi bật ai_ctrl; trên 36°C ESP32 luôn bật quạt cưỡng bức).
    Args:
        action: 'ON' hoặc 'OFF'
        reason: lý do AI quyết định
    """
    return _control("fan", "Quạt thông gió", action, reason)


@mcp.tool()
def control_light(action: str, reason: str) -> str:
    """Bật hoặc tắt đèn quang hợp bổ sung (MANUAL, hoặc AUTO khi bật ai_ctrl).
    Args:
        action: 'ON' hoặc 'OFF'
        reason: lý do AI quyết định
    """
    return _control("light", "Đèn quang hợp", action, reason)


@mcp.tool()
def set_irrigation_hold(hours: float, reason: str) -> str:
    """Hoãn tưới tự động trong một số giờ (dùng khi dự báo sắp mưa). Có hiệu lực ở chế độ AUTO.
    Args:
        hours: số giờ hoãn, từ 0 đến 48; 0 để hủy lệnh hoãn
        reason: lý do, ví dụ 'xác suất mưa 80% trong 6 giờ tới'
    """
    if not 0 <= hours <= 48:
        return "Số giờ hoãn phải nằm trong khoảng 0 đến 48."
    ok, err = _publish("rain-hold", f"{hours:g}")
    if not ok:
        return err
    _alert(f"AI: hoãn tưới {hours:g} giờ. Lý do: {reason}" if hours > 0 else f"AI: hủy hoãn tưới. Lý do: {reason}")
    _log_action("set_irrigation_hold", {"hours": hours, "reason": reason})
    return (f"Đã gửi lệnh hoãn tưới {hours:g} giờ." if hours > 0 else "Đã hủy lệnh hoãn tưới.") + f" Lý do: {reason}"


@mcp.tool()
def request_user_confirmation(proposal: str, risk_level: str) -> str:
    """Gửi đề xuất cần người vận hành xác nhận lên Dashboard (feed alerts) trước khi can thiệp lớn.
    Args:
        proposal: nội dung đề xuất
        risk_level: 'low', 'medium' hoặc 'high'
    """
    ok, err = _publish("alerts", f"[{risk_level.upper()}] Đề xuất AI: {proposal}"[:250])
    if not ok:
        return err
    return f"Đã gửi đề xuất mức {risk_level.upper()} lên Dashboard. Người vận hành sẽ quyết định trên Dashboard."


# ============================== AUTOPILOT ==============================
FIX_COOLDOWN_H = {"set_thresholds": 6, "apply_crop_profile": 24, "set_irrigation_hold": 3,
                  "control_pump": 0.5, "control_fan": 0.5, "get_device_config": 0}


def _execute_fix(fix: dict, reason: str) -> str:
    tool, args = fix["tool"], dict(fix.get("args", {}))
    if tool == "set_thresholds":
        mapping = {"fan_on_t": "fan_on_temp", "fan_off_t": "fan_off_temp", "fan_on_h": "fan_on_humidity",
                   "fan_off_h": "fan_off_humidity", "light_start": "light_start_hour",
                   "light_end": "light_end_hour", "pump_auto_s": "pump_auto_seconds", "soak_min": "soak_minutes"}
        return set_thresholds(reason=reason, **{mapping.get(k, k): v for k, v in args.items()})
    if tool == "apply_crop_profile":
        return apply_crop_profile(args["crop"], reason)
    if tool == "set_irrigation_hold":
        return set_irrigation_hold(args["hours"], reason)
    if tool == "control_pump":
        return control_pump(args.get("action", "ON"), reason, args.get("duration_seconds", 0))
    if tool == "control_fan":
        return control_fan(args.get("action", "ON"), reason)
    if tool == "get_device_config":
        return get_device_config()
    return f"Autopilot không tự chạy tool {tool}."


def run_autopilot_cycle(execute: bool = False, max_risk: str = "low", hours: float = 6) -> dict:
    report = _diagnose(hours)
    st = _load_state()
    now = time.time()
    max_r = RISK_ORDER.get(max_risk, 0)
    cfg = report["device"]
    relay_ok = report["device"]["mode"] == "MANUAL" or bool(cfg.get("ai_ctrl"))
    plan, done, need_human = [], [], []
    merged_thresholds: dict = {}
    for f in report["findings"]:
        fix = f.get("fix")
        if not fix:
            if f["severity"] != "info":
                need_human.append(f"{f['title']}: {f['suggestion']}")
            continue
        risk = RISK_ORDER.get(f.get("risk") or "high", 2)
        item = {"code": f["code"], "tool": fix["tool"], "args": fix["args"], "risk": f["risk"], "why": f["evidence"]}
        if fix["tool"] in ("control_pump", "control_fan") and not relay_ok:
            item["status"] = "bỏ qua: AUTO chưa bật ai_ctrl, ESP32 tự xử lý theo ngưỡng"
        elif risk > max_r or fix["tool"] in ("unlock_pump", "set_ai_control"):
            item["status"] = "cần người vận hành duyệt"
            need_human.append(f"{f['title']}: {f['suggestion']} (đề xuất {fix['tool']} {fix['args']})")
        else:
            last = st["last_fix"].get(f["code"], 0)
            cool = FIX_COOLDOWN_H.get(fix["tool"], 6) * 3600
            if now - last < cool:
                item["status"] = f"đang trong thời gian chờ, đã xử lý cách đây {round((now - last) / 60)} phút"
            elif fix["tool"] == "set_thresholds":
                merged_thresholds.update(fix["args"])
                item["status"] = "gộp vào lần đổi ngưỡng"
            else:
                item["status"] = "sẵn sàng"
        plan.append(item)

    if execute:
        if merged_thresholds:
            reason = "autopilot: " + ", ".join(i["code"] for i in plan if i["status"] == "gộp vào lần đổi ngưỡng")
            res = _execute_fix({"tool": "set_thresholds", "args": merged_thresholds}, reason)
            done.append({"tool": "set_thresholds", "args": merged_thresholds, "result": res})
            for i in plan:
                if i["status"] == "gộp vào lần đổi ngưỡng":
                    st["last_fix"][i["code"]] = now
                    i["status"] = "đã thực hiện"
        for i in plan:
            if i["status"] == "sẵn sàng":
                res = _execute_fix({"tool": i["tool"], "args": i["args"]}, f"autopilot: {i['code']} ({i['why']})")
                done.append({"tool": i["tool"], "args": i["args"], "result": res})
                st["last_fix"][i["code"]] = now
                i["status"] = "đã thực hiện"
        for h in need_human[:2]:
            _publish("alerts", f"[CAN DUYET] {h}"[:250])
        _save_state(st)
        _log_action("autopilot", {"health": report["health_score"], "done": [d["tool"] for d in done]})
    return {"health_score": report["health_score"], "device": report["device"],
            "crop_profile": report["crop_profile"], "current": report["current"],
            "estimates": report["estimates"], "executed": execute, "max_risk": max_risk,
            "plan": plan, "actions_done": done, "needs_operator": need_human,
            "findings": [{k: f[k] for k in ("severity", "code", "title", "evidence", "suggestion")}
                         for f in report["findings"]]}


@mcp.tool()
def run_autopilot(execute: bool = False, max_risk: str = "low", hours: float = 6) -> str:
    """Một vòng tự vận hành: chẩn đoán, lập kế hoạch xử lý từng vấn đề, và (khi execute=True) tự thực hiện
    các việc có rủi ro không vượt max_risk. Việc rủi ro cao (mở khóa bơm, bật ai_ctrl) luôn chuyển cho
    người vận hành duyệt qua Dashboard. Có thời gian chờ để không chỉnh lặp lại cùng một vấn đề.
    Args:
        execute: False chỉ lập kế hoạch (xem trước), True thực hiện luôn
        max_risk: 'low' (đổi ngưỡng nhỏ, hoãn tưới) hoặc 'medium' (thêm áp hồ sơ cây, bật bơm/quạt)
        hours: khoảng dữ liệu phân tích
    """
    return json.dumps(run_autopilot_cycle(execute, max_risk, hours), ensure_ascii=False, indent=2, default=str)


# ============================== CHẠY TỪ DÒNG LỆNH ==============================
def self_check() -> int:
    """Chạy: python mcp_greenhouse_server.py --check  (kiểm tra cấu hình rồi thoát)."""
    ok = True
    print(f"Adafruit user : {AIO_USER}")
    print(f"Khoa AIO      : {'da dien' if AIO_KEY and not AIO_KEY.startswith('YOUR_') else 'CHUA DIEN'}")
    start_mqtt()
    if _mqtt_connected.wait(timeout=15):
        print("MQTT          : ket noi Adafruit IO thanh cong")
        time.sleep(4)  # chờ nhận giá trị gần nhất của các feed
        print("So lieu nhan duoc:")
        print(json.dumps(_snapshot(), ensure_ascii=False, indent=2))
        ok_cfg, msg, cfg = _send_config({"get": 1}, wait_s=10)
        print("ESP32 cau hinh:", "OK, firmware " + str(cfg.get("fw")) if cfg else msg)
    else:
        ok = False
        print("MQTT          : KHONG ket noi duoc (kiem tra AIO_USERNAME, AIO_KEY, mang)")
    weather = _safe_forecast(6)
    if "error" in weather:
        print("Thoi tiet     : loi -", weather["error"])
        print("                (khoa OpenWeatherMap moi tao can toi da 2 gio de kich hoat)")
    else:
        print(f"Thoi tiet     : OK, {weather['city']}, mua sap toi = {weather['rain_expected']}")
    return 0 if ok else 1


if __name__ == "__main__":
    if "--check" in sys.argv or "--diagnose" in sys.argv:
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
        if "--check" in sys.argv:
            sys.exit(self_check())
        start_mqtt()
        _mqtt_connected.wait(timeout=15)
        time.sleep(4)
        print(json.dumps(_diagnose(6), ensure_ascii=False, indent=2, default=str))
        sys.exit(0)
    log.info("Khởi chạy MCP Server nhà kính, broker %s:%s, nhóm feed %s", MQTT_BROKER, MQTT_PORT, FEED_GROUP)
    start_mqtt()
    mcp.run()
