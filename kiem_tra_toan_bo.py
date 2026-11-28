# -*- coding: utf-8 -*-
"""Kiểm thử tích hợp toàn chuỗi AI-MCP trên mạch thật (13 mục).

Chạy:  python kiem_tra_toan_bo.py
Yêu cầu: ESP32 đang chạy firmware 2.0-ai và đã kết nối Adafruit IO; tệp greenhouse.env đã điền khóa.
Chương trình không in khóa bí mật. Kết quả lưu thêm vào ket_qua_kiem_tra.txt.
"""
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

import requests  # noqa: E402
import mcp_greenhouse_server as S  # noqa: E402

INO = os.path.join(HERE, "..", "ESP32_Smart_Greenhouse_Final", "ESP32_Smart_Greenhouse_Final.ino")
LINES, RESULTS = [], []


def out(text=""):
    print(text, flush=True)
    LINES.append(text)


def check(name, ok, detail=""):
    RESULTS.append(bool(ok))
    out(f"[{'OK ' if ok else 'LOI'}] {name}" + (f": {detail}" if detail else ""))
    return ok


def key_valid(user, key):
    try:
        r = requests.get(f"{S.AIO_REST}/{user}/feeds", headers={"X-AIO-Key": key}, timeout=10)
        return r.status_code == 200, f"HTTP {r.status_code}"
    except Exception as e:
        return False, type(e).__name__


def ino_credentials():
    try:
        src = open(INO, encoding="utf-8", errors="replace").read()
    except OSError:
        return None, None
    u = re.search(r'AIO_USER\s*=\s*"([^"]*)"', src)
    k = re.search(r'AIO_KEY\s*=\s*"([^"]*)"', src)
    return (u.group(1) if u else None), (k.group(1) if k else None)


def main():
    out(f"=== KIEM TRA TOAN BO HE THONG NHA KINH AI-MCP ({time.strftime('%Y-%m-%d %H:%M:%S')}) ===")

    # 1. Khóa của MCP Server
    ok, d = key_valid(S.AIO_USER, S.AIO_KEY)
    check("Adafruit IO chap nhan khoa cua MCP Server (greenhouse.env)", ok, d)

    # 2. Khóa trong firmware ESP32
    u, k = ino_credentials()
    if not k or k.startswith(("YOUR_", "DIEN_")):
        check("Adafruit IO chap nhan khoa trong firmware ESP32", False, "tep .ino chua dien khoa")
    else:
        ok, d = key_valid(u or S.AIO_USER, k)
        check("Adafruit IO chap nhan khoa trong firmware ESP32", ok, d)

    # 3. Khóa đã điền
    filled = bool(S.AIO_KEY) and not S.AIO_KEY.startswith("YOUR_") and len(S.AIO_KEY) >= 20
    check("Khoa trong greenhouse.env da duoc dien (khong con gia tri mau)", filled)

    # 4. Kết nối MQTT
    S.start_mqtt()
    if not check("MCP Server ket noi MQTT Adafruit IO", S._mqtt_connected.wait(timeout=20)):
        return finish()

    # 5. Số liệu cảm biến
    time.sleep(6)
    snap = S._snapshot()
    vals = [snap.get(x) for x in ("temperature_c", "humidity_percent", "soil_moisture_percent", "light_lux")]
    check("Nhan so lieu cam bien tu Adafruit IO", all(v is not None for v in vals),
          f"T={vals[0]} H={vals[1]} Dat={vals[2]} Lux={vals[3]} che do={snap.get('mode')}")

    # 6. ESP32 trả lời kênh cấu hình
    ok, msg, cfg = S._send_config({"get": 1}, wait_s=12)
    if not check("ESP32 tra loi kenh cau hinh (firmware 2.0-ai online)", ok and cfg is not None,
                 f"fw {cfg.get('fw')}, ho so {cfg.get('profile')}, che do {cfg.get('mode')}" if cfg else msg):
        cfg = None

    # 7 và 8. AI ghi ngưỡng rồi trả lại
    if cfg and cfg.get("soak_min") is not None:
        old = int(cfg["soak_min"])
        new = old + 1 if old < 60 else old - 1
        r = S._apply_thresholds({"soak_min": new}, "kiem tra tu dong: ghi thu", enforce_step=True)
        got = (r.get("config") or {}).get("soak_min")
        check("AI ghi nguong xuong ESP32 (doi thu soak_min)", r.get("ok") and got == new, f"{old} -> {got}")
        time.sleep(3)
        r = S._apply_thresholds({"soak_min": old}, "kiem tra tu dong: tra lai", enforce_step=True)
        got = (r.get("config") or {}).get("soak_min")
        check("Tra lai nguong cu", r.get("ok") and got == old, f"soak_min = {got}")
    else:
        check("AI ghi nguong xuong ESP32 (doi thu soak_min)", False, "chua doc duoc cau hinh ESP32")
        check("Tra lai nguong cu", False, "bo qua vi muc truoc loi")

    # 9. Chặn ngưỡng vượt giới hạn an toàn
    r = S._apply_thresholds({"fan_on_t": 45}, "kiem tra tu dong: vuot gioi han", enforce_step=True)
    check("Chan nguong vuot gioi han an toan", not r.get("ok"), r.get("message", ""))

    # 10. Lịch sử REST
    pts, src = S._history("temp", 2)
    check("Doc lich su (Adafruit IO REST)", len(pts) > 0, f"{len(pts)} diem, nguon {src}")

    # 11. Dự báo thời tiết
    w = S._safe_forecast(6)
    check("Du bao thoi tiet OpenWeatherMap", "error" not in w,
          w.get("error") or f"{w.get('city')}, mua sap toi = {w.get('rain_expected')}")

    # 12. Chẩn đoán
    rep = S._diagnose(6)
    check("Chan doan he thong", rep.get("health_score") is not None, f"suc khoe {rep.get('health_score')}/100")
    for f in rep.get("findings", [])[:5]:
        out(f"      [{f.get('severity')}] {f.get('title')}: {f.get('evidence')}")

    # 13. Autopilot xem trước
    plan = S.run_autopilot_cycle(execute=False)
    check("Autopilot (xem truoc, khong thuc hien)", isinstance(plan.get("plan"), list),
          f"{len(plan.get('plan', []))} viec trong ke hoach")
    for i in plan.get("plan", [])[:5]:
        out(f"      {i.get('code')}: {i.get('tool')} {i.get('args')} -> {i.get('status')}")
    return finish()


def finish():
    out("")
    out(f"=== KET QUA: {sum(RESULTS)}/13 muc dat ===")
    path = os.path.join(HERE, "ket_qua_kiem_tra.txt")
    try:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write("\n".join(LINES) + "\n")
        print(f"\nKet qua da luu trong {os.path.basename(path)}")
    except OSError:
        pass
    return 0 if sum(RESULTS) == 13 else 1


if __name__ == "__main__":
    code = main()
    try:
        if S._client is not None:
            S._client.loop_stop()
            S._client.disconnect()
    except Exception:
        pass
    sys.exit(code)
