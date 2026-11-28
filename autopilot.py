"""
autopilot.py · Cho AI tự vận hành nhà kính theo chu kỳ, không cần mở chat.

Mỗi chu kỳ: chẩn đoán (diagnose), lập kế hoạch, tự thực hiện việc rủi ro thấp
(đổi ngưỡng nhỏ trong giới hạn an toàn, hoãn tưới khi sắp mưa), đẩy việc rủi ro cao lên Dashboard chờ duyệt.
Nhật ký ghi vào autopilot_log.jsonl cạnh file này.

Chạy:  python autopilot.py                 (mặc định 30 phút một vòng, mức rủi ro low)
       python autopilot.py --once          (chạy một vòng rồi thoát)
       python autopilot.py --dry-run       (chỉ lập kế hoạch, không thực hiện)
Tùy chỉnh trong greenhouse.env: AUTOPILOT_INTERVAL_MIN=30, AUTOPILOT_MAX_RISK=low (hoặc medium)
"""
import json
import os
import sys
import time

import mcp_greenhouse_server as gh

INTERVAL_MIN = float(os.getenv("AUTOPILOT_INTERVAL_MIN", "30"))
MAX_RISK = os.getenv("AUTOPILOT_MAX_RISK", "low")


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    once, dry = "--once" in sys.argv, "--dry-run" in sys.argv
    gh.start_mqtt()
    if not gh._mqtt_connected.wait(timeout=20):
        print("Khong ket noi duoc MQTT, kiem tra greenhouse.env")
        return 1
    time.sleep(5)  # nhận giá trị gần nhất của các feed
    print(f"Autopilot chay: {INTERVAL_MIN:g} phut/vong, muc rui ro {MAX_RISK}, {'XEM TRUOC' if dry else 'THUC HIEN'}")
    while True:
        try:
            r = gh.run_autopilot_cycle(execute=not dry, max_risk=MAX_RISK)
            print(time.strftime("\n[%H:%M:%S]"), f"Suc khoe {r['health_score']}/100,",
                  f"{len(r['findings'])} van de, da xu ly {len(r['actions_done'])}")
            for f in r["findings"]:
                print(f"  [{f['severity']}] {f['title']}: {f['evidence']}")
            for a in r["actions_done"]:
                print(f"  -> {a['tool']} {json.dumps(a['args'], ensure_ascii=False)}")
            for h in r["needs_operator"]:
                print(f"  ! Can nguoi van hanh: {h}")
        except Exception as e:  # không để một lỗi làm dừng autopilot
            print("Loi vong autopilot:", e)
        if once:
            return 0
        time.sleep(INTERVAL_MIN * 60)


if __name__ == "__main__":
    sys.exit(main())
