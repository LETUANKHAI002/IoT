/*
 * =====================================================================================
 *  ESP32_Smart_Greenhouse_Final.ino
 *  HỆ THỐNG NHÀ KÍNH THÔNG MINH IoT TÍCH HỢP AI-MCP · BẢN HOÀN CHỈNH KHỚP PHẦN CỨNG THỰC TẾ
 * =====================================================================================
 *  Phần cứng:
 *    ESP32 DevKit V1 30 chân, cấp 5V vào VIN từ LM2596 (12V xuống 5.00V)
 *    Module relay 4 kênh 12V (SRD-12VDC-SL-C), opto, jumper S1..S4 đặt ở HIGH
 *        DC+ và DC- của module lấy từ BUS 12V và STAR GND
 *    DHT22 dạng module 3 chân (có sẵn trở kéo lên), BH1750 (I2C 0x23)
 *    Cảm biến ẩm đất điện dung v1.2 (TLC555, cấp 3.3V)
 *    LCD IPS 1.14" ST7789V 135x240 (TFT_eSPI, xem file TFT_eSPI_User_Setup.h)
 *    Còi chủ động 5V đóng cắt qua relay K4, công tắc AUTO/MANUAL, nút chuyển trang
 *
 *  Bảng chân:
 *    DHT22 DATA ........ GPIO 4        Ẩm đất AOUT ....... GPIO 34 (ADC1_CH6)
 *    BH1750 SDA/SCL .... GPIO 21/22    LCD SCLK/MOSI ..... GPIO 18/23
 *    LCD RES/DC/CS ..... GPIO 5/16/17  LCD BLK ........... nối thẳng 3.3V
 *    Relay IN1 bơm ..... GPIO 26       Relay IN2 quạt .... GPIO 27
 *    Relay IN3 đèn ..... GPIO 14       Relay IN4 còi ..... GPIO 25
 *    Công tắc AUTO/MAN . GPIO 32 (INPUT_PULLUP, hở = AUTO, nối GND = MANUAL)
 *    Nút chuyển trang .. GPIO 33 (nối GND, nối 3.3V hoặc module nút đều được, firmware tự nhận)
 *
 *  Nguyên tắc vận hành:
 *    AUTO   : ESP32 tự quyết theo bộ ngưỡng đang chạy (tưới theo ẩm đất, quạt theo nhiệt ẩm, đèn theo lux).
 *             Bộ ngưỡng do AI đổi được từ xa (MQTT), lưu vào flash NVS, luôn bị kẹp trong giới hạn an toàn.
 *             Bật "ai_ctrl": AI ra lệnh relay ngay cả ở AUTO, lệnh giữ hiệu lực override_min phút rồi AUTO quyết lại.
 *    MANUAL : Relay làm theo lệnh từ Dashboard hoặc AI Agent (qua MCP Server).
 *    FAIL-SAFE (luôn chạy, kể cả mất mạng, AI không tắt được):
 *             bơm luôn có thời gian tự ngắt; quá 36°C bật quạt cưỡng bức; quá 40°C hú còi;
 *             3 lần tưới hết giờ mà đất không ẩm lên thì khóa bơm (chống chạy khô).
 *
 *  Kênh cấu hình AI (feed rain-hold):
 *    "6"                         hoãn tưới 6 giờ (kiểu cũ, "0" để hủy)
 *    {"soil_low":50,"soil_high":70,"profile":"ca-chua"}   đổi ngưỡng, ESP32 kẹp vào vùng an toàn
 *    {"get":1}                   ESP32 gửi lại cấu hình và tình trạng lên feed alerts dạng "CFG {...}"
 *    Các khóa khác: fan_on_t, fan_off_t, fan_on_h, fan_off_h, lux_low, lux_high, light_start, light_end,
 *    pump_auto_s, soak_min, ai_ctrl, override_min, hold_h, reset, unlock_pump, clear_override
 *
 *  Thư viện (Arduino Library Manager): PubSubClient (Nick O'Leary), DHT sensor library và
 *  Adafruit Unified Sensor (Adafruit), BH1750 (Christopher Laws), TFT_eSPI (Bodmer).
 *  Board: "ESP32 Dev Module" (arduino-esp32 2.0.x hoặc 3.x).
 * =====================================================================================
 */

#include <WiFi.h>
#include <PubSubClient.h>
#include <DHT.h>
#include <Wire.h>
#include <BH1750.h>
#include <SPI.h>
#include <TFT_eSPI.h>
#include <time.h>
#include <Preferences.h>

#if !defined(ST7789_DRIVER)
#warning "TFT_eSPI chua cau hinh ST7789: chep noi dung TFT_eSPI_User_Setup.h vao thu vien TFT_eSPI"
#endif

// =====================================================================================
// 1. CẤU HÌNH NGƯỜI DÙNG (sửa trước khi nạp)
// =====================================================================================
const char* WIFI_SSID   = "DIEN_VAO_DAY";
const char* WIFI_PASS   = "DIEN_VAO_DAY";

const char* MQTT_SERVER = "io.adafruit.com";
const uint16_t MQTT_PORT = 1883;
const char* AIO_USER    = "DIEN_VAO_DAY";     // tên đăng nhập Adafruit IO
const char* AIO_KEY     = "DIEN_VAO_DAY";  // Active Key trong mục "My Key"
#define FEED_GROUP "smart-greenhouse"               // nhóm feed trên Adafruit IO

#define FW_VERSION "2.0-ai"

// Ngưỡng điều khiển tự động: GIÁ TRỊ MẶC ĐỊNH. Ngưỡng đang chạy nằm trong biến cfg (AI đổi được, lưu flash).
const float SOIL_DRY_PCT      = 45.0;  // ẩm đất dưới mức này thì bắt đầu tưới
const float SOIL_WET_PCT      = 65.0;  // đạt mức này thì dừng tưới
const float FAN_ON_TEMP       = 35.0;  // bật quạt khi nóng hơn
const float FAN_ON_HUM        = 85.0;  // hoặc ẩm không khí cao hơn
const float FAN_OFF_TEMP      = 31.0;  // tắt quạt khi mát hơn
const float FAN_OFF_HUM       = 70.0;  // và khô hơn
const float FAILSAFE_FAN_TEMP = 36.0;  // bật quạt cưỡng bức ở mọi chế độ
const float ALARM_TEMP        = 40.0;  // hú còi
const float LUX_LOW           = 2000;  // trời tối hơn mức này thì bật đèn (trong khung giờ ban ngày)
const float LUX_HIGH          = 6000;  // sáng hơn mức này thì tắt đèn (đặt BH1750 không nhìn thẳng vào đèn)
const int   LIGHT_START_HOUR  = 6;     // khung giờ cho phép bật đèn bổ sung
const int   LIGHT_END_HOUR    = 18;

// Hiệu chuẩn cảm biến ẩm đất: đo analogRead khi để ngoài không khí và khi nhúng nước
const int SOIL_RAW_DRY = 3200;
const int SOIL_RAW_WET = 1400;

// Chu kỳ thời gian (ms)
const unsigned long PUMP_MAX_MS    = 45000UL;        // AUTO: bơm chạy liên tục tối đa (mặc định)
// MANUAL: thời gian tưới tùy chỉnh từ Dashboard hoặc AI (feed pump nhận số giây, ví dụ "120")
const unsigned long PUMP_MANUAL_DEFAULT_S = 60;      // bấm Toggle ON (không kèm số giây) thì tưới 60 giây
const unsigned long PUMP_MANUAL_MIN_S     = 5;       // lệnh ngắn hơn được nâng lên 5 giây
const unsigned long PUMP_MANUAL_MAX_S     = 600;     // giới hạn an toàn 10 phút cho mỗi lần tưới tay
const unsigned long SOAK_MS        = 5UL * 60000UL;  // chờ nước ngấm trước khi xét tưới lần sau (mặc định)
const unsigned long SENSOR_MS      = 2000;           // đọc cảm biến
const unsigned long TFT_MS         = 1000;           // làm mới màn hình
const unsigned long PUBLISH_MS     = 15000;          // gửi số liệu (Adafruit IO miễn phí giới hạn 30 điểm/phút)
const unsigned long WIFI_RETRY_MS  = 10000;
const unsigned long MQTT_RETRY_MS  = 5000;
const unsigned long ALERT_GAP_MS   = 10000;          // giãn cách gửi cảnh báo
const uint8_t       MAX_DRY_RUNS   = 3;              // số lần tưới hết giờ liên tiếp trước khi khóa bơm
const unsigned long CFG_REPORT_MS  = 5UL * 60000UL;  // định kỳ gửi cấu hình và tình trạng cho AI

// =====================================================================================
// 2. CHÂN NGOẠI VI
// =====================================================================================
#define DHTPIN        4
#define DHTTYPE       DHT22
#define PIN_SOIL      34
#define RELAY_PUMP    26
#define RELAY_FAN     27
#define RELAY_LIGHT   14
#define PIN_BUZZER    25   // IN4 của relay, K4 đóng cắt 5V cho còi
#define PIN_AUTO_SW   32
#define PIN_PAGE_BTN  33

// Relay 12V đặt jumper High: mức HIGH là đóng tiếp điểm
#define RELAY_ON      HIGH
#define RELAY_OFF     LOW

// =====================================================================================
// 3. ĐỐI TƯỢNG VÀ TRẠNG THÁI
// =====================================================================================
DHT dht(DHTPIN, DHTTYPE);
BH1750 lightMeter;
TFT_eSPI tft = TFT_eSPI();
WiFiClient netClient;
PubSubClient mqtt(netClient);

String tTemp, tHum, tSoil, tLux, tPump, tFan, tLight, tMode, tRainHold, tAlerts;

struct Readings {
  float temp = NAN, hum = NAN, soil = NAN, lux = NAN;
  int   soilRaw = 0;
  bool  dhtOk = false, luxOk = false;
} rd;

bool autoMode = true;
bool pumpOn = false, fanOn = false, lightOn = false;
unsigned long pumpStartMs = 0, pumpStopMs = 0;
unsigned long pumpLimitMs = PUMP_MAX_MS;  // thời lượng của lần tưới hiện tại
bool everPumped = false;
uint8_t dryRuns = 0;
bool pumpFault = false;

bool rainHold = false;
unsigned long rainHoldStartMs = 0, rainHoldDurMs = 0;

bool tempAlarm = false;
unsigned long beepUntilMs = 0;

// cờ báo trạng thái cần gửi lên MQTT
enum : uint8_t { ST_PUMP = 1, ST_FAN = 2, ST_LIGHT = 4, ST_MODE = 8, ST_ALL = 15 };
uint8_t statePending = ST_ALL;

String lastAlert = "Khoi dong";
unsigned long lastAlertPubMs = 0;
bool alertPending = false;

uint8_t page = 0;
bool needFrame = true;

// Nút chuyển trang được quét bởi một task FreeRTOS riêng (10 ms/lần) nên không bị lỡ
// khi vòng loop() đang bận kết nối Wi-Fi/MQTT. Task tự nhận ra kiểu đấu nút:
// nối GND, nối 3.3V, hay module nút có chân OUT.
volatile uint8_t btnPressCount = 0;
volatile int8_t  btnRawState = -1;   // -1: chân thả nổi (nút đang hở), 0 hoặc 1: bị kéo cứng về mức đó
volatile int8_t  btnIdleState = -1;  // trạng thái lúc không bấm, học khi khởi động
bool timeConfigured = false;

unsigned long lastSensorMs = 0, lastTftMs = 0, lastPubMs = 0, lastWifiTryMs = 0, lastMqttTryMs = 0;

// ---- Cấu hình chạy (runtime config): AI đổi qua MQTT, lưu flash NVS, luôn bị kẹp trong giới hạn an toàn ----
struct Config {
  uint16_t magic;
  float soilLow, soilHigh;      // tưới khi đất dưới soilLow, dừng khi đạt soilHigh (%)
  float fanOnT, fanOffT;        // quạt bật trên fanOnT, tắt dưới fanOffT (°C)
  float fanOnH, fanOffH;        // hoặc ẩm không khí trên fanOnH, tắt khi dưới fanOffH (%)
  float luxLow, luxHigh;        // đèn bật dưới luxLow, tắt trên luxHigh (lux)
  int8_t lightStart, lightEnd;  // khung giờ cho phép bật đèn bổ sung
  uint16_t pumpAutoS;           // AUTO: bơm chạy liên tục tối đa (giây)
  uint16_t soakMin;             // chờ nước ngấm giữa hai lần tưới (phút)
  uint8_t aiCtrl;               // 1: cho AI ra lệnh relay cả ở AUTO
  uint16_t ovrMin;              // lệnh AI ở AUTO giữ hiệu lực bao nhiêu phút
  char profile[24];             // tên hồ sơ cây trồng đang áp dụng
};
const uint16_t CFG_MAGIC = 0xA1C2;  // đổi số này nếu sửa cấu trúc Config
Config cfg;
Preferences prefs;

bool cfgReportPending = true;
String cfgReportSrc = "boot", cfgReportNote = "";
unsigned long lastCfgPubMs = 0, lastCfgPeriodicMs = 0;

// Ghi đè của AI ở chế độ AUTO: 0 bơm, 1 quạt, 2 đèn
bool ovrOn[3] = {false, false, false};
unsigned long ovrStartMs[3] = {0, 0, 0};
bool pumpByCmd = false;  // lần bơm hiện tại do lệnh từ xa (không tính là chạy khô)

// Chống vọng lệnh: ESP32 gửi "ON"/"OFF" lên feed rồi nhận lại chính nó
String lastPubVal[3];
unsigned long lastPubAt[3] = {0, 0, 0};

// =====================================================================================
// 4. TIỆN ÍCH
// =====================================================================================
String feedTopic(const char* key) {
  return String(AIO_USER) + "/feeds/" + FEED_GROUP + "." + key;
}

bool rainHoldActive() {
  if (rainHold && (millis() - rainHoldStartMs >= rainHoldDurMs)) rainHold = false;
  return rainHold;
}

unsigned long rainHoldLeftMin() {
  if (!rainHoldActive()) return 0;
  return (rainHoldDurMs - (millis() - rainHoldStartMs)) / 60000UL;
}

bool isDaytime() {
  struct tm t;
  if (!getLocalTime(&t, 0)) return true;  // chưa đồng bộ giờ: chỉ dựa vào lux
  return t.tm_hour >= cfg.lightStart && t.tm_hour < cfg.lightEnd;
}

void beep(unsigned long ms) { beepUntilMs = millis() + ms; }

void raiseAlert(const String& msg) {
  lastAlert = msg;
  alertPending = true;
  Serial.println("[ALERT] " + msg);
}

// ---- Cấu hình chạy ----
void cfgDefaults(Config& c) {
  c.magic = CFG_MAGIC;
  c.soilLow = SOIL_DRY_PCT;   c.soilHigh = SOIL_WET_PCT;
  c.fanOnT = FAN_ON_TEMP;     c.fanOffT = FAN_OFF_TEMP;
  c.fanOnH = FAN_ON_HUM;      c.fanOffH = FAN_OFF_HUM;
  c.luxLow = LUX_LOW;         c.luxHigh = LUX_HIGH;
  c.lightStart = LIGHT_START_HOUR; c.lightEnd = LIGHT_END_HOUR;
  c.pumpAutoS = PUMP_MAX_MS / 1000UL;
  c.soakMin = SOAK_MS / 60000UL;
  c.aiCtrl = 0;
  c.ovrMin = 30;
  strlcpy(c.profile, "mac-dinh", sizeof(c.profile));
}

bool clampF(float& v, float lo, float hi) {
  float o = v;
  if (isnan(v)) v = lo;
  v = constrain(v, lo, hi);
  return v != o;
}

template <typename T>
bool clampI(T& v, long lo, long hi) {
  long o = (long)v;
  long n = constrain(o, lo, hi);
  v = (T)n;
  return n != o;
}

// Giới hạn an toàn cứng: AI gửi số nào cũng bị kẹp về vùng này. Trả về danh sách khóa đã bị sửa.
String sanitizeCfg(Config& c) {
  String k;
  auto mark = [&k](bool changed, const char* name) {
    if (!changed) return;
    if (k.length()) k += ',';
    k += name;
  };
  mark(clampF(c.soilLow, 15, 85), "soil_low");
  mark(clampF(c.soilHigh, c.soilLow + 5, 95), "soil_high");
  mark(clampF(c.fanOnT, 22, FAILSAFE_FAN_TEMP), "fan_on_t");
  mark(clampF(c.fanOffT, 18, c.fanOnT - 1), "fan_off_t");
  mark(clampF(c.fanOnH, 50, 98), "fan_on_h");
  mark(clampF(c.fanOffH, 30, c.fanOnH - 5), "fan_off_h");
  mark(clampF(c.luxLow, 0, 30000), "lux_low");
  mark(clampF(c.luxHigh, c.luxLow + 500, 60000), "lux_high");
  mark(clampI(c.lightStart, 0, 23), "light_start");
  mark(clampI(c.lightEnd, c.lightStart + 1, 24), "light_end");
  mark(clampI(c.pumpAutoS, 10, 120), "pump_auto_s");
  mark(clampI(c.soakMin, 1, 60), "soak_min");
  mark(clampI(c.aiCtrl, 0, 1), "ai_ctrl");
  mark(clampI(c.ovrMin, 5, 240), "override_min");
  c.profile[sizeof(c.profile) - 1] = 0;
  return k;
}

void loadCfg() {
  cfgDefaults(cfg);
  prefs.begin("greenhouse", false);
  Config tmp;
  if (prefs.getBytesLength("cfg") == sizeof(Config) &&
      prefs.getBytes("cfg", &tmp, sizeof(Config)) == sizeof(Config) && tmp.magic == CFG_MAGIC) {
    cfg = tmp;
    sanitizeCfg(cfg);
    Serial.printf("[CFG] Nap nguong tu flash, ho so %s\n", cfg.profile);
  } else {
    Serial.println("[CFG] Dung nguong mac dinh");
  }
}

void saveCfg() { prefs.putBytes("cfg", &cfg, sizeof(Config)); }

void requestCfgReport(const char* src, const String& note = "") {
  cfgReportSrc = src;
  cfgReportNote = note;
  cfgReportPending = true;
}

// ---- Ghi đè của AI ở AUTO ----
bool ovrActive(int i) {
  if (ovrOn[i] && millis() - ovrStartMs[i] >= (unsigned long)cfg.ovrMin * 60000UL) {
    ovrOn[i] = false;
    Serial.printf("[AI] Het thoi gian ghi de thiet bi %d, AUTO quyet lai\n", i);
  }
  return ovrOn[i];
}

unsigned long ovrLeftMin(int i) {
  if (!ovrActive(i)) return 0;
  return ((unsigned long)cfg.ovrMin * 60000UL - (millis() - ovrStartMs[i])) / 60000UL + 1;
}

void clearOverrides() { ovrOn[0] = ovrOn[1] = ovrOn[2] = false; }

// ---- Đọc JSON phẳng (không cần thư viện): {"khoa":so,"khoa2":"chuoi"} ----
int jsonFind(const String& s, const char* key) {
  String pat = String("\"") + key + "\"";
  int i = s.indexOf(pat);
  if (i < 0) return -1;
  i = s.indexOf(':', i + pat.length());
  if (i < 0) return -1;
  i++;
  while (i < (int)s.length() && s[i] == ' ') i++;
  return i < (int)s.length() ? i : -1;
}

bool jsonNum(const String& s, const char* key, float& out) {
  int i = jsonFind(s, key);
  if (i < 0) return false;
  if (s[i] == '"') i++;
  if (s.startsWith("true", i)) { out = 1; return true; }
  if (s.startsWith("false", i)) { out = 0; return true; }
  char c = s[i];
  if (!((c >= '0' && c <= '9') || c == '-' || c == '.')) return false;
  out = s.substring(i, i + 16).toFloat();
  return true;
}

bool jsonStr(const String& s, const char* key, char* out, size_t n) {
  int i = jsonFind(s, key);
  if (i < 0 || s[i] != '"') return false;
  int j = s.indexOf('"', i + 1);
  if (j < 0) return false;
  String v = s.substring(i + 1, j);
  v.toLowerCase();
  String clean;
  for (unsigned int k = 0; k < v.length() && clean.length() < n - 1; k++) {
    char c = v[k];
    bool ok = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_';
    clean += ok ? c : '-';
  }
  if (!clean.length()) return false;
  strlcpy(out, clean.c_str(), n);
  return true;
}

int roundTo(float v, int lo, int hi) { return constrain((int)lroundf(v), lo, hi); }

// =====================================================================================
// 5. ĐIỀU KHIỂN CƠ CẤU CHẤP HÀNH
// =====================================================================================
void setPump(bool on) {
  if (on && pumpFault && autoMode) return;  // đang khóa bơm do chạy khô
  if (on == pumpOn) return;
  pumpOn = on;
  if (on) {
    pumpStartMs = millis();
    pumpLimitMs = autoMode ? (unsigned long)cfg.pumpAutoS * 1000UL : PUMP_MANUAL_DEFAULT_S * 1000UL;
    pumpByCmd = false;
  }
  else    { pumpStopMs = millis(); everPumped = true; }
  digitalWrite(RELAY_PUMP, on ? RELAY_ON : RELAY_OFF);
  statePending |= ST_PUMP;
  Serial.printf("[ACT] Bom %s\n", on ? "ON" : "OFF");
}

// Tưới tay trong một khoảng thời gian (giây). Đang tưới thì tính lại từ lúc nhận lệnh mới.
void startPumpFor(unsigned long seconds) {
  seconds = constrain(seconds, PUMP_MANUAL_MIN_S, PUMP_MANUAL_MAX_S);
  if (!pumpOn) setPump(true);
  if (!pumpOn) return;  // bị chặn (khóa bơm)
  pumpStartMs = millis();
  pumpLimitMs = seconds * 1000UL;
  Serial.printf("[ACT] Tuoi tay %lus\n", seconds);
}

void setFan(bool on) {
  if (on == fanOn) return;
  fanOn = on;
  digitalWrite(RELAY_FAN, on ? RELAY_ON : RELAY_OFF);
  statePending |= ST_FAN;
  Serial.printf("[ACT] Quat %s\n", on ? "ON" : "OFF");
}

void setLight(bool on) {
  if (on == lightOn) return;
  lightOn = on;
  digitalWrite(RELAY_LIGHT, on ? RELAY_ON : RELAY_OFF);
  statePending |= ST_LIGHT;
  Serial.printf("[ACT] Den %s\n", on ? "ON" : "OFF");
}

void updateBuzzer() {
  bool on = tempAlarm || ((long)(beepUntilMs - millis()) > 0);
  digitalWrite(PIN_BUZZER, on ? HIGH : LOW);  // K4 cũng kích High: HIGH là còi kêu
}

// =====================================================================================
// 6. ĐỌC CẢM BIẾN
// =====================================================================================
void readSensors() {
  float h = dht.readHumidity();
  float t = dht.readTemperature();
  rd.dhtOk = !(isnan(h) || isnan(t));
  if (rd.dhtOk) { rd.hum = h; rd.temp = t; }

  long sum = 0;
  for (int i = 0; i < 8; i++) sum += analogRead(PIN_SOIL);
  rd.soilRaw = sum / 8;
  float pct = (float)(SOIL_RAW_DRY - rd.soilRaw) * 100.0f / (float)(SOIL_RAW_DRY - SOIL_RAW_WET);
  rd.soil = constrain(pct, 0.0f, 100.0f);

  float lx = lightMeter.readLightLevel();
  rd.luxOk = (lx >= 0);
  if (rd.luxOk) rd.lux = lx;

  Serial.printf("[SENS] T=%.1f H=%.1f Soil=%.0f%% (raw %d) Lux=%.0f %s%s | Nut33 nghi=%d hien=%d\n",
                rd.temp, rd.hum, rd.soil, rd.soilRaw, rd.lux,
                autoMode ? "AUTO" : "MANUAL", rd.dhtOk ? "" : " [DHT loi]",
                (int)btnIdleState, (int)btnRawState);
}

// =====================================================================================
// 7. LOGIC AN TOÀN VÀ TỰ ĐỘNG
// =====================================================================================
void checkPumpTimeout() {
  if (!pumpOn || millis() - pumpStartMs < pumpLimitMs) return;
  unsigned long ranS = pumpLimitMs / 1000UL;
  bool byCmd = pumpByCmd;
  setPump(false);
  beep(300);
  if (autoMode && !byCmd && rd.soil < cfg.soilHigh) {
    dryRuns++;
    if (dryRuns >= MAX_DRY_RUNS) {
      pumpFault = true;
      beep(1500);
      raiseAlert("Khoa bom: tuoi 3 lan dat khong am len, kiem tra nguon nuoc");
      return;
    }
  }
  raiseAlert((autoMode && !byCmd) ? "Bom tu ngat sau " + String(ranS) + "s (fail-safe)"
                                  : "Tuoi theo lenh xong " + String(ranS) + "s, bom da tat");
}

void failSafe() {
  if (rd.dhtOk && rd.temp > FAILSAFE_FAN_TEMP && !fanOn) {
    setFan(true);
    raiseAlert("Qua nhiet " + String(rd.temp, 1) + "C: bat quat cuong buc");
  }
  bool hot = rd.dhtOk && rd.temp > ALARM_TEMP;
  if (hot && !tempAlarm) raiseAlert("Nhiet do vuot 40C");
  tempAlarm = hot;
}

void autoControl() {
  // Thiết bị nào đang bị AI ghi đè (ai_ctrl) thì AUTO tạm không quyết, hết override_min phút sẽ quyết lại.
  // Tưới theo ẩm đất, có trễ (hysteresis), chờ ngấm và tôn trọng lệnh hoãn tưới của AI
  if (!ovrActive(0)) {
    if (!pumpOn) {
      bool soaked = !everPumped || (millis() - pumpStopMs >= (unsigned long)cfg.soakMin * 60000UL);
      if (!pumpFault && !rainHoldActive() && soaked && rd.soil < cfg.soilLow) setPump(true);
    } else if (rd.soil >= cfg.soilHigh || rainHoldActive()) {
      setPump(false);
      if (rd.soil >= cfg.soilHigh) dryRuns = 0;
    }
  }

  // Quạt theo nhiệt độ và độ ẩm không khí
  if (rd.dhtOk && !ovrActive(1)) {
    if (rd.temp > cfg.fanOnT || rd.hum > cfg.fanOnH) setFan(true);
    else if (rd.temp < cfg.fanOffT && rd.hum < cfg.fanOffH) setFan(false);
  }

  // Đèn bổ sung: chỉ trong khung giờ ban ngày và khi thiếu sáng
  if (rd.luxOk && !ovrActive(2)) {
    bool day = isDaytime();
    if (day && rd.lux < cfg.luxLow) setLight(true);
    else if (!day || rd.lux > cfg.luxHigh) setLight(false);
  }
}

// =====================================================================================
// 8. NHẬP LIỆU: CÔNG TẮC VÀ NÚT NHẤN
// =====================================================================================
void readInputs() {
  static int swStable = -1, swLast = -1;
  static unsigned long swChangeMs = 0;
  int sw = digitalRead(PIN_AUTO_SW);
  if (swStable < 0) {  // lần đọc đầu tiên lúc khởi động: nhận chế độ ngay, không chờ chống dội
    swStable = swLast = sw;
    autoMode = (sw == HIGH);
    statePending |= ST_MODE;
    Serial.printf("[MODE] %s\n", autoMode ? "AUTO" : "MANUAL");
  }
  if (sw != swLast) { swLast = sw; swChangeMs = millis(); }
  if (millis() - swChangeMs > 50 && sw != swStable) {
    swStable = sw;
    bool newAuto = (sw == HIGH);
    if (newAuto != autoMode) {
      autoMode = newAuto;
      statePending |= ST_MODE;
      if (autoMode) { pumpFault = false; dryRuns = 0; }  // gạt lại AUTO để xóa khóa bơm
      clearOverrides();
      // Đổi chế độ: tắt hết tải, chế độ mới tự quyết lại (AUTO xét ngay chu kỳ sau, MANUAL chờ lệnh)
      setPump(false); setFan(false); setLight(false);
      Serial.printf("[MODE] %s\n", autoMode ? "AUTO" : "MANUAL");
      needFrame = true;
    }
  }

  // Lấy số lần bấm do buttonTask đếm được
  uint8_t presses = __atomic_exchange_n(&btnPressCount, (uint8_t)0, __ATOMIC_SEQ_CST);
  if (presses) {
    page = (page + presses) % 3;
    needFrame = true;
    Serial.printf("[BTN] Nhan nut, chuyen sang trang %d/3\n", page + 1);
  }
}

// Đọc chân nút bằng cách đổi điện trở kéo lên rồi kéo xuống:
//   chân đi theo điện trở kéo  -> thả nổi, nút đang hở (-1)
//   chân đứng yên một mức      -> bị nút (hoặc module) kéo cứng về mức đó (0 hoặc 1)
int8_t probeButton() {
  pinMode(PIN_PAGE_BTN, INPUT_PULLUP);
  delayMicroseconds(60);
  int a = digitalRead(PIN_PAGE_BTN);
  pinMode(PIN_PAGE_BTN, INPUT_PULLDOWN);
  delayMicroseconds(60);
  int b = digitalRead(PIN_PAGE_BTN);
  pinMode(PIN_PAGE_BTN, INPUT_PULLUP);
  return (a != b) ? -1 : (int8_t)a;
}

void buttonTask(void*) {
  int8_t idle = probeButton();   // học trạng thái nghỉ (giả định lúc khởi động không ai bấm)
  btnIdleState = idle;
  bool pressed = false;
  uint8_t stable = 0;
  uint32_t pressedSince = 0;
  for (;;) {
    int8_t raw = probeButton();
    btnRawState = raw;
    bool now = (raw != idle);
    if (now != pressed) {
      if (++stable >= 3) {             // giữ ổn định 30 ms mới công nhận (chống dội)
        pressed = now;
        stable = 0;
        if (pressed) { btnPressCount++; pressedSince = millis(); }
      }
    } else {
      stable = 0;
    }
    // Giữ liền quá 5 giây: coi đó là trạng thái nghỉ mới (ví dụ lúc khởi động đang đè nút)
    if (pressed && millis() - pressedSince > 5000) {
      idle = raw;
      btnIdleState = idle;
      pressed = false;
    }
    vTaskDelay(pdMS_TO_TICKS(10));
  }
}

// =====================================================================================
// 9. MQTT
// =====================================================================================
bool parseOn(const String& m) {
  return m == "1" || m.equalsIgnoreCase("ON") || m.equalsIgnoreCase("true");
}

void applyHold(float hours) {
  hours = constrain(hours, 0.0f, 48.0f);
  if (hours > 0) {
    rainHold = true;
    rainHoldStartMs = millis();
    rainHoldDurMs = (unsigned long)(hours * 3600000.0f);
    if (autoMode && pumpOn && !ovrActive(0)) setPump(false);
    raiseAlert("Hoan tuoi " + String(hours, 1) + " gio theo de xuat AI");
  } else {
    rainHold = false;
  }
}

// Lệnh JSON từ AI trên feed rain-hold: đổi ngưỡng, bật quyền AI, mở khóa bơm, hỏi cấu hình
void handleConfigCommand(const String& js) {
  Config c;
  memcpy(&c, &cfg, sizeof(Config));
  float v;
  bool touched = false;
  if (jsonNum(js, "reset", v) && v > 0)  { cfgDefaults(c); touched = true; }
  if (jsonNum(js, "soil_low", v))        { c.soilLow = v;  touched = true; }
  if (jsonNum(js, "soil_high", v))       { c.soilHigh = v; touched = true; }
  if (jsonNum(js, "fan_on_t", v))        { c.fanOnT = v;   touched = true; }
  if (jsonNum(js, "fan_off_t", v))       { c.fanOffT = v;  touched = true; }
  if (jsonNum(js, "fan_on_h", v))        { c.fanOnH = v;   touched = true; }
  if (jsonNum(js, "fan_off_h", v))       { c.fanOffH = v;  touched = true; }
  if (jsonNum(js, "lux_low", v))         { c.luxLow = v;   touched = true; }
  if (jsonNum(js, "lux_high", v))        { c.luxHigh = v;  touched = true; }
  if (jsonNum(js, "light_start", v))     { c.lightStart = roundTo(v, -1, 100); touched = true; }
  if (jsonNum(js, "light_end", v))       { c.lightEnd = roundTo(v, -1, 100);   touched = true; }
  if (jsonNum(js, "pump_auto_s", v))     { c.pumpAutoS = roundTo(v, 0, 1000);  touched = true; }
  if (jsonNum(js, "soak_min", v))        { c.soakMin = roundTo(v, 0, 1000);    touched = true; }
  if (jsonNum(js, "ai_ctrl", v))         { c.aiCtrl = v > 0 ? 1 : 0;           touched = true; }
  if (jsonNum(js, "override_min", v))    { c.ovrMin = roundTo(v, 0, 1000);     touched = true; }
  if (jsonStr(js, "profile", c.profile, sizeof(c.profile))) touched = true;

  String clamped = sanitizeCfg(c);
  bool changed = memcmp(&c, &cfg, sizeof(Config)) != 0;
  if (changed) {
    bool aiWasOn = cfg.aiCtrl;
    memcpy(&cfg, &c, sizeof(Config));
    saveCfg();
    if (aiWasOn && !cfg.aiCtrl) clearOverrides();
    lastAlert = String("AI doi nguong, ho so ") + cfg.profile;
    needFrame = true;
    Serial.printf("[CFG] Cap nhat: dat %.0f-%.0f%%, quat %.1f/%.1fC, den %.0f-%.0flx %d-%dh, AI %s\n",
                  cfg.soilLow, cfg.soilHigh, cfg.fanOnT, cfg.fanOffT, cfg.luxLow, cfg.luxHigh,
                  cfg.lightStart, cfg.lightEnd, cfg.aiCtrl ? "BAT" : "TAT");
  }

  if (jsonNum(js, "hold_h", v)) applyHold(v);
  if (jsonNum(js, "clear_override", v) && v > 0) clearOverrides();
  if (jsonNum(js, "unlock_pump", v) && v > 0 && pumpFault) {
    pumpFault = false;
    dryRuns = 0;
    raiseAlert("AI mo khoa bom theo xac nhan cua nguoi van hanh");
  }
  requestCfgReport(changed ? "set" : (touched ? "same" : "get"), clamped);
}

void onMqttMessage(char* topic, byte* payload, unsigned int len) {
  String t(topic), msg;
  msg.reserve(len);
  for (unsigned int i = 0; i < len; i++) msg += (char)payload[i];
  msg.trim();
  Serial.printf("[MQTT] %s = %s\n", topic, msg.c_str());

  if (t == tRainHold) {
    if (msg.startsWith("{")) handleConfigCommand(msg);
    else applyHold(msg.toFloat());
    return;
  }

  int idx = -1;
  bool* actual = nullptr;
  uint8_t flag = 0;
  if (t == tPump)       { idx = 0; actual = &pumpOn;  flag = ST_PUMP; }
  else if (t == tFan)   { idx = 1; actual = &fanOn;   flag = ST_FAN; }
  else if (t == tLight) { idx = 2; actual = &lightOn; flag = ST_LIGHT; }
  if (!actual) return;

  // Bỏ qua tiếng vọng của chính trạng thái ESP32 vừa gửi (tránh tự ghi đè và lặp vô hạn)
  if (lastPubAt[idx] && millis() - lastPubAt[idx] < 15000 && msg.equalsIgnoreCase(lastPubVal[idx])) {
    lastPubAt[idx] = 0;
    return;
  }

  // Feed pump còn nhận số giây (ví dụ "120" là tưới 2 phút); "1" vẫn hiểu là ON như cũ
  long pumpSeconds = 0;
  if (t == tPump && msg.length() && isDigit(msg[0])) pumpSeconds = msg.toInt();
  bool want = parseOn(msg) || pumpSeconds > 1;

  if (autoMode && !cfg.aiCtrl) {
    // AUTO thường: bỏ qua lệnh, gửi lại trạng thái thật để nút gạt trên Dashboard khớp
    if (want != *actual) statePending |= flag;
    return;
  }
  if (autoMode) {  // AUTO có ai_ctrl: lệnh từ xa ghi đè thiết bị này trong ovrMin phút
    ovrOn[idx] = true;
    ovrStartMs[idx] = millis();
    Serial.printf("[AI] Ghi de thiet bi %d trong %u phut\n", idx, cfg.ovrMin);
  }
  if (t == tPump) {
    if (pumpSeconds > 1) startPumpFor((unsigned long)pumpSeconds);
    else if (want) { if (!pumpOn) setPump(true); }   // ON: MANUAL tưới 60 giây, AUTO theo pump_auto_s
    else setPump(false);
    if (want && pumpOn) pumpByCmd = true;
    // Báo lại "ON"/"OFF" khi lệnh là số giây (để nút Toggle khớp) hoặc khi trạng thái thật khác lệnh
    if (pumpSeconds > 1 || want != pumpOn) statePending |= ST_PUMP;
    return;
  }
  else if (t == tFan)   setFan(want);
  else                  setLight(want);
  if (want != *actual) statePending |= flag;  // bị fail-safe chặn: báo lại trạng thái thật
}

void publishCfgReport() {
  char buf[720];
  snprintf(buf, sizeof(buf),
           "CFG {\"src\":\"%s\",\"fw\":\"%s\",\"profile\":\"%s\",\"soil_low\":%g,\"soil_high\":%g,"
           "\"fan_on_t\":%g,\"fan_off_t\":%g,\"fan_on_h\":%g,\"fan_off_h\":%g,\"lux_low\":%g,\"lux_high\":%g,"
           "\"light_start\":%d,\"light_end\":%d,\"pump_auto_s\":%u,\"soak_min\":%u,\"ai_ctrl\":%u,\"override_min\":%u,"
           "\"clamped\":\"%s\",\"mode\":\"%s\",\"pump_lock\":%d,\"dry_runs\":%u,\"hold_min\":%lu,"
           "\"ovr_left_min\":[%lu,%lu,%lu],\"dht_ok\":%d,\"lux_ok\":%d,\"soil_raw\":%d,\"rssi\":%d,\"uptime_s\":%lu}",
           cfgReportSrc.c_str(), FW_VERSION, cfg.profile, cfg.soilLow, cfg.soilHigh,
           cfg.fanOnT, cfg.fanOffT, cfg.fanOnH, cfg.fanOffH, cfg.luxLow, cfg.luxHigh,
           cfg.lightStart, cfg.lightEnd, cfg.pumpAutoS, cfg.soakMin, cfg.aiCtrl, cfg.ovrMin,
           cfgReportNote.c_str(), autoMode ? "AUTO" : "MANUAL", pumpFault ? 1 : 0, dryRuns, rainHoldLeftMin(),
           ovrLeftMin(0), ovrLeftMin(1), ovrLeftMin(2), rd.dhtOk ? 1 : 0, rd.luxOk ? 1 : 0, rd.soilRaw,
           (int)WiFi.RSSI(), millis() / 1000UL);
  mqtt.publish(tAlerts.c_str(), buf);
  Serial.printf("[CFG] Gui bao cao (%s), %d byte\n", cfgReportSrc.c_str(), (int)strlen(buf));
}

void publishFloat(const String& topic, float v, int decimals) {
  if (isnan(v)) return;
  mqtt.publish(topic.c_str(), String(v, decimals).c_str());
}

void publishTelemetry() {
  if (rd.dhtOk) { publishFloat(tTemp, rd.temp, 1); publishFloat(tHum, rd.hum, 1); }
  publishFloat(tSoil, rd.soil, 0);
  if (rd.luxOk) publishFloat(tLux, rd.lux, 0);
}

void publishRelay(int idx, const String& topic, bool on) {
  const char* v = on ? "ON" : "OFF";
  mqtt.publish(topic.c_str(), v);
  lastPubVal[idx] = v;
  lastPubAt[idx] = millis();
  if (!lastPubAt[idx]) lastPubAt[idx] = 1;
}

void publishStates() {
  if (statePending & ST_PUMP)  publishRelay(0, tPump, pumpOn);
  if (statePending & ST_FAN)   publishRelay(1, tFan, fanOn);
  if (statePending & ST_LIGHT) publishRelay(2, tLight, lightOn);
  if (statePending & ST_MODE)  mqtt.publish(tMode.c_str(),  autoMode ? "AUTO" : "MANUAL");
  statePending = 0;
}

void networkTask() {
  if (WiFi.status() != WL_CONNECTED) {
    if (millis() - lastWifiTryMs > WIFI_RETRY_MS) {
      lastWifiTryMs = millis();
      Serial.println("[NET] Ket noi lai Wi-Fi...");
      WiFi.disconnect();
      WiFi.begin(WIFI_SSID, WIFI_PASS);
    }
    return;
  }
  if (!timeConfigured) {
    configTime(7 * 3600, 0, "pool.ntp.org", "time.google.com");  // múi giờ Việt Nam UTC+7
    timeConfigured = true;
  }
  if (!mqtt.connected()) {
    if (millis() - lastMqttTryMs > MQTT_RETRY_MS) {
      lastMqttTryMs = millis();
      String id = "ESP32-Greenhouse-" + String((uint32_t)ESP.getEfuseMac(), HEX);
      if (mqtt.connect(id.c_str(), AIO_USER, AIO_KEY)) {
        Serial.println("[NET] MQTT da ket noi");
        mqtt.subscribe(tPump.c_str());
        mqtt.subscribe(tFan.c_str());
        mqtt.subscribe(tLight.c_str());
        mqtt.subscribe(tRainHold.c_str());
        statePending = ST_ALL;  // đồng bộ lại toàn bộ trạng thái lên Dashboard
        if (!cfgReportPending) requestCfgReport("conn");  // báo cấu hình cho AI
      } else {
        Serial.printf("[NET] MQTT loi, rc=%d\n", mqtt.state());
      }
    }
    return;
  }
  mqtt.loop();
  if (statePending) publishStates();
  if (alertPending && millis() - lastAlertPubMs > ALERT_GAP_MS) {
    mqtt.publish(tAlerts.c_str(), lastAlert.c_str());
    alertPending = false;
    lastAlertPubMs = millis();
  }
  if (millis() - lastCfgPeriodicMs >= CFG_REPORT_MS) {
    lastCfgPeriodicMs = millis();
    if (!cfgReportPending) requestCfgReport("periodic");
  }
  if (cfgReportPending && millis() - lastCfgPubMs > 2000) {
    publishCfgReport();
    cfgReportPending = false;
    lastCfgPubMs = millis();
  }
  if (millis() - lastPubMs >= PUBLISH_MS) {
    lastPubMs = millis();
    publishTelemetry();
  }
}

// =====================================================================================
// 10. MÀN HÌNH IPS 240x135 (3 trang, nút GPIO 33 để chuyển)
// =====================================================================================
String fmt(float v, int d, const char* unit) {
  if (isnan(v)) return String("--") + unit;
  return String(v, d) + unit;
}

void drawHeader(const char* title) {
  tft.fillRect(0, 0, 240, 21, TFT_NAVY);
  tft.setTextPadding(0);
  tft.setTextColor(TFT_WHITE, TFT_NAVY);
  tft.drawString(title, 6, 3, 2);
  char buf[6];
  snprintf(buf, sizeof(buf), "%d/3", page + 1);
  tft.drawString(buf, 194, 3, 2);
}

void drawNetDot() {
  uint16_t c = TFT_RED;
  if (WiFi.status() == WL_CONNECTED) c = mqtt.connected() ? TFT_GREEN : TFT_YELLOW;
  tft.fillCircle(229, 10, 4, c);
}

void drawFooter() {
  tft.fillRect(0, 116, 240, 19, TFT_DARKCYAN);
  tft.setTextPadding(0);
  tft.setTextColor(TFT_WHITE, TFT_DARKCYAN);
  tft.drawString(String("BOM:") + (pumpOn ? "ON" : "OFF"), 4, 118, 2);
  tft.drawString(String("QUAT:") + (fanOn ? "ON" : "OFF"), 68, 118, 2);
  tft.drawString(String("DEN:") + (lightOn ? "ON" : "OFF"), 142, 118, 2);
  tft.drawString(autoMode ? "A" : "M", 226, 118, 2);
}

void drawRow(int y, const char* label, const String& value, uint16_t color) {
  tft.setTextPadding(0);
  tft.setTextColor(TFT_LIGHTGREY, TFT_BLACK);
  tft.drawString(label, 6, y, 2);
  tft.setTextPadding(130);
  tft.setTextColor(color, TFT_BLACK);
  tft.drawString(value, 104, y, 2);
}

void drawPageDashboard() {
  if (needFrame) {
    tft.fillScreen(TFT_BLACK);
    if (strcmp(cfg.profile, "mac-dinh") == 0) drawHeader("NHA KINH | AI-MCP");
    else drawHeader((String("CAY: ") + String(cfg.profile).substring(0, 17)).c_str());
    const int bx[4] = {4, 122, 4, 122}, by[4] = {24, 24, 70, 70};
    const char* lb[4] = {"NHIET DO", "DO AM KHI", "DO AM DAT", "ANH SANG"};
    for (int i = 0; i < 4; i++) {
      tft.drawRoundRect(bx[i], by[i], 114, 44, 4, TFT_DARKGREY);
      tft.setTextColor(TFT_LIGHTGREY, TFT_BLACK);
      tft.drawString(lb[i], bx[i] + 6, by[i] + 3, 1);
    }
    needFrame = false;
  }
  tft.setTextPadding(104);
  tft.setTextColor(rd.dhtOk ? (rd.temp > cfg.fanOnT ? TFT_ORANGE : TFT_YELLOW) : TFT_RED, TFT_BLACK);
  tft.drawString(fmt(rd.temp, 1, " C"), 10, 39, 4);
  tft.setTextColor(TFT_CYAN, TFT_BLACK);
  tft.drawString(fmt(rd.hum, 0, " %"), 128, 39, 4);
  tft.setTextColor(rd.soil < cfg.soilLow ? TFT_RED : TFT_GREEN, TFT_BLACK);
  tft.drawString(fmt(rd.soil, 0, " %"), 10, 85, 4);
  tft.setTextColor(TFT_GOLD, TFT_BLACK);
  tft.drawString(fmt(rd.lux, 0, " Lx"), 128, 85, 4);
  drawFooter();
}

void drawPageDevices() {
  if (needFrame) {
    tft.fillScreen(TFT_BLACK);
    drawHeader("THIET BI");
    needFrame = false;
  }
  String pump = pumpOn ? "ON  " + String((millis() - pumpStartMs) / 1000) + "s/" + String(pumpLimitMs / 1000) + "s" : "OFF";
  drawRow(26, "Bom tuoi", pump, pumpOn ? TFT_GREEN : TFT_WHITE);
  drawRow(44, "Quat hut", fanOn ? "ON" : "OFF", fanOn ? TFT_GREEN : TFT_WHITE);
  drawRow(62, "Den bo sung", lightOn ? "ON" : "OFF", lightOn ? TFT_GREEN : TFT_WHITE);
  drawRow(80, "Che do", autoMode ? (cfg.aiCtrl ? "AUTO + AI" : "AUTO") : "MANUAL", autoMode ? TFT_CYAN : TFT_ORANGE);
  drawRow(98, "Hoan tuoi", rainHoldActive() ? "con " + String(rainHoldLeftMin()) + " phut" : "khong", rainHoldActive() ? TFT_ORANGE : TFT_WHITE);
  drawRow(116, "Trang thai bom", pumpFault ? "KHOA (chay kho)" : "binh thuong", pumpFault ? TFT_RED : TFT_GREEN);
}

void drawPageNetwork() {
  if (needFrame) {
    tft.fillScreen(TFT_BLACK);
    drawHeader("MANG & HE THONG");
    needFrame = false;
  }
  bool wifi = WiFi.status() == WL_CONNECTED;
  drawRow(26, "Wi-Fi", wifi ? "OK " + String(WiFi.RSSI()) + " dBm" : "mat ket noi", wifi ? TFT_GREEN : TFT_RED);
  drawRow(44, "IP", wifi ? WiFi.localIP().toString() : "--", TFT_WHITE);
  drawRow(62, "MQTT", mqtt.connected() ? "OK" : "mat ket noi", mqtt.connected() ? TFT_GREEN : TFT_RED);
  struct tm t;
  char clk[16] = "chua dong bo";
  if (getLocalTime(&t, 0)) strftime(clk, sizeof(clk), "%H:%M:%S", &t);
  drawRow(80, "Gio", clk, TFT_WHITE);
  unsigned long up = millis() / 1000;
  char ub[16];
  snprintf(ub, sizeof(ub), "%luh %02lum", up / 3600, (up / 60) % 60);
  drawRow(98, "Thoi gian chay", ub, TFT_WHITE);
  tft.setTextPadding(240);
  tft.setTextColor(TFT_ORANGE, TFT_BLACK);
  tft.drawString(lastAlert.substring(0, 39), 2, 120, 1);
}

void updateDisplay() {
  if (page == 0) drawPageDashboard();
  else if (page == 1) drawPageDevices();
  else drawPageNetwork();
  drawNetDot();
}

// =====================================================================================
// 11. SETUP VÀ LOOP
// =====================================================================================
void setup() {
  // Đưa toàn bộ relay về trạng thái tắt trước tiên
  pinMode(RELAY_PUMP, OUTPUT);  digitalWrite(RELAY_PUMP, RELAY_OFF);
  pinMode(RELAY_FAN, OUTPUT);   digitalWrite(RELAY_FAN, RELAY_OFF);
  pinMode(RELAY_LIGHT, OUTPUT); digitalWrite(RELAY_LIGHT, RELAY_OFF);
  pinMode(PIN_BUZZER, OUTPUT);  digitalWrite(PIN_BUZZER, LOW);
  pinMode(PIN_AUTO_SW, INPUT_PULLUP);
  pinMode(PIN_PAGE_BTN, INPUT_PULLUP);

  Serial.begin(115200);
  xTaskCreatePinnedToCore(buttonTask, "button", 2048, nullptr, 2, nullptr, 0);
  Serial.println("\n=== SMART GREENHOUSE FINAL ===");

  analogReadResolution(12);
  analogSetPinAttenuation(PIN_SOIL, ADC_11db);  // dải đo khoảng 0 đến 3.1V

  tft.init();
  tft.setRotation(1);  // nằm ngang 240x135
  tft.fillScreen(TFT_BLACK);
  tft.setTextColor(TFT_WHITE, TFT_BLACK);
  tft.drawString("SMART GREENHOUSE", 22, 30, 4);
  tft.setTextColor(TFT_CYAN, TFT_BLACK);
  tft.drawString("ESP32 + ST7789V + AI-MCP", 30, 66, 2);
  tft.setTextColor(TFT_YELLOW, TFT_BLACK);
  tft.drawString("Dang ket noi Wi-Fi...", 46, 96, 2);

  loadCfg();
  Wire.begin(21, 22);
  dht.begin();
  if (!lightMeter.begin(BH1750::CONTINUOUS_HIGH_RES_MODE)) raiseAlert("Khong tim thay BH1750 (I2C 0x23)");

  tTemp = feedTopic("temp");   tHum = feedTopic("humidity"); tSoil = feedTopic("soil");
  tLux = feedTopic("lux");     tPump = feedTopic("pump");    tFan = feedTopic("fan");
  tLight = feedTopic("light"); tMode = feedTopic("mode");    tRainHold = feedTopic("rain-hold");
  tAlerts = feedTopic("alerts");

  mqtt.setServer(MQTT_SERVER, MQTT_PORT);
  mqtt.setCallback(onMqttMessage);
  mqtt.setBufferSize(1024);  // đủ cho báo cáo CFG
  mqtt.setKeepAlive(30);
  mqtt.setSocketTimeout(5);

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  unsigned long t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - t0 < 8000) delay(200);  // chờ tối đa 8s lúc khởi động
  lastWifiTryMs = millis();

  readInputs();
  readSensors();
  needFrame = true;
}

void loop() {
  unsigned long now = millis();

  readInputs();
  networkTask();

  if (now - lastSensorMs >= SENSOR_MS) {
    lastSensorMs = now;
    readSensors();
    failSafe();
    if (autoMode) autoControl();
  }

  checkPumpTimeout();  // kiểm tra liên tục, không phụ thuộc mạng
  updateBuzzer();

  if (needFrame || now - lastTftMs >= TFT_MS) {
    lastTftMs = now;
    updateDisplay();
  }
}
