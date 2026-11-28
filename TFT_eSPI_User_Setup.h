// =====================================================================================
//  User_Setup.h cho thư viện TFT_eSPI · LCD IPS 1.14" ST7789V 135x240 · ESP32 DevKit V1
//  Cách dùng: mở thư mục Documents/Arduino/libraries/TFT_eSPI, đổi tên User_Setup.h gốc
//  thành User_Setup_goc.h (để dự phòng), rồi chép file này vào và đổi tên thành User_Setup.h.
//  Lưu ý: mỗi lần cập nhật thư viện TFT_eSPI, file này bị ghi đè, cần chép lại.
// =====================================================================================

#define USER_SETUP_INFO "Smart Greenhouse ST7789 135x240"

#define ST7789_DRIVER
#define TFT_WIDTH  135
#define TFT_HEIGHT 240

// Màu bị đảo (nền đen hiện thành trắng): bỏ dấu // ở dòng dưới
// #define TFT_INVERSION_ON
// Đỏ và xanh dương bị tráo: bỏ dấu // ở dòng dưới
// #define TFT_RGB_ORDER TFT_BGR

// Bus VSPI phần cứng (màn hình không có chân MISO)
#define TFT_MOSI 23   // chân SDA trên màn hình
#define TFT_SCLK 18   // chân SCL trên màn hình
#define TFT_CS   17   // in TX2 trên board
#define TFT_DC   16   // in RX2 trên board
#define TFT_RST   5
// BLK nối thẳng 3.3V nên không khai báo TFT_BL

#define LOAD_GLCD    // Font 1
#define LOAD_FONT2   // Font 2
#define LOAD_FONT4   // Font 4
#define SMOOTH_FONT

#define SPI_FREQUENCY  40000000

// Tắt cảnh báo TOUCH_CS vì màn hình không có cảm ứng
#define DISABLE_ALL_LIBRARY_WARNINGS
