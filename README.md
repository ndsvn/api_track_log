# api_track_log

SDK Flutter ghi log API call cho app mobile NDS (**BBS**, **SPVB**), gửi về service [api-log-event](https://jira.ndsvn.vn/browse/BBS-15743).

**Nguyên tắc thiết kế: không mất log.**

- **100% log** được lưu vào **SQLite trước khi gửi** — kill app, mất mạng, server sập: log vẫn nằm trong DB, mở app lại tự gửi tiếp.
- Không sampling — mọi call (thành công + lỗi) đều ghi.
- Khi call fail vì lỗi kết nối: tự phân loại theo errno + chạy **connection probe** (DNS hệ thống → DoH 1.1.1.1/8.8.8.8 → TCP → TLS → host đối chứng) để biết chính xác `dns_fail` / `tcp_timeout` / `tcp_refused` / `ssl_fail` / `no_internet`. Log lỗi gốc được ghi bền **trước** khi probe chạy — kill app giữa lúc probe cũng không mất.

## Luồng dữ liệu

```
logCall / logFailure
      │ ghi ngay (INSERT)
      ▼
   SQLite  ◀── nguồn sự thật, sống qua app restart
      │ flush: mỗi 15s / sau mỗi log lỗi / khi app pause
      │ takeBatch (đánh dấu sending, chống gửi trùng)
      ▼
POST /v1/logs/batch ──2xx──▶ DELETE khỏi SQLite
      │ fail
      ▼
 trả về pending, chờ chu kỳ sau (retry vô hạn trong retention 7 ngày)
```

Chống phình DB khi offline lâu: trần `maxRows` (mặc định 20.000, xóa cũ nhất trước) + `retention` 7 ngày.

## Cài đặt

```yaml
dependencies:
  api_track_log:
    git:
      url: https://github.com/ndsvn/api_track_log.git
      ref: v1.2.0
```

## Dùng

```dart
import 'package:api_track_log/api_track_log.dart';

// 1. Init 1 lần lúc app start
await ApiTrackLog.instance.init(ApiTrackLogConfig(
  endpoint: 'https://api-log.bonbonshop.vn/v1/logs/batch', // hạ tầng TÁCH KHỎI gateway
  apiKey: '<key của app: bbs / spvb>',
  env: 'prod', // qc | qa | prod
));
ApiTrackLog.instance.attachToLifecycle(); // flush khi app xuống background

// 2. Set context (gọi lại bất cứ lúc nào có dữ liệu mới)
ApiTrackLog.instance.setUser(userId: '123', userPhone: '09xx', brandId: 'b1');
ApiTrackLog.instance.setDevice(
  deviceId: imei, deviceModel: 'SM-A155F',
  osName: 'android', osVersion: '14', appVersion: '3.2.1+45',
  sessionId: sessionId,
);
ApiTrackLog.instance.setNetwork(networkType: 'wifi'); // từ connectivity_plus

// 3. Bọc quanh HTTP call (thường đặt trong ApiConnection của app)
final sw = Stopwatch()..start();
try {
  final res = await http.post(...).timeout(...);
  ApiTrackLog.instance.logCall(
    method: 'POST', url: url,
    statusCode: res.statusCode,
    durationMs: sw.elapsedMilliseconds,
    responseSize: res.bodyBytes.length,
  );
} catch (e) {
  await ApiTrackLog.instance.logFailure(
    method: 'POST', url: url,
    error: e, durationMs: sw.elapsedMilliseconds,
  );
  rethrow; // giữ nguyên xử lý lỗi hiện tại của app
}
```

## API

| Hàm | Mô tả |
|---|---|
| `init(config)` | Mở SQLite, gửi lại log tồn phiên trước, chạy timer flush. Gọi lại = no-op |
| `attachToLifecycle()` | Flush khi app pause/inactive |
| `setUser / setDevice / setNetwork` | Context đính vào mọi log |
| `logCall(...)` | Call có response (kể cả 4xx/5xx). Fire-and-forget |
| `logFailure(...)` | Call ném exception. Ghi bền ngay → classify → probe → update → flush |
| `flush()` | Gửi thủ công (bình thường không cần) |
| `ConnectionProbe.run(host)` | Chạy probe độc lập (export sẵn nếu app muốn tự dùng) |

Cấu hình đầy đủ xem `ApiTrackLogConfig` (`flushInterval`, `batchSize`, `maxRows`, `retention`, `probeThrottle`, `sendTimeout`, `debug`).

## DurableQueue - hàng đợi bền cho dữ liệu khác (event app, thao tác...)

Cùng nguyên tắc **không mất dữ liệu** như log API, dùng cho bất kỳ dòng JSON
nào cần gửi lô về một endpoint:

```dart
final events = DurableQueue(
  name: 'events', // mỗi hàng một tên, không dùng 'api_logs'
  endpoint: 'https://api-log.bonbonshop.vn/v1/events/batch',
  apiKey: '<key của app>',
  // tuỳ chọn: sửa / bỏ dòng ngay trước khi gửi (null = bỏ)
  beforeSend: (e) => {...e, 'UserId': currentUserId},
);

events.add({'EventName': 'screen_view', ...});                 // ghi SQLite
events.add({'EventName': 'order_created', ...}, urgent: true); // ghi + gửi ngay
events.endpoint = newHost;                                     // đổi lúc chạy
```

| | |
|---|---|
| Gửi khi | mỗi `flushInterval` (15s), đủ `batchSize` (50), app inactive/paused, `urgent: true`, mở app (dòng tồn) |
| 2xx | xoá |
| 400 / 401 | xoá (dữ liệu / khoá sai, gửi lại cũng thế) |
| mất mạng / timeout / 5xx | giữ, chu kỳ sau gửi lại |
| Chống phình | `maxRows` (5.000) / hàng + `retention` 7 ngày |
| Không mở được SQLite | lùi về RAM (test, lỗi đĩa) - vẫn gửi, chỉ mất tính bền |

Chung 1 file DB với log API (`api_track_log.db`) nhưng bảng riêng (`queue_items`,
cột `queue`); bảng `api_logs` của log API giữ nguyên. Các hàng độc lập.

## Phân loại lỗi

`error_type` trên mỗi log lỗi (probe có thể refine lại): `timeout`, `dns_fail`, `no_internet`, `tcp_timeout`, `tcp_refused`, `network_unreachable`, `ssl_fail`, `connection`, `socket`, `http_4xx`, `http_5xx`, `parse`, `other`.

Kèm chi tiết probe: `error_phase`, `dns_ok/ms/ip`, `doh_ok/ms/ip`, `tcp_ok/ms`, `tls_ok/ms`, `ref_ok`, `diag` (JSON từng bước). Quy ước `*_ok`: 0 = không probe, 1 = ok, 2 = fail.
