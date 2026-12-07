# Changelog

## 1.2.0

- Mới: `DurableQueue` - cùng cơ chế bền của log API (ghi SQLite trước, gửi
  xong mới xoá, kill app không mất, mở lại gửi tiếp) cho dữ liệu khác: event
  app, thao tác giao diện... Gửi lô về endpoint tuỳ chọn (đổi được lúc chạy),
  `add(..., urgent: true)` gửi ngay, `beforeSend` sửa dòng trước khi gửi,
  400/401 bỏ hẳn, 5xx / mất mạng giữ lại. Không mở được SQLite thì lùi về
  RAM.
- DB nâng lên v2: chỉ THÊM bảng `queue_items` cho DurableQueue (cột `queue`
  tách các hàng). Bảng `api_logs` giữ nguyên schema v1 - log API cũ trong máy
  không bị đụng, và bản app cũ lỡ cài đè lên bản mới cũng không lấy nhầm event
  gửi vào endpoint log API.
- `ApiTrackLog` dùng chung DB / bộ gửi với `DurableQueue`; hành vi log API
  không đổi.
- `init` / `logCall` / `logFailure` KHÔNG BAO GIỜ throw: không mở được DB
  (đĩa đầy, DB hỏng...) thì SDK đứng yên, log bị bỏ qua - app vẫn chạy bình
  thường (trước đây init throw -> mỗi lần log là 1 lỗi async không ai bắt).
  `init` gọi chồng nhau chờ chung một lượt.

## 1.1.1

- Fix: log lỗi bị gửi đi TRƯỚC khi connection probe xong (flush do log khác
  kích hoạt lấy luôn dòng đó) → server nhận `dns_ok/doh_ok/ref_ok/diag` rỗng.
  Dòng log lỗi giờ nằm ở trạng thái `probing` tới khi probe xong (tối đa 40s),
  app bị kill giữa chừng thì lần init sau vẫn gửi bản gốc.
- Log lỗi bị throttle không còn bỏ trống diag: mọi log lỗi cùng host trong
  `probeThrottle` dùng chung kết quả của probe gần nhất (`diag.shared = true`,
  `diag.probe_age_ms`). Vẫn tối đa 1 probe / host / `probeThrottle`.

## 1.0.0

- SQLite queue bền vững: 100% log ghi DB trước khi gửi, sống qua app restart.
- Batch sender + retry, flush theo timer / sau log lỗi / khi app pause.
- Error classifier theo errno + connection probe (DNS → DoH → TCP → TLS → đối chứng), throttle 1 lần/host/60s.
- Chống phình DB: maxRows 20.000 + retention 7 ngày.
