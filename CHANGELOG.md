# Changelog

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
