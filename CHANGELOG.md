# Changelog

## 1.0.0

- SQLite queue bền vững: 100% log ghi DB trước khi gửi, sống qua app restart.
- Batch sender + retry, flush theo timer / sau log lỗi / khi app pause.
- Error classifier theo errno + connection probe (DNS → DoH → TCP → TLS → đối chứng), throttle 1 lần/host/60s.
- Chống phình DB: maxRows 20.000 + retention 7 ngày.
