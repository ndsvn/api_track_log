/// SDK ghi log API call cho app mobile NDS (BBS, SPVB).
///
/// - Lưu 100% log vào SQLite TRƯỚC khi gửi: kill app / mất mạng không mất log,
///   mở app lại tự gửi tiếp.
/// - Batch gửi về service api-log-event, retry tự động.
/// - Khi call fail vì lỗi kết nối: tự phân loại (errno) + chạy connection
///   probe (DNS hệ thống → DoH 1.1.1.1/8.8.8.8 → TCP → TLS → host đối chứng)
///   để biết chính xác dns_fail / tcp_timeout / tcp_refused / ssl_fail /
///   no_internet.
/// - [DurableQueue]: cùng cơ chế bền đó cho dữ liệu khác (event app, thao
///   tác giao diện...) - ghi SQLite trước, gửi lô về endpoint tuỳ chọn.
library api_track_log;

export 'src/api_track_log_base.dart' show ApiTrackLog;
export 'src/config.dart' show ApiTrackLogConfig;
export 'src/durable_queue.dart' show DurableQueue;
export 'src/probe/connection_probe.dart'
    show ConnectionProbe, ProbeResult, ProbeStep;
export 'src/probe/error_classifier.dart'
    show classifyError, shouldProbe, ErrorClass;
