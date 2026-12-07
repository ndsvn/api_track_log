import 'dart:async';
import 'dart:convert';

import 'package:flutter/widgets.dart';

import 'sender/batch_sender.dart';
import 'storage/log_storage.dart';

/// Hàng đợi BỀN gửi lô JSON về một endpoint - cùng cơ chế với log API của
/// [ApiTrackLog], dùng cho event app, thao tác giao diện...
///
/// - [add] ghi SQLite TRƯỚC rồi mới gửi: kill app, iOS treo app khi ra nền,
///   mất mạng... không mất dòng nào; mở app lại tự gửi tiếp.
/// - Gửi theo lô: mỗi [flushInterval], khi đủ [batchSize] dòng, khi app ra
///   nền, hoặc ngay lập tức với `add(..., urgent: true)`.
/// - 2xx: xoá. 400/401 (dữ liệu / khoá sai - gửi lại cũng thế): xoá. Còn lại
///   (mất mạng, timeout, 5xx): giữ, chu kỳ sau thử lại.
/// - Không mở được SQLite (test không có plugin, lỗi đĩa): lùi về hàng đợi
///   trong RAM, vẫn gửi bình thường - chỉ mất tính bền.
///
/// ```dart
/// final events = DurableQueue(
///   name: 'events',
///   endpoint: 'https://api-log.bonbonshop.vn/v1/events/batch',
///   apiKey: '<key của app>',
/// );
/// events.add({'EventName': 'order_created', ...}, urgent: true);
/// ```
///
/// Mỗi [name] một hàng riêng trong DB dùng chung của SDK; không trùng
/// `api_logs` (hàng của log API).
class DurableQueue with WidgetsBindingObserver {
  DurableQueue({
    required this.name,
    required this.endpoint,
    required String apiKey,
    this.flushInterval = const Duration(seconds: 15),
    this.batchSize = 50,
    this.maxRows = 5000,
    this.retention = const Duration(days: 7),
    Duration sendTimeout = const Duration(seconds: 15),
    this.beforeSend,
    this.flushOnBackground = true,
  }) : assert(name != LogStorage.apiLogsQueue, 'trùng hàng của log API') {
    _sender = BatchSender(
      endpoint: () => endpoint,
      apiKey: apiKey,
      sendTimeout: sendTimeout,
    );
  }

  /// Tên hàng trong DB. Đổi tên = dòng tồn của tên cũ bị bỏ rơi.
  final String name;
  final int batchSize;

  /// Trần số dòng chưa gửi - vượt thì xoá cũ nhất (máy offline lâu ngày).
  final int maxRows;

  /// Dòng quá tuổi này bị xoá dù chưa gửi được.
  final Duration retention;

  /// Sửa từng dòng ngay trước khi gửi (điền user_id nạp muộn...). Trả về
  /// null = bỏ dòng đó.
  final Map<String, dynamic>? Function(Map<String, dynamic> item)? beforeSend;

  /// Tự gửi khi app inactive / paused / detached.
  final bool flushOnBackground;

  Duration flushInterval;

  /// Đổi lúc đang chạy được (remote config): dòng đang xếp hàng đi luôn chỗ
  /// mới - đọc lại ở mỗi lần gửi.
  String endpoint;
  late final BatchSender _sender;

  final LogStorage _storage = LogStorage.shared;
  Future<bool>? _starting;
  bool _durable = false;
  // Tăng mỗi lần dispose: _start đang chạy dở thấy khác thì không tạo timer /
  // observer nữa (không rò timer sau dispose).
  int _gen = 0;
  Timer? _timer;

  Future<void>? _inflight;
  bool _rerun = false;
  int _sinceFlush = 0;
  int _insertsSincePurge = 0;

  // Dự phòng khi không có SQLite.
  final List<String> _mem = [];

  /// Đổi chu kỳ gửi; timer đang chạy thì tạo lại ngay.
  void setFlushInterval(Duration d) {
    if (d <= Duration.zero || d == flushInterval) return;
    flushInterval = d;
    if (_timer != null) {
      _timer!.cancel();
      _timer = Timer.periodic(flushInterval, (_) => unawaited(flush()));
    }
  }

  /// Khởi động: mở DB, trả dòng kẹt (kill giữa lúc gửi) về chờ gửi, dọn dòng
  /// cũ, chạy timer, gửi dòng tồn phiên trước. Gọi nhiều lần = 1 lần; [add]
  /// tự gọi nên không bắt buộc gọi tay. Không bao giờ throw.
  Future<void> start() async {
    await (_starting ??= _start());
  }

  /// Trả về true nếu đã giữ 1 lượt mở DB (dispose phải trả lại).
  Future<bool> _start() async {
    final gen = _gen;
    var opened = false;
    var durable = false;
    try {
      await _storage.open();
      opened = true;
      await _storage.resetSending(queue: name);
      await _storage.purge(retention, maxRows, queue: name);
      durable = true;
    } catch (_) {}
    if (gen != _gen) return opened; // đã dispose trong lúc mở DB
    _durable = durable;
    if (flushOnBackground) WidgetsBinding.instance.addObserver(this);
    _timer?.cancel();
    _timer = Timer.periodic(flushInterval, (_) => unawaited(flush()));
    unawaited(flush()); // dòng tồn của phiên trước
    return opened;
  }

  /// Ghi 1 dòng (ghi đĩa trước, trả về khi đã ghi xong). [urgent]: gửi ngay
  /// sau khi ghi, không chờ chu kỳ. Không bao giờ throw; dòng không mã hoá
  /// JSON được thì bỏ.
  Future<void> add(Map<String, dynamic> item, {bool urgent = false}) async {
    final String payload;
    try {
      payload = jsonEncode(item);
    } catch (_) {
      return;
    }
    await start();
    var stored = false;
    if (_durable) {
      try {
        await _storage.insert(payload, queue: name);
        stored = true;
        if (++_insertsSincePurge >= 200) {
          _insertsSincePurge = 0;
          await _storage.purge(retention, maxRows, queue: name);
        }
      } catch (_) {}
    }
    if (!stored) {
      _mem.add(payload);
      if (_mem.length > maxRows) _mem.removeRange(0, _mem.length - maxRows);
    }
    if (urgent || ++_sinceFlush >= batchSize) await flush();
  }

  /// Gửi hết theo lô; dừng ở lô lỗi đầu tiên (chu kỳ sau gửi tiếp). Đang
  /// gửi dở thì không chạy song song mà đánh dấu để vòng đang chạy quét thêm
  /// lần nữa, và trả về chính lượt đó - await xong là dòng vừa ghi đã được
  /// thử gửi.
  Future<void> flush() {
    final running = _inflight;
    if (running != null) {
      _rerun = true;
      return running;
    }
    final f = _flushLoop();
    _inflight = f;
    return f.whenComplete(() => _inflight = null);
  }

  Future<void> _flushLoop() async {
    try {
      await start();
      do {
        _rerun = false;
        _sinceFlush = 0;
        if (!await _drainMem()) return;
        if (_durable && !await _drainDb()) return;
      } while (_rerun);
    } catch (_) {}
  }

  /// true = hết sạch; false = gặp lỗi, để lại.
  Future<bool> _drainDb() async {
    while (true) {
      final batch = await _storage.takeBatch(batchSize, queue: name);
      if (batch.isEmpty) return true;
      final ids = [for (final b in batch) b.id];
      final bool ok;
      try {
        ok = await _send([for (final b in batch) b.payload]);
      } catch (_) {
        await _storage.releaseByIds(ids, queue: name);
        return false;
      }
      if (!ok) {
        await _storage.releaseByIds(ids, queue: name);
        return false;
      }
      await _storage.deleteByIds(ids, queue: name);
    }
  }

  Future<bool> _drainMem() async {
    while (_mem.isNotEmpty) {
      final n = _mem.length < batchSize ? _mem.length : batchSize;
      final batch = _mem.sublist(0, n);
      if (!await _send(batch)) return false;
      _mem.removeRange(0, n);
    }
    return true;
  }

  /// true = xong với lô này (đã nhận, hoặc bị từ chối hẳn); false = giữ lại.
  Future<bool> _send(List<String> payloads) async {
    final out = <String>[];
    for (final p in payloads) {
      final f = beforeSend;
      if (f == null) {
        out.add(p);
        continue;
      }
      try {
        final m = f(jsonDecode(p) as Map<String, dynamic>);
        if (m != null) out.add(jsonEncode(m));
      } catch (_) {
        // dòng hỏng: bỏ
      }
    }
    if (out.isEmpty) return true;
    final status = await _sender.send(out);
    return (status >= 200 && status < 300) || status == 400 || status == 401;
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (state == AppLifecycleState.inactive ||
        state == AppLifecycleState.paused ||
        state == AppLifecycleState.detached) {
      unawaited(flush());
    }
  }

  /// Dừng timer, gỡ lifecycle, trả DB. Dòng chưa gửi vẫn nằm trong DB; gọi
  /// [add] / [start] lại thì chạy tiếp.
  Future<void> dispose() async {
    final starting = _starting;
    if (starting == null) return; // chưa chạy / đã dispose
    _starting = null;
    _gen++;
    _timer?.cancel();
    _timer = null;
    WidgetsBinding.instance.removeObserver(this);
    _durable = false;
    if (await starting) await _storage.close();
  }
}
