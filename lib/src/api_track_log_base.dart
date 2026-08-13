import 'dart:async';
import 'dart:convert';

import 'package:flutter/widgets.dart';

import 'config.dart';
import 'probe/connection_probe.dart';
import 'probe/error_classifier.dart';
import 'sender/batch_sender.dart';
import 'storage/log_storage.dart';

/// SDK ghi log API call - lưu 100% log vào SQLite trước khi gửi.
///
/// ```dart
/// await ApiTrackLog.instance.init(ApiTrackLogConfig(
///   endpoint: 'https://api-log.bonbonshop.vn/v1/logs/batch',
///   apiKey: '<key của app>',
///   env: 'prod',
/// ));
/// ApiTrackLog.instance.setUser(userId: 'u1');
/// ApiTrackLog.instance.setDevice(deviceModel: 'SM-A155F', ...);
///
/// // call có response:
/// ApiTrackLog.instance.logCall(method: 'POST', url: url,
///     statusCode: res.statusCode, durationMs: sw.elapsedMilliseconds);
/// // call ném exception:
/// await ApiTrackLog.instance.logFailure(method: 'POST', url: url,
///     error: e, durationMs: sw.elapsedMilliseconds);
/// ```
class ApiTrackLog with WidgetsBindingObserver {
  ApiTrackLog._();
  static final ApiTrackLog instance = ApiTrackLog._();

  ApiTrackLogConfig? _config;
  final LogStorage _storage = LogStorage();
  BatchSender? _sender;
  Timer? _timer;
  bool _flushing = false;
  bool _lifecycleAttached = false;
  int _insertsSincePurge = 0;
  final Map<String, int> _lastProbeAtMs = {};

  // context - đính vào mọi log entry
  String _userId = '', _userPhone = '', _brandId = '';
  String _deviceId = '', _deviceModel = '', _osName = '', _osVersion = '';
  String _appVersion = '', _networkType = '', _carrier = '', _sessionId = '';

  bool get isInitialized => _config != null;

  /// Mở SQLite, phục hồi log kẹt từ phiên trước và gửi ngay, chạy timer
  /// flush định kỳ. Gọi 1 lần lúc app start; gọi lại là no-op.
  Future<void> init(ApiTrackLogConfig config) async {
    if (isInitialized) return;
    await _storage.open();
    await _storage.resetSending(); // app kill giữa lúc gửi → gửi lại
    await _storage.purge(config.retention, config.maxRows);
    _sender = BatchSender(config);
    _config = config;
    _timer = Timer.periodic(config.flushInterval, (_) => flush());
    unawaited(flush()); // log tồn của phiên trước
  }

  /// Tự flush khi app xuống background (tranh thủ trước khi bị kill).
  void attachToLifecycle() {
    if (_lifecycleAttached) return;
    WidgetsBinding.instance.addObserver(this);
    _lifecycleAttached = true;
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (state == AppLifecycleState.paused ||
        state == AppLifecycleState.inactive) {
      unawaited(flush());
    }
  }

  void setUser({String? userId, String? userPhone, String? brandId}) {
    if (userId != null) _userId = userId;
    if (userPhone != null) _userPhone = userPhone;
    if (brandId != null) _brandId = brandId;
  }

  void setDevice({
    String? deviceId,
    String? deviceModel,
    String? osName,
    String? osVersion,
    String? appVersion,
    String? sessionId,
  }) {
    if (deviceId != null) _deviceId = deviceId;
    if (deviceModel != null) _deviceModel = deviceModel;
    if (osName != null) _osName = osName;
    if (osVersion != null) _osVersion = osVersion;
    if (appVersion != null) _appVersion = appVersion;
    if (sessionId != null) _sessionId = sessionId;
  }

  void setNetwork({String? networkType, String? carrier}) {
    if (networkType != null) _networkType = networkType;
    if (carrier != null) _carrier = carrier;
  }

  /// Log 1 call có response từ server (thành công hoặc HTTP 4xx/5xx).
  /// Ghi SQLite fire-and-forget để không chặn luồng gọi API.
  void logCall({
    required String method,
    required String url,
    required int statusCode,
    required int durationMs,
    int requestSize = 0,
    int responseSize = 0,
    String errorMessage = '',
    String curl = '',
    String responseBody = '',
  }) {
    if (!isInitialized) return;
    final isError = statusCode < 200 || statusCode >= 400;
    final entry = {
      ..._base(method, url, durationMs),
      'status_code': statusCode,
      'request_size': requestSize,
      'response_size': responseSize,
      if (isError && errorMessage.isNotEmpty) 'error_message': errorMessage,
      if (isError && curl.isNotEmpty) 'curl': _cut(curl, 8000),
      if (isError && responseBody.isNotEmpty)
        'response_body': _cut(responseBody, 8000),
    };
    unawaited(_persist(entry, isError: isError));
  }

  /// Log 1 call ném exception (khả năng request CHƯA TỚI server).
  ///
  /// Ghi SQLite NGAY (awaitable - bền trước đã), sau đó mới chạy connection
  /// probe và update kết quả vào dòng đã ghi: app bị kill giữa lúc probe
  /// thì log lỗi gốc vẫn còn.
  Future<void> logFailure({
    required String method,
    required String url,
    required Object error,
    required int durationMs,
    String curl = '',
    int requestSize = 0,
  }) async {
    if (!isInitialized) return;
    final c = classifyError(error);
    final entry = {
      ..._base(method, url, durationMs),
      'status_code': c.statusCode,
      'error_type': c.errorType,
      'error_phase': c.errorPhase,
      'error_message': _cut(error.toString(), 2000),
      'request_size': requestSize,
      if (curl.isNotEmpty) 'curl': _cut(curl, 8000),
    };

    int? id;
    try {
      id = await _storage.insert(jsonEncode(entry), isError: true);
    } catch (_) {
      return; // storage hỏng cũng không được làm vỡ flow gọi API
    }

    if (shouldProbe(c.errorType)) {
      final host = Uri.tryParse(url)?.host ?? '';
      if (host.isNotEmpty && _canProbe(host)) {
        try {
          final p = await ConnectionProbe.run(host);
          if (p.conclusion.isNotEmpty && p.conclusion != 'reachable') {
            entry['error_type'] = p.conclusion;
          }
          entry['error_phase'] = p.errorPhase;
          entry['dns_ok'] = p.dns.code;
          entry['dns_ms'] = p.dns.ms;
          entry['dns_ip'] = p.dnsIp;
          entry['doh_ok'] = p.doh.code;
          entry['doh_ms'] = p.doh.ms;
          entry['doh_ip'] = p.dohIp;
          entry['tcp_ok'] = p.tcp.code;
          entry['tcp_ms'] = p.tcp.ms;
          entry['tls_ok'] = p.tls.code;
          entry['tls_ms'] = p.tls.ms;
          entry['ref_ok'] = p.ref.code;
          entry['diag'] = jsonEncode(p.toJson());
          await _storage.updatePayload(id, jsonEncode(entry));
        } catch (_) {}
      }
    }
    unawaited(flush()); // log lỗi là dữ liệu quý - đẩy đi sớm
  }

  /// Gửi mọi log pending theo batch. Fail thì log nằm lại SQLite chờ lần sau
  /// (timer, app pause, hoặc lần logFailure kế tiếp).
  Future<void> flush() async {
    final config = _config;
    final sender = _sender;
    if (config == null || sender == null || _flushing) return;
    _flushing = true;
    try {
      while (true) {
        final batch = await _storage.takeBatch(config.batchSize);
        if (batch.isEmpty) break;
        final ids = [for (final b in batch) b.id];
        if (await sender.send([for (final b in batch) b.payload])) {
          await _storage.deleteByIds(ids);
        } else {
          await _storage.releaseByIds(ids);
          break; // mạng/server đang lỗi - chờ chu kỳ sau
        }
      }
    } catch (e) {
      _debugLog('flush error: $e');
    } finally {
      _flushing = false;
    }
  }

  Future<void> _persist(Map<String, dynamic> entry,
      {required bool isError}) async {
    try {
      await _storage.insert(jsonEncode(entry), isError: isError);
      // dọn DB định kỳ theo số lần ghi, khỏi cần timer riêng
      if (++_insertsSincePurge >= 500) {
        _insertsSincePurge = 0;
        final config = _config;
        if (config != null) {
          await _storage.purge(config.retention, config.maxRows);
        }
      }
    } catch (e) {
      _debugLog('persist error: $e');
    }
  }

  Map<String, dynamic> _base(String method, String url, int durationMs) => {
        'env': _config?.env ?? '',
        'event_time': DateTime.now().millisecondsSinceEpoch,
        'method': method,
        'url': _cut(url, 2000),
        'duration_ms': durationMs,
        'user_id': _userId,
        'user_phone': _userPhone,
        'brand_id': _brandId,
        'device_id': _deviceId,
        'device_model': _deviceModel,
        'os_name': _osName,
        'os_version': _osVersion,
        'app_version': _appVersion,
        'network_type': _networkType,
        'carrier': _carrier,
        'session_id': _sessionId,
      };

  bool _canProbe(String host) {
    final now = DateTime.now().millisecondsSinceEpoch;
    final last = _lastProbeAtMs[host] ?? 0;
    final throttle =
        _config?.probeThrottle.inMilliseconds ?? 60000;
    if (now - last < throttle) return false;
    _lastProbeAtMs[host] = now;
    return true;
  }

  void _debugLog(String msg) {
    if (_config?.debug == true) {
      // ignore: avoid_print
      print('[api_track_log] $msg');
    }
  }

  static String _cut(String s, int n) => s.length <= n ? s : s.substring(0, n);

  /// Flush lần cuối rồi đóng DB. Thường không cần gọi trong app.
  Future<void> dispose() async {
    _timer?.cancel();
    if (_lifecycleAttached) {
      WidgetsBinding.instance.removeObserver(this);
      _lifecycleAttached = false;
    }
    await flush();
    await _storage.close();
    _config = null;
    _sender = null;
  }
}
