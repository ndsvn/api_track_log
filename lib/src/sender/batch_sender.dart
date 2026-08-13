import 'dart:convert';
import 'dart:io';

import '../config.dart';

/// POST 1 batch payload (mỗi payload đã là JSON string của 1 log entry)
/// về service api-log-event. Trả về true nếu server nhận (2xx).
class BatchSender {
  final ApiTrackLogConfig config;
  const BatchSender(this.config);

  Future<bool> send(List<String> payloads) async {
    if (payloads.isEmpty) return true;
    HttpClient? client;
    try {
      client = HttpClient()..connectionTimeout = const Duration(seconds: 10);
      final req = await client
          .postUrl(Uri.parse(config.endpoint))
          .timeout(config.sendTimeout);
      req.headers.set('content-type', 'application/json');
      req.headers.set('x-api-key', config.apiKey);
      // payload đã là JSON string - ghép mảng trực tiếp, khỏi decode/encode lại
      req.add(utf8.encode('[${payloads.join(',')}]'));
      final res = await req.close().timeout(config.sendTimeout);
      await res.drain();
      return res.statusCode >= 200 && res.statusCode < 300;
    } catch (_) {
      return false;
    } finally {
      client?.close(force: true);
    }
  }
}
