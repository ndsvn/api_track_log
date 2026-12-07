import 'dart:convert';
import 'dart:io';

/// POST 1 batch payload (mỗi payload đã là JSON string của 1 dòng) về service
/// api-log-event, body là mảng JSON. Dùng chung cho log API và DurableQueue.
class BatchSender {
  /// Đọc lại ở MỖI lần gửi: đổi endpoint lúc đang chạy (remote config) thì
  /// dòng đang xếp hàng đi luôn chỗ mới.
  final String Function() endpoint;
  final String apiKey;
  final Duration sendTimeout;

  const BatchSender({
    required this.endpoint,
    required this.apiKey,
    required this.sendTimeout,
  });

  /// Mã HTTP server trả về; 0 = không tới được server (mất mạng, timeout...).
  Future<int> send(List<String> payloads) async {
    if (payloads.isEmpty) return 200;
    HttpClient? client;
    try {
      client = HttpClient()..connectionTimeout = const Duration(seconds: 10);
      final req =
          await client.postUrl(Uri.parse(endpoint())).timeout(sendTimeout);
      req.headers.set('content-type', 'application/json');
      req.headers.set('x-api-key', apiKey);
      // payload đã là JSON string - ghép mảng trực tiếp, khỏi decode/encode lại
      req.add(utf8.encode('[${payloads.join(',')}]'));
      final res = await req.close().timeout(sendTimeout);
      await res.drain<void>();
      return res.statusCode;
    } catch (_) {
      return 0;
    } finally {
      client?.close(force: true);
    }
  }
}
