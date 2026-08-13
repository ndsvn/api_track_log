// Phân loại exception từ package http / dart:io thành error_type + error_phase
// theo đúng quy ước của api-log-event.
//
// Dùng trong catch block của ApiConnection:
//   } catch (e) {
//     final c = classifyError(e);
//     // c.errorType: timeout | dns_fail | tcp_refused | tcp_timeout |
//     //              network_unreachable | connection | ssl_fail | socket | other
//   }

import 'dart:async';
import 'dart:io';

class ErrorClass {
  final String errorType;
  final String errorPhase; // dns | tcp | tls | send | receive
  final int statusCode; // mã âm theo quy ước sẵn có của app
  const ErrorClass(this.errorType, this.errorPhase, this.statusCode);
}

ErrorClass classifyError(Object e) {
  if (e is TimeoutException) {
    // .timeout() của app hết 60s - đã kết nối được hay chưa thì không rõ,
    // chạy ConnectionProbe để biết chính xác
    return const ErrorClass('timeout', 'receive', -1);
  }
  if (e is HandshakeException || e is TlsException || e is CertificateException) {
    return const ErrorClass('ssl_fail', 'tls', -2);
  }
  if (e is SocketException) {
    final msg = e.message.toLowerCase();
    final os = e.osError?.message.toLowerCase() ?? '';
    final errno = e.osError?.errorCode ?? 0;

    // DNS: "Failed host lookup" / EAI_NONAME(8) / EAI_AGAIN(2 trên android)
    if (msg.contains('failed host lookup') ||
        os.contains('name or service not known') ||
        os.contains('nodename nor servname')) {
      return const ErrorClass('dns_fail', 'dns', -2);
    }
    // Connection refused: errno 111 (linux/android), 61 (ios/macos)
    if (msg.contains('refused') || os.contains('refused') ||
        errno == 111 || errno == 61) {
      return const ErrorClass('tcp_refused', 'tcp', -2);
    }
    // TCP connect timeout: errno 110 (linux/android), 60 (ios/macos)
    if (msg.contains('timed out') || os.contains('timed out') ||
        errno == 110 || errno == 60) {
      return const ErrorClass('tcp_timeout', 'tcp', -2);
    }
    // Không có route / mất mạng: errno 101 (linux), 51 (ios)
    if (os.contains('unreachable') || errno == 101 || errno == 51) {
      return const ErrorClass('network_unreachable', 'tcp', -2);
    }
    // Connection reset / broken pipe: đứt giữa chừng
    if (msg.contains('reset') || os.contains('reset') ||
        msg.contains('broken pipe') || os.contains('broken pipe')) {
      return const ErrorClass('connection', 'send', -2);
    }
    return const ErrorClass('socket', 'tcp', -2);
  }
  if (e is HttpException) {
    return const ErrorClass('connection', 'receive', -2);
  }
  if (e is FormatException) {
    return const ErrorClass('parse', 'receive', -1);
  }
  if (e is ArgumentError) {
    return const ErrorClass('other', '', -3);
  }
  return const ErrorClass('other', '', -1);
}

/// Những error_type đáng chạy ConnectionProbe (request có thể chưa tới server).
bool shouldProbe(String errorType) => const {
      'timeout',
      'dns_fail',
      'tcp_refused',
      'tcp_timeout',
      'network_unreachable',
      'connection',
      'ssl_fail',
      'socket',
    }.contains(errorType);
