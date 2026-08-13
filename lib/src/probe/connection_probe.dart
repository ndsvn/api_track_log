// Connection probe - chạy khi 1 API call fail để xác định CHÍNH XÁC chết ở bước nào:
//
//   1. DNS hệ thống (nhà mạng)  -> dns_fail nếu không phân giải được
//   2. DoH (DNS-over-HTTPS qua 1.1.1.1 / 8.8.8.8, KHÔNG cần DNS hệ thống)
//        - DoH ok + DNS fail  => DNS nhà mạng hỏng (ca "có mạng mà không vào được" phổ biến nhất)
//        - DoH cũng fail      => khả năng máy không có internet thật
//   3. TCP connect tới ip:443   -> tcp_timeout (firewall/route/server down) | tcp_refused
//   4. TLS handshake (SNI = host thật) -> ssl_fail (cert, giờ thiết bị sai, nhà mạng chặn)
//   5. Host đối chứng (google:443)     -> ref_ok chứng minh máy có internet
//
// Chỉ dùng dart:io + dart:convert, không thêm dependency.
//
// Dùng:
//   final probe = await ConnectionProbe.run('bbs-gateway.bonbonshop.vn');
//   entry.applyProbe(probe); // xem api_logger.dart

import 'dart:async';
import 'dart:convert';
import 'dart:io';

/// Trạng thái 1 bước probe. Quy ước gửi lên server: 0 = không probe, 1 = ok, 2 = fail.
class ProbeStep {
  bool? ok; // null = chưa chạy
  int ms = 0;
  String detail = '';

  int get code => ok == null ? 0 : (ok! ? 1 : 2);

  Map<String, dynamic> toJson() => {'ok': ok, 'ms': ms, 'detail': detail};
}

class ProbeResult {
  final String host;
  final int port;
  final ProbeStep dns = ProbeStep();
  final ProbeStep doh = ProbeStep();
  final ProbeStep tcp = ProbeStep();
  final ProbeStep tls = ProbeStep();
  final ProbeStep ref = ProbeStep();
  String dnsIp = '';
  String dohIp = '';

  /// Kết luận: dns_fail | no_internet | tcp_timeout | tcp_refused | ssl_fail | reachable
  String conclusion = '';

  /// Bước fail đầu tiên: dns | tcp | tls | receive
  String errorPhase = '';

  ProbeResult(this.host, this.port);

  Map<String, dynamic> toJson() => {
        'host': host,
        'port': port,
        'dns': dns.toJson(),
        'doh': doh.toJson(),
        'tcp': tcp.toJson(),
        'tls': tls.toJson(),
        'ref': ref.toJson(),
        'dns_ip': dnsIp,
        'doh_ip': dohIp,
        'conclusion': conclusion,
        'error_phase': errorPhase,
      };
}

class ConnectionProbe {
  static const _dnsTimeout = Duration(seconds: 5);
  static const _dohTimeout = Duration(seconds: 6);
  static const _tcpTimeout = Duration(seconds: 6);
  static const _tlsTimeout = Duration(seconds: 8);
  static const _refHost = 'www.google.com';

  /// Chạy toàn bộ probe với [host] của API bị lỗi. Không bao giờ throw.
  static Future<ProbeResult> run(String host, {int port = 443}) async {
    final r = ProbeResult(host, port);

    // --- 1. DNS hệ thống ---
    final swDns = Stopwatch()..start();
    try {
      final addrs = await InternetAddress.lookup(host).timeout(_dnsTimeout);
      final v4 = addrs.where((a) => a.type == InternetAddressType.IPv4).toList();
      r.dns.ok = addrs.isNotEmpty;
      r.dnsIp = (v4.isNotEmpty ? v4.first : addrs.first).address;
      r.dns.detail = addrs.map((a) => a.address).join(',');
    } catch (e) {
      r.dns.ok = false;
      r.dns.detail = _short(e);
    }
    r.dns.ms = swDns.elapsedMilliseconds;

    // --- 2. DoH (đi thẳng tới IP resolver nên không phụ thuộc DNS hệ thống) ---
    final swDoh = Stopwatch()..start();
    var dohIp = await _dohLookup('https://1.1.1.1/dns-query?name=$host&type=A',
        dnsJsonAccept: true);
    dohIp ??= await _dohLookup('https://8.8.8.8/resolve?name=$host&type=A');
    r.doh.ms = swDoh.elapsedMilliseconds;
    if (dohIp != null) {
      r.doh.ok = true;
      r.dohIp = dohIp;
      r.doh.detail = dohIp;
    } else {
      r.doh.ok = false;
      r.doh.detail = 'both 1.1.1.1 and 8.8.8.8 failed';
    }

    // --- 3. TCP connect (dùng IP từ DNS, fallback IP từ DoH) ---
    final ip = r.dnsIp.isNotEmpty ? r.dnsIp : r.dohIp;
    Socket? socket;
    if (ip.isNotEmpty) {
      final swTcp = Stopwatch()..start();
      try {
        socket = await Socket.connect(ip, port, timeout: _tcpTimeout);
        r.tcp.ok = true;
        r.tcp.detail = '$ip:$port';
      } on TimeoutException {
        r.tcp.ok = false;
        r.tcp.detail = 'tcp connect timeout $ip:$port';
      } on SocketException catch (e) {
        r.tcp.ok = false;
        r.tcp.detail = _short(e);
      } catch (e) {
        r.tcp.ok = false;
        r.tcp.detail = _short(e);
      }
      r.tcp.ms = swTcp.elapsedMilliseconds;
    }

    // --- 4. TLS handshake trên socket vừa mở, SNI = hostname thật ---
    if (socket != null) {
      final swTls = Stopwatch()..start();
      try {
        final secure = await SecureSocket.secure(socket, host: host)
            .timeout(_tlsTimeout);
        r.tls.ok = true;
        final cert = secure.peerCertificate;
        if (cert != null) {
          r.tls.detail =
              'cert: ${cert.subject}, expires ${cert.endValidity.toIso8601String()}';
        }
        secure.destroy();
      } on HandshakeException catch (e) {
        r.tls.ok = false;
        r.tls.detail = _short(e);
        socket.destroy();
      } catch (e) {
        r.tls.ok = false;
        r.tls.detail = _short(e);
        socket.destroy();
      }
      r.tls.ms = swTls.elapsedMilliseconds;
    }

    // --- 5. Host đối chứng: máy có internet thật không? ---
    final swRef = Stopwatch()..start();
    try {
      final addrs = await InternetAddress.lookup(_refHost).timeout(_dnsTimeout);
      final s = await Socket.connect(addrs.first, 443, timeout: _tcpTimeout);
      s.destroy();
      r.ref.ok = true;
    } catch (e) {
      // DNS hệ thống chết thì lookup google cũng chết - nhưng DoH ok vẫn chứng
      // minh được là có internet (đã kết nối TLS tới 1.1.1.1 thành công).
      r.ref.ok = false;
      r.ref.detail = _short(e);
    }
    r.ref.ms = swRef.elapsedMilliseconds;

    _conclude(r);
    return r;
  }

  static void _conclude(ProbeResult r) {
    final hasInternet = r.ref.ok == true || r.doh.ok == true;

    if (r.dns.ok == false) {
      if (r.doh.ok == true) {
        // DNS nhà mạng hỏng nhưng internet vẫn sống -> đúng ca "có mạng mà không vào được"
        r.conclusion = 'dns_fail';
        r.errorPhase = 'dns';
      } else if (!hasInternet) {
        r.conclusion = 'no_internet';
        r.errorPhase = 'dns';
      } else {
        r.conclusion = 'dns_fail';
        r.errorPhase = 'dns';
      }
      // vẫn có thể TCP/TLS ok nếu DoH cứu được IP - giữ nguyên kết luận DNS
      if (r.tcp.ok != true) return;
    }

    if (r.tcp.ok == false) {
      r.conclusion =
          r.tcp.detail.contains('refused') ? 'tcp_refused' : 'tcp_timeout';
      r.errorPhase = 'tcp';
      return;
    }
    if (r.tls.ok == false) {
      r.conclusion = 'ssl_fail';
      r.errorPhase = 'tls';
      return;
    }
    if (r.conclusion.isEmpty) {
      // mọi bước đều ok tại thời điểm probe -> lỗi ban đầu là thoáng qua
      // hoặc chết ở tầng HTTP (gửi/nhận response)
      r.conclusion = 'reachable';
      r.errorPhase = 'receive';
    }
  }

  /// Query 1 DoH endpoint, trả về IP đầu tiên của A record (null nếu fail).
  static Future<String?> _dohLookup(String url,
      {bool dnsJsonAccept = false}) async {
    HttpClient? client;
    try {
      client = HttpClient()..connectionTimeout = _tcpTimeout;
      final req = await client.getUrl(Uri.parse(url)).timeout(_dohTimeout);
      if (dnsJsonAccept) req.headers.set('accept', 'application/dns-json');
      final res = await req.close().timeout(_dohTimeout);
      if (res.statusCode != 200) return null;
      final body = await res.transform(utf8.decoder).join().timeout(_dohTimeout);
      final json = jsonDecode(body) as Map<String, dynamic>;
      final answers = (json['Answer'] as List?) ?? [];
      for (final a in answers) {
        if (a['type'] == 1) return a['data'] as String; // type 1 = A record
      }
      return null;
    } catch (_) {
      return null;
    } finally {
      client?.close(force: true);
    }
  }

  static String _short(Object e) {
    final s = e.toString();
    return s.length > 300 ? s.substring(0, 300) : s;
  }
}
