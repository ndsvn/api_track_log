import 'dart:convert';
import 'dart:io';

import 'package:api_track_log/api_track_log.dart';
import 'package:api_track_log/src/storage/log_storage.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:path/path.dart' as p;
import 'package:sqflite_common_ffi/sqflite_ffi.dart';

/// Server giả: ghi lại từng lô nhận được, trả mã HTTP theo [nextStatus].
class _FakeServer {
  late HttpServer _srv;
  final List<List<dynamic>> batches = [];
  final List<String> apiKeys = [];
  int nextStatus = 200;

  Future<void> start() async {
    _srv = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    _srv.listen((req) async {
      final body = await utf8.decoder.bind(req).join();
      apiKeys.add(req.headers.value('x-api-key') ?? '');
      if (nextStatus >= 200 && nextStatus < 300) {
        batches.add(jsonDecode(body) as List<dynamic>);
      }
      req.response.statusCode = nextStatus;
      await req.response.close();
    });
  }

  String get url => 'http://127.0.0.1:${_srv.port}/v1/events/batch';
  List<dynamic> get all => [for (final b in batches) ...b];
  Future<void> stop() => _srv.close(force: true);
}

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();
  // flutter_test chặn mọi HttpClient (trả 400) - test này cần mạng thật tới
  // server giả trên localhost.
  HttpOverrides.global = null;
  sqfliteFfiInit();
  databaseFactory = databaseFactoryFfi;

  late Directory dir;
  late _FakeServer server;
  final queues = <DurableQueue>[];

  /// Hàng đợi đã khởi động xong và gửi xong dòng tồn (lượt gửi lúc khởi
  /// động không chen vào các bước của test).
  Future<DurableQueue> q({
    String name = 'events',
    int batchSize = 50,
    Map<String, dynamic>? Function(Map<String, dynamic>)? beforeSend,
  }) async {
    final x = DurableQueue(
      name: name,
      endpoint: server.url,
      apiKey: 'k1',
      batchSize: batchSize,
      flushInterval: const Duration(hours: 1), // chỉ gửi khi test bảo gửi
      beforeSend: beforeSend,
    );
    queues.add(x);
    await x.start();
    await x.flush();
    return x;
  }

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('atl_test');
    await databaseFactory.setDatabasesPath(dir.path);
    server = _FakeServer();
    await server.start();
  });

  tearDown(() async {
    for (final x in queues) {
      await x.dispose();
    }
    queues.clear();
    // test hỏng giữa chừng có thể chưa trả DB - đóng hẳn trước khi xoá thư mục
    while (LogStorage.shared.isOpen) {
      await LogStorage.shared.close();
    }
    await server.stop();
    await dir.delete(recursive: true);
  });

  test('add rồi flush: server nhận đúng lô, thứ tự ghi, kèm API key', () async {
    final x = await q();
    for (var i = 0; i < 3; i++) {
      await x.add({'i': i});
    }
    expect(server.batches, isEmpty, reason: 'chưa tới chu kỳ, chưa đủ lô');
    await x.flush();
    expect(server.all, [
      {'i': 0},
      {'i': 1},
      {'i': 2},
    ]);
    expect(server.apiKeys.last, 'k1');
    await x.flush();
    expect(server.batches.length, 1, reason: 'đã xoá sau khi gửi');
  });

  test('urgent: gửi ngay khi ghi xong', () async {
    final x = await q();
    await x.add({'e': 'screen_view'});
    await x.add({'e': 'order_created'}, urgent: true);
    expect(server.all, [
      {'e': 'screen_view'},
      {'e': 'order_created'},
    ]);
  });

  test('đủ batchSize thì tự gửi, chia lô đúng cỡ', () async {
    final x = await q(batchSize: 2);
    for (var i = 0; i < 5; i++) {
      await x.add({'i': i});
    }
    await x.flush();
    expect([for (final b in server.batches) b.length], [2, 2, 1]);
  });

  test('5xx: giữ lại, lần sau gửi; 400: bỏ hẳn', () async {
    final x = await q();
    server.nextStatus = 503;
    await x.add({'a': 1}, urgent: true);
    expect(server.all, isEmpty);
    server.nextStatus = 200;
    await x.flush();
    expect(server.all, [
      {'a': 1},
    ]);

    server.nextStatus = 400;
    await x.add({'b': 1}, urgent: true);
    server.nextStatus = 200;
    await x.flush();
    expect(
        server.all,
        [
          {'a': 1},
        ],
        reason: 'dòng bị 400 không gửi lại');
  });

  test('BỀN: kill app khi chưa gửi -> mở lại gửi tiếp', () async {
    final x = await q();
    server.nextStatus = 503;
    await x.add({'e': 'order_created'}, urgent: true);
    await x.dispose(); // "kill app": dòng còn trong DB
    server.nextStatus = 200;
    final y = await q();
    await y.start(); // init phiên sau gửi dòng tồn
    await y.flush();
    expect(server.all, [
      {'e': 'order_created'},
    ]);
  });

  test('beforeSend sửa / bỏ dòng ngay trước khi gửi', () async {
    final x = await q(
      beforeSend: (m) => m['drop'] == true ? null : {...m, 'user': 'u1'},
    );
    await x.add({'a': 1});
    await x.add({'drop': true});
    await x.flush();
    expect(server.all, [
      {'a': 1, 'user': 'u1'},
    ]);
  });

  test('đổi endpoint lúc chạy: dòng đang xếp hàng đi chỗ mới', () async {
    final x = await q();
    x.endpoint = 'http://127.0.0.1:1/nowhere';
    await x.add({'a': 1}, urgent: true);
    expect(server.all, isEmpty);
    x.endpoint = server.url;
    await x.flush();
    expect(server.all, [
      {'a': 1},
    ]);
  });

  test('hai hàng độc lập, không đụng hàng log API', () async {
    final ev = await q(name: 'events');
    final ac = await q(name: 'actions');
    await ev.add({'k': 'ev'});
    await ac.add({'k': 'ac'});
    final st = LogStorage.shared;
    await st.open();
    await st.insert('{"k":"api"}', isError: false);
    expect(await st.pendingCount(), 1);
    await ac.flush();
    expect(server.all, [
      {'k': 'ac'},
    ]);
    expect(await st.pendingCount(queue: 'events'), 1);
    expect(await st.pendingCount(), 1, reason: 'log API còn nguyên');
    await st.close();
  });

  Future<Database> openV1(String path) =>
      openDatabase(path, version: 1, onCreate: (db, v) async {
        await db.execute('''
          CREATE TABLE api_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            payload TEXT NOT NULL,
            is_error INTEGER NOT NULL DEFAULT 0,
            status INTEGER NOT NULL DEFAULT 0,
            retry_count INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL
          )''');
        await db.execute('CREATE INDEX idx_status_id ON api_logs(status, id)');
        await db.execute('CREATE INDEX idx_created_at ON api_logs(created_at)');
      });

  test('nâng DB v1 (chỉ log API) lên v2: log cũ giữ nguyên, vẫn gửi được',
      () async {
    final path = p.join(dir.path, 'api_track_log.db');
    final old = await openV1(path);
    await old.insert('api_logs', {
      'payload': '{"old":1}',
      'created_at': DateTime.now().millisecondsSinceEpoch,
    });
    await old.close();

    final st = LogStorage.shared;
    await st.open();
    final b = await st.takeBatch(10);
    expect([for (final x in b) x.payload], ['{"old":1}']);
    expect(await st.takeBatch(10, queue: 'events'), isEmpty);
    await st.close();
  });

  test('cài đè bản cũ (SDK 1.1.x): code cũ chỉ thấy log API, không thấy event',
      () async {
    final x = await q();
    server.nextStatus = 503;
    await x.add({'e': 'order_created'}, urgent: true); // nằm lại trong DB
    final st = LogStorage.shared;
    await st.open();
    await st.insert('{"api":1}');
    await st.close();
    await x.dispose();

    // Bản cũ: mở DB version 1 (sqflite hạ version, không có onDowngrade) và
    // đọc api_logs như LogStorage 1.1.0.
    final path = p.join(dir.path, 'api_track_log.db');
    final old = await openV1(path);
    final rows = await old.query('api_logs', columns: ['payload']);
    expect([for (final r in rows) r['payload']], ['{"api":1}']);
    await old.close();

    // Lên lại bản mới: event vẫn còn, gửi tiếp được.
    server.nextStatus = 200;
    final y = await q();
    await y.flush();
    expect(server.all, [
      {'e': 'order_created'},
    ]);
  });

  test('purge theo từng hàng: giữ maxRows dòng mới nhất', () async {
    final st = LogStorage.shared;
    await st.open();
    for (var i = 0; i < 5; i++) {
      await st.insert('$i', queue: 'events');
    }
    await st.insert('api');
    await st.purge(const Duration(days: 7), 2, queue: 'events');
    expect(
      [for (final x in await st.takeBatch(10, queue: 'events')) x.payload],
      ['3', '4'],
    );
    expect(await st.pendingCount(), 1);
    await st.close();
  });

  test('ApiTrackLog vẫn chạy như cũ, chung DB với DurableQueue', () async {
    final ev = await q();
    await ApiTrackLog.instance.init(ApiTrackLogConfig(
      endpoint: server.url.replaceFirst('events', 'logs'),
      apiKey: 'k1',
      env: 'qc',
      flushInterval: const Duration(hours: 1),
    ));
    ApiTrackLog.instance.logCall(
      method: 'GET',
      url: 'https://x/y',
      statusCode: 200,
      durationMs: 5,
    );
    await ev.add({'e': 1});
    await Future<void>.delayed(const Duration(milliseconds: 100));
    await ApiTrackLog.instance.flush();
    expect(server.all.length, 1);
    expect((server.all.single as Map)['url'], 'https://x/y');
    await ev.flush();
    expect((server.all.last as Map)['e'], 1);
    await ApiTrackLog.instance.dispose();
    await ev.add({'e': 2}, urgent: true); // DB vẫn mở cho hàng còn lại
    expect((server.all.last as Map)['e'], 2);
  });

  test(
      'DB không mở được (đĩa đầy / DB hỏng): KHÔNG throw, app chạy bình thường',
      () async {
    // Thư mục DB trỏ vào 1 FILE -> openDatabase chắc chắn lỗi.
    final bad = File(p.join(dir.path, 'not_a_dir'))..writeAsStringSync('x');
    await databaseFactory.setDatabasesPath(bad.path);

    // Log API: init không throw, SDK đứng yên, log bỏ qua không throw.
    await ApiTrackLog.instance.init(ApiTrackLogConfig(
      endpoint: server.url,
      apiKey: 'k1',
      env: 'qc',
    ));
    expect(ApiTrackLog.instance.isInitialized, isFalse);
    ApiTrackLog.instance
        .logCall(method: 'GET', url: 'u', statusCode: 500, durationMs: 1);
    await ApiTrackLog.instance.logFailure(
      method: 'GET',
      url: 'https://x/y',
      error: const SocketException('boom'),
      durationMs: 1,
    );

    // Event: lùi về RAM, vẫn gửi được.
    final x = await q();
    await x.add({'e': 'order_created'}, urgent: true);
    expect(server.all, [
      {'e': 'order_created'},
    ]);
  });

  test('hiệu năng: ghi 1.000 event (SQLite thật)', () async {
    final x = await q();
    final sw = Stopwatch()..start();
    for (var i = 0; i < 1000; i++) {
      await x.add({'EventName': 'screen_view', 'screen': 'S$i', 'i': i});
    }
    final perAddUs = sw.elapsedMicroseconds / 1000;
    // ignore: avoid_print
    print(
        'add(): ${perAddUs.toStringAsFixed(0)} µs / event (await xong ghi đĩa)');
    expect(perAddUs, lessThan(5000));
    await x.flush();
    expect(server.all.length, 1000);
  });
}
