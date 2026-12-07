import 'package:path/path.dart';
import 'package:sqflite/sqflite.dart';

/// Trạng thái 1 dòng trong SQLite.
class _Status {
  static const pending = 0;
  static const sending = 1;

  /// Log lỗi đang chờ kết quả connection probe - flush KHÔNG được lấy, nếu
  /// không sẽ gửi đi bản thiếu dns_ok/doh_ok/ref_ok/diag.
  static const probing = 2;
}

/// 1 dòng đã persist, payload là JSON string sẵn sàng gửi.
class StoredLog {
  final int id;
  final String payload;
  const StoredLog(this.id, this.payload);
}

/// Tầng bền vững: mọi dòng ghi vào SQLite trước, gửi xong mới xóa.
/// Kill app / mất mạng không mất - mở lại gửi tiếp.
///
/// Một file DB, nhiều hàng đợi độc lập (lấy / trả / dọn của hàng này không
/// đụng hàng khác):
/// - [apiLogsQueue]: log API của ApiTrackLog, bảng `api_logs` - GIỮ NGUYÊN
///   schema v1.
/// - Hàng khác (DurableQueue: event app, thao tác...): bảng `queue_items`,
///   phân biệt bằng cột `queue`. Bảng riêng để bản app cũ (SDK <= 1.1.x, chỉ
///   biết `api_logs`) lỡ được cài đè lên bản mới cũng không lấy nhầm event
///   gửi vào endpoint log API.
class LogStorage {
  LogStorage._();

  /// Dùng chung cho cả SDK: một DB, một kết nối.
  static final LogStorage shared = LogStorage._();

  static const String apiLogsQueue = 'api_logs';
  static const _apiTable = 'api_logs';
  static const _qTable = 'queue_items';
  static const _dbName = 'api_track_log.db';

  Database? _db;
  Future<void>? _opening;
  Future<void>? _closing;
  int _users = 0;

  /// Mở DB (đếm số nơi đang dùng; mở thật 1 lần). Lỗi thì throw - lần gọi
  /// sau thử mở lại.
  Future<void> open() async {
    _users++;
    try {
      await (_opening ??= _open());
    } catch (_) {
      _users--;
      _opening = null;
      rethrow;
    }
  }

  Future<void> _open() async {
    // Đóng dở của lượt trước: chờ xong, kẻo sqflite trả lại đúng kết nối đang
    // bị đóng.
    await _closing;
    final dir = await getDatabasesPath();
    _db = await openDatabase(
      join(dir, _dbName),
      version: 2,
      onCreate: (db, version) async {
        await db.execute('''
          CREATE TABLE $_apiTable (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            payload TEXT NOT NULL,
            is_error INTEGER NOT NULL DEFAULT 0,
            status INTEGER NOT NULL DEFAULT 0,
            retry_count INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL
          )
        ''');
        await db.execute(
          'CREATE INDEX idx_status_id ON $_apiTable(status, id)',
        );
        await db.execute(
          'CREATE INDEX idx_created_at ON $_apiTable(created_at)',
        );
        await _createQueueTable(db);
      },
      // v1 -> v2: chỉ THÊM bảng queue_items, không đụng api_logs. Bản cũ cài
      // đè (hạ version) rồi lên lại: IF NOT EXISTS, không lỗi.
      onUpgrade: (db, from, to) async {
        if (from < 2) await _createQueueTable(db);
      },
    );
  }

  static Future<void> _createQueueTable(Database db) async {
    await db.execute('''
      CREATE TABLE IF NOT EXISTS $_qTable (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        queue TEXT NOT NULL,
        payload TEXT NOT NULL,
        status INTEGER NOT NULL DEFAULT 0,
        retry_count INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL
      )
    ''');
    await db.execute(
      'CREATE INDEX IF NOT EXISTS idx_q_queue_status_id '
      'ON $_qTable(queue, status, id)',
    );
  }

  bool get isOpen => _db != null;

  static String _in(int n) => List.filled(n, '?').join(',');

  static bool _isApi(String queue) => queue == apiLogsQueue;
  static String _tableOf(String queue) => _isApi(queue) ? _apiTable : _qTable;

  /// Điều kiện lọc theo hàng (+ điều kiện thêm [w]) và tham số tương ứng.
  static (String, List<Object?>) _where(
    String queue,
    String w,
    List<Object?> args,
  ) =>
      _isApi(queue) ? (w, args) : ('queue = ? AND $w', [queue, ...args]);

  /// Ghi 1 dòng, trả về id để có thể update thêm kết quả probe sau.
  /// [holdForProbe]: giữ dòng ở trạng thái probing (chưa gửi) tới khi gọi
  /// [completeProbe].
  Future<int> insert(
    String payload, {
    String queue = apiLogsQueue,
    bool isError = false,
    bool holdForProbe = false,
  }) {
    final now = DateTime.now().millisecondsSinceEpoch;
    if (!_isApi(queue)) {
      return _db!.insert(_qTable, {
        'queue': queue,
        'payload': payload,
        'status': _Status.pending,
        'retry_count': 0,
        'created_at': now,
      });
    }
    return _db!.insert(_apiTable, {
      'payload': payload,
      'is_error': isError ? 1 : 0,
      'status': holdForProbe ? _Status.probing : _Status.pending,
      'retry_count': 0,
      'created_at': now,
    });
  }

  /// Probe xong: đính kết quả vào payload (nếu có) và thả dòng về pending
  /// để flush gửi đi.
  Future<void> completeProbe(int id, {String? payload}) async {
    await _db!.update(
      _apiTable,
      {
        if (payload != null) 'payload': payload,
        'status': _Status.pending,
      },
      where: 'id = ? AND status = ?',
      whereArgs: [id, _Status.probing],
    );
  }

  /// Lấy 1 batch pending của [queue] và đánh dấu sending (atomic trong
  /// transaction) - nhiều lần flush chồng nhau không gửi trùng.
  Future<List<StoredLog>> takeBatch(
    int limit, {
    String queue = apiLogsQueue,
  }) async {
    final table = _tableOf(queue);
    final (where, args) = _where(queue, 'status = ?', [_Status.pending]);
    return _db!.transaction((txn) async {
      final rows = await txn.query(
        table,
        columns: ['id', 'payload'],
        where: where,
        whereArgs: args,
        orderBy: 'id ASC',
        limit: limit,
      );
      if (rows.isEmpty) return const <StoredLog>[];
      final ids = rows.map((r) => r['id'] as int).toList();
      await txn.update(
        table,
        {'status': _Status.sending},
        where: 'id IN (${_in(ids.length)})',
        whereArgs: ids,
      );
      return [
        for (final r in rows) StoredLog(r['id'] as int, r['payload'] as String),
      ];
    });
  }

  /// Gửi thành công - xóa hẳn. [queue] phải là hàng đã lấy ra các id này.
  Future<void> deleteByIds(
    List<int> ids, {
    String queue = apiLogsQueue,
  }) async {
    if (ids.isEmpty) return;
    await _db!.delete(
      _tableOf(queue),
      where: 'id IN (${_in(ids.length)})',
      whereArgs: ids,
    );
  }

  /// Gửi fail - trả về pending để lần flush sau thử lại.
  Future<void> releaseByIds(
    List<int> ids, {
    String queue = apiLogsQueue,
  }) async {
    if (ids.isEmpty) return;
    await _db!.rawUpdate(
      'UPDATE ${_tableOf(queue)} SET status = ?, retry_count = retry_count + 1 '
      'WHERE id IN (${_in(ids.length)})',
      [_Status.pending, ...ids],
    );
  }

  /// Gọi lúc init của [queue]: dòng kẹt ở sending (app bị kill giữa lúc gửi)
  /// hoặc probing (kill giữa lúc probe) → pending. Log lỗi gốc vẫn được gửi,
  /// chỉ thiếu kết quả probe. Chỉ đụng hàng của mình: hàng khác có thể đang
  /// gửi dở.
  Future<void> resetSending({String queue = apiLogsQueue}) async {
    final (where, args) = _where(
      queue,
      'status IN (?, ?)',
      [_Status.sending, _Status.probing],
    );
    await _db!.update(
      _tableOf(queue),
      {'status': _Status.pending},
      where: where,
      whereArgs: args,
    );
  }

  /// Dọn dòng quá tuổi + giữ số dòng của [queue] dưới trần (xóa cũ nhất
  /// trước).
  Future<void> purge(
    Duration retention,
    int maxRows, {
    String queue = apiLogsQueue,
  }) async {
    final cutoff = DateTime.now().subtract(retention).millisecondsSinceEpoch;
    final table = _tableOf(queue);
    final (where, args) = _where(queue, 'created_at < ?', [cutoff]);
    await _db!.delete(table, where: where, whereArgs: args);
    final (keep, keepArgs) = _where(queue, '1 = 1', const []);
    final (outer, outerArgs) = _where(queue, 'id NOT IN', const []);
    await _db!.rawDelete(
      'DELETE FROM $table WHERE $outer '
      '(SELECT id FROM $table WHERE $keep ORDER BY id DESC LIMIT ?)',
      [...outerArgs, ...keepArgs, maxRows],
    );
  }

  Future<int> pendingCount({String queue = apiLogsQueue}) async {
    final (where, args) = _where(queue, 'status = ?', [_Status.pending]);
    final rows = await _db!.rawQuery(
      'SELECT COUNT(*) AS c FROM ${_tableOf(queue)} WHERE $where',
      args,
    );
    return rows.first['c'] as int;
  }

  /// Trả lượt dùng; nơi cuối cùng trả thì đóng DB.
  Future<void> close() async {
    if (_users > 0) _users--;
    if (_users > 0) return;
    final db = _db;
    _db = null;
    _opening = null;
    if (db == null) return;
    final c = db.close();
    _closing = c;
    try {
      await c;
    } finally {
      if (identical(_closing, c)) _closing = null;
    }
  }
}
