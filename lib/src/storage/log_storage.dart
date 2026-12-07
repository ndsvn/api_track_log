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
/// Một file DB, nhiều hàng đợi (cột `queue`): log API của ApiTrackLog nằm ở
/// hàng [apiLogsQueue], mỗi DurableQueue (event app, thao tác...) một hàng
/// riêng. Các hàng độc lập: lấy / trả / dọn của hàng này không đụng hàng khác.
class LogStorage {
  LogStorage._();

  /// Dùng chung cho cả SDK: một DB, một kết nối.
  static final LogStorage shared = LogStorage._();

  static const String apiLogsQueue = 'api_logs';
  static const _table = 'api_logs';
  static const _dbName = 'api_track_log.db';

  Database? _db;
  Future<void>? _opening;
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
    final dir = await getDatabasesPath();
    _db = await openDatabase(
      join(dir, _dbName),
      version: 2,
      onCreate: (db, version) async {
        await db.execute('''
          CREATE TABLE $_table (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            queue TEXT NOT NULL DEFAULT '$apiLogsQueue',
            payload TEXT NOT NULL,
            is_error INTEGER NOT NULL DEFAULT 0,
            status INTEGER NOT NULL DEFAULT 0,
            retry_count INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL
          )
        ''');
        await db.execute(
          'CREATE INDEX idx_queue_status_id ON $_table(queue, status, id)',
        );
        await db.execute(
          'CREATE INDEX idx_created_at ON $_table(created_at)',
        );
      },
      onUpgrade: (db, from, to) async {
        if (from < 2) {
          // v1 chỉ có log API: dòng cũ thuộc hàng api_logs (giá trị mặc định).
          await db.execute(
            "ALTER TABLE $_table ADD COLUMN queue TEXT NOT NULL "
            "DEFAULT '$apiLogsQueue'",
          );
          await db.execute('DROP INDEX IF EXISTS idx_status_id');
          await db.execute(
            'CREATE INDEX idx_queue_status_id ON $_table(queue, status, id)',
          );
        }
      },
    );
  }

  bool get isOpen => _db != null;

  static String _in(int n) => List.filled(n, '?').join(',');

  /// Ghi 1 dòng, trả về id để có thể update thêm kết quả probe sau.
  /// [holdForProbe]: giữ dòng ở trạng thái probing (chưa gửi) tới khi gọi
  /// [completeProbe].
  Future<int> insert(
    String payload, {
    String queue = apiLogsQueue,
    bool isError = false,
    bool holdForProbe = false,
  }) {
    return _db!.insert(_table, {
      'queue': queue,
      'payload': payload,
      'is_error': isError ? 1 : 0,
      'status': holdForProbe ? _Status.probing : _Status.pending,
      'retry_count': 0,
      'created_at': DateTime.now().millisecondsSinceEpoch,
    });
  }

  /// Probe xong: đính kết quả vào payload (nếu có) và thả dòng về pending
  /// để flush gửi đi.
  Future<void> completeProbe(int id, {String? payload}) async {
    await _db!.update(
      _table,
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
    return _db!.transaction((txn) async {
      final rows = await txn.query(
        _table,
        columns: ['id', 'payload'],
        where: 'queue = ? AND status = ?',
        whereArgs: [queue, _Status.pending],
        orderBy: 'id ASC',
        limit: limit,
      );
      if (rows.isEmpty) return const <StoredLog>[];
      final ids = rows.map((r) => r['id'] as int).toList();
      await txn.update(
        _table,
        {'status': _Status.sending},
        where: 'id IN (${_in(ids.length)})',
        whereArgs: ids,
      );
      return [
        for (final r in rows) StoredLog(r['id'] as int, r['payload'] as String),
      ];
    });
  }

  /// Gửi thành công - xóa hẳn.
  Future<void> deleteByIds(List<int> ids) async {
    if (ids.isEmpty) return;
    await _db!.delete(
      _table,
      where: 'id IN (${_in(ids.length)})',
      whereArgs: ids,
    );
  }

  /// Gửi fail - trả về pending để lần flush sau thử lại.
  Future<void> releaseByIds(List<int> ids) async {
    if (ids.isEmpty) return;
    await _db!.rawUpdate(
      'UPDATE $_table SET status = ?, retry_count = retry_count + 1 '
      'WHERE id IN (${_in(ids.length)})',
      [_Status.pending, ...ids],
    );
  }

  /// Gọi lúc init của [queue]: dòng kẹt ở sending (app bị kill giữa lúc gửi)
  /// hoặc probing (kill giữa lúc probe) → pending. Log lỗi gốc vẫn được gửi,
  /// chỉ thiếu kết quả probe. Chỉ đụng hàng của mình: hàng khác có thể đang
  /// gửi dở.
  Future<void> resetSending({String queue = apiLogsQueue}) async {
    await _db!.update(
      _table,
      {'status': _Status.pending},
      where: 'queue = ? AND status IN (?, ?)',
      whereArgs: [queue, _Status.sending, _Status.probing],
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
    await _db!.delete(
      _table,
      where: 'queue = ? AND created_at < ?',
      whereArgs: [queue, cutoff],
    );
    await _db!.rawDelete(
      'DELETE FROM $_table WHERE queue = ? AND id NOT IN '
      '(SELECT id FROM $_table WHERE queue = ? ORDER BY id DESC LIMIT ?)',
      [queue, queue, maxRows],
    );
  }

  Future<int> pendingCount({String queue = apiLogsQueue}) async {
    final rows = await _db!.rawQuery(
      'SELECT COUNT(*) AS c FROM $_table WHERE queue = ? AND status = ?',
      [queue, _Status.pending],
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
    await db?.close();
  }
}
