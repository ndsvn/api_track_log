import 'package:path/path.dart';
import 'package:sqflite/sqflite.dart';

/// Trạng thái 1 dòng log trong SQLite.
class _Status {
  static const pending = 0;
  static const sending = 1;
}

/// 1 dòng log đã persist, payload là JSON string sẵn sàng gửi.
class StoredLog {
  final int id;
  final String payload;
  const StoredLog(this.id, this.payload);
}

/// Tầng bền vững: mọi log ghi vào SQLite trước, gửi xong mới xóa.
/// Kill app / mất mạng không mất log - mở lại gửi tiếp.
class LogStorage {
  static const _table = 'api_logs';
  Database? _db;

  Future<void> open({String dbName = 'api_track_log.db'}) async {
    final dir = await getDatabasesPath();
    _db = await openDatabase(
      join(dir, dbName),
      version: 1,
      onCreate: (db, version) async {
        await db.execute('''
          CREATE TABLE $_table (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            payload TEXT NOT NULL,
            is_error INTEGER NOT NULL DEFAULT 0,
            status INTEGER NOT NULL DEFAULT 0,
            retry_count INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL
          )
        ''');
        await db.execute(
          'CREATE INDEX idx_status_id ON $_table(status, id)',
        );
        await db.execute(
          'CREATE INDEX idx_created_at ON $_table(created_at)',
        );
      },
    );
  }

  bool get isOpen => _db != null;

  /// Ghi 1 log, trả về id để có thể update thêm kết quả probe sau.
  Future<int> insert(String payload, {required bool isError}) {
    return _db!.insert(_table, {
      'payload': payload,
      'is_error': isError ? 1 : 0,
      'status': _Status.pending,
      'retry_count': 0,
      'created_at': DateTime.now().millisecondsSinceEpoch,
    });
  }

  /// Cập nhật payload (đính kết quả connection probe vào log lỗi đã ghi).
  Future<void> updatePayload(int id, String payload) async {
    await _db!.update(
      _table,
      {'payload': payload},
      where: 'id = ?',
      whereArgs: [id],
    );
  }

  /// Lấy 1 batch pending và đánh dấu sending (atomic trong transaction) -
  /// nhiều lần flush chồng nhau không gửi trùng.
  Future<List<StoredLog>> takeBatch(int limit) async {
    return _db!.transaction((txn) async {
      final rows = await txn.query(
        _table,
        columns: ['id', 'payload'],
        where: 'status = ?',
        whereArgs: [_Status.pending],
        orderBy: 'id ASC',
        limit: limit,
      );
      if (rows.isEmpty) return const <StoredLog>[];
      final ids = rows.map((r) => r['id'] as int).toList();
      await txn.update(
        _table,
        {'status': _Status.sending},
        where: 'id IN (${List.filled(ids.length, '?').join(',')})',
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
      where: 'id IN (${List.filled(ids.length, '?').join(',')})',
      whereArgs: ids,
    );
  }

  /// Gửi fail - trả về pending để lần flush sau thử lại.
  Future<void> releaseByIds(List<int> ids) async {
    if (ids.isEmpty) return;
    await _db!.rawUpdate(
      'UPDATE $_table SET status = ?, retry_count = retry_count + 1 '
      'WHERE id IN (${List.filled(ids.length, '?').join(',')})',
      [_Status.pending, ...ids],
    );
  }

  /// Gọi lúc init: dòng kẹt ở sending (app bị kill giữa lúc gửi) → pending.
  Future<void> resetSending() async {
    await _db!.update(
      _table,
      {'status': _Status.pending},
      where: 'status = ?',
      whereArgs: [_Status.sending],
    );
  }

  /// Dọn dòng quá tuổi + giữ tổng số dòng dưới trần (xóa cũ nhất trước).
  Future<void> purge(Duration retention, int maxRows) async {
    final cutoff =
        DateTime.now().subtract(retention).millisecondsSinceEpoch;
    await _db!.delete(_table, where: 'created_at < ?', whereArgs: [cutoff]);
    await _db!.rawDelete(
      'DELETE FROM $_table WHERE id NOT IN '
      '(SELECT id FROM $_table ORDER BY id DESC LIMIT ?)',
      [maxRows],
    );
  }

  Future<int> pendingCount() async {
    final rows = await _db!.rawQuery(
      'SELECT COUNT(*) AS c FROM $_table WHERE status = ?',
      [_Status.pending],
    );
    return rows.first['c'] as int;
  }

  Future<void> close() async {
    await _db?.close();
    _db = null;
  }
}
