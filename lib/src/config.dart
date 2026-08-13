class ApiTrackLogConfig {
  /// Endpoint ingest của service api-log-event, ví dụ
  /// `https://api-log.bonbonshop.vn/v1/logs/batch`.
  final String endpoint;

  /// API key của app (map key → app ở phía server: spvb, bbs...).
  final String apiKey;

  /// qc | qa | prod
  final String env;

  /// Chu kỳ gửi batch.
  final Duration flushInterval;

  /// Số log tối đa mỗi lần POST.
  final int batchSize;

  /// Trần số dòng trong SQLite - vượt thì xóa dòng cũ nhất (chống phình DB
  /// khi offline lâu ngày).
  final int maxRows;

  /// Log quá tuổi này bị xóa dù chưa gửi được.
  final Duration retention;

  /// Connection probe tối đa 1 lần / host / khoảng này (server sập không
  /// gây bão probe).
  final Duration probeThrottle;

  /// Timeout cho 1 lần POST batch.
  final Duration sendTimeout;

  /// In log debug ra console.
  final bool debug;

  const ApiTrackLogConfig({
    required this.endpoint,
    required this.apiKey,
    required this.env,
    this.flushInterval = const Duration(seconds: 15),
    this.batchSize = 100,
    this.maxRows = 20000,
    this.retention = const Duration(days: 7),
    this.probeThrottle = const Duration(seconds: 60),
    this.sendTimeout = const Duration(seconds: 20),
    this.debug = false,
  });
}
