@Tags(['slow'])
library;

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:bson/bson.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:test/test.dart';

import 'utils/compression_fixtures.dart';
import 'utils/native_test_utils.dart';
import 'utils/process_cpu_time.dart';
import 'utils/test_utils.dart';
import 'utils/tracking_vfs.dart';

enum _Encoding { plaintext, zstd, dictionary }

const _buckets = 10;
const _chunkSize = 500;
const _dictionaryId = '10000000-0000-4000-8000-000000000001';
const _columns = [
  'make',
  'model',
  'description',
  'asset_uuid',
  'site_uuid',
  'serial_number',
  'updated_at',
  'hours',
  'status',
  'attachment_sha256',
];

Uint8List _bson(Object line) => BsonCodec.serialize(line).byteList;

String _rowId(int index) => 'row-${index.toString().padLeft(8, '0')}';

/// Prebuilt server messages: serialization, fixture reads and server-side
/// compression are excluded from the measured client receive/apply pipeline.
final class _Workload {
  final _Encoding encoding;
  final int rows;
  final List<Uint8List> messages;
  final Uint8List checkpointLine;
  final Uint8List completeLine;

  _Workload(this.encoding, this.rows, List<String> plaintext,
      List<Uint8List>? frames, Uint8List dictionary)
      : messages = [],
        checkpointLine = _bson(checkpoint(lastOpId: rows, buckets: [
          for (var bucket = 0; bucket < _buckets; bucket++)
            bucketDescription('bucket$bucket', count: rows ~/ _buckets),
        ])),
        completeLine = _bson(checkpointComplete(lastOpId: rows.toString())) {
    final dictionaryId = BsonBinary.fromHexString(
        _dictionaryId.replaceAll('-', ''),
        subType: BsonBinary.subtypeUuid);
    if (encoding == _Encoding.dictionary) {
      messages.add(_bson({
        'dictionary': {
          'id': dictionaryId,
          'dictionary': BsonBinary.from(dictionary),
        }
      }));
    }
    final perBucket = rows ~/ _buckets;
    for (var bucket = 0; bucket < _buckets; bucket++) {
      for (var offset = 0; offset < perBucket; offset += _chunkSize) {
        final end = (offset + _chunkSize).clamp(0, perBucket);
        final operations = <Object>[];
        for (var row = offset; row < end; row++) {
          final index = bucket * perBucket + row;
          final sample = index % plaintext.length;
          operations.add({
            'op_id': '${index + 1}',
            'op': 'PUT',
            'object_type': 'assets',
            'object_id': _rowId(index),
            'checksum': 0,
            if (encoding == _Encoding.plaintext)
              'data': plaintext[sample]
            else
              'c': BsonBinary.from(frames![sample]),
          });
        }
        messages.add(_bson({
          'data': {
            'bucket': 'bucket$bucket',
            'has_more': end < perBucket,
            'data': operations,
            if (encoding == _Encoding.dictionary) 'dict': dictionaryId,
          }
        }));
      }
    }
  }
}

final class _Measurement {
  final Duration cpu;
  final Duration wall;
  final int readBlocks;
  final int writeBlocks;
  final int readBytes;
  final int writeBytes;
  final int readCalls;
  final int writeCalls;

  _Measurement(this.cpu, this.wall, this.readBlocks, this.writeBlocks,
      this.readBytes, this.writeBytes, this.readCalls, this.writeCalls);

  factory _Measurement.run(TrackingFileSystem? vfs, void Function() action) {
    vfs?.clearStats();
    final cpuBefore = processCpuTime();
    final timer = Stopwatch()..start();
    action();
    timer.stop();
    final cpu = processCpuTime() - cpuBefore;
    return _Measurement(
        cpu,
        timer.elapsed,
        vfs?.readBlocks ?? 0,
        vfs?.writeBlocks ?? 0,
        vfs?.readBytes ?? 0,
        vfs?.writeBytes ?? 0,
        (vfs?.dataReads ?? 0) + (vfs?.tempReads ?? 0),
        (vfs?.dataWrites ?? 0) + (vfs?.tempWrites ?? 0));
  }

  _Measurement operator +(_Measurement other) => _Measurement(
      cpu + other.cpu,
      wall + other.wall,
      readBlocks + other.readBlocks,
      writeBlocks + other.writeBlocks,
      readBytes + other.readBytes,
      writeBytes + other.writeBytes,
      readCalls + other.readCalls,
      writeCalls + other.writeCalls);

  Map<String, Object> toJson({required bool trackIo}) => {
        if (!trackIo) ...{
          'cpu_ms': cpu.inMicroseconds / 1000,
          'wall_ms': wall.inMicroseconds / 1000,
        },
        if (trackIo) ...{
          'read_blocks': readBlocks,
          'write_blocks': writeBlocks,
          'read_bytes': readBytes,
          'write_bytes': writeBytes,
          'read_calls': readCalls,
          'write_calls': writeCalls,
        },
      };
}

/// A new database per run makes dictionary persistence, oplog/index writes,
/// managed-table writes and journaling comparable across all three encodings.
Map<String, _Measurement> _run(
    _Workload workload, List<Map<String, dynamic>> expected,
    {required bool trackIo}) {
  // Timings must use a native SQLite VFS: even an uninstrumented Dart VFS adds
  // callbacks across the FFI boundary. Only the separate I/O pass uses Dart.
  final vfs = trackIo
      ? TrackingFileSystem(
          parent: InMemoryFileSystem(), name: 'compression-e2e-vfs')
      : null;
  if (vfs != null) {
    sqlite3.registerVirtualFileSystem(vfs);
  }
  final db = sqlite3.open('benchmark.db', vfs: vfs?.name ?? 'memdb');
  try {
    db.execute('PRAGMA page_size = 4096');
    db.execute('PRAGMA cache_size = -2048');
    db.execute('PRAGMA journal_mode = DELETE');
    // The I/O pass models paged filesystem behavior. Its counts describe that
    // separate VFS, not memdb's native in-memory storage operations.
    final schema = {
      'tables': [
        {
          'name': 'assets',
          'direct': true,
          'columns': [
            for (final column in _columns)
              {'name': column, 'type': column == 'hours' ? 'REAL' : 'TEXT'},
          ],
          'indexes': [
            {
              'name': 'makemodel',
              'columns': [
                {'name': 'make', 'type': 'TEXT', 'ascending': true},
                {'name': 'model', 'type': 'TEXT', 'ascending': true},
              ],
            },
          ],
        },
      ],
    };
    db.executeInTx('SELECT powersync_replace_schema(?)', [jsonEncode(schema)]);
    // Confirm the target is a managed physical table, not a JSON backing table
    // or an untyped fallback. Schema creation is outside the measurements.
    expect(
        db
            .select("SELECT sql FROM sqlite_schema WHERE name = 'assets'")
            .single['sql'],
        contains('ps-managed'));

    final control = db.prepare('SELECT powersync_control(?, ?)');
    try {
      db.execute('BEGIN');
      control.execute([
        'start',
        jsonEncode({'schema': schema})
      ]);
      control.execute(['seed_checkpoint_request_id', 1]);
      db.execute('COMMIT');

      final persist = _Measurement.run(vfs, () {
        db.execute('BEGIN');
        control.execute(['line_binary', workload.checkpointLine]);
        db.execute('COMMIT');
        // Match a client transaction per received chunk. This includes BSON
        // decoding, dictionary announcements/lazy per-bucket persistence,
        // reference counting, oplog indexes, bucket state and commit writes.
        for (final message in workload.messages) {
          db.execute('BEGIN');
          control.execute(['line_binary', message]);
          db.execute('COMMIT');
        }
      });
      Object? applyInstructions;
      final apply = _Measurement.run(vfs, () {
        db.execute('BEGIN');
        applyInstructions = control
            .select(['line_binary', workload.completeLine])
            .single
            .columnAt(0);
        db.execute('COMMIT');
      });

      // Validation is outside both phases and cannot inflate their I/O counts.
      expect(db.select('SELECT count(*) AS n FROM ps_oplog').single['n'],
          workload.rows);
      expect(db.select('SELECT count(*) AS n FROM assets').single['n'],
          workload.rows,
          reason: 'checkpoint instructions: $applyInstructions');
      expect(db.select('SELECT * FROM ps_untyped'), isEmpty);
      expect(db.select('SELECT * FROM ps_crud'), isEmpty);
      final dictionaryCount =
          workload.encoding == _Encoding.dictionary ? _buckets : 0;
      expect(db.select('SELECT * FROM ps_dictionaries'),
          hasLength(dictionaryCount));
      final storageType =
          workload.encoding == _Encoding.plaintext ? 'text' : 'blob';
      expect(db.select('SELECT DISTINCT typeof(data) AS type FROM ps_oplog'), [
        {'type': storageType}
      ]);
      // Check every distinct fixture and a row at the end of the stream.
      for (final index in [
        ...List.generate(expected.length, (i) => i),
        workload.rows - 1
      ]) {
        final row = db.select(
            'SELECT * FROM assets WHERE id = ?', [_rowId(index)]).single;
        final sample = expected[index % expected.length];
        expect(row, {
          'id': _rowId(index),
          for (final column in _columns) column: sample[column],
        });
      }
      return {
        'persist': persist,
        'sync_local': apply,
        'total': persist + apply
      };
    } finally {
      control.close();
    }
  } finally {
    db.close();
    if (vfs != null) {
      sqlite3.unregisterVirtualFileSystem(vfs);
    }
  }
}

num _median(Iterable<num> values) {
  final sorted = values.toList()..sort();
  final middle = sorted.length ~/ 2;
  if (sorted.length.isOdd) {
    return sorted[middle];
  }
  return (sorted[middle - 1] + sorted[middle]) / 2;
}

void main() {
  test('BSON receive -> ps_oplog -> managed tables', () {
    final libraryPath = Platform.environment['POWERSYNC_BENCHMARK_LIBRARY'] ??
        resolvePowerSyncLibrary();
    print('PowerSync extension: ${File(libraryPath).absolute.path}');
    loadExtension(libraryPath: libraryPath);
    final rows =
        int.parse(Platform.environment['POWERSYNC_BENCHMARK_ROWS'] ?? '50000');
    final repeats =
        int.parse(Platform.environment['POWERSYNC_BENCHMARK_REPEATS'] ?? '3');
    expect(rows, greaterThanOrEqualTo(1000));
    expect(rows % _buckets, 0);
    expect(repeats, greaterThan(0));
    final plaintext = File('$compressionFixtures/rows.jsonl').readAsLinesSync();
    final expected = [
      for (final row in plaintext) jsonDecode(row) as Map<String, dynamic>
    ];
    final dictionary =
        File('$compressionFixtures/dictionary.bin').readAsBytesSync();
    final frames = {
      _Encoding.zstd: readCompressedFrames('zstd'),
      _Encoding.dictionary: readCompressedFrames('dictionary'),
    };
    final workloads = {
      for (final encoding in _Encoding.values)
        encoding:
            _Workload(encoding, rows, plaintext, frames[encoding], dictionary),
    };
    final cpuResults = {
      for (final encoding in _Encoding.values)
        encoding: <Map<String, _Measurement>>[],
    };
    final ioResults = {
      for (final encoding in _Encoding.values)
        encoding: <Map<String, _Measurement>>[],
    };
    for (final trackIo in [false, true]) {
      // Warm the Dart/native paths before measuring, using separate databases.
      for (final encoding in _Encoding.values) {
        _run(_Workload(encoding, 1000, plaintext, frames[encoding], dictionary),
            expected,
            trackIo: trackIo);
      }
      final results = trackIo ? ioResults : cpuResults;
      for (var repeat = 0; repeat < repeats; repeat++) {
        // Rotate order to avoid always giving one encoding the warmest runtime.
        for (var offset = 0; offset < _Encoding.values.length; offset++) {
          final encoding =
              _Encoding.values[(repeat + offset) % _Encoding.values.length];
          final result = _run(workloads[encoding]!, expected, trackIo: trackIo);
          results[encoding]!.add(result);
          print(jsonEncode({
            'vfs': trackIo ? 'dart_tracking_vfs' : 'sqlite_memdb',
            'encoding': encoding.name,
            'run': repeat + 1,
            'rows': rows,
            for (final phase in result.entries)
              phase.key: phase.value.toJson(trackIo: trackIo),
          }));
        }
      }
    }
    print('Medians of $repeats runs; $rows rows, $_buckets buckets, '
        '$_chunkSize rows/chunk; logical ${TrackingFileSystem.blockSize}-byte '
        'VFS block touches (including journal/temp files).');
    print('CPU/wall: native SQLite memdb VFS, no Dart VFS callbacks. '
        'I/O: separate tracking-VFS runs with DELETE journaling.');
    print('encoding / phase | CPU ms | wall ms | read calls | write calls | '
        'read blocks | write blocks');
    for (final encoding in _Encoding.values) {
      for (final phase in ['persist', 'sync_local', 'total']) {
        final samples = cpuResults[encoding]!.map((run) => run[phase]!);
        final io = ioResults[encoding]!.map((run) => run[phase]!);
        final cpu = _median(samples.map((s) => s.cpu.inMicroseconds / 1000));
        final wall = _median(samples.map((s) => s.wall.inMicroseconds / 1000));
        final reads = _median(io.map((s) => s.readBlocks));
        final writes = _median(io.map((s) => s.writeBlocks));
        final readCalls = _median(io.map((s) => s.readCalls));
        final writeCalls = _median(io.map((s) => s.writeCalls));
        print('${encoding.name} / $phase | ${cpu.toStringAsFixed(1)} | '
            '${wall.toStringAsFixed(1)} | $readCalls | $writeCalls | '
            '$reads | $writes');
      }
    }
  }, timeout: const Timeout(Duration(minutes: 5)));
}
