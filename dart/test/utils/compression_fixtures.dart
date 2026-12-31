import 'dart:io';
import 'dart:typed_data';

const compressionFixtures = '../crates/core/tests/fixtures/zstd_benchmark';

// Each entry is a separate compressed row, prefixed by its uint32 LE length.
// Loading precomputed frames keeps compression out of the client dependencies
// and the timed section of these tests.
List<Uint8List> readCompressedFrames(String name) {
  final bytes = File('$compressionFixtures/$name.frames').readAsBytesSync();
  final headers = ByteData.sublistView(bytes);
  final frames = <Uint8List>[];
  var offset = 0;
  while (offset < bytes.length) {
    final length = headers.getUint32(offset, Endian.little);
    offset += 4;
    frames.add(Uint8List.sublistView(bytes, offset, offset + length));
    offset += length;
  }
  return frames;
}
