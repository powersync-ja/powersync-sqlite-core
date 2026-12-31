import 'dart:ffi';
import 'dart:io';
import 'dart:math';

import 'package:clock/clock.dart';
import 'package:fake_async/fake_async.dart';
import 'package:meta/meta.dart';
import 'package:sqlite3/common.dart';
import 'package:sqlite3/sqlite3.dart';
import 'package:path/path.dart' as p;
import 'package:test/test.dart';

const defaultSqlitePath = 'libsqlite3.so.0';

const cargoDebugPath = '../target/debug';
var didLoadExtension = false;

String? testingWithSanitizers = null;

CommonDatabase openTestDatabase({
  VirtualFileSystem? vfs,
  String fileName = ':memory:',
  OpenMode mode = OpenMode.readWriteCreate,
}) {
  if (!didLoadExtension) {
    loadExtension();
  }

  if (testingWithSanitizers != null && vfs == null) {
    // When testing with sanitizers, always use a Dart VFS since we use an
    // uninstrumented libc that wouldn't report buffers for read files as
    // initialized.
    final inMemory =
        InMemoryFileSystem(name: 'in-memory-${Random().nextInt(1 << 32)}');
    sqlite3.registerVirtualFileSystem(inMemory);
    addTearDown(() => sqlite3.unregisterVirtualFileSystem(inMemory));

    vfs = inMemory;
  }

  final db = sqlite3.open(fileName, vfs: vfs?.name, mode: mode);
  addTearDown(db.close);
  return db;
}

void loadExtension({String? libraryPath}) {
  // Using an absolute path is required for macOS, where Dart can't dlopen
  // relative paths due to being a "hardened program".
  var lib = DynamicLibrary.open(
      p.normalize(p.absolute(libraryPath ?? resolvePowerSyncLibrary())));
  var extension = SqliteExtension.inLibrary(lib, 'sqlite3_powersync_init');
  sqlite3.ensureExtensionLoaded(extension);
  didLoadExtension = true;
}

String resolvePowerSyncLibrary() {
  if (Directory('assets').existsSync()) {
    // For the CI tests, we download prebuilt artifacts from an earlier step
    // into assets. Use that.
    const prefix = 'assets';

    return p.join(
        prefix,
        switch (Abi.current()) {
          Abi.macosX64 => 'libpowersync_x64.macos.dylib',
          Abi.macosArm64 => 'libpowersync_aarch64.macos.dylib',
          Abi.windowsX64 => 'powersync_x64.dll',
          Abi.windowsArm64 => 'powersync_aarch64.dll',
          Abi.linuxX64 => 'libpowersync_x64.linux.so',
          Abi.linuxArm => 'libpowersync_armv7.linux.so',
          Abi.linuxArm64 => 'libpowersync_aarch64.linux.so',
          Abi.linuxRiscv64 => 'libpowersync_riscv64gc.linux.so',
          _ => throw ArgumentError(
              'Unsupported processor architecture "${Abi.current()}". '
              'Please open an issue on GitHub to request it.',
            )
        });
  } else {
    // Otherwise, use a local build from ../target/debug/.
    return _getLibraryForPlatform();
  }
}

String _getLibraryForPlatform({String? path = cargoDebugPath}) {
  if (testingWithSanitizers case final sanitizer?) {
    return '../sanitized/core_extension/libpowersync_$sanitizer.linux.so';
  }

  return switch (Abi.current()) {
    Abi.androidArm ||
    Abi.androidArm64 ||
    Abi.androidX64 =>
      '$path/libpowersync.so',
    Abi.macosArm64 || Abi.macosX64 => '$path/libpowersync.dylib',
    Abi.linuxX64 || Abi.linuxArm64 => '$path/libpowersync.so',
    Abi.windowsX64 => '$path/powersync.dll',
    Abi.androidIA32 => throw ArgumentError(
        'Unsupported processor architecture. X86 Android emulators are not '
        'supported. Please use an x86_64 emulator instead. All physical '
        'Android devices are supported including 32bit ARM.',
      ),
    _ => throw ArgumentError(
        'Unsupported processor architecture "${Abi.current()}". '
        'Please open an issue on GitHub to request it.',
      )
  };
}

@isTest
void syncTest(String description, void Function(FakeAsync controller) body) {
  return test(description, () {
    // Give each test the same starting time to make goldens easier to compare.
    fakeAsync(body, initialTime: DateTime.utc(2025, 3, 1, 10));
  });
}

/// Generates an expected timestamp relative to the current mocked time (in
/// microseconds).
int timestamp({
  int plusSeconds = 0,
  int plusMinutes = 0,
  int plusHours = 0,
  int plusDays = 0,
}) {
  final plus = Duration(
    seconds: plusSeconds,
    minutes: plusMinutes,
    hours: plusHours,
    days: plusDays,
  );

  return clock.now().microsecondsSinceEpoch + plus.inMicroseconds;
}
