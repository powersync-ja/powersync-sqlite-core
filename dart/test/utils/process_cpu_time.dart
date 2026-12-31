import 'dart:ffi';
import 'dart:io';

/// User + system CPU time consumed by all threads in this process.
///
/// Run benchmarks in isolation (`dart test -j 1 ...`): other work and Dart GC
/// in this process also contribute. This deliberately does not use wall time.
final Duration Function() processCpuTime = _createCpuClock();

Duration Function() _createCpuClock() {
  if (!Platform.isWindows) {
    // POSIX fixes CLOCKS_PER_SEC at 1,000,000, independently of clock resolution.
    final clock = DynamicLibrary.process()
        .lookupFunction<Long Function(), int Function()>('clock');
    return () {
      final ticks = clock();
      if (ticks == -1) {
        throw StateError('Could not read process CPU time');
      }
      return Duration(microseconds: ticks);
    };
  }

  // Windows' C clock() measures wall time. GetProcessTimes supplies actual
  // kernel + user CPU time, in units of 100 ns, instead.
  final kernel = DynamicLibrary.open('kernel32.dll');
  final currentProcess =
      kernel.lookupFunction<Pointer<Void> Function(), Pointer<Void> Function()>(
          'GetCurrentProcess');
  final getTimes = kernel.lookupFunction<
      Int32 Function(Pointer<Void>, Pointer<Uint64>, Pointer<Uint64>,
          Pointer<Uint64>, Pointer<Uint64>),
      int Function(Pointer<Void>, Pointer<Uint64>, Pointer<Uint64>,
          Pointer<Uint64>, Pointer<Uint64>)>('GetProcessTimes');
  final runtime = DynamicLibrary.open('ucrtbase.dll');
  final malloc = runtime.lookupFunction<Pointer<Void> Function(UintPtr),
      Pointer<Void> Function(int)>('malloc');
  final free = runtime.lookupFunction<Void Function(Pointer<Void>),
      void Function(Pointer<Void>)>('free');

  return () {
    final memory = malloc(32);
    if (memory == nullptr) {
      throw StateError('Could not allocate process CPU counters');
    }
    final times = memory.cast<Uint64>();
    try {
      if (getTimes(currentProcess(), times, times + 1, times + 2, times + 3) ==
          0) {
        throw StateError('Could not read process CPU time');
      }
      return Duration(microseconds: (times[2] + times[3]) ~/ 10);
    } finally {
      free(memory);
    }
  };
}
