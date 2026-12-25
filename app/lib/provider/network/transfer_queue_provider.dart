import 'dart:async';

import 'package:localsend_app/model/cross_file.dart';
import 'package:localsend_app/provider/network/send_provider.dart';
import 'package:localsend_app/provider/network/nearby_devices_provider.dart';
import 'package:localsend_isolates/model/device.dart';
import 'package:localsend_isolates/model/session_status.dart';
import 'package:logging/logging.dart';
import 'package:refena_flutter/refena_flutter.dart';
import 'package:uuid/uuid.dart';

final _logger = Logger('TransferQueue');

class QueuedTransfer {
  final String id;
  final Device target;
  final List<CrossFile> files;

  QueuedTransfer(this.target, List<CrossFile> files)
    : id = const Uuid().v4(),
      files = List.unmodifiable(files);
}

class TransferQueueState {
  final QueuedTransfer? active;
  final List<QueuedTransfer> pending;
  final List<({String alias, SessionStatus? status})> failures;

  TransferQueueState({this.active, List<QueuedTransfer> pending = const [], List<({String alias, SessionStatus? status})> failures = const []})
    : pending = List.unmodifiable(pending),
      failures = List.unmodifiable(failures);

  bool get busy => active != null || pending.isNotEmpty;
}

final transferQueueProvider = NotifierProvider<TransferQueueNotifier, TransferQueueState>((ref) => TransferQueueNotifier());

class TransferQueueNotifier extends Notifier<TransferQueueState> {
  final Future<SessionStatus> Function(QueuedTransfer)? executor;
  bool _running = false;

  TransferQueueNotifier({this.executor});

  Future<SessionStatus> _execute(QueuedTransfer job) {
    final customExecutor = executor;
    if (customExecutor != null) return customExecutor(job);
    // Only refresh a directly discovered HTTPS destination. The existing
    // SendProvider still pins the connection to the selected fingerprint.
    final discovered = ref.read(nearbyDevicesProvider).devices[job.target.fingerprint];
    final target = job.target.https && discovered != null && discovered.https && discovered.ip != null
        ? discovered
        : job.target;
    return ref.notifier(sendProvider).runQueuedSession(sessionId: job.id, target: target, files: job.files);
  }

  @override
  TransferQueueState init() => TransferQueueState();

  void enqueue(Device target, List<CrossFile> files) {
    if (files.isEmpty) return;
    state = TransferQueueState(active: state.active, pending: [...state.pending, QueuedTransfer(target, files)], failures: state.failures);
    unawaited(_drain());
  }

  void remove(String id) {
    state = TransferQueueState(active: state.active, pending: state.pending.where((job) => job.id != id).toList(), failures: state.failures);
  }

  void dismissFailures() {
    state = TransferQueueState(active: state.active, pending: state.pending);
  }

  Future<void> _drain() async {
    if (_running) return;
    _running = true;
    try {
      while (state.pending.isNotEmpty) {
        final job = state.pending.first;
        state = TransferQueueState(active: job, pending: state.pending.skip(1).toList(), failures: state.failures);
        SessionStatus? failure;
        bool failed = false;
        try {
          final result = await _execute(job);
          if (result != SessionStatus.finished) {
            failed = true;
            failure = result;
          }
        } catch (error, stackTrace) {
          _logger.warning('Queued session ${job.id} failed', error, stackTrace);
          failed = true;
        } finally {
          state = TransferQueueState(
            pending: state.pending,
            failures: failed ? [...state.failures, (alias: job.target.alias, status: failure)] : state.failures,
          );
        }
      }
    } finally {
      _running = false;
    }
  }
}
