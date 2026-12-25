import 'dart:async';

import 'package:localsend_app/model/cross_file.dart';
import 'package:localsend_app/provider/network/transfer_queue_provider.dart';
import 'package:localsend_isolates/model/device.dart';
import 'package:localsend_isolates/model/file_type.dart';
import 'package:localsend_isolates/model/session_status.dart';
import 'package:refena_flutter/refena_flutter.dart';
import 'package:test/test.dart';

const file = CrossFile(
  name: 'test.txt',
  fileType: FileType.text,
  size: 1,
  thumbnail: null,
  asset: null,
  path: null,
  bytes: [65],
  lastModified: null,
  lastAccessed: null,
);

void main() {
  test('FIFO, independent selection, removal and continuation after failure', () async {
    final started = <QueuedTransfer>[];
    final completions = <Completer<SessionStatus>>[];
    final ref = RefenaContainer(
      overrides: [
        transferQueueProvider.overrideWithNotifier(
          (ref) => TransferQueueNotifier(
            executor: (job) {
              started.add(job);
              final completion = Completer<SessionStatus>();
              completions.add(completion);
              return completion.future;
            },
          ),
        ),
      ],
    );
    final queue = ref.notifier(transferQueueProvider);
    final selection = [file];
    queue.enqueue(Device.empty, selection);
    selection.clear();
    queue.enqueue(Device.empty, [file]);
    queue.enqueue(Device.empty.copyWith(alias: 'B'), [file]);
    queue.enqueue(Device.empty.copyWith(alias: 'Removed'), [file]);
    expect(started.length, 1);
    expect(started.first.files, [file]);
    expect(ref.read(transferQueueProvider).pending.length, 3);
    queue.remove(ref.read(transferQueueProvider).pending.last.id);
    completions[0].complete(SessionStatus.finished);
    await Future<void>.delayed(Duration.zero);
    expect(started.length, 2);
    completions[1].completeError(StateError('network failure'));
    await Future<void>.delayed(Duration.zero);
    expect(started.length, 3);
    expect(started.last.target.alias, 'B');
    completions[2].complete(SessionStatus.finished);
    await Future<void>.delayed(Duration.zero);
    expect(ref.read(transferQueueProvider).busy, isFalse);
    expect(ref.read(transferQueueProvider).failures.length, 1);
    expect(ref.read(transferQueueProvider).failures.single.status, isNull);
    queue.dismissFailures();
    expect(ref.read(transferQueueProvider).failures, isEmpty);
    queue.enqueue(Device.empty, []);
    expect(started.length, 3);
    queue.enqueue(Device.empty, [file]);
    expect(started.length, 4);
    completions[3].complete(SessionStatus.declined);
    await Future<void>.delayed(Duration.zero);
    expect(ref.read(transferQueueProvider).failures.single.status, SessionStatus.declined);
    expect(ref.read(transferQueueProvider).busy, isFalse);
  });
}
