import 'dart:convert';
import 'dart:io';

import 'package:montycat/montycat.dart';
import 'package:test/test.dart';

/// A stand-in engine answering the transfer commands from memory.
Future<void> withFakeEngine(
  String text,
  Future<void> Function(
    Engine engine,
    Map<String, String> files,
    List<List> requests,
  )
  run,
) async {
  final files = <String, String>{};
  final uploads = <String, String>{};
  final requests = <List>[];
  Map<String, dynamic> ok(Object payload) => {
    'status': true,
    'payload': payload,
    'error': null,
  };
  Map<String, dynamic> answer(List raw) {
    requests.add(raw);
    switch (raw[0]) {
      case 'export':
        files['s.k.1.mcx'] = text;
        return ok({
          'file': '/srv/exports/s.k.1.mcx',
          'count': 3,
          'bytes': text.length,
          'sha256': 'abc',
        });
      case 'export-download':
        final all = files[raw[2]]!;
        final offset = int.parse(raw[4] as String);
        final newline = all.indexOf('\n', offset);
        final end =
            newline < 0 ? all.length : newline + 1; // one line per chunk
        return ok({
          'data': all.substring(offset, end),
          'next': end,
          'done': end >= all.length,
          'size': all.length,
        });
      case 'export-upload':
        final current = uploads[raw[2]] ?? '';
        expect(int.parse(raw[4] as String), current.length);
        final next = current + (raw[6] as String);
        uploads[raw[2] as String] = next;
        final last = raw.length > 7 && raw[7] == 'final';
        if (last) files[raw[2] as String] = uploads.remove(raw[2])!;
        return ok({'size': next.length, 'done': last});
      case 'import':
        return ok({
          'import': 'done',
          'count': 3,
          'file': files[raw[raw.indexOf('file') + 1]],
        });
      case 'export-remove':
        return ok({'removed': files.remove(raw[2]) != null});
    }
    throw StateError('unexpected ${raw[0]}');
  }

  final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
  final subscription = server.listen((socket) {
    socket
        .cast<List<int>>()
        .transform(utf8.decoder)
        .transform(const LineSplitter())
        .listen((line) {
          final raw = (jsonDecode(line) as Map<String, dynamic>)['raw'] as List;
          socket.write('${jsonEncode(answer(raw))}\n');
        });
  });
  try {
    final engine = Engine(
      host: InternetAddress.loopbackIPv4.address,
      port: server.port,
      username: 'root',
      password: 'secret',
      store: 'shop',
    );
    await run(engine, files, requests);
  } finally {
    await subscription.cancel();
    await server.close();
  }
}

void main() {
  test(
    'exportKeyspace downloads to a private local file and removes the server copy',
    () async {
      await withFakeEngine('header\nrecord\nend\n', (
        engine,
        files,
        requests,
      ) async {
        final dir = await Directory.systemTemp.createTemp('montycat-dart-');
        final target = '${dir.path}/docs.mcx';
        final reply = await engine.exportKeyspace(
          keyspace: 'docs',
          path: target,
        );
        expect(reply['status'], isTrue);
        expect(reply['payload']['saved_to'], target);
        expect(await File(target).readAsString(), 'header\nrecord\nend\n');
        if (!Platform.isWindows) {
          expect((await File(target).stat()).mode & 0x1ff, 0x180); // 0600
        }
        expect(requests.first, ['export', 'store', 'shop', 'keyspace', 'docs']);
        expect(requests.where((r) => r[0] == 'export-download').length, 3);
        expect(requests.last[0], 'export-remove');
        expect(files, isEmpty);

        final again = await engine.exportKeyspace(
          keyspace: 'docs',
          path: target,
        );
        expect(again['status'], isFalse);
        expect(again['error'], contains('already exists'));
      });
    },
  );

  test(
    'importKeyspace uploads in order, imports, and removes the server copy',
    () async {
      await withFakeEngine('', (engine, files, requests) async {
        final dir = await Directory.systemTemp.createTemp('montycat-dart-');
        final source = File('${dir.path}/in.mcx');
        await source.writeAsString('header\nrecord\nend\n');
        final reply = await engine.importKeyspace(
          keyspace: 'docs',
          path: source.path,
          allowDangling: true,
          store: 'other',
        );
        expect(reply['status'], isTrue);
        expect(reply['payload']['file'], 'header\nrecord\nend\n');
        final imported = requests.firstWhere((r) => r[0] == 'import');
        expect(imported.sublist(0, 6), [
          'import',
          'store',
          'other',
          'keyspace',
          'docs',
          'file',
        ]);
        expect(imported[6] as String, startsWith('upload.'));
        expect(imported[7], 'allow-dangling');
        expect(requests.last[0], 'export-remove');
        expect(files, isEmpty);
      });
    },
  );

  test('exportStore and importStore omit the keyspace', () async {
    await withFakeEngine('header\nrecord\nend\n', (
      engine,
      files,
      requests,
    ) async {
      final dir = await Directory.systemTemp.createTemp('montycat-dart-');
      final target = '${dir.path}/shop.mcx';
      expect((await engine.exportStore(path: target))['status'], isTrue);
      expect(requests.first, ['export', 'store', 'shop']);
      final reply = await engine.importStore(path: target, store: 'copy');
      expect(reply['status'], isTrue);
      final imported = requests.firstWhere((r) => r[0] == 'import');
      expect(imported.sublist(0, 4), ['import', 'store', 'copy', 'file']);
    });
  });
}
