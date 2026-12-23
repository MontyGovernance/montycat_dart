import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:montycat/montycat.dart' show SubscriptionHandle;
import 'package:montycat/src/utils.dart' show sendData;
import 'package:test/test.dart';

final _query = Uint8List.fromList(utf8.encode('{"subscribe":true}'));

Future<ServerSocket> _stub(void Function(Socket) onSubscribed) async {
  final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
  server.listen((socket) {
    socket.listen((_) => onSubscribed(socket), onError: (_) {});
  });
  return server;
}

void main() {
  test('onClose reports a connection the server closed', () async {
    final server = await _stub((socket) {
      socket.write('{"status":true}\n');
      socket.close();
    });
    final reason = Completer<String>();
    final handle =
        await sendData(
              '127.0.0.1',
              server.port,
              _query,
              callback: (_) {},
              onClose: reason.complete,
            )
            as SubscriptionHandle;

    expect(
      await reason.future.timeout(const Duration(seconds: 5)),
      'Connection closed by the server',
    );
    expect(handle.stopped, isTrue);
    await server.close();
  });

  test('onClose carries the error the server sent before closing', () async {
    final server = await _stub((socket) {
      socket.write('{"status":false,"error":"Subscription closed: slow"}\n');
      socket.close();
    });
    final events = <dynamic>[];
    final reason = Completer<String>();
    await sendData(
      '127.0.0.1',
      server.port,
      _query,
      callback: events.add,
      onClose: reason.complete,
    );

    expect(
      await reason.future.timeout(const Duration(seconds: 5)),
      'Subscription closed: slow',
    );
    expect(events, hasLength(1));
    await server.close();
  });

  test('stop() does not call onClose', () async {
    final disconnected = Completer<void>();
    final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    server.listen((socket) {
      void gone() {
        if (!disconnected.isCompleted) disconnected.complete();
      }

      socket.listen(
        (_) => socket.write('{"status":true}\n'),
        onError: (_) => gone(),
        onDone: gone,
      );
    });
    final started = Completer<void>();
    var closes = 0;
    final handle =
        await sendData(
              '127.0.0.1',
              server.port,
              _query,
              callback: (_) => started.complete(),
              onClose: (_) => closes++,
            )
            as SubscriptionHandle;
    await started.future.timeout(const Duration(seconds: 5));
    handle.stop();
    await disconnected.future.timeout(const Duration(seconds: 5));

    expect(closes, 0);
    await server.close();
  });
}
