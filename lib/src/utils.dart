import 'dart:async';
import 'dart:io';
import 'dart:convert';
import 'dart:typed_data';

import 'pool.dart' show PoolConfig, PooledConnection, getPool;
import 'tls.dart' show TlsSettings;

/// Handle for managing active subscriptions.
/// Allows stopping the subscription and closing the socket.
/// When stopped, no further callbacks will be invoked.
/// Used in subscribe queries.
///
class SubscriptionHandle {
  final Socket _socket;
  final void Function(String reason)? _onClose;
  bool _stopped = false;

  SubscriptionHandle(this._socket, {void Function(String reason)? onClose})
    : _onClose = onClose;

  /// Stops the subscription and closes the socket connection.
  /// After calling this, no further callbacks will be invoked.
  ///
  void stop() {
    _stopped = true;
    _socket.destroy();
  }

  /// The connection ended without [stop] being called.
  void _closed(String reason) {
    if (_stopped) return;
    _stopped = true;
    _socket.destroy();
    _onClose?.call(reason);
  }

  /// Whether the subscription has ended, through [stop] or because the
  /// connection closed.
  bool get stopped => _stopped;
}

/// Sends data asynchronously to a remote server and handles the response.
///
/// Args:
///   - [host]: The server's hostname or IP address.
///   - [port]: The server's port.
///   - [query]: The serialized data to be sent as Uint8List.
///   - [callback]: An optional function to handle subscription responses.
///   - [onClose]: Called once, with the reason, when a subscription ends for any
///     reason other than its own [SubscriptionHandle.stop].
///   - [tls]: What to require of the engine's certificate. Null — the default —
///     encrypts without checking who answers, which is what [useTls] has always
///     meant on this client.
///
/// Returns:
///   A Future containing the server's parsed response for non-subscribe queries,
///   or null for subscribe queries after the connection closes.
///
/// Throws:
///   - [TimeoutException]: If the operation exceeds the 120-second timeout.
///   - [SocketException]: If the server refuses the connection or resets it.
///
Future<dynamic> sendData(
  String host,
  int port,
  Uint8List query, {
  void Function(dynamic)? callback,
  void Function(String reason)? onClose,
  bool useTls = false,
  TlsSettings? tls,
  PoolConfig? poolConfig,
}) async {
  // A subscription is the call that supplies a callback — never inferred from
  // the payload. Searching the request for "subscribe" misread any record whose
  // value merely contained that word, routing it into the streaming branch,
  // which never completes its future.
  //
  // Subscriptions are never pooled (contract §5): they are long-lived, stream
  // many responses to one request, and live on the `port + 1` subscription port.
  if (callback == null && poolConfig != null) {
    return _pooledRequest(host, port, query, useTls, tls, poolConfig);
  }

  try {
    final Socket socket = await _openSocket(host, port, useTls, tls);

    final bool isSubscribe = callback != null;

    socket.add([...query, 10]);
    await socket.flush();

    var lines =
        socket
            .cast<List<int>>()
            .transform(utf8.decoder)
            .transform(const LineSplitter())
            .asBroadcastStream();

    if (isSubscribe) {
      final handle = SubscriptionHandle(socket, onClose: onClose);
      // The engine's own error frame, if it sent one before closing.
      String? serverError;

      lines.listen(
        (line) {
          if (!handle.stopped) {
            try {
              var parsed = recursiveParseJson(line.trim());
              if (parsed is Map &&
                  parsed['status'] == false &&
                  parsed['error'] != null) {
                serverError = parsed['error'].toString();
              }
              callback(parsed);
            } catch (e) {
              callback("Failed to parse: $line");
            }
          }
        },
        onError:
            (Object e) => handle._closed(serverError ?? 'Connection error: $e'),
        onDone:
            () => handle._closed(
              serverError ?? 'Connection closed by the server',
            ),
      );

      return handle;
    } else {
      var line = await lines.first.timeout(const Duration(seconds: 120));
      await socket.close();
      return recursiveParseJson(line.trim());
    }
  } on SocketException catch (e) {
    print("SocketException: $e (address: $host, port: $port)");
    return e;
  } on TimeoutException catch (e) {
    print("TimeoutException: $e (address: $host, port: $port)");
    return e;
  } catch (e) {
    print("Unexpected error: $e (address: $host, port: $port)");
    return e;
  }
}

/// Open one connection and wrap it with its framing chain for pooling.
Future<PooledConnection> _openPooled(
  String host,
  int port,
  bool useTls,
  TlsSettings? tls,
) async {
  return PooledConnection(await _openSocket(host, port, useTls, tls));
}

/// Open one connection, applying whatever trust requirements were configured.
///
/// Both the pooled and per-request paths come through here, so a pin cannot be
/// enforced on one and forgotten on the other.
Future<Socket> _openSocket(
  String host,
  int port,
  bool useTls,
  TlsSettings? tls,
) async {
  tls?.assertUsableWith(useTls);

  if (!useTls) {
    return await Socket.connect(
      host,
      port,
      timeout: const Duration(seconds: 10),
    );
  }

  // `onBadCertificate` fires only when the platform's own check fails, so it
  // cannot be where a pin is enforced: a certificate signed by a real CA would
  // pass that check and never reach the callback, pin or no pin. Accept here,
  // then compare the certificate that actually arrived.
  final SecureSocket socket = await SecureSocket.connect(
    host,
    port,
    onBadCertificate:
        tls != null && tls.defersToPlatform
            ? null
            : (X509Certificate certificate) => true,
  ).timeout(const Duration(seconds: 10));

  try {
    tls?.verifyPeer(socket.peerCertificate);
  } catch (_) {
    // Closed before a single request byte reaches a connection that failed
    // the check.
    socket.destroy();
    rethrow;
  }

  return socket;
}

/// Request/response over a pooled connection.
///
/// Errors are returned rather than thrown, matching what this client has always
/// done — changing that would break every existing caller.
Future<dynamic> _pooledRequest(
  String host,
  int port,
  Uint8List query,
  bool useTls,
  TlsSettings? tls,
  PoolConfig poolConfig,
) async {
  // The key is read here, at request time. `useTls` is mutable on the engine
  // after construction, so caching it at connectEngine time would let a TLS
  // engine reuse a plaintext connection.
  final pool = getPool(host, port, useTls, tls, poolConfig)!;

  final leased = await pool.checkout();
  if (leased != null) {
    try {
      final line = await leased.request(query, const Duration(seconds: 120));
      await pool.checkin(leased);
      return recursiveParseJson(line.trim());
    } catch (e) {
      // Never retry here: the engine may have applied the write and only the
      // response was lost. These commands are not idempotent and the wire has
      // no request IDs, so replaying would duplicate data (contract §4). A
      // genuinely stale connection is caught by `checkout`, before anything is
      // sent, so this path is a real failure rather than a routine one.
      await leased.close();
      return e;
    }
  }

  PooledConnection connection;
  try {
    connection = await _openPooled(host, port, useTls, tls);
  } catch (e) {
    print("Connection error: $e (address: $host, port: $port)");
    return e;
  }

  try {
    final line = await connection.request(query, const Duration(seconds: 120));
    await pool.checkin(connection);
    return recursiveParseJson(line.trim());
  } catch (e) {
    await connection.close();
    return e;
  }
}

/// Recursively parses nested JSON strings in the provided data.
///
/// Keeps u128 values (strings with >16 digits) as strings.
///
/// Args:
///   - [data]: A Dart object that may contain JSON strings, including nested structures.
///
/// Keeps u128 as string as Dart can't handle u128 natively
///
/// Returns:
///   A fully parsed Dart object with all nested JSON strings converted, except for u128 values.
///
dynamic recursiveParseJson(dynamic data) {
  if (data is String) {
    if (isU128(data)) {
      return data;
    }
    try {
      var parsed = json.decode(data);
      return recursiveParseJson(parsed);
    } on FormatException {
      return data;
    }
  } else if (data is Map) {
    return data.map((key, value) => MapEntry(key, recursiveParseJson(value)));
  } else if (data is List) {
    return data.map(recursiveParseJson).toList();
  } else {
    return data;
  }
}

/// Checks if the given string is a u128 value (digits only, length > 16).
///
/// Args:
///   - [value]: A string to check.
///
/// Returns:
///   True if the string is a u128 value, false otherwise.
///
bool isU128(String value) {
  return value.length > 16 && RegExp(r'^\d+$').hasMatch(value);
}
