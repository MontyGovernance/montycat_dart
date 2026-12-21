import '../classes/kv.dart';
import 'dart:convert';
import 'dart:typed_data';
import '../functions/generic.dart'
    show
        blankFieldNameMessage,
        convertCustomKey,
        convertToBinaryQuery,
        hasBlankFieldName;

/// In-memory implementation of a keyspace.
/// Provides high-performance, non-persistent storage with optional
/// distributed configuration. This class supports snapshots, bulk
/// operations, and fine-grained value manipulation.
/// Extends the base [KV] class to implement in-memory specific behavior.
///
/// Example:
///
/// ```dart
/// final keyspace = KeyspaceInMemory(keyspace: 'my_in_memory_space');
/// ```
///
class KeyspaceInMemory extends KV {
  String _keyspace;
  bool _distributed = false;

  /// Creates a new in-memory keyspace with the given [keyspace] name.
  KeyspaceInMemory({required String keyspace}) : _keyspace = keyspace;

  /// The name of the keyspace.
  @override
  String get keyspace => _keyspace;

  /// Updates the name of the keyspace.
  @override
  set keyspace(String value) {
    _keyspace = value;
  }

  /// Whether this keyspace is distributed across nodes.
  @override
  bool get distributed => _distributed;

  /// Enables or disables distribution for this keyspace.
  @override
  set distributed(bool? value) {
    _distributed = value ?? false;
  }

  /// Always `false` for this implementation, as in-memory
  /// keyspaces are non-persistent by definition.
  @override
  bool get persistent => false;

  /// Initiates snapshots for this keyspace.
  /// Snapshots are only supported for in-memory keyspaces. Throws
  /// an [Exception] if invoked on a persistent keyspace.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.doSnapshotsForKeyspace();
  /// ```
  ///
  Future<dynamic> doSnapshotsForKeyspace() async {
    if (persistent) {
      throw Exception("Snapshots can only be taken for in-memory keyspaces");
    }

    final queryMap = {
      "raw": [
        "do-snapshots-for-keyspace",
        "store",
        store,
        "keyspace",
        keyspace,
      ],
      "credentials": [username, password],
    };

    final query = Uint8List.fromList(utf8.encode(jsonEncode(queryMap)));
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Cleans all snapshots associated with this keyspace.
  ///
  /// Snapshots are only supported for in-memory keyspaces. Throws
  /// an [Exception] if invoked on a persistent keyspace.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.cleanSnapshotsForKeyspace();
  /// ```
  ///
  Future<dynamic> cleanSnapshotsForKeyspace() async {
    if (persistent) {
      throw Exception("Snapshots can only be taken for in-memory keyspaces");
    }

    final queryMap = {
      "raw": [
        "clean-snapshots-for-keyspace",
        "store",
        store,
        "keyspace",
        keyspace,
      ],
      "credentials": [username, password],
    };

    final query = Uint8List.fromList(utf8.encode(jsonEncode(queryMap)));
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Stops ongoing snapshots for this keyspace.
  ///
  /// Snapshots are only supported for in-memory keyspaces. Throws
  /// an [Exception] if invoked on a persistent keyspace.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.stopSnapshotsForKeyspace();
  /// ```
  ///
  Future<dynamic> stopSnapshotsForKeyspace() async {
    if (persistent) {
      throw Exception("Snapshots can only be taken for in-memory keyspaces");
    }

    final queryMap = {
      "raw": [
        "stop-snapshots-for-keyspace",
        "store",
        store,
        "keyspace",
        keyspace,
      ],
      "credentials": [username, password],
    };

    final query = Uint8List.fromList(utf8.encode(jsonEncode(queryMap)));
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Creates a new keyspace with the current configuration.
  /// Throws an [ArgumentError] if [store] or [keyspace] is empty.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.createKeyspace();
  /// ```
  ///
  Future<dynamic> createKeyspace({bool semantic = true}) async {
    final raw = <dynamic>[
      "create-keyspace",
      "store",
      store,
      "keyspace",
      keyspace,
      "persistent",
      persistent ? "y" : "n",
      "distributed",
      distributed ? "y" : "n",
    ];
    if (!semantic) raw.addAll(["semantic", "off"]);
    final queryMap = {
      "raw": raw,
      "credentials": [username, password],
    };

    final query = Uint8List.fromList(utf8.encode(jsonEncode(queryMap)));
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Retrieves all keys stored in this keyspace.
  /// If [latestVolume] is true, only the latest volume is queried.
  /// If [volumes] is provided, only those volumes are queried.
  /// Throws an [ArgumentError] if neither [latestVolume] nor [volumes] are provided.
  ///
  /// Example:
  ///
  /// ```dart
  /// final keys = await keyspace.getKeys(latestVolume: true);
  /// ```
  ///
  Future<dynamic> getKeys({
    List<String> volumes = const [],
    bool latestVolume = false,
  }) async {
    if (!latestVolume && volumes.isEmpty) {
      throw ArgumentError("Please provide volumes/latest volume.");
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "get_keys",
      volumes: volumes,
      latestVolume: latestVolume,
    );
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Inserts multiple values into the keyspace in a single bulk operation.
  /// - [bulkValues]: List of values to insert.
  /// - [vectors]: Optional precomputed vectors paired with [bulkValues] by position.
  /// - [expireSec]: Optional expiration time in seconds.
  /// Throws [ArgumentError] if [bulkValues] is empty.
  ///
  /// Example:
  ///
  /// ```dart
  /// final values = [{'field1': 'value1'}, {'field2': 'value2'}];
  /// await keyspace.insertBulk(bulkValues: values);
  /// ```
  ///
  Future<dynamic> insertBulk({
    required List bulkValues,
    List<List<double>> vectors = const [],
    int expireSec = 0,
    bool? waitForIndex,
  }) async {
    if (bulkValues.isEmpty) {
      throw ArgumentError("No values provided for bulk insertion.");
    }
    if (hasBlankFieldName(bulkValues)) {
      throw ArgumentError(blankFieldNameMessage);
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "insert_bulk",
      bulkValues: bulkValues,
      semanticVectorList: vectors,
      expireSec: expireSec,
      waitForIndex: waitForIndex,
    );
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Updates a value in the keyspace for the given [key] or [customKey].
  /// - [updates] must contain the fields to update.
  /// - [vector] optionally replaces the stored semantic vector.
  /// - [expireSec] optionally sets a new expiration time.
  /// Throws [ArgumentError] if [updates] is empty or if no valid key is provided.
  /// If [customKey] is provided, it will be used instead of [key].
  /// The [updates] map contains the fields to update and their new values.
  /// For example: updates = {'field1': 'newValue', 'field2': 42}
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.updateValue(
  /// key: 'existing_key',
  /// updates: {'field1': 'newValue'},
  /// ```
  ///
  Future<dynamic> updateValue({
    String? key,
    String? customKey,
    int expireSec = 0,
    Map<String, dynamic>? updates,
    List<double>? vector,
    bool? waitForIndex,
  }) async {
    if (customKey != null && customKey.isNotEmpty) {
      key = convertCustomKey(customKey);
    }

    if (updates == null || updates.isEmpty) {
      throw ArgumentError("No updates provided");
    }
    if (key == null || key.isEmpty) {
      throw ArgumentError("No key provided");
    }
    if (hasBlankFieldName(updates)) {
      throw ArgumentError(blankFieldNameMessage);
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "update_value",
      key: key,
      value: updates,
      semanticVector: vector,
      expireSec: expireSec,
      waitForIndex: waitForIndex,
    );
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Inserts a single [value] into the keyspace.
  /// - [vector]: Optional precomputed vector that bypasses server-side embedding.
  /// - [expireSec]: Optional expiration time in seconds.
  /// Throws [ArgumentError] if [value] is empty.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.insertValue(value: {'field1': 'value1'});
  /// ```
  ///
  Future<dynamic> insertValue({
    required dynamic value,
    List<double>? vector,
    int expireSec = 0,
    bool? waitForIndex,
  }) async {
    if (value.isEmpty) {
      throw ArgumentError("No value provided for insertion.");
    }
    if (hasBlankFieldName(value)) {
      throw ArgumentError(blankFieldNameMessage);
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "insert_value",
      value: value,
      semanticVector: vector,
      expireSec: expireSec,
      waitForIndex: waitForIndex,
    );
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Inserts a value under a specified [customKey].
  /// - [customKey] must not be empty.
  /// - [vector]: Optional precomputed vector that bypasses server-side embedding.
  /// - [expireSec]: Optional expiration time in seconds.
  /// Throws [ArgumentError] if [value] or [customKey] is empty.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.insertCustomKeyValue(
  /// customKey: 'my_custom_key',
  /// value: {'field1': 'value1'},
  /// );
  /// ```
  ///
  Future<dynamic> insertCustomKeyValue({
    required String customKey,
    required dynamic value,
    List<double>? vector,
    int expireSec = 0,
    bool? waitForIndex,
  }) async {
    if (value.isEmpty) {
      throw ArgumentError("No value provided for insertion.");
    }
    if (hasBlankFieldName(value)) {
      throw ArgumentError(blankFieldNameMessage);
    }
    if (customKey.isEmpty) {
      throw ArgumentError("No custom key provided for insertion.");
    }

    final customKeyConverted = convertCustomKey(customKey);
    final query = convertToBinaryQuery(
      cls: this,
      command: "insert_custom_key_value",
      key: customKeyConverted,
      value: value,
      semanticVector: vector,
      expireSec: expireSec,
      waitForIndex: waitForIndex,
    );
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Inserts an empty entry under a specified [customKey].
  /// - [customKey] must not be empty.
  /// - [expireSec]: Optional expiration time in seconds.
  /// Throws [ArgumentError] if [customKey] is empty.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.insertCustomKey(customKey: 'my_empty_key');
  /// ```
  ///
  Future<dynamic> insertCustomKey({
    required String customKey,
    int expireSec = 0,
    bool? waitForIndex,
  }) async {
    if (customKey.isEmpty) {
      throw ArgumentError("No custom key provided for insertion.");
    }

    final customKeyConverted = convertCustomKey(customKey);
    final query = convertToBinaryQuery(
      cls: this,
      command: "insert_custom_key",
      key: customKeyConverted,
      expireSec: expireSec,
      waitForIndex: waitForIndex,
    );
    return await runQuery(host, port, query, useTls: useTls);
  }
}
