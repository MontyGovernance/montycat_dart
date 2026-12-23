import 'dart:convert';
import 'dart:typed_data';
import 'package:montycat/montycat.dart';

import '../tools.dart' show Limit, ResultOrder, SearchMode;
import '../utils.dart' show sendData;
import '../functions/generic.dart'
    show
        blankFieldNameMessage,
        convertCustomKey,
        convertCustomKeys,
        convertCustomKeysValues,
        convertToBinaryQuery,
        hasBlankFieldName;

/// Abstract base class for interacting with the MontyCat database.
/// Provides methods for connection handling, schema enforcement,
/// and CRUD-like operations (single, bulk, lookup).
///
abstract class KV {
  /// Store name (database/store identifier).
  String? store;

  /// Database server host.
  String host = "";

  /// Username for authentication.
  String username = "";

  /// Password for authentication.
  String password = "";

  /// Server port number.
  int port = 0;

  /// Whether to use TLS for the connection.
  bool useTls = false;

  /// What to require of the engine's certificate, copied from the engine at
  /// [connectEngine] time. Null encrypts without checking who answers.
  TlsSettings? tls;

  /// Pooling config copied from the engine at [connectEngine] time, or null for
  /// connect-per-request.
  PoolConfig? pool;

  /// Logical partition inside the store.
  String get keyspace;
  set keyspace(String value);

  /// Whether the keyspace is distributed across nodes.
  bool get distributed;

  set distributed(bool? value) {
    distributed = value ?? false;
  }

  /// Whether the keyspace is persistent on disk.
  bool get persistent;

  set persistent(bool value) {
    persistent = value;
  }

  /// Sends a query to the server.
  Future<dynamic> runQuery(
    String host,
    int port,
    Uint8List query, {
    void Function(dynamic)? callback,
    void Function(String reason)? onClose,
    bool useTls = false,
  }) async {
    return await sendData(
      host,
      port,
      query,
      callback: callback,
      onClose: onClose,
      useTls: useTls,
      // Read from the instance rather than taken as an argument: every caller
      // of `runQuery` already passes this object's own host, port and useTls,
      // and trust travels with them rather than being something a call site
      // could forget.
      tls: tls,
      poolConfig: pool,
    );
  }

  /// Connects to the database engine using an [Engine] object.
  /// Copies connection parameters from the [Engine].
  ///
  /// Example:
  ///
  /// ```dart
  /// final engine = Engine(
  ///   host: 'localhost',
  ///   port: 1234,
  ///   username: 'admin',
  ///   password: 'secret',
  ///   store: 'mystore',
  /// );
  /// ```
  ///
  /// Then connect the keyspace:
  ///
  /// ```dart
  /// await keyspace.connectEngine(engine);
  /// ```
  ///
  void connectEngine(Engine engine) {
    host = engine.host;
    port = engine.port;
    username = engine.username;
    password = engine.password;
    store = engine.store;
    useTls = engine.useTls;
    // The whole trust configuration travels, not just the on/off flag: a
    // keyspace must require exactly what its engine was told to require.
    tls = engine.tls;
    // Only the *config* is copied. The pool itself lives in a library-level
    // registry keyed by endpoint and TLS trust configuration, so keyspaces
    // using the same settings share a single pool — important here because
    // keyspace state is per-instance, and a Flutter app building one per screen
    // or per rebuild would otherwise create a pool per instance.
    pool = engine.pool;
  }

  /// Enforces a schema for the current keyspace.
  ///
  /// Converts Dart [Type]s to database-supported types and sends an
  /// 'enforce-schema' query.
  ///
  /// Throws an [ArgumentError] if [schema] is empty.
  ///
  /// Example:
  ///
  ///
  ///```dart
  ///
  ///class Orders extends Schema {
  ///   Orders(super.kwargs);
  ///   static String get schemaName => 'Orders';
  ///   static Map<String, Type> get schemaMetadata => {
  ///     'date': Timestamp,
  ///     'quantity': int,
  ///     'customer': String,
  ///   };
  ///   @override
  ///   Map<String, Type> metadata() => schemaMetadata;
  /// }
  ///
  /// await keyspace.enforceSchema(
  /// schemaMetadata: Orders.schemaMetadata,
  /// schemaName: Orders.schemaName,
  /// );
  ///```
  ///
  Future<dynamic> enforceSchema({
    required Map<String, FieldType> schemaMetadata,
    required String schemaName,
  }) async {
    if (schemaMetadata.isEmpty) {
      throw Exception('No schema provided for enforcement');
    }

    Map<String, dynamic> parseType(FieldType fieldType) {
      final typeStr = fieldType.type.toString();
      final isNullable = fieldType.nullable;

      late String ty;

      switch (typeStr) {
        case 'String':
          ty = 'String';
          break;
        case 'int':
        case 'double':
          ty = 'Number';
          break;
        case 'bool':
          ty = 'Boolean';
          break;
        case 'List':
          ty = 'Array';
          break;
        case 'Map':
          ty = 'Object';
          break;
        case 'Pointer':
          ty = 'Pointer';
          break;
        case 'Timestamp':
          ty = 'Timestamp';
          break;
        default:
          if (typeStr.startsWith('List<')) {
            ty = 'Array';
          } else if (typeStr.startsWith('Map<')) {
            ty = 'Object';
          } else {
            throw TypeError();
          }
      }

      return {'type': ty, 'nullable': isNullable};
    }

    final schemaTypes = <String, List<dynamic>>{};

    for (final entry in schemaMetadata.entries) {
      final parsed = parseType(entry.value);
      schemaTypes[entry.key] = [parsed['type'], parsed['nullable']];
    }

    final queryMap = {
      'raw': [
        'enforce-schema',
        'store',
        store,
        'keyspace',
        keyspace,
        'persistent',
        persistent ? 'y' : 'n',
        'schema_name',
        schemaName,
        'schema_content',
        jsonEncode(schemaTypes),
      ],
      'credentials': [username, password],
    };

    final queryBytes = Uint8List.fromList(utf8.encode(jsonEncode(queryMap)));

    return await runQuery(host, port, queryBytes, useTls: useTls);
  }

  /// Removes a previously enforced schema from the keyspace.
  /// Throws an [ArgumentError] if [schema] is empty.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.removeEnforcedSchema('Orders');
  /// ```
  ///
  Future<dynamic> removeEnforcedSchema(String schema) async {
    final queryMap = {
      'raw': [
        'remove-enforced-schema',
        'store',
        store,
        'keyspace',
        keyspace,
        'persistent',
        persistent ? 'y' : 'n',
        'schema_name',
        schema,
      ],
      'credentials': [username, password],
    };

    final queryBytes = Uint8List.fromList(utf8.encode(jsonEncode(queryMap)));
    return await runQuery(host, port, queryBytes, useTls: useTls);
  }

  /// Retrieves a single value by [key] or [customKey].
  /// Optionally fetches associated pointers.
  /// - [withPointers]: If true, includes resolved pointer values.
  /// - [keyIncluded]: If true, includes the key in the response.
  /// - [pointersMetadata]: If true, injects pointer metadata (__keyspace__, __key__) into each pointer field.
  /// Throws an [ArgumentError] if no valid key is provided.
  ///
  /// Example:
  ///
  /// ```dart
  /// final result = await keyspace.getValue(
  ///   key: 'some_key',
  ///   keyIncluded: true,
  /// );
  /// ```
  ///
  Future<dynamic> getValue({
    String? key,
    String? customKey,
    bool withPointers = false,
    bool keyIncluded = false,
    bool pointersMetadata = false,
  }) async {
    if (customKey != null && customKey.isNotEmpty) {
      key = convertCustomKey(customKey);
    }

    if (key == null || key.isEmpty) {
      throw Exception('No key provided');
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: 'get_value',
      key: key,
      withPointers: withPointers,
      keyIncluded: keyIncluded,
      pointersMetadata: pointersMetadata,
    );

    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Deletes a single key from the store.
  /// Throws an [ArgumentError] if no valid key is provided.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.deleteKey(key: 'some_key');
  /// ```
  ///
  Future<dynamic> deleteKey({
    String? key,
    String? customKey,
    bool? waitForIndex,
  }) async {
    if (key != null && customKey != null) {
      throw ArgumentError("Provide either 'key' or 'customKey', not both.");
    }

    if (customKey != null && customKey.isNotEmpty) {
      key = convertCustomKey(customKey);
    }

    if (key == null || key.isEmpty) {
      throw ArgumentError("No key provided");
    }

    Uint8List query = convertToBinaryQuery(
      cls: this,
      command: "delete_key",
      key: key,
      waitForIndex: waitForIndex,
    );

    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Deletes multiple keys in one query.
  /// Throws an [ArgumentError] if no valid keys are provided.
  /// Combines [bulkKeys] and [bulkCustomKeys] into a single list.
  ///
  /// Example:
  ///
  /// ```dart
  /// final keysToDelete = ['key1', 'key2'];
  /// await keyspace.deleteBulk(bulkKeys: keysToDelete);
  /// ```
  ///
  Future<dynamic> deleteBulk({
    List<String> bulkKeys = const [],
    List<String> bulkCustomKeys = const [],
    bool? waitForIndex,
  }) async {
    if (bulkCustomKeys.isNotEmpty) {
      List<String> bulkCustomKeysConverted = convertCustomKeys(bulkCustomKeys);
      bulkKeys = [...bulkKeys, ...bulkCustomKeysConverted];
    }

    if (bulkKeys.isEmpty) {
      throw ArgumentError("No keys provided for deletion.");
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "delete_bulk",
      bulkKeys: bulkKeys,
      waitForIndex: waitForIndex,
    );

    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Fetches multiple values at once.
  /// Supports [limit] as `[start, stop]` and optional [withPointers].
  /// - [keyIncluded]: If true, includes the key in the response.
  /// - [pointersMetadata]: If true, includes pointer metadata instead of values.
  /// - [volumes]: List of Strings representing internal volumes
  /// - [latestVolume]: If true, the database will return all the values from the latest volume
  /// Throws an [ArgumentError] if [bulkKeys]/[bulkCustomKeys] or [latestVolume] or [volumes] or [limit] are not provided.
  /// Throws an [ArgumentError] if [limit] is not a list of two integers.
  /// Combines [bulkKeys] and [bulkCustomKeys] into a single list.
  ///
  /// Example:
  ///
  /// ```dart
  /// final keysToFetch = ['key1', 'key2'];
  /// final result = await keyspace.getBulk(bulkKeys: keysToFetch);
  /// ```
  ///
  Future<dynamic> getBulk({
    List<String> bulkKeys = const [],
    List<String> bulkCustomKeys = const [],
    List<int> limit = const [],
    ResultOrder? order,
    bool withPointers = false,
    bool keyIncluded = false,
    bool pointersMetadata = false,
    List<String> volumes = const [],
    bool latestVolume = false,
  }) async {
    if (bulkCustomKeys.isNotEmpty) {
      List<String> bulkCustomKeysConverted = convertCustomKeys(bulkCustomKeys);
      bulkKeys = [...bulkKeys, ...bulkCustomKeysConverted];
    }

    int selectedOptions = 0;
    if (bulkKeys.isNotEmpty) selectedOptions += 1;
    if (volumes.isNotEmpty ||
        latestVolume ||
        (limit.isNotEmpty &&
            limit.length == 2 &&
            (limit[0] != 0 || limit[1] != 0))) {
      selectedOptions += 1;
    }

    if (selectedOptions != 1) {
      throw ArgumentError(
        "Please provide keys or volumes/latest volume or limit.",
      );
    }

    Map<String, int> limitOutput = {};
    if (limit.length == 2) {
      limitOutput = Limit(start: limit[0], stop: limit[1]).serialize();
    } else if (limit.isNotEmpty && limit.length != 2) {
      throw ArgumentError(
        "Limit must be a list of two integers [start, stop].",
      );
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "get_bulk",
      limitOutput: limitOutput,
      order: order,
      bulkKeys: bulkKeys,
      withPointers: withPointers,
      keyIncluded: keyIncluded,
      pointersMetadata: pointersMetadata,
      volumes: volumes,
      latestVolume: latestVolume,
    );

    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Updates multiple key-value pairs at once.
  /// Converts [bulkCustomKeysValues] automatically before sending.
  /// [vectors] maps numeric keys to precomputed vectors; [customVectors] does
  /// the same for custom keys, which are converted before transmission.
  /// Throws an [ArgumentError] if no valid key-value pairs are provided.
  /// Throws an [ArgumentError] if [bulkKeysValues] is empty.
  /// Combines [bulkKeysValues] and [bulkCustomKeysValues] into a single map.
  /// The [bulkKeysValues] map contains key-value pairs to update.
  /// For example: bulkKeysValues = {'key1': {'field1': 'newValue'}, 'key2': {'field2': 42}}
  ///
  /// Example:
  ///
  /// ```dart
  /// final updates = {
  /// 'key1': {'field1': 'newValue'},
  /// 'key2': {'field2': 42},
  /// };
  ///
  /// await keyspace.updateBulk(bulkKeysValues: updates);
  /// ```
  ///
  Future<dynamic> updateBulk({
    Map<String, dynamic> bulkKeysValues = const {},
    Map<String, dynamic> bulkCustomKeysValues = const {},
    Map<String, List<double>> vectors = const {},
    Map<String, List<double>> customVectors = const {},
    bool? waitForIndex,
  }) async {
    if (bulkKeysValues.isEmpty && bulkCustomKeysValues.isEmpty) {
      throw ArgumentError("No key-value pairs provided for update.");
    }
    if (hasBlankFieldName(bulkKeysValues.values) ||
        hasBlankFieldName(bulkCustomKeysValues.values)) {
      throw ArgumentError(blankFieldNameMessage);
    }

    Map<String, dynamic> finalMap = Map.from(bulkKeysValues);

    if (bulkCustomKeysValues.isNotEmpty) {
      final converted = convertCustomKeysValues(bulkCustomKeysValues);
      finalMap.addAll(converted);
    }
    final semanticVectors = <String, List<double>>{...vectors};
    for (final entry in customVectors.entries) {
      semanticVectors[convertCustomKey(entry.key)] = entry.value;
    }
    final query = convertToBinaryQuery(
      cls: this,
      command: "update_bulk",
      bulkKeysValues: finalMap,
      semanticVectors: semanticVectors,
      waitForIndex: waitForIndex,
    );
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Looks up keys matching search criteria.
  /// Supports [limit] as `[start, stop]`.
  /// - [schema]: Optional schema name to filter results.
  /// - [searchCriteria]: Map of fields and values to match.
  /// Throws an [ArgumentError] if [limit] is not a list of two integers.
  /// Throws an [ArgumentError] if [searchCriteria] is empty.
  /// Throws an [ArgumentError] if [schema] is not a valid string.
  ///
  /// Example:
  ///
  /// ```dart
  /// final result = await keyspace.lookupKeysWhere(
  ///   schema: Orders.schemaName,
  ///  searchCriteria: {'customer': 'Alice Smith'},
  /// );
  /// ```
  ///
  Future<dynamic> lookupKeysWhere({
    List<int> limit = const [],
    ResultOrder? order,
    String? schema,
    Map<String, dynamic> searchCriteria = const {},
  }) async {
    Map<String, int> limitOutput = {};
    if (limit.length == 2) {
      limitOutput = Limit(start: limit[0], stop: limit[1]).serialize();
    } else if (limit.isNotEmpty && limit.length != 2) {
      throw ArgumentError(
        "Limit must be a list of two integers [start, stop].",
      );
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "lookup_keys",
      limitOutput: limitOutput,
      order: order,
      searchCriteria: searchCriteria,
      schema: schema,
    );

    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Looks up values matching search criteria.
  /// Supports [limit] as `[start, stop]` and optional [withPointers].
  /// - [schema]: Optional schema name to filter results.
  /// - [searchCriteria]: Map of fields and values to match.
  /// - [keyIncluded]: If true, includes the key in the response.
  /// - [pointersMetadata]: If true, includes pointer metadata instead of values.
  /// Throws an [ArgumentError] if [limit] is not a list of two integers.
  /// Throws an [ArgumentError] if [searchCriteria] is empty.
  /// Throws an [ArgumentError] if [schema] is not a valid string.
  ///
  /// Example:
  ///
  /// ```dart
  /// final result = await keyspace.lookupValuesWhere(
  /// schema: Orders.schemaName,
  /// searchCriteria: {'customer': 'Alice Smith'},
  /// );
  /// ```
  ///
  Future<dynamic> lookupValuesWhere({
    List<int> limit = const [],
    ResultOrder? order,
    String? schema,
    Map<String, dynamic> searchCriteria = const {},
    bool withPointers = false,
    bool keyIncluded = false,
    bool pointersMetadata = false,
  }) async {
    Map<String, int> limitOutput = {};
    if (limit.length == 2) {
      limitOutput = Limit(start: limit[0], stop: limit[1]).serialize();
    } else if (limit.isNotEmpty && limit.length != 2) {
      throw ArgumentError(
        "Limit must be a list of two integers [start, stop].",
      );
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "lookup_values",
      limitOutput: limitOutput,
      order: order,
      searchCriteria: searchCriteria,
      withPointers: withPointers,
      schema: schema,
      keyIncluded: keyIncluded,
      pointersMetadata: pointersMetadata,
    );

    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Shared core for [semanticSearchGetKeys] / [semanticSearchGetValues].
  ///
  /// The server command is the same either way (`semantic_search`); the two
  /// public methods differ only in which value-inclusion flags they pass, so
  /// the wire call lives here once.
  ///
  Future<dynamic> _semanticSearchCore(
    String query,
    List<double>? vector,
    List<int> limit,
    double? minScore,
    Map<String, dynamic>? filters,
    bool withPointers,
    bool keyIncluded,
    bool pointersMetadata,
    SearchMode mode,
  ) async {
    if (filters != null && filters.isEmpty) {
      throw ArgumentError("Search filters cannot be empty.");
    }
    if ((mode != SearchMode.semantic || vector == null) &&
        query.trim().isEmpty) {
      throw ArgumentError("No query text provided for semantic search.");
    }
    if (vector != null &&
        (vector.isEmpty || vector.any((value) => !value.isFinite))) {
      throw ArgumentError("Semantic vector must contain only finite numbers.");
    }

    Map<String, int> limitOutput = {};
    if (limit.length == 2) {
      limitOutput = Limit(start: limit[0], stop: limit[1]).serialize();
    } else if (limit.isNotEmpty && limit.length != 2) {
      throw ArgumentError(
        "Limit must be a list of two integers [start, stop].",
      );
    }

    final binaryQuery = convertToBinaryQuery(
      cls: this,
      command: mode.command,
      semanticQuery: query,
      semanticVector: vector,
      limitOutput: limitOutput,
      minScore: minScore,
      semanticFilter: filters,
      withPointers: withPointers,
      keyIncluded: keyIncluded,
      pointersMetadata: pointersMetadata,
    );

    return await runQuery(host, port, binaryQuery, useTls: useTls);
  }

  /// Semantic (vector similarity) search returning ranked keys only.
  ///
  /// Ranks stored items by how close their embeddings are to the embedding of
  /// [query] and returns just the matched key and score for each hit — the
  /// lightweight variant when you only need identity + ranking (e.g. to then
  /// [getBulk] a page, or to test membership). Use [semanticSearchGetValues]
  /// when you want the values inline.
  ///
  /// Semantic search must be enabled first (see [Engine.enableSemanticSearch]).
  /// The keyspace is embedded in the background as items are written, so results
  /// reflect whatever has been embedded so far.
  ///
  /// - [query]: Query text; it may be empty when [vector] is supplied.
  /// - [vector]: Optional precomputed query vector that bypasses text embedding.
  /// - [limit]: `[start, stop]` over the ranked hits; empty lets the server
  ///   apply its default top-k (10).
  /// - [minScore]: Drop hits whose cosine similarity (in [-1, 1]) is below this
  ///   value; null applies no score filter.
  ///
  /// Each hit is `{"__key__": ..., "__score__": ...}`.
  ///
  /// Example:
  ///
  /// ```dart
  /// final res = await keyspace.semanticSearchGetKeys(
  ///   'astronomy and outer space',
  ///   limit: [0, 3],
  /// );
  /// ```
  ///
  /// Return relevance-ranked keys using semantic, BM25, or hybrid search.
  /// [minScore] filters the final mode score before pagination: cosine for
  /// semantic, BM25 for keyword, and fused RRF for hybrid search.
  Future<dynamic> searchKeys({
    required String query,
    SearchMode mode = SearchMode.semantic,
    Map<String, dynamic>? filters,
    List<double>? vector,
    List<int> limit = const [],
    double? minScore,
  }) async {
    return await _semanticSearchCore(
      query,
      vector,
      limit,
      minScore,
      filters,
      false,
      false,
      false,
      mode,
    );
  }

  /// Return relevance-ranked values using semantic, BM25, or hybrid search.
  /// [minScore] filters the final mode score before pagination: cosine for
  /// semantic, BM25 for keyword, and fused RRF for hybrid search.
  Future<dynamic> searchValues({
    required String query,
    SearchMode mode = SearchMode.semantic,
    Map<String, dynamic>? filters,
    List<double>? vector,
    List<int> limit = const [],
    double? minScore,
    bool withPointers = false,
    bool pointersMetadata = false,
  }) async {
    return await _semanticSearchCore(
      query,
      vector,
      limit,
      minScore,
      filters,
      withPointers,
      true,
      pointersMetadata,
      mode,
    );
  }

  @Deprecated(
    'Use searchKeys; this compatibility wrapper remains semantic-only.',
  )
  Future<dynamic> semanticSearchGetKeys(
    String query, {
    List<double>? vector,
    List<int> limit = const [],
    double? minScore,
  }) async {
    return await searchKeys(
      query: query,
      vector: vector,
      limit: limit,
      minScore: minScore,
    );
  }

  /// Hybrid semantic search returning ranked keys only, restricted by a
  /// metadata filter.
  ///
  /// Same ranking as [semanticSearchGetKeys], but only items matching
  /// [filters] are considered — a hard AND constraint through the same
  /// criteria stack as [lookupKeysWhere] (indexed fields, Timestamp,
  /// Pointer). Scores stay pure cosine; the filter never boosts, it only
  /// restricts. A filter matching nothing returns `[]`.
  ///
  /// A separate method (not a parameter on [semanticSearchGetKeys]) so
  /// existing integrations keep their exact signature.
  ///
  /// - [query]: Query text; it may be empty when [vector] is supplied.
  /// - [vector]: Optional precomputed query vector that bypasses text embedding.
  /// - [filters]: Metadata criteria, same shape as [lookupKeysWhere].
  /// - [limit]: `[start, stop]` over the ranked hits; empty lets the server
  ///   apply its default top-k (10).
  /// - [minScore]: Drop hits whose cosine similarity (in [-1, 1]) is below this
  ///   value; null applies no score filter.
  ///
  /// Each hit is `{"__key__": ..., "__score__": ...}`.
  ///
  /// Example:
  ///
  /// ```dart
  /// final res = await keyspace.semanticSearchGetKeysWhere(
  ///   'astronomy and outer space',
  ///   {'category': 'space'},
  ///   limit: [0, 3],
  /// );
  /// ```
  ///
  @Deprecated(
    'Use searchKeys with filters; this wrapper remains semantic-only.',
  )
  Future<dynamic> semanticSearchGetKeysWhere(
    String query,
    Map<String, dynamic> filters, {
    List<double>? vector,
    List<int> limit = const [],
    double? minScore,
  }) async {
    if (filters.isEmpty) {
      throw ArgumentError("No filters provided for hybrid semantic search.");
    }
    return await searchKeys(
      query: query,
      filters: filters,
      vector: vector,
      limit: limit,
      minScore: minScore,
    );
  }

  /// Semantic (vector similarity) search returning ranked hits with their values.
  ///
  /// Ranks stored items by how close their embeddings are to the embedding of
  /// [query] and returns the value inline with each hit — the key is always
  /// included so every value is tagged with its key. Use [semanticSearchGetKeys]
  /// when you only need keys + scores.
  ///
  /// Semantic search must be enabled first (see [Engine.enableSemanticSearch]).
  /// The keyspace is embedded in the background as items are written, so results
  /// reflect whatever has been embedded so far.
  ///
  /// - [query]: Query text; it may be empty when [vector] is supplied.
  /// - [vector]: Optional precomputed query vector that bypasses text embedding.
  /// - [limit]: `[start, stop]` over the ranked hits; empty lets the server
  ///   apply its default top-k (10).
  /// - [minScore]: Drop hits whose cosine similarity (in [-1, 1]) is below this
  ///   value; null applies no score filter.
  /// - [withPointers]: Whether to include pointers (foreign values) in each value.
  /// - [pointersMetadata]: Whether to include pointer metadata in each value.
  ///
  /// Each hit is `{"__key__": ..., "__score__": ..., "__value__": ...}` — the
  /// same dunder envelope `lookupValuesWhere` returns with `keyIncluded: true`,
  /// plus the score.
  ///
  /// Example:
  ///
  /// ```dart
  /// final res = await keyspace.semanticSearchGetValues('recipes for dinner');
  /// ```
  ///
  @Deprecated(
    'Use searchValues; this compatibility wrapper remains semantic-only.',
  )
  Future<dynamic> semanticSearchGetValues(
    String query, {
    List<double>? vector,
    List<int> limit = const [],
    double? minScore,
    bool withPointers = false,
    bool pointersMetadata = false,
  }) async {
    return await searchValues(
      query: query,
      vector: vector,
      limit: limit,
      minScore: minScore,
      withPointers: withPointers,
      pointersMetadata: pointersMetadata,
    );
  }

  /// Hybrid semantic search returning ranked hits with their values,
  /// restricted by a metadata filter.
  ///
  /// Same ranking as [semanticSearchGetValues], but only items matching
  /// [filters] are considered — a hard AND constraint through the same
  /// criteria stack as [lookupKeysWhere] (indexed fields, Timestamp,
  /// Pointer). Scores stay pure cosine; the filter never boosts, it only
  /// restricts. A filter matching nothing returns `[]`.
  ///
  /// A separate method (not a parameter on [semanticSearchGetValues]) so
  /// existing integrations keep their exact signature.
  ///
  /// - [query]: Query text; it may be empty when [vector] is supplied.
  /// - [vector]: Optional precomputed query vector that bypasses text embedding.
  /// - [filters]: Metadata criteria, same shape as [lookupKeysWhere].
  /// - [limit]: `[start, stop]` over the ranked hits; empty lets the server
  ///   apply its default top-k (10).
  /// - [minScore]: Drop hits whose cosine similarity (in [-1, 1]) is below this
  ///   value; null applies no score filter.
  /// - [withPointers]: Whether to include pointers (foreign values) in each value.
  /// - [pointersMetadata]: Whether to include pointer metadata in each value.
  ///
  /// Each hit is `{"__key__": ..., "__score__": ..., "__value__": ...}` — the
  /// same dunder envelope `lookupValuesWhere` returns with `keyIncluded: true`,
  /// plus the score.
  ///
  /// Example:
  ///
  /// ```dart
  /// final res = await keyspace.semanticSearchGetValuesWhere(
  ///   'astronomy and outer space',
  ///   {'category': 'space'},
  /// );
  /// ```
  ///
  @Deprecated(
    'Use searchValues with filters; this wrapper remains semantic-only.',
  )
  Future<dynamic> semanticSearchGetValuesWhere(
    String query,
    Map<String, dynamic> filters, {
    List<double>? vector,
    List<int> limit = const [],
    double? minScore,
    bool withPointers = false,
    bool pointersMetadata = false,
  }) async {
    if (filters.isEmpty) {
      throw ArgumentError("No filters provided for hybrid semantic search.");
    }
    return await searchValues(
      query: query,
      filters: filters,
      vector: vector,
      limit: limit,
      minScore: minScore,
      withPointers: withPointers,
      pointersMetadata: pointersMetadata,
    );
  }

  /// Lists all keys that depend on the given key.
  /// Throws an [ArgumentError] if [key] is not a valid string.
  /// Throws an [ArgumentError] if [customKey] is not a valid string.
  ///
  /// Example:
  ///
  /// ```dart
  /// final result = await keyspace.listAllDependingKeys(key: 'my_key');
  /// ```
  ///
  Future<dynamic> listAllDependingKeys({String? key, String? customKey}) async {
    if (key != null && customKey != null) {
      throw ArgumentError("Provide either 'key' or 'customKey', not both.");
    }

    if (customKey != null && customKey.isNotEmpty) {
      key = convertCustomKey(customKey);
    }

    if (key == null || key.isEmpty) {
      throw ArgumentError("No key provided");
    }

    final query = convertToBinaryQuery(
      cls: this,
      command: "list_all_depending_keys",
      key: key,
    );
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Returns the number of keys in the current keyspace.
  ///
  /// Example:
  ///
  /// ```dart
  /// final length = await keyspace.getLen();
  /// ```
  ///
  Future<dynamic> getLen() async {
    final query = convertToBinaryQuery(cls: this, command: "get_len");
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Returns all enforced schemas in the keyspace.
  ///
  /// Example:
  ///  ```dart
  /// final schemas = await keyspace.listAllSchemasInKeyspace();
  /// ```
  ///
  Future<dynamic> listAllSchemasInKeyspace() async {
    final query = convertToBinaryQuery(
      cls: this,
      command: "list_all_schemas_in_keyspace",
    );
    return await runQuery(host, port, query, useTls: useTls);
  }

  /// Removes the entire keyspace from the store.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.removeKeyspace();
  /// ```
  ///
  Future<dynamic> removeKeyspace() async {
    final queryMap = {
      'raw': [
        'remove-keyspace',
        'store',
        store,
        'keyspace',
        keyspace,
        'persistent',
        persistent ? 'y' : 'n',
      ],
      'credentials': [username, password],
    };

    final queryBytes = Uint8List.fromList(utf8.encode(jsonEncode(queryMap)));
    return await runQuery(host, port, queryBytes, useTls: useTls);
  }

  /// Subscribes to changes in the keyspace.
  ///
  /// - [key]: Specific key to monitor.
  /// - [customKey]: Custom key to monitor (converted internally).
  /// - [subscriptionPort]: Optional port override (defaults to [port] + 1).
  /// - [callback]: Function called when data is received.
  /// - [onClose]: Called once, with the reason, when the subscription ends for
  ///   any reason other than [SubscriptionHandle.stop]. There is no automatic
  ///   reconnect: subscribe again, then re-read the data, because changes made
  ///   in between are not replayed.
  ///
  /// Throws [ArgumentError] if both [key] and [customKey] are provided.
  ///
  /// Example:
  ///
  /// ```dart
  /// await keyspace.subscribe(
  ///   key: 'my_key',
  ///   callback: (data) => print('Update: $data'),
  /// );
  /// ```
  ///
  Future<dynamic> subscribe({
    String? key,
    String? customKey,
    int? subscriptionPort,
    void Function(dynamic)? callback,
    void Function(String reason)? onClose,
  }) async {
    if (key != null && customKey != null) {
      throw ArgumentError("Provide either 'key' or 'customKey', not both.");
    }

    if (customKey != null && customKey.isNotEmpty) {
      key = convertCustomKey(customKey);
    }

    final usePort = subscriptionPort ?? (port + 1);

    final queryObj = {
      "subscribe": true,
      "store": store,
      "keyspace": keyspace,
      "username": username,
      "password": password,
      "persistent": persistent,
      "key": key,
    };

    final query = Uint8List.fromList(utf8.encode(jsonEncode(queryObj)));

    return await runQuery(
      host,
      usePort,
      query,
      callback: callback,
      onClose: onClose,
      useTls: useTls,
    );
  }

  /// Prints the current connection and keyspace properties.
  ///
  /// Example:
  ///
  /// ```dart
  /// keyspace.showProperties();
  /// ```
  ///
  void showProperties() {
    var map = <String, dynamic>{
      'host': host,
      'port': port,
      'username': username,
      'password': password,
      'store': store,
      'keyspace': keyspace,
      'persistent': persistent,
    };
    print(map);
  }
}
