import 'package:montycat/montycat.dart';
import 'package:montycat/src/functions/generic.dart'
    show blankFieldNameMessage, hasBlankFieldName;
import 'package:test/test.dart';

Matcher get _blankFieldNameError => throwsA(
  isA<ArgumentError>().having(
    (e) => e.message,
    'message',
    blankFieldNameMessage,
  ),
);

void main() {
  group('hasBlankFieldName', () {
    test('refuses empty and whitespace-only names at any depth', () {
      expect(hasBlankFieldName({'': 1}), isTrue);
      expect(hasBlankFieldName({' ': 1}), isTrue);
      expect(hasBlankFieldName({'\t\n\r ': 1}), isTrue);
      expect(hasBlankFieldName({'': 'value', 'key838': 'value'}), isTrue);
      expect(
        hasBlankFieldName({
          'a': {' ': 1},
        }),
        isTrue,
      );
      expect(
        hasBlankFieldName({
          'a': [
            {'': 2},
          ],
        }),
        isTrue,
      );
      expect(
        hasBlankFieldName([
          {
            'a': [
              [
                {'b': 1, '\n': 2},
              ],
            ],
          },
        ]),
        isTrue,
      );
    });

    test('allows empty values and names with surrounding text', () {
      expect(hasBlankFieldName({'a': '', 'b': ' '}), isFalse);
      expect(hasBlankFieldName({' lead': 1, 'a b': 2, 'trail ': 3}), isFalse);
      expect(
        hasBlankFieldName({
          'a': {'b': ''},
          'c': [
            '',
            {'d': ' '},
          ],
        }),
        isFalse,
      );
      expect(hasBlankFieldName('plain string'), isFalse);
      expect(hasBlankFieldName(null), isFalse);
      expect(hasBlankFieldName(<String, dynamic>{}), isFalse);
    });
  });

  group('write paths refuse blank field names before sending', () {
    for (final entry
        in <String, dynamic Function()>{
          'in-memory': () => KeyspaceInMemory(keyspace: 'events'),
          'persistent': () => KeyspacePersistent(keyspace: 'events'),
        }.entries) {
      final make = entry.value;

      test('${entry.key} insertValue', () {
        expect(() => make().insertValue(value: {'': 1}), _blankFieldNameError);
      });

      test('${entry.key} insertCustomKeyValue', () {
        expect(
          () => make().insertCustomKeyValue(
            customKey: 'k',
            value: {
              'a': {' ': 1},
            },
          ),
          _blankFieldNameError,
        );
      });

      test('${entry.key} updateValue', () {
        expect(
          () => make().updateValue(
            key: '123',
            updates: {
              'a': [
                {'': 2},
              ],
            },
          ),
          _blankFieldNameError,
        );
      });

      test('${entry.key} insertBulk', () {
        expect(
          () => make().insertBulk(
            bulkValues: [
              {'a': 1},
              {'\t': 2},
            ],
          ),
          _blankFieldNameError,
        );
      });

      test('${entry.key} updateBulk', () {
        expect(
          () => make().updateBulk(
            bulkKeysValues: {
              '123': {'a': 1},
            },
            bulkCustomKeysValues: {
              'k': {
                'b': {'': 1},
              },
            },
          ),
          _blankFieldNameError,
        );
      });
    }
  });
}
