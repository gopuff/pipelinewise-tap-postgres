from unittest import TestCase
from unittest.mock import MagicMock, patch

from singer import metadata

from tap_postgres import stream_utils
from tap_postgres.sync_strategies import common as sync_common


def _column(name, inclusion='available', **extra):
    return {'breadcrumb': ['properties', name],
            'metadata': {'inclusion': inclusion, 'sql-datatype': 'text', 'selected-by-default': True, **extra}}


def _discovered(*columns):
    """A stream as discover_db returns it: no `selected` anywhere, as discovery never sets it."""
    return {
        'table_name': 'merchant',
        'stream': 'merchant',
        'tap_stream_id': 'public-merchant',
        'schema': {'type': 'object', 'properties': {c: {'type': ['null', 'string']} for c in columns}},
        'metadata': [
            {'breadcrumb': [], 'metadata': {'table-key-properties': ['id'], 'schema-name': 'public',
                                            'database-name': 'partners', 'is-view': False, 'row-count': 3}},
            _column('id', inclusion='automatic'),
            *[_column(c) for c in columns if c != 'id'],
        ],
    }


def _catalog_stream(selected):
    """A stream as the catalog Meltano builds has it: stream and column `selected` set by the select rules."""
    return {
        'table_name': 'merchant',
        'stream': 'merchant',
        'tap_stream_id': 'public-merchant',
        'schema': {},
        'metadata': [
            {'breadcrumb': [], 'metadata': {'selected': True, 'replication-method': 'LOG_BASED'}},
            *[{'breadcrumb': ['properties', c], 'metadata': {'selected': s}} for c, s in selected.items()],
        ],
    }


def _synced_columns(stream):
    md_map = metadata.to_map(stream['metadata'])
    return sorted(c for c in stream['schema']['properties'] if sync_common.should_sync_column(md_map, c))


@patch('tap_postgres.stream_utils.open_connection', MagicMock())
class TestRefreshStreamsSchema(TestCase):
    """refresh_streams_schema replaces schema and column metadata with a fresh discovery, and must keep the
    catalog's column selection while it does."""

    def refresh(self, discovered, stream):
        with patch('tap_postgres.stream_utils.discover_db', return_value=[discovered]):
            stream_utils.refresh_streams_schema({'filter_schemas': None}, [stream])
        return stream

    def test_an_excluded_column_stays_excluded(self):
        stream = self.refresh(_discovered('id', 'name', 'api_key'),
                              _catalog_stream({'id': True, 'name': True, 'api_key': False}))

        self.assertEqual(_synced_columns(stream), ['id', 'name'])
        self.assertFalse(metadata.to_map(stream['metadata'])[('properties', 'api_key')]['selected'])

    def test_a_stream_selected_whole_syncs_every_column(self):
        # Meltano's `!*.*` then `public-merchant`: the stream is selected, every column is `selected: false`.
        stream = self.refresh(_discovered('id', 'name', 'api_key'),
                              _catalog_stream({'id': False, 'name': False, 'api_key': False}))

        self.assertEqual(_synced_columns(stream), ['api_key', 'id', 'name'])

    def test_an_excluded_column_of_a_stream_selected_with_a_wildcard_stays_excluded(self):
        # `public-merchant.*` and `!public-merchant.api_key`, as production selects it.
        stream = self.refresh(_discovered('id', 'name', 'api_key', 'added_later'),
                              _catalog_stream({'id': True, 'name': True, 'api_key': False}))

        self.assertEqual(_synced_columns(stream), ['added_later', 'id', 'name'])

    def test_only_listed_columns_are_synced(self):
        stream = self.refresh(_discovered('id', 'name', 'price'),
                              _catalog_stream({'id': True, 'name': True, 'price': False}))

        self.assertEqual(_synced_columns(stream), ['id', 'name'])

    def test_an_automatic_column_is_synced_even_if_deselected(self):
        stream = self.refresh(_discovered('id', 'name'), _catalog_stream({'id': False, 'name': True}))

        self.assertEqual(_synced_columns(stream), ['id', 'name'])

    def test_a_column_added_since_the_catalog_keeps_the_default(self):
        stream = self.refresh(_discovered('id', 'name', 'added_later'),
                              _catalog_stream({'id': True, 'name': True}))

        self.assertNotIn('selected', metadata.to_map(stream['metadata'])[('properties', 'added_later')])
        self.assertEqual(_synced_columns(stream), ['added_later', 'id', 'name'])

    def test_a_column_dropped_since_the_catalog_is_gone(self):
        stream = self.refresh(_discovered('id', 'name'),
                              _catalog_stream({'id': True, 'name': True, 'dropped': True}))

        self.assertNotIn(('properties', 'dropped'), metadata.to_map(stream['metadata']))
        self.assertEqual(_synced_columns(stream), ['id', 'name'])

    def test_discovery_still_refreshes_the_rest(self):
        stream = self.refresh(_discovered('id', 'name'), _catalog_stream({'id': True, 'name': True}))
        md_map = metadata.to_map(stream['metadata'])

        self.assertEqual(md_map[()]['replication-method'], 'LOG_BASED')
        self.assertEqual(md_map[()]['table-key-properties'], ['id'])
        self.assertEqual(md_map[('properties', 'name')]['sql-datatype'], 'text')
        self.assertEqual(md_map[('properties', 'name')]['inclusion'], 'available')
