import base64
import json

import pytest
from valkey import ResponseError
from valkeytestframework.conftest import resource_port_tracker
from valkey_timeseries_test_case import ValkeyTimeSeriesTestCaseBase
from common import LabelSearchResponse


def walk(client, command, *args, max_pages=1000):
    """Every page of a search: the first from `args`, the rest from each page's cursor."""
    pages = []
    raw = client.execute_command(command, *args)
    for _ in range(max_pages):
        page = LabelSearchResponse.parse(raw)
        pages.append(page)
        if not page.has_more:
            assert page.next_cursor is None
            return pages
        assert page.next_cursor, "a page with more results carries a cursor"
        raw = client.execute_command(command, 'CURSOR', page.next_cursor)
    raise AssertionError("the walk did not end")


def walked_values(pages):
    return [r.value for page in pages for r in page.results]


def encode_cursor(payload):
    raw = json.dumps(payload, separators=(',', ':')).encode()
    return base64.urlsafe_b64encode(raw).rstrip(b'=')


def decode_cursor(cursor):
    padded = cursor + b'=' * (-len(cursor) % 4)
    return json.loads(base64.urlsafe_b64decode(padded))


class TestLabelSearchCursor(ValkeyTimeSeriesTestCaseBase):

    def create_hosts(self, count=40):
        for i in range(count):
            role = 'web' if i % 2 == 0 else 'db'
            self.client.execute_command(
                'TS.CREATE', f'ts:{i}', 'LABELS', '__name__', f'metric_{i % 13:02d}',
                'host', f'{role}-{i:03d}', 'role', role, f'label_{i % 9}', 'x')

    def test_value_pages_cover_every_value_once(self):
        self.create_hosts()
        full = LabelSearchResponse.parse(
            self.client.execute_command('TS.LABELVALUES', 'host', 'LIMIT', 1000))
        expected = [r.value for r in full.results]
        assert len(expected) == 40 and not full.has_more

        for limit in (1, 7, 40):
            pages = walk(self.client, 'TS.LABELVALUES', 'host', 'LIMIT', limit)
            assert walked_values(pages) == expected
            assert all(len(p.results) == limit for p in pages[:-1])

        pages = walk(self.client, 'TS.LABELVALUES', 'host', 'SORTBY', 'value', 'DESC', 'LIMIT', 6)
        assert walked_values(pages) == list(reversed(expected))

    def test_score_pages_follow_the_ranking_through_ties(self):
        self.create_hosts()
        args = ('host', 'SEARCH', 'web', 'SORTBY', 'score', 'INCLUDE_METADATA')
        full = LabelSearchResponse.parse(
            self.client.execute_command('TS.LABELVALUES', *args, 'LIMIT', 1000))
        expected = [r.value for r in full.results]
        # Ties: every web host scores alike.
        assert len(expected) == 20
        assert len({r.score for r in full.results}) < len(expected)

        pages = walk(self.client, 'TS.LABELVALUES', *args, 'LIMIT', 3)
        assert walked_values(pages) == expected
        # INCLUDE_METADATA carries over to the cursor pages.
        assert all(r.score is not None for page in pages for r in page.results)

    def test_pages_keep_the_substring_algorithms(self):
        # '-01' starts one character further left in a 'db' host than in an 'api' host, so
        # substring_left ranks the db hosts first. substring scores every match 1, so the
        # tie order, value ascending, puts the api hosts first. A cursor that dropped the
        # algorithm, or paged by value, would walk one of the two in the wrong order.
        api = [f'api-01{i}'.encode() for i in range(5)]
        db = [f'db-01{i}'.encode() for i in range(5)]
        for i, host in enumerate(api + db + [b'api-020', b'db-020']):
            self.client.execute_command('TS.CREATE', f'sub:{i}', 'LABELS', 'host', host)

        for algorithm, expected in (('substring', api + db), ('substring_left', db + api)):
            args = ('host', 'SEARCH', '-01', 'FUZZY_ALGORITHM', algorithm, 'SORTBY', 'score')
            first = LabelSearchResponse.parse(
                self.client.execute_command('TS.LABELVALUES', *args, 'LIMIT', 3))
            assert decode_cursor(first.next_cursor)['fuzzy_algorithm'] == algorithm
            pages = walk(self.client, 'TS.LABELVALUES', *args, 'LIMIT', 3)
            assert len(pages) == 4, algorithm
            assert walked_values(pages) == expected, algorithm

    def test_name_and_metric_name_pages(self):
        self.create_hosts()
        full = LabelSearchResponse.parse(self.client.execute_command('TS.LABELNAMES', 'LIMIT', 1000))
        pages = walk(self.client, 'TS.LABELNAMES', 'LIMIT', 2)
        assert walked_values(pages) == [r.value for r in full.results]

        full = LabelSearchResponse.parse(self.client.execute_command('TS.METRICNAMES', 'LIMIT', 1000))
        assert len(full.results) == 13
        pages = walk(self.client, 'TS.METRICNAMES', 'LIMIT', 4)
        assert walked_values(pages) == [r.value for r in full.results]

    def test_scoped_pages_keep_the_filter(self):
        self.create_hosts()
        pages = walk(self.client, 'TS.LABELVALUES', 'host', 'LIMIT', 3, 'FILTER', 'role=db')
        values = walked_values(pages)
        assert len(values) == 20
        assert all(v.startswith(b'db-') for v in values)
        assert values == sorted(values)

    def test_a_page_sees_writes_after_its_resume_point_only(self):
        for value in ('b', 'd', 'f'):
            self.client.execute_command('TS.CREATE', f'k:{value}', 'LABELS', 'l', value)
        first = LabelSearchResponse.parse(self.client.execute_command('TS.LABELVALUES', 'l', 'LIMIT', 2))
        assert [r.value for r in first.results] == [b'b', b'd']
        self.client.execute_command('TS.CREATE', 'k:a', 'LABELS', 'l', 'a')
        self.client.execute_command('TS.CREATE', 'k:e', 'LABELS', 'l', 'e')
        second = LabelSearchResponse.parse(
            self.client.execute_command('TS.LABELVALUES', 'CURSOR', first.next_cursor))
        assert [r.value for r in second.results] == [b'e', b'f']
        assert not second.has_more and second.next_cursor is None

    def test_no_cursor_for_cardinality_order(self):
        self.create_hosts()
        page = LabelSearchResponse.parse(self.client.execute_command(
            'TS.LABELVALUES', 'role', 'SORTBY', 'cardinality', 'LIMIT', 1))
        assert page.has_more and page.next_cursor is None

    def test_cursor_must_come_alone(self):
        self.create_hosts()
        page = LabelSearchResponse.parse(self.client.execute_command('TS.LABELNAMES', 'LIMIT', 1))
        with pytest.raises(ResponseError, match='only argument'):
            self.client.execute_command('TS.LABELNAMES', 'CURSOR', page.next_cursor, 'LIMIT', 5)
        with pytest.raises(ResponseError, match='missing CURSOR value'):
            self.client.execute_command('TS.LABELNAMES', 'CURSOR')

    def test_cursor_belongs_to_its_command(self):
        self.create_hosts()
        page = LabelSearchResponse.parse(self.client.execute_command('TS.LABELNAMES', 'LIMIT', 1))
        with pytest.raises(ResponseError, match='another command'):
            self.client.execute_command('TS.METRICNAMES', 'CURSOR', page.next_cursor)

    def test_cursor_is_checked_as_a_fresh_request(self):
        self.create_hosts()
        page = LabelSearchResponse.parse(self.client.execute_command('TS.LABELVALUES', 'host', 'LIMIT', 1))
        payload = decode_cursor(page.next_cursor)
        assert payload['cmd'] == 'label_values' and payload['label'] == 'host'

        for tampered in (
                dict(payload, limit=100000),
                dict(payload, extra=True),
                dict(payload, sort_by='cardinality'),
                dict(payload, score_after=0.5),
        ):
            with pytest.raises(ResponseError):
                self.client.execute_command('TS.LABELVALUES', 'CURSOR', encode_cursor(tampered))
        for garbage in (b'eyJub3QganNvbg', page.next_cursor + b'!', b'e' * 20000):
            with pytest.raises(ResponseError):
                self.client.execute_command('TS.LABELVALUES', 'CURSOR', garbage)

    def test_a_label_named_cursor_is_still_searchable(self):
        self.client.execute_command('TS.CREATE', 'k1', 'LABELS', 'cursor', 'one')
        self.client.execute_command('TS.CREATE', 'k2', 'LABELS', 'CURSOR', 'two')
        for args in (('cursor',), ('cursor', 'LIMIT', 5), ('CURSOR', 'INCLUDE_METADATA')):
            page = LabelSearchResponse.parse(self.client.execute_command('TS.LABELVALUES', *args))
            assert page.results, args
