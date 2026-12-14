from __future__ import annotations

import pickle
from itertools import count
from unittest.mock import Mock

import pytest

from kombu.utils import functional as utils
from kombu.utils.functional import (ChannelPromise, LRUCache, accepts_argument,
                                    fxrange, fxrangemax, lazy, maybe_evaluate,
                                    maybe_list, memoize, reprcall, reprkwargs,
                                    retry_over_time)


class test_ChannelPromise:

    def test_repr(self):
        obj = Mock(name='cb')
        assert 'promise' in repr(ChannelPromise(obj))
        obj.assert_not_called()

    def test_failing_contract(self):
        def failing():
            raise RuntimeError("failure for test")

        p = ChannelPromise(failing)

        with pytest.raises(RuntimeError, match="failure for test") as excinfo:
            p()

        # ensure the exception is not chained with internal ChannelPromise errors
        assert excinfo.value.__context__ is None
        assert excinfo.value.__cause__ is None


class test_shufflecycle:

    def test_shuffles(self):
        prev_repeat, utils.repeat = utils.repeat, Mock()
        try:
            utils.repeat.return_value = list(range(10))
            values = {'A', 'B', 'C'}
            cycle = utils.shufflecycle(values)
            seen = set()
            for i in range(10):
                next(cycle)
            utils.repeat.assert_called_with(None)
            assert seen.issubset(values)
            with pytest.raises(StopIteration):
                next(cycle)
                next(cycle)
        finally:
            utils.repeat = prev_repeat


def double(x):
    return x * 2


class test_LRUCache:

    def test_expires(self):
        limit = 100
        x = LRUCache(limit=limit)
        slots = list(range(limit * 2))
        for i in slots:
            x[i] = i
        assert list(x.keys()) == list(slots[limit:])
        assert x.items()
        assert x.values()

    def test_is_pickleable(self):
        x = LRUCache(limit=10)
        x.update(luke=1, leia=2)
        y = pickle.loads(pickle.dumps(x))
        assert y.limit == y.limit
        assert y == x

    def test_update_expires(self):
        limit = 100
        x = LRUCache(limit=limit)
        slots = list(range(limit * 2))
        for i in slots:
            x.update({i: i})

        assert list(x.keys()) == list(slots[limit:])

    def test_least_recently_used(self):
        x = LRUCache(3)

        x[1], x[2], x[3] = 1, 2, 3
        assert list(x.keys()) == [1, 2, 3]

        x[4], x[5] = 4, 5
        assert list(x.keys()) == [3, 4, 5]

        # access 3, which makes it the last used key.
        x[3]
        x[6] = 6
        assert list(x.keys()) == [5, 3, 6]

        x[7] = 7
        assert list(x.keys()) == [3, 6, 7]

    def test_setitem_existing_key_does_not_evict(self):
        x = LRUCache(limit=3)
        x['a'], x['b'], x['c'] = 1, 2, 3

        # overwriting a key already in the cache does not make it grow,
        # so nothing may be evicted to make room for it.
        x['c'] = 30

        assert list(x.items()) == [('a', 1), ('b', 2), ('c', 30)]
        assert len(x) == 3

    def test_setitem_existing_key_becomes_most_recently_used(self):
        x = LRUCache(limit=3)
        x['a'], x['b'], x['c'] = 1, 2, 3

        # writing 'a' again is a use, so 'b' is now the oldest key.
        x['a'] = 10
        x['d'] = 4

        assert list(x.items()) == [('c', 3), ('a', 10), ('d', 4)]

    def test_update_existing_key_becomes_most_recently_used(self):
        x = LRUCache(limit=2)
        x['a'], x['b'] = 1, 2

        # 'a' is written by this update, so 'b' is the one to evict;
        # before, the value just written for 'a' was thrown away.
        x.update({'a': 10, 'c': 3})

        assert list(x.items()) == [('a', 10), ('c', 3)]

    def test_setitem_new_key_evicts_least_recently_used(self):
        x = LRUCache(limit=2)
        x['a'], x['b'] = 1, 2

        x['c'] = 3

        assert list(x.items()) == [('b', 2), ('c', 3)]

    def test_update_larger_than_cache_size(self):
        x = LRUCache(2)
        x.update({x: x for x in range(100)})
        assert list(x.keys()) == [98, 99]

    def test_copy(self):
        x = LRUCache(limit=2)
        x.update(a=1, b=2)
        y = x.copy()
        assert y.limit == 2
        assert list(y.keys()) == ['a', 'b']
        y['c'] = 3
        assert list(y.keys()) == ['b', 'c']
        assert list(x.keys()) == ['a', 'b']
        assert y.popitem(last=False) == ('b', 2)

    def test_copy_module(self):
        import copy
        x = LRUCache(limit=2)
        x.update(a=1, b=2)
        y = copy.copy(x)
        assert isinstance(y, LRUCache)
        assert y.limit == 2
        assert y.mutex is not x.mutex
        assert y.data is not x.data
        y['c'] = 3
        assert list(y.keys()) == ['b', 'c']
        assert list(x.keys()) == ['a', 'b']

    def test_or(self):
        x = LRUCache(limit=2)
        x.update(a=1, b=2)
        y = x | {'c': 3}
        assert isinstance(y, LRUCache)
        assert y.limit == 2
        assert list(y.items()) == [('b', 2), ('c', 3)]
        y['d'] = 4
        assert list(y.keys()) == ['c', 'd']
        assert list(x.keys()) == ['a', 'b']

    def test_ror(self):
        x = LRUCache(limit=2)
        x.update(b=2, c=3)
        y = {'a': 1} | x
        assert isinstance(y, LRUCache)
        assert y.limit == 2
        assert list(y.items()) == [('b', 2), ('c', 3)]

    def test_or_non_mapping(self):
        x = LRUCache(limit=2)
        with pytest.raises(TypeError):
            x | 1
        with pytest.raises(TypeError):
            1 | x

    def test_ior(self):
        x = LRUCache(limit=2)
        x.update(a=1, b=2)
        x |= {'c': 3}
        assert isinstance(x, LRUCache)
        assert list(x.items()) == [('b', 2), ('c', 3)]

    def test_items(self):
        c = LRUCache()
        c.update(a=1, b=2, c=3)
        assert list(c.items())

    def test_incr(self):
        c = LRUCache()
        c.update(a='1')
        c.incr('a')
        assert c['a'] == '2'

    def test_incr_non_integer_keeps_key(self):
        c = LRUCache()
        c['a'] = 'abc'
        with pytest.raises(ValueError):
            c.incr('a')
        assert c['a'] == 'abc'

    def test_incr_missing_key(self):
        with pytest.raises(KeyError):
            LRUCache().incr('a')

    def test_incr_is_a_use(self):
        x = LRUCache(limit=2)
        x['a'], x['b'] = '1', '1'
        x.incr('a')
        x['c'] = '1'
        assert list(x.keys()) == ['a', 'c']

    @pytest.mark.parametrize('limit', [-1, -5])
    def test_negative_limit_raises(self, limit):
        # used to fail later with a bare StopIteration from an insert
        with pytest.raises(ValueError, match='non-negative'):
            LRUCache(limit)

    @pytest.mark.parametrize('limit', [None, 0])
    def test_no_limit(self, limit):
        x = LRUCache(limit)
        for i in range(5):
            x[i] = i
        x.update({i: i for i in range(5, 10)})
        assert len(x) == 10

    def test_update_from_another_lrucache(self):
        # reading the other cache with x[key] reorders it; this used to
        # raise "OrderedDict mutated during iteration".
        src = LRUCache(limit=3)
        src['a'], src['b'], src['c'] = 1, 2, 3
        x = LRUCache(limit=3)
        x.update(src)
        assert list(x.items()) == [('a', 1), ('b', 2), ('c', 3)]


def test_memoize():
    counter = count(1)

    @memoize(maxsize=2)
    def x(i):
        return next(counter)

    assert x(1) == 1
    assert x(1) == 1
    assert x(2) == 2
    assert x(3) == 3
    assert x(1) == 4
    x.clear()
    assert x(3) == 5


class test_lazy:

    def test__str__(self):
        assert (str(lazy(lambda: 'the quick brown fox')) ==
                'the quick brown fox')

    def test__repr__(self):
        assert repr(lazy(lambda: 'fi fa fo')).strip('u') == "'fi fa fo'"

    def test_evaluate(self):
        assert lazy(lambda: 2 + 2)() == 4
        assert lazy(lambda x: x * 4, 2) == 8
        assert lazy(lambda x: x * 8, 2)() == 16

    def test_cmp(self):
        assert lazy(lambda: 10) == lazy(lambda: 10)
        assert lazy(lambda: 10) != lazy(lambda: 20)

    def test__reduce__(self):
        x = lazy(double, 4)
        y = pickle.loads(pickle.dumps(x))
        assert x() == y()

    def test__deepcopy__(self):
        from copy import deepcopy
        x = lazy(double, 4)
        y = deepcopy(x)
        assert x._fun == y._fun
        assert x._args == y._args
        assert x() == y()


@pytest.mark.parametrize('obj,expected', [
    (lazy(lambda: 10), 10),
    (20, 20),
])
def test_maybe_evaluate(obj, expected):
    assert maybe_evaluate(obj) == expected


class test_retry_over_time:

    class Predicate(Exception):
        pass

    def setup_method(self):
        self.index = 0

    def myfun(self):
        if self.index < 9:
            raise self.Predicate()
        return 42

    def errback(self, exc, intervals, retries):
        interval = next(intervals)
        sleepvals = (None, 2.0, 4.0, 6.0, 8.0, 10.0, 12.0, 14.0, 14.0, 14.0)
        self.index += 1
        assert interval == sleepvals[self.index]
        return interval

    @pytest.mark.sleepdeprived_patched_module(utils)
    def test_simple(self, sleepdeprived):
        prev_count, utils.count = utils.count, Mock()
        try:
            utils.count.return_value = list(range(1))
            x = retry_over_time(self.myfun, self.Predicate,
                                errback=None, interval_max=14)
            assert x is None
            utils.count.return_value = list(range(10))
            cb = Mock()
            x = retry_over_time(self.myfun, self.Predicate,
                                errback=self.errback, callback=cb,
                                interval_max=14)
            assert x == 42
            assert self.index == 9
            cb.assert_called_with()
        finally:
            utils.count = prev_count

    def test_retry_timeout(self):

        with pytest.raises(self.Predicate):
            retry_over_time(
                self.myfun, self.Predicate,
                errback=self.errback, interval_max=14, timeout=1
            )
        assert self.index == 1

        # no errback
        with pytest.raises(self.Predicate):
            retry_over_time(
                self.myfun, self.Predicate,
                errback=None, timeout=1,
            )

    @pytest.mark.sleepdeprived_patched_module(utils)
    def test_retry_zero(self, sleepdeprived):
        with pytest.raises(self.Predicate):
            retry_over_time(
                self.myfun, self.Predicate,
                max_retries=0, errback=self.errback, interval_max=14,
            )
        assert self.index == 0
        # no errback
        with pytest.raises(self.Predicate):
            retry_over_time(
                self.myfun, self.Predicate,
                max_retries=0, errback=None, interval_max=14,
            )

    @pytest.mark.sleepdeprived_patched_module(utils)
    def test_retry_once(self, sleepdeprived):
        with pytest.raises(self.Predicate):
            retry_over_time(
                self.myfun, self.Predicate,
                max_retries=1, errback=self.errback, interval_max=14,
            )
        assert self.index == 1
        # no errback
        with pytest.raises(self.Predicate):
            retry_over_time(
                self.myfun, self.Predicate,
                max_retries=1, errback=None, interval_max=14,
            )

    @pytest.mark.sleepdeprived_patched_module(utils)
    def test_retry_always(self, sleepdeprived):
        Predicate = self.Predicate

        class Fun:

            def __init__(self):
                self.calls = 0

            def __call__(self, *args, **kwargs):
                try:
                    if self.calls >= 10:
                        return 42
                    raise Predicate()
                finally:
                    self.calls += 1
        fun = Fun()

        assert retry_over_time(
            fun, self.Predicate,
            max_retries=None, errback=None, interval_max=14) == 42
        assert fun.calls == 11

    def test_never_sleeps_longer_than_interval_max(self, monkeypatch):
        durations = []
        observed = []
        pending = [0.0]

        def fun():
            # record the total time slept since the previous attempt.
            durations.append(pending[0])
            pending[0] = 0.0
            raise KeyError()

        def fake_sleep(seconds):
            pending[0] += seconds

        def errback(exc, intervals, retries):
            interval = next(intervals)
            observed.append(interval)
            return interval

        monkeypatch.setattr(utils, 'sleep', fake_sleep)

        with pytest.raises(KeyError):
            retry_over_time(
                fun, (KeyError,),
                max_retries=10,
                errback=errback,
                interval_start=1, interval_step=2, interval_max=6,
            )

        assert max(observed) <= 6
        assert max(durations) <= 6

    def test_errback_return_value_is_clamped(self, monkeypatch):
        durations = []
        pending = [0.0]

        def fun():
            durations.append(pending[0])
            pending[0] = 0.0
            raise KeyError()

        def fake_sleep(seconds):
            pending[0] += seconds

        def errback(exc, intervals, retries):
            next(intervals)
            return 20

        monkeypatch.setattr(utils, 'sleep', fake_sleep)

        with pytest.raises(KeyError):
            retry_over_time(
                fun, (KeyError,),
                max_retries=1,
                errback=errback,
                interval_start=1, interval_step=2, interval_max=6,
            )

        assert max(durations) <= 6

    @pytest.fixture
    def fake_clock(self, monkeypatch):
        now = [1000.0]

        def fake_sleep(seconds):
            assert seconds >= 0
            now[0] += seconds

        monkeypatch.setattr(utils, 'time', lambda: now[0])
        monkeypatch.setattr(utils, 'sleep', fake_sleep)
        return now

    def _attempt_times(self, fake_clock, **kwargs):
        start, attempts = fake_clock[0], []

        def fun():
            attempts.append(round(fake_clock[0] - start, 6))
            raise KeyError()

        with pytest.raises(KeyError):
            retry_over_time(fun, (KeyError,), **kwargs)
        return attempts

    def test_timeout_is_not_overshot_by_a_long_interval(self, fake_clock):
        attempts = self._attempt_times(
            fake_clock, timeout=1, interval_start=10, interval_max=10)
        # Was [0, 10]: the 10s sleep ran past the 1s deadline.
        assert attempts == [0, 1]

    def test_last_sleep_is_cut_to_the_deadline(self, fake_clock):
        attempts = self._attempt_times(
            fake_clock, timeout=7, interval_start=2, interval_step=2)
        # Sleeps of 2s and 4s, then 1s (not 6s) to reach the deadline.
        assert attempts == [0, 2, 6, 7]

    def test_errback_return_value_is_cut_to_the_deadline(self, fake_clock):
        attempts = self._attempt_times(
            fake_clock, timeout=3, interval_max=30,
            errback=lambda exc, intervals, retries: 20)
        assert attempts == [0, 3]


@pytest.mark.parametrize('obj,expected', [
    (None, None),
    (1, [1]),
    ([1, 2, 3], [1, 2, 3]),
])
def test_maybe_list(obj, expected):
    assert maybe_list(obj) == expected


def test_fxrange__no_repeatlast():
    assert list(fxrange(1.0, 3.0, 1.0)) == [1.0, 2.0, 3.0]


@pytest.mark.parametrize('args,expected', [
    ((1.0, 3.0, 1.0, 30.0),
     [1.0, 2.0, 3.0, 3.0, 3.0, 3.0,
      3.0, 3.0, 3.0, 3.0, 3.0]),
    ((1.0, None, 1.0, 30.0),
     [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]),
])
def test_fxrangemax(args, expected):
    assert list(fxrangemax(*args)) == expected


def test_reprkwargs():
    assert reprkwargs({'foo': 'bar', 1: 2, 'k': 'v'})


def test_reprcall():
    assert reprcall('add', (2, 2), {'copy': True})


class test_accepts_arg:
    def function(self, foo, bar, baz="baz"):
        pass

    def test_valid_argument(self):
        assert accepts_argument(self.function, 'self')
        assert accepts_argument(self.function, 'foo')
        assert accepts_argument(self.function, 'baz')

    def test_invalid_argument(self):
        assert not accepts_argument(self.function, 'random_argument')

    def test_raise_exception(self):
        with pytest.raises(Exception):
            accepts_argument(None, 'foo')
