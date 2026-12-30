from concurrent.futures import Future
from pathlib import Path
import sqlite3

import pytest

from flex.lifecycle_jobs import local_cells, execute_job
from flex.lifecycle_worker import LocalLifecycle
from flex.watch import Invalidation, InvalidationQueue

pytestmark = pytest.mark.unit


def cell(name, kind='filesystem', **kwargs):
    return dict(name=name, cell_type=kind, lifecycle='watch', active=1,
                path=f'/cells/{name}.db', watch_path=f'/sources/{name}', **kwargs)


class Pool:
    def __init__(self): self.jobs = []
    def submit(self, fn, *args):
        future = Future()
        self.jobs.append((args, future))
        return future
    def shutdown(self, **kwargs): pass


def owner(tmp_path, monkeypatch, workers=4):
    monkeypatch.setenv('FLEX_HOME', str(tmp_path))
    clock = [100.0]
    queue = InvalidationQueue(quiet_window=0, max_latency=1, max_size=20)
    scheduler = LocalLifecycle(queue, now=lambda: clock[0], workers=workers)
    scheduler.pool.shutdown()
    scheduler.pool = Pool()
    return scheduler, queue, clock


def test_all_detectors_and_unlisted_cells_share_startup_owner():
    rows = [cell('pi', 'pi', detector='poll'), cell('codex', 'codex', detector='active_append'),
            cell('hidden', unlisted=1), cell('disabled', active_unused=True)]
    rows[-1]['active'] = 0
    rows += [dict(name='an-index', cell_type='flex-index', lifecycle='watch', active=1,
                  corpus_path='/sources/an'),
             dict(name='claude_code', cell_type='claude_code', lifecycle='static', active=1),
             dict(name='clone', cell_type='claude_code', lifecycle='static', active=1)]
    assert {c['name'] for c in local_cells(rows)} == {'pi', 'codex', 'hidden', 'claude_code'}


def test_startup_and_dynamic_activation_reconcile_without_events(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    scheduler.step([cell('first')])
    assert scheduler.pool.jobs[0][0] == ('first', 'reconcile', [])
    scheduler.pool.jobs[0][1].set_result({})
    scheduler.step([cell('first'), cell('new')])
    assert scheduler.pool.jobs[1][0] == ('new', 'reconcile', [])
    scheduler.close()


def test_slow_cell_does_not_block_peer_or_duplicate_itself(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch, workers=4)
    rows = [cell('slow'), cell('quick')]
    scheduler.step(rows)
    assert len(scheduler.pool.jobs) == 2
    scheduler.step(rows)
    assert len(scheduler.pool.jobs) == 2
    scheduler.pool.jobs[0][1].set_result({})  # quick, sorted by name
    scheduler.step(rows)
    clock[0] += 61
    scheduler.step(rows)
    assert scheduler.pool.jobs[2][0][0] == 'quick'
    scheduler.close()


def test_reconciliation_reserves_capacity_for_another_cells_event(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch, workers=4)
    rows = [cell(name) for name in ('a', 'b', 'c', 'wiki')]
    scheduler.step(rows)
    assert len(scheduler.pool.jobs) == 2  # reconciles stop at workers-2
    queue.put(Invalidation('wiki', Path('/sources/wiki/new.md'), clock[0], 'created'))
    scheduler.step(rows)
    assert scheduler.pool.jobs[2][0] == ('wiki', 'events', ['/sources/wiki/new.md'])
    scheduler.close()


def test_filesystem_events_do_not_import_private_engine_glue(monkeypatch):
    from flex.lifecycle_jobs import _events
    calls = []
    monkeypatch.setattr('flex.modules.fs.compile.worker.drain_filesystem_invalidations',
                        lambda events: calls.extend(events) or {'indexed': 1, 'failed': 0})
    assert _events(cell('wiki'), ['/sources/wiki/a.md'])['indexed'] == 1
    assert calls[0].cell_name == 'wiki'
    assert calls[0].kind == 'modified'


def test_new_events_and_debt_survive_inflight_ack(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    row = cell('wiki')
    queue.mark_reconciliation_required('wiki')
    scheduler.step([row])
    queue.put(Invalidation('wiki', Path('/sources/wiki/new.md'), clock[0], 'created'))
    queue.mark_reconciliation_required('wiki')
    scheduler.pool.jobs[0][1].set_result({})
    scheduler.step([row])
    assert queue.reconciliation_required('wiki')
    assert scheduler.pool.jobs[1][0] == ('wiki', 'events', ['/sources/wiki/new.md'])
    scheduler.close()


def test_a_failed_file_is_let_go_and_the_whole_check_is_next(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    rows = [cell('bad'), cell('good')]
    queue.put(Invalidation('bad', Path('/sources/bad/a.md'), clock[0], 'created'))
    scheduler.step(rows)
    scheduler.pool.jobs[0][1].set_exception(RuntimeError('broken'))
    scheduler.pool.jobs[1][1].set_result({})
    scheduler.step(rows)
    assert len(scheduler.pool.jobs) == 2                   # the pause is its own; the other database is untouched
    assert scheduler.states['bad'].events == [] and queue.reconciliation_required('bad')
    queue.put(Invalidation('bad', Path('/sources/bad/newer.md'), clock[0], 'created'))
    clock[0] += 31
    scheduler.step(rows)
    assert scheduler.pool.jobs[2][0] == ('bad', 'reconcile', [])     # ahead of the newer file
    scheduler.pool.jobs[2][1].set_result({})
    scheduler.step(rows)
    assert not queue.reconciliation_required('bad')
    assert scheduler.pool.jobs[3][0] == ('bad', 'events', ['/sources/bad/newer.md'])
    scheduler.close()


@pytest.mark.parametrize('operation', ['events', 'reconcile'])
def test_a_job_that_was_only_put_off_loses_nothing(tmp_path, monkeypatch, operation):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    row = cell('busy')
    queue.put(Invalidation('busy', Path('/sources/busy/a.md'), clock[0], 'created'))
    scheduler.enroll([row])
    scheduler.states['busy'].check_first = operation == 'reconcile'
    scheduler.step([row])
    assert scheduler.pool.jobs[0][0][1] == operation
    scheduler.pool.jobs[0][1].set_result({'deferred': True})
    scheduler.step([row])
    clock[0] += 31
    scheduler.step([row])
    assert scheduler.pool.jobs[1][0] == scheduler.pool.jobs[0][0]
    scheduler.close()


def run_for(hours, scheduler, queue, clock, rows, outcome, arrive=lambda n: (), seconds=lambda name, operation: 1, every=60):
    """Run the scheduler with a clock of its own; returns [(start, database, operation, paths)].
    outcome(name, operation, paths) is what the job returns, or None when it fails."""
    from flex import settings
    ran, busy = [], []
    settings_get, settings.get = settings.get, lambda name, database=None: every
    try:
        start = clock[0]
        for n in range(int(hours * 1800)):
            clock[0] += 2
            for name, path in arrive(n):
                queue.put(Invalidation(name, Path(f'/sources/{name}/{path}'), clock[0], 'created'))
            for job in [j for j in busy if clock[0] >= j[0]]:
                busy.remove(job)
                _, args, future = job
                result = outcome(*args)
                future.set_exception(RuntimeError('broken')) if result is None else future.set_result(result)
            scheduler.step(rows)
            for args, future in scheduler.pool.jobs:
                ran.append((clock[0] - start, *args))
                busy.append((clock[0] + seconds(args[0], args[1]), args, future))
            scheduler.pool.jobs.clear()
    finally:
        settings.get = settings_get
    return ran


def times(ran, name, operation): return [r[0] for r in ran if r[1:3] == (name, operation)]


def is_bad(paths): return any(p.endswith('bad.md') for p in paths)


@pytest.mark.parametrize('every', [60, 900])
@pytest.mark.parametrize('check_fails', [False, True])
@pytest.mark.parametrize('arrive', ['once', 'the bad file is written again and again', 'other files'])
def test_a_file_that_always_fails_starves_nothing(tmp_path, monkeypatch, check_fails, arrive, every):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    paths = {'once': lambda n: ['bad.md'] if n == 5 else [],
             'the bad file is written again and again': lambda n: ['bad.md'] if n % 10 == 5 else [],
             'other files': lambda n: ['bad.md'] if n == 5 else [f'{n}.md'] if n % 15 == 0 else []}[arrive]
    ran = run_for(2, scheduler, queue, clock, [cell('wiki')],
                  lambda name, operation, sent: None if is_bad(sent) or (check_fails and operation == 'reconcile') else {},
                  lambda n: [('wiki', p) for p in paths(n)], every=every)
    checks = times(ran, 'wiki', 'reconcile')
    assert len(checks) >= 7 and max(b - a for a, b in zip(checks, checks[1:])) <= every + 70
    assert min(b - a for a, b in zip(checks[2:], checks[3:])) >= 60
    assert len(times(ran, 'wiki', 'semantic')) >= 20        # one is due every five minutes
    if arrive == 'once':                                    # once, and once more alone if no check could read it
        assert len(times(ran, 'wiki', 'events')) == (2 if check_fails else 1)
    if arrive == 'other files':
        read = {p for _, _, operation, sent in ran if operation == 'events' for p in sent}
        assert len(read) >= 239                             # 240 came, and the last may still wait
    scheduler.close()


def test_a_good_file_in_a_failed_batch_is_read_even_when_no_check_succeeds(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    ran = run_for(1, scheduler, queue, clock, [cell('codex-like')],
                  lambda name, operation, sent: None if operation == 'reconcile' or is_bad(sent) else {},
                  lambda n: [('codex-like', p) for p in ('a.md', 'bad.md', 'z.md')] if n == 40 else [])
    alone = [sent for _, _, operation, sent in ran if operation == 'events'][1:]
    assert sorted(alone) == [[f'/sources/codex-like/{p}'] for p in ('a.md', 'bad.md', 'z.md')]
    scheduler.close()


@pytest.mark.parametrize('every', [60, 900])
@pytest.mark.parametrize('check_fails', [False, True])
def test_long_checks_leave_room_for_other_databases(tmp_path, monkeypatch, check_fails, every):
    """Two large databases, each with a file that always fails, and one that is well."""
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    rows = [cell('big1'), cell('big2'), cell('well')]
    ran = run_for(2, scheduler, queue, clock, rows,
                  lambda name, operation, sent: None if name != 'well' and (is_bad(sent) or (check_fails and operation == 'reconcile')) else {},
                  lambda n: [(b, 'bad.md') for b in ('big1', 'big2')] if n % 15 == 5 else [(b, f'{n}.md') for b in ('big1', 'big2')] if n % 15 == 0 else [],
                  lambda name, operation: 200 if operation == 'reconcile' and name != 'well' else 1, every=every)
    for big in ('big1', 'big2'):
        assert len(times(ran, big, 'reconcile')) * 200 <= 7200 * 0.55
        events = times(ran, big, 'events')
        assert max(b - a for a, b in zip(events, events[1:])) <= 240
    well = times(ran, 'well', 'reconcile')
    assert max(b - a for a, b in zip(well, well[1:])) <= every + 210
    scheduler.close()


def test_newer_files_go_before_those_that_failed_and_never_with_them(tmp_path, monkeypatch):
    """A hundred files that cannot be read; the reader stops at the first, and so does the check."""
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    ran = run_for(1, scheduler, queue, clock, [cell('wiki')],
                  lambda name, operation, sent: None if operation == 'reconcile' or is_bad(sent) else {},
                  lambda n: [('wiki', p) for p in [f'{i}bad.md' for i in range(100)] + ['good.md']] if n == 40
                  else [('wiki', f'new{n}.md')] if n > 40 and n % 25 == 0 else [],
                  lambda name, operation: 20 if operation == 'reconcile' else 1)
    batches = [(at, sent) for at, _, operation, sent in ran if operation == 'events'][1:]
    assert all(len(sent) == 1 for _, sent in batches if is_bad(sent) or any('good' in p for p in sent))
    for n in range(50, 1700, 25):
        read = next(at for at, sent in batches if f'/sources/wiki/new{n}.md' in sent)
        assert read - 2 * (n + 1) <= 85                     # a pause of 30 s, a check of 20 s and its pause, at most
    scheduler.close()


def test_a_database_that_is_never_quiet_is_checked_until_a_check_succeeds(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    checks = []
    def outcome(name, operation, sent):
        if operation == 'reconcile':
            checks.append(clock[0])
            return None if len(checks) < 4 else {}
        return None if is_bad(sent) else {}
    ran = run_for(1, scheduler, queue, clock, [cell('busy')], outcome,
                  lambda n: [('busy', 'bad.md' if n == 60 else f'{n}.md')])
    assert len(checks) >= 4
    assert not queue.reconciliation_required('busy')
    scheduler.close()


def test_new_files_do_not_wait_for_a_free_check_slot(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    rows = [cell('a'), cell('b'), cell('c')]
    scheduler.enroll(rows)
    scheduler.states['c'].reconcile_at = 101
    scheduler.step(rows)                                    # a and b hold both check slots
    assert [j[0][0] for j in scheduler.pool.jobs] == ['a', 'b']
    scheduler.states['c'].check_first = True
    queue.put(Invalidation('c', Path('/sources/c/new.md'), clock[0], 'created'))
    clock[0] += 5
    scheduler.step(rows)
    assert scheduler.pool.jobs[2][0] == ('c', 'events', ['/sources/c/new.md'])
    scheduler.close()


def test_a_partial_check_loses_no_waiting_file(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    row = cell('c')
    scheduler.enroll([row])
    scheduler.states['c'].check_first = True
    queue.put(Invalidation('c', Path('/sources/c/new.md'), clock[0], 'created'))
    scheduler.step([row])
    assert scheduler.pool.jobs[0][0] == ('c', 'reconcile', [])
    scheduler.pool.jobs[0][1].set_result({'pending': 1})
    scheduler.step([row])
    assert scheduler.pool.jobs[1][0] == ('c', 'events', ['/sources/c/new.md'])
    scheduler.close()


def test_semantic_job_does_not_consume_waiting_events(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    row = cell('pi', 'pi')
    scheduler.step([row])
    scheduler.pool.jobs[0][1].set_result({})
    scheduler.step([row])
    state = scheduler.states['pi']
    state.reconcile_at = 1000
    state.semantic_at = 0
    scheduler.step([row])
    assert scheduler.pool.jobs[-1][0][1] == 'semantic'
    queue.put(Invalidation('pi', Path('/sources/pi/new.jsonl'), clock[0], 'created'))
    scheduler.pool.jobs[-1][1].set_result({})
    scheduler.step([row])
    assert scheduler.pool.jobs[-1][0] == ('pi', 'events', ['/sources/pi/new.jsonl'])
    scheduler.close()


def test_noop_append_check_does_not_manufacture_freshness(tmp_path, monkeypatch):
    import flex.lifecycle_jobs as jobs
    path = tmp_path / 'codex.db'
    path.touch()
    row = cell('codex', 'codex')
    row.update(path=str(path), refresh_pending=0, reconciliation_required=0)
    monkeypatch.setenv('FLEX_HOME', str(tmp_path))
    monkeypatch.setattr('flex.registry.get_cell_metadata', lambda _: row)
    monkeypatch.setattr(jobs, '_reconcile', lambda *_: {'indexed': 0})
    monkeypatch.setattr('flex.registry.mark_refresh_started', lambda *_a, **_k: pytest.fail('no-op starts no generation'))
    monkeypatch.setattr('flex.registry.mark_refresh_committed', lambda *_a, **_k: pytest.fail('no-op commits no generation'))
    assert execute_job('codex', 'tick') == {'indexed': 0, 'pending': 0}


def test_physical_cell_lease_serializes_aliases(tmp_path, monkeypatch):
    from flex.admission import try_cell_lease
    monkeypatch.setenv('FLEX_HOME', str(tmp_path))
    path = tmp_path / 'db.sqlite'
    with try_cell_lease(path) as first:
        assert first.acquired
        with try_cell_lease(path.parent / '.' / path.name) as second:
            assert not second.acquired
    with try_cell_lease(path) as third:
        assert third.acquired


def test_offline_wiki_create_update_delete_through_same_job(tmp_path, monkeypatch):
    from flex.sdk import create
    from flex.modules.fs.compile.schema import FILESYSTEM_SCHEMA_DDL
    root = tmp_path / 'wiki'
    root.mkdir()
    path = tmp_path / 'wiki.db'
    db = create('wiki', 'test', cell_type='filesystem', schema=FILESYSTEM_SCHEMA_DDL, db_path=path)
    db.execute("INSERT OR REPLACE INTO _meta VALUES ('embed','false')")
    db.commit()
    db.close()
    row = cell('wiki')
    row.update(path=str(path), watch_path=str(root), refresh_pending=0, reconciliation_required=0)
    monkeypatch.setenv('FLEX_HOME', str(tmp_path))
    monkeypatch.setattr('flex.registry.list_cells', lambda: [row])
    monkeypatch.setattr('flex.registry.get_cell_metadata', lambda _: row.copy())
    def started(_, **kw):
        row.update(refresh_status='running', refresh_pending=kw.get('pending', 0),
                   reconciliation_required=kw.get('reconciliation_required', False))
    def committed(_, **kw):
        row.update(refresh_status='ok', refresh_pending=kw.get('pending', 0), reconciliation_required=0)
    monkeypatch.setattr('flex.registry.mark_refresh_started', started)
    monkeypatch.setattr('flex.registry.mark_refresh_committed', committed)
    monkeypatch.setattr('flex.registry.mark_refresh_failed', lambda _, error, **kw: row.update(refresh_status='error', refresh_error=error))
    note = root / 'note.md'
    note.write_text('# Test\n\noffline first')
    assert execute_job('wiki')['pending'] == 0
    with sqlite3.connect(path) as db:
        assert 'offline first' in db.execute('SELECT group_concat(content) FROM _raw_chunks').fetchone()[0]
    note.write_text('# Test\n\noffline second')
    assert execute_job('wiki')['pending'] == 0
    with sqlite3.connect(path) as db:
        assert 'offline second' in db.execute('SELECT group_concat(content) FROM _raw_chunks').fetchone()[0]
    note.unlink()
    assert execute_job('wiki')['pending'] == 0
    with sqlite3.connect(path) as db:
        assert db.execute('SELECT count(*) FROM _raw_chunks').fetchone()[0] == 0
    root.rmdir()
    with pytest.raises(FileNotFoundError): execute_job('wiki')
    assert row['refresh_status'] == 'error'


@pytest.mark.parametrize('result', ['failure', 'pending'])
def test_retry_does_not_jump_ahead_of_an_older_healthy_reconciliation(tmp_path, monkeypatch, result):
    scheduler, queue, clock = owner(tmp_path, monkeypatch, workers=2)
    rows = [cell('bad'), cell('healthy')]
    scheduler.enroll(rows)
    scheduler.states['healthy'].reconcile_at = 102
    scheduler.step(rows)
    assert scheduler.pool.jobs[0][0][0] == 'bad'
    clock[0] = 101
    if result == 'failure':
        scheduler.pool.jobs[0][1].set_exception(RuntimeError('broken'))
    else:
        scheduler.pool.jobs[0][1].set_result({'pending': 1})
    scheduler.step(rows)
    clock[0] = 132
    scheduler.step(rows)
    assert scheduler.pool.jobs[1][0][0] == 'healthy'
    scheduler.close()


def run_semantic(tmp_path, monkeypatch, result, kind='pi'):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    row = cell('sem', kind)
    scheduler.step([row])
    scheduler.pool.jobs[0][1].set_result({})
    scheduler.step([row])
    state = scheduler.states['sem']
    state.reconcile_at = 10_000
    state.semantic_at = 0
    scheduler.step([row])
    assert scheduler.pool.jobs[-1][0][1] == 'semantic'
    before_retry = state.retry_at
    if isinstance(result, Exception):
        scheduler.pool.jobs[-1][1].set_exception(result)
    else:
        scheduler.pool.jobs[-1][1].set_result(result)
    scheduler.step([row])
    return scheduler, state, clock, before_retry


def test_semantic_more_returns_in_five_seconds(tmp_path, monkeypatch):
    scheduler, state, clock, _ = run_semantic(tmp_path, monkeypatch, {'more': True})
    assert state.semantic_at == clock[0] + 5
    scheduler.close()


def test_semantic_without_debt_waits_five_minutes(tmp_path, monkeypatch):
    scheduler, state, clock, _ = run_semantic(tmp_path, monkeypatch, {'more': False})
    assert state.semantic_at == clock[0] + 300
    scheduler.close()


def test_semantic_lease_busy_is_not_a_failure(tmp_path, monkeypatch):
    scheduler, state, clock, before = run_semantic(tmp_path, monkeypatch, {'deferred': True})
    assert state.semantic_at == clock[0] + 30
    assert state.retry_at == before
    assert state.reconcile_at == 10_000
    scheduler.close()


def test_semantic_failure_is_not_a_structural_failure(tmp_path, monkeypatch):
    scheduler, state, clock, before = run_semantic(tmp_path, monkeypatch, RuntimeError('embed down'))
    assert state.semantic_at == clock[0] + 300
    assert state.retry_at == before
    assert state.reconcile_at == 10_000
    scheduler.close()


def test_pending_reconcile_with_debt_waits_fifteen_seconds(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    queue.mark_reconciliation_required('c')
    row = cell('c')
    scheduler.step([row])
    scheduler.pool.jobs[0][1].set_result({'pending': 1})
    scheduler.step([row])
    assert len(scheduler.pool.jobs) == 1
    assert queue.reconciliation_required('c')
    clock[0] += 14
    scheduler.step([row])
    assert len(scheduler.pool.jobs) == 1
    clock[0] += 2
    scheduler.step([row])
    assert len(scheduler.pool.jobs) == 2
    scheduler.close()


def test_pending_tick_does_not_postpone_the_reconcile(tmp_path, monkeypatch):
    # A codex tick carries standing debt forward as pending; it must not push
    # reconcile_at out, or the reconcile that clears the debt never runs.
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    row = cell('c', 'codex')
    scheduler.enroll([row])
    state = scheduler.states['c']
    state.reconcile_at = clock[0] + 100
    before = state.reconcile_at
    state.operation = 'tick'
    from concurrent.futures import Future
    state.future = Future()
    state.future.set_result({'pending': 1})
    scheduler._finish(state)
    assert state.reconcile_at == before
    scheduler.close()


def test_semantic_starts_when_structural_work_uses_workers_minus_one(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch, workers=4)
    rows = [cell(n) for n in ('a', 'b', 'c')] + [cell('sem', 'pi')]
    scheduler.enroll(rows)
    for st in scheduler.states.values():
        st.reconcile_at = 10_000
    scheduler.states['sem'].semantic_at = 0
    for n in ('a', 'b', 'c'):
        queue.put(Invalidation(n, Path(f'/sources/{n}/x.md'), clock[0], 'created'))
    scheduler.step(rows)
    started = [j[0][:2] for j in scheduler.pool.jobs]
    assert started == [('a', 'events'), ('b', 'events'), ('c', 'events'), ('sem', 'semantic')]
    scheduler.close()


def test_run_child_maps_exit_codes(tmp_path, monkeypatch):
    import subprocess
    import flex.lifecycle_worker as lw
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    codes = iter([76, 0, 75])

    class Proc:
        pid = 1
        def communicate(self, payload, timeout=None):
            self.returncode = next(codes)
    monkeypatch.setattr(subprocess, 'Popen', lambda *a, **k: Proc())
    monkeypatch.setattr('flex.registry.get_cell_metadata', lambda _: {})
    assert scheduler._run_child('x', 'semantic', []) == {'more': True}
    assert scheduler._run_child('x', 'semantic', []) == {'more': False}
    assert scheduler._run_child('x', 'semantic', []) == {'deferred': True}
    scheduler.close()


def test_document_cells_get_semantic_jobs(tmp_path, monkeypatch):
    for kind in ('filesystem', 'markdown', 'docpac'):
        scheduler, state, clock, _ = run_semantic(tmp_path, monkeypatch, {}, kind=kind)
        scheduler.close()


def test_semantic_turns_rotate_between_cells(tmp_path, monkeypatch):
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    rows = [cell('a', 'pi'), cell('b', 'pi')]
    scheduler.step(rows)
    for _, future in scheduler.pool.jobs:
        future.set_result({})
    scheduler.step(rows)
    for state in scheduler.states.values():
        state.reconcile_at = 10_000
        state.semantic_at = 0
    taken = []
    for _ in range(4):
        scheduler.step(rows)
        args, future = scheduler.pool.jobs[-1]
        assert args[1] == 'semantic'
        taken.append(args[0])
        future.set_result({'more': True})
        scheduler.step(rows)
        clock[0] += 6
    assert taken == ['a', 'b', 'a', 'b']
    scheduler.close()


def semantic_db(tmp_path, tag=None, kind='filesystem'):
    path = tmp_path / 'sem.db'
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE _meta (key TEXT PRIMARY KEY, value TEXT)')
    db.execute('CREATE TABLE _raw_chunks (id TEXT PRIMARY KEY, content TEXT, embedding BLOB, timestamp TEXT)')
    if tag:
        db.execute("INSERT INTO _meta VALUES ('vec:model', ?)", (tag,))
    db.execute("INSERT INTO _raw_chunks (id, content, timestamp) VALUES ('c1','x','2026-01-01')")
    db.commit()
    db.close()
    return dict(name='sem', cell_type=kind, path=str(path))


def lease_ok(monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace

    @contextmanager
    def lease(**_):
        yield SimpleNamespace(acquired=True)
    monkeypatch.setattr('flex.admission.try_heavy_lease', lease)


def test_semantic_job_signals_more_and_creates_partial_index(tmp_path, monkeypatch):
    import flex.lifecycle_jobs as jobs
    import flex.modules.claude_code.compile.worker as worker
    lease_ok(monkeypatch)
    row = semantic_db(tmp_path, tag='nomic-v1.5-fp32')
    seen = {}

    def fake(db, **kwargs):
        seen.update(kwargs)
        db.execute("UPDATE _raw_chunks SET embedding=x'00' WHERE id='c1'")
        db.execute("INSERT INTO _raw_chunks (id, content, timestamp) VALUES ('c2','y','2026-01-02')")
        return 1
    monkeypatch.setattr(worker, '_batch_embed_chunks', fake)
    result = jobs._semantic(row)
    assert result == {'embedded': 1, 'more': True}
    assert seen['batch_size'] == 64 and 'max_chunks' not in seen
    assert 15 < seen['deadline'] - __import__('time').time() <= 20
    db = sqlite3.connect(row['path'])
    assert db.execute("SELECT name FROM sqlite_master WHERE name='idx_raw_chunks_null_embedding'").fetchone()
    plan = ' '.join(r[3] for r in db.execute(
        "EXPLAIN QUERY PLAN SELECT id, content FROM _raw_chunks "
        "WHERE embedding IS NULL AND content IS NOT NULL ORDER BY timestamp DESC LIMIT 5"))
    assert 'idx_raw_chunks_null_embedding' in plan
    monkeypatch.setattr(jobs.sys, 'stdin', __import__('io').StringIO('{}'))
    monkeypatch.setattr(jobs, 'execute_job', lambda *a, **k: result)
    monkeypatch.setattr(jobs.json, 'load', lambda _: {'cell': 'sem', 'operation': 'semantic'})
    assert jobs.main() == 76


def test_semantic_job_skips_enrichment_while_debt_remains(tmp_path, monkeypatch):
    import flex.lifecycle_jobs as jobs
    import flex.modules.claude_code.compile.worker as worker
    import flex.modules.claude_code as cc
    lease_ok(monkeypatch)
    row = semantic_db(tmp_path, kind='pi')
    calls = []
    monkeypatch.setattr(cc, 'run_enrichment', lambda *a, **k: calls.append(1))
    monkeypatch.setattr(worker, '_batch_embed_chunks', lambda db, **k: 1)
    assert jobs._semantic(row)['more'] is True and not calls
    monkeypatch.setattr(worker, '_batch_embed_chunks', lambda db, **k: 0)
    assert jobs._semantic(row)['more'] is False and calls == [1]
    # Enrichment is now daily: a fresh stamp suppresses it.
    calls.clear()
    assert jobs._semantic(row)['more'] is False and not calls


def test_semantic_job_leaves_untagged_document_cells_alone(tmp_path, monkeypatch):
    import flex.lifecycle_jobs as jobs
    import flex.modules.claude_code.compile.worker as worker
    lease_ok(monkeypatch)
    monkeypatch.setattr(worker, '_batch_embed_chunks', lambda *a, **k: pytest.fail('untagged'))
    assert 'skipped' in jobs._semantic(semantic_db(tmp_path))


def test_unhealthy_watcher_rebuilt_with_unchanged_signature(tmp_path, monkeypatch):
    from flex.watch import WatcherSet, WatchRegistration
    monkeypatch.setenv("FLEX_HOME", str(tmp_path))
    clock = [0.0]
    queue = InvalidationQueue()
    life = LocalLifecycle(queue, now=lambda: clock[0])
    reg = WatchRegistration("cell", tmp_path, "**/*.jsonl")
    life.watcher = WatcherSet([reg], queue, now=lambda: clock[0])
    life.last_watch_signature = (reg,)
    try:
        assert life.watcher.start()
        group = life.watcher
        dead = group.watchers[0]
        dead._observer.stop()
        dead._observer.join(timeout=5)

        life.watcher.check_health()
        gen = queue.reconciliation_debt_generation("cell")
        clock[0] += 31
        life.watcher.check_health()
        group._rebuild_thread.join(timeout=10)

        assert life.watcher is group and group.watchers[0] is not dead
        assert group.check_health() is True
        # post-rebuild reconcile clears debt and it stays clear
        gen = queue.reconciliation_debt_generation("cell")
        queue.clear_reconciliation_required("cell", through_generation=gen)
        group.check_health()
        assert not queue.reconciliation_required("cell")
    finally:
        life.close()


def test_claude_codes_folder_is_the_first_to_be_followed(tmp_path, monkeypatch):
    """When the computer has no file watcher left for every root, the last ones go without."""
    import flex.watch as watch
    from flex.modules.claude_code.compile import worker
    scheduler, queue, clock = owner(tmp_path, monkeypatch)
    given = []
    class Watchers:
        def __init__(self, registrations, queue): given.extend(registrations)
        def start_background(self): pass
        def stop(self): pass
    monkeypatch.setattr(watch, 'WatcherSet', Watchers)
    monkeypatch.setattr(worker, 'CLAUDE_PROJECTS', tmp_path)
    (tmp_path / 'wiki').mkdir()
    scheduler.refresh_watchers([dict(cell('wiki'), watch_path=str(tmp_path / 'wiki')), dict(name='claude_code', cell_type='claude_code', lifecycle='static', active=1)])
    assert [r.cell_name for r in given] == ['claude_code', 'wiki']
    scheduler.close()


def test_a_database_whose_files_changed_is_next_for_vectors():
    from concurrent.futures import Future
    from flex.lifecycle_worker import CellState, LocalLifecycle
    owner = LocalLifecycle(None, now=lambda: 100.0)
    state = CellState({"name": "c", "cell_type": "filesystem"})
    state.semantic_at, state.operation, state.future = 390.0, "events", Future()
    state.future.set_result({"pending": 0})
    owner._finish(state)
    assert state.semantic_at == 100.0
