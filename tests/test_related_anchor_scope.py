from __future__ import annotations

import importlib.util
import inspect
import json
import os
import sqlite3
from pathlib import Path


def test_first_publication_uses_changed_anchors_and_keeps_capped_work(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        'related_anchor_scope', os.getenv('RELATED_EXPORTER_PATH') or
        Path(__file__).resolve().parents[1] / 'site/scripts/export-production-preview-data.py')
    exporter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(exporter)
    monkeypatch.setenv('GOOGLE_API_KEY4', 'test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    db = sqlite3.connect(tmp_path / 'catalog.sqlite')
    db.execute('CREATE TABLE event(id INTEGER PRIMARY KEY, title TEXT, time TEXT)')
    db.executemany('INSERT INTO event(id,title) VALUES (?, ?)',
                   [(i, f'Программа {i}') for i in range(1, 725)])
    db.commit()

    def catalog():
        return [dict(id=row[0], title=row[1], start_date='2026-11-20',
                     lifecycle_status='active', ticket={}, start_time=row[2])
                for row in db.execute('SELECT id, title, time FROM event ORDER BY id')]

    cache_path = tmp_path / 'cache.json'
    old = catalog()
    cache_path.write_text(json.dumps({
        'schema_version': exporter.PGVECTOR_RELATED_CACHE_SCHEMA_VERSION,
        'algorithm': exporter.PGVECTOR_RELATED_ALGORITHM,
        'embedding_model': 'gemini-embedding-2',
        'embedding_document_version': 'related_v1',
        'event_ids': [event['id'] for event in old],
        'event_fingerprints': {str(event['id']): exporter.event_fingerprint(event) for event in old},
        'chains': {str(event['id']): [] for event in old},
        'raw_chains': {str(event['id']): [] for event in old},
        'gemma_verified_event_ids': list(range(1, 118)),
        'gemma_verification': {'changed_event_ids': list(range(1, 725))},
    }))
    retrieval, audits = [], []

    def rpc(_name, payload, **_kwargs):
        anchor = payload['p_anchor_event_id']
        retrieval.append(anchor)
        return [{'event_id': 1 if anchor != 1 else 2, 'vector_similarity': .85}]

    def audit(**kwargs):
        audits.append(kwargs['anchor']['id'])
        # The old peer's complete facts must survive the separate anchor scope.
        peer = kwargs['candidates'][0]
        assert peer['title'] == db.execute('SELECT title FROM event WHERE id=?', (peer['id'],)).fetchone()[0]
        return {event['id']: {'llm_semantic_score': .9, 'confidence': .9,
                'reject': False, 'similarity_class': 'highly_similar'}
                for event in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'personalization_supabase_request', rpc)
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)

    def run(cap=20, anchors=None):
        kwargs = dict(current_date='2026-11-15', related_mode='pgvector',
                      cache_path=cache_path, gemma_verify=True, gemma_max_anchors=cap)
        if 'anchor_ids' in inspect.signature(exporter.build_related).parameters:
            kwargs['anchor_ids'] = set(anchors or [])
        return exporter.build_related(catalog(), **kwargs)

    db.execute("INSERT INTO event(id,title) VALUES (725, 'Новая программа')")
    db.commit()
    result = run()
    assert retrieval == audits == [725]
    assert result['related']['725']['strict_verified']
    assert result['related']['725']['similar'] == [1]
    assert result['related']['1']['strict_verified']
    assert not result['related']['724']['strict_verified']
    warm = run()
    assert warm["gemma_verification"]["status"] == "partial"
    assert retrieval == audits == [725], 'unchanged publication must not repeat retrieval/audit'

    db.executemany('INSERT INTO event(id,title) VALUES (?, ?)',
                   [(i, f'Новая программа {i}') for i in (726, 727, 728)])
    db.commit()
    partial = run(cap=2)
    assert len(audits) == 3
    saved = json.loads(cache_path.read_text())
    remainder = [event['id'] for event in catalog()
                 if saved['event_fingerprints'].get(str(event['id'])) != exporter.event_fingerprint(event)]
    assert len(remainder) == 1
    assert not partial['related'][str(remainder[0])]['strict_verified']
    db.execute("INSERT INTO event(id,title) VALUES (729, 'Ещё новая программа')")
    db.commit()
    final = run(cap=2, anchors={726, 727, 728, 729})
    assert len(audits) == 5
    assert all(final['related'][str(i)]['strict_verified'] for i in (726, 727, 728, 729))
    saved = json.loads(cache_path.read_text())
    assert all(saved['event_fingerprints'].get(str(event['id'])) == exporter.event_fingerprint(event) for event in catalog())
    run(cap=2)
    assert len(audits) == 5
    db.execute("UPDATE event SET title='Изменённая программа' WHERE id=1")
    db.commit()
    edited = run(cap=1)
    assert not edited['related']['725']['strict_verified'], 'changed peer invalidates stale verdict'
    completed = run(anchors={725, 726, 727, 728, 729})
    assert all(completed['related'][str(i)]['strict_verified'] for i in (1, 725, 726, 727, 728, 729))
    assert completed['related']['117']['strict_verified']
    before_time_calls = len(audits), len(retrieval)
    before_time_fingerprints = json.loads(cache_path.read_text())['event_fingerprints']
    db.execute("UPDATE event SET time='15:00' WHERE id=725")
    db.commit()
    retimed = run(anchors={725})
    assert (len(audits), len(retrieval)) == (before_time_calls[0] + 1, before_time_calls[1] + 1)
    assert audits[-1] == retrieval[-1] == 725, 'time edit must recheck only the selected anchor'
    assert retimed['related']['725']['strict_verified']
    assert retimed['related']['117']['strict_verified']
    assert json.loads(cache_path.read_text())['event_fingerprints'] == before_time_fingerprints
    run(anchors={725})
    assert (len(audits), len(retrieval)) == (before_time_calls[0] + 1, before_time_calls[1] + 1)
    # A policy edit cannot relabel stale old verdicts as globally current.
    before_policy_calls = len(audits), len(retrieval)
    signature = exporter.gemma_related_policy_signature
    monkeypatch.setattr(exporter, 'gemma_related_policy_signature',
                        lambda **kwargs: signature(**kwargs) + '-changed')
    new_policy = run(anchors={729})
    assert (len(audits), len(retrieval)) == (before_policy_calls[0] + 1, before_policy_calls[1] + 1)
    assert new_policy['related']['729']['strict_verified']
    assert not new_policy['related']['725']['strict_verified']
    assert not new_policy['strict_verified_related']
    cache_path.unlink()
    before_calls = len(audits), len(retrieval)
    cold_selected = run(anchors={729})
    assert (len(audits), len(retrieval)) == (before_calls[0] + 1, before_calls[1] + 1)
    assert cold_selected['related']['729']['strict_verified']
    assert not cold_selected['related']['117']['strict_verified']
    db.close()


def test_initial_publication_scope_includes_captcha_and_excludes_terminal_or_published(tmp_path, monkeypatch):
    monkeypatch.setenv("VK_EVENTS_GROUP_ID", "231920894")
    from scripts.run_static_site_builder_kaggle import related_publication_anchor_ids
    path = tmp_path / 'status.sqlite'
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE event(id INTEGER, vk_source_hash TEXT, lifecycle_status TEXT,
                               silent INTEGER, photo_urls TEXT, source_vk_post_url TEXT);
            CREATE TABLE joboutbox(event_id INTEGER, task TEXT, status TEXT,
                                   terminal_reason TEXT, last_error TEXT);
        """)
        db.executemany('INSERT INTO event VALUES (?, ?, ?, ?, ?, ?)', [
            (1, None, 'active', 0, '["poster"]', None),
            (2, 'published-own-hash', 'active', 0, '["poster"]', None),
            (3, None, 'active', 0, '["poster"]', None),
            (4, None, 'active', 0, '[]', None),
            (5, None, 'active', 0, '["poster"]', 'https://vk.ru/wall-999_1'),
            (6, None, 'active', 0, '["poster"]', 'https://vk.ru/wall-231920894_14511'),
        ])
        db.executemany('INSERT INTO joboutbox VALUES (?, ?, ?, ?, ?)', [
            (1, 'vk_sync', 'pending', None, 'captcha_wait:1794739815'),
            (2, 'vk_sync', 'pending', None, None),
            (3, 'vk_sync', 'error', 'corruption_contained', 'lost queue row'),
            (4, 'vk_sync', 'pending', None, None),
            (5, 'vk_sync', 'pending', None, None),
            (6, 'vk_sync', 'pending', None, None),
        ])
    assert related_publication_anchor_ids(str(path)) == [1, 5]


def test_rollover_does_not_expand_pending_anchor_to_old_reverse_neighbors(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        'related_expiry_scope', os.getenv('RELATED_EXPORTER_PATH') or
        Path(__file__).resolve().parents[1] / 'site/scripts/export-production-preview-data.py')
    exporter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(exporter)
    monkeypatch.setenv('GOOGLE_API_KEY4', 'test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    events = {i: dict(id=i, title=f'Программа {i}', start_date='2026-11-20',
                      lifecycle_status='active', ticket={}) for i in range(1, 725)}
    retrieval, audits = [], []

    def rpc(_name, payload, **_kwargs):
        anchor = payload['p_anchor_event_id']
        retrieval.append(anchor)
        return [{'event_id': min(set(events) - {anchor}), 'vector_similarity': .85}]

    def audit(**kwargs):
        audits.append(kwargs['anchor']['id'])
        return {event['id']: {'llm_semantic_score': .9, 'confidence': .9,
                'reject': False, 'similarity_class': 'highly_similar'}
                for event in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'personalization_supabase_request', rpc)
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)

    def run(anchors):
        return exporter.build_related(list(events.values()), current_date='2026-11-15',
            related_mode='pgvector', cache_path=tmp_path / 'cache.json',
            gemma_verify=True, gemma_max_anchors=0, anchor_ids=set(anchors))

    # Initialize through the real producer: every other anchor selects peer1.
    seeded = run(events)
    assert seeded['strict_verified_related']
    assert len(retrieval) == len(audits) == 724
    retrieval.clear()
    audits.clear()
    del events[1]  # Date rollover removes a heavily referenced peer.
    events[725] = dict(id=725, title='Новый анонс', start_date='2026-11-20',
                       lifecycle_status='active', ticket={})
    result = run({725})
    assert retrieval == audits == [725], 'expired peers must not trigger reverse graph rebuild'
    assert result['related']['725']['strict_verified']
    assert result['related']['725']['similar'] == [2], 'current full peer catalog remains available'
    assert not result['related']['2']['strict_verified'], 'expired-peer verdict cannot be reused'
    retrieval.clear()
    audits.clear()
    run({725})
    assert retrieval == audits == [], 'unchanged pending own anchor reuses its verdict'

    # Own anchor remains unchanged, but its selected peer has different facts.
    events[2]['title'] = 'Изменённая программа'
    changed = run({725})
    assert set(retrieval) == set(audits) == {2, 725}
    assert changed['related']['725']['strict_verified']
    assert changed['related']['725']['similar'] == [2]
    retrieval.clear()
    audits.clear()
    run({725})
    assert retrieval == audits == []


def test_rollover_prunes_history_without_fabricating_verified_empty(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        'related_cache_rollover', os.getenv('RELATED_EXPORTER_PATH') or
        Path(__file__).resolve().parents[1] / 'site/scripts/export-production-preview-data.py')
    exporter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(exporter)
    monkeypatch.setenv('GOOGLE_API_KEY4', 'test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    retrieval, audits = [], []

    def retrieve(events, **kwargs):
        ids = {event['id'] for event in events}
        anchors = kwargs.get('anchor_ids', ids)
        retrieval.extend(sorted(anchors))
        return {str(anchor): [{'event_id': min(ids - {anchor}),
                 'vector_similarity': .86, 'related_score': .86, 'slot_type': 'pure_related'}] if ids - {anchor} else []
                for anchor in anchors}

    def audit(**kwargs):
        audits.append(kwargs['anchor']['id'])
        return {event['id']: {'llm_semantic_score': .86, 'confidence': .9,
                'reject': False, 'similarity_class': 'highly_similar'}
                for event in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'build_pgvector_related_chain', retrieve)
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    cache_path = tmp_path / 'cache.json'

    def run(ids, anchors, *, verify=True):
        events = [dict(id=i, title=f'Programme {i}', date=f'2026-11-{20+i:02d}',
                       description=f'Grounded programme {i}') for i in ids]
        return exporter.build_related(
            events, current_date='2026-11-15', anchor_ids=anchors,
            related_mode='pgvector', cache_path=cache_path,
            gemma_verify=verify, gemma_max_anchors=20)

    for ids, anchors in [([1, 2, 3], {1, 2, 3}), ([2, 3, 4], {4}), ([3, 4, 5], {5})]:
        result = run(ids, anchors)
        saved = json.loads(cache_path.read_text())
        for field in ('chains', 'raw_chains'):
            assert set(map(int, saved[field])).issubset(ids)
            if field == 'chains':
                assert set(map(int, saved[field])) == set(ids)
            assert all(int(item['event_id']) in ids
                       for chain in saved[field].values() for item in chain)
        assert len(saved['gemma_audit_cache']) <= len(ids)
        assert all(int(item['event_id']) in ids
                   for anchor in result['related'].values() for item in anchor['chain'])
    assert len(retrieval) == len(audits) == 5
    assert not result['related']['3']['strict_verified']
    saved_key5 = set(saved['gemma_audit_cache'])
    scoped_cache = cache_path.read_text()
    full_events = [dict(id=i, title=f'Programme {i}', date=f'2026-11-{20+i:02d}',
                        description=f'Grounded programme {i}') for i in [3, 4, 5]]
    full = exporter.build_related(
        full_events, current_date='2026-11-15', related_mode='pgvector',
        cache_path=cache_path, gemma_verify=True, gemma_max_anchors=20)
    assert full['related']['3']['strict_verified']
    assert len(retrieval) == 8, 'unscoped incomplete raw cache needs actual retrieval'
    assert 3 in audits[5:]
    assert 5 not in audits[5:], 'valid current audit must survive full rebuild'
    del retrieval[5:]
    del audits[5:]
    cache_path.write_text(scoped_cache)
    repeat = run([3, 4, 5], {5})
    assert not repeat['related']['3']['strict_verified']
    assert len(retrieval) == len(audits) == 5
    assert set(json.loads(cache_path.read_text())['gemma_audit_cache']) == saved_key5
    demanded = run([3, 4, 5], {3})
    assert demanded['related']['3']['strict_verified']
    assert len(retrieval) == len(audits) == 6
    # A disabled verifier must not interpret None as a new policy and discard
    # successful enabled-verifier verdicts on otherwise unchanged input.
    valid_keys = set(json.loads(cache_path.read_text())['gemma_audit_cache'])
    run([3, 4, 5], set(), verify=False)
    assert set(json.loads(cache_path.read_text())['gemma_audit_cache']) == valid_keys

    run([5], set())
    assert json.loads(cache_path.read_text())['raw_chains'] == {}
    before = len(retrieval)
    single = exporter.build_related(
        [dict(id=5, title='Programme 5', date='2026-11-25', description='Grounded programme 5')],
        current_date='2026-11-15', related_mode='pgvector', cache_path=cache_path,
        gemma_verify=True, gemma_max_anchors=20)
    assert len(retrieval) == before + 1
    assert single['related']['5']['strict_verified']


def test_missing_old_fingerprints_do_not_create_a_cold_audit_tail(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        'related_observed_changes', os.getenv('RELATED_EXPORTER_PATH') or
        Path(__file__).resolve().parents[1] / 'site/scripts/export-production-preview-data.py')
    exporter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(exporter)
    monkeypatch.setenv('GOOGLE_API_KEY4', 'test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_MAX_ATTEMPTS', '1')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_RETRY_BACKOFF_SEC', '0')
    events = [dict(id=i, title=f'Event {i}', date='2026-11-20') for i in range(1, 7)]
    old_fp = exporter.event_fingerprint(events[0])
    cache_path = tmp_path / 'cache.json'
    cache_path.write_text(json.dumps({
        'schema_version': exporter.PGVECTOR_RELATED_CACHE_SCHEMA_VERSION,
        'algorithm': exporter.PGVECTOR_RELATED_ALGORITHM,
        'embedding_model': 'gemini-embedding-2', 'embedding_document_version': 'related_v1',
        'event_ids': [1, 2, 3, 4, 5], 'event_fingerprints': {'1': old_fp},
        'chains': {}, 'raw_chains': {}, 'gemma_verified_event_ids': []}))
    retrieval, audits, fail = [], [], set()

    def retrieve(_events, *, anchor_ids, **kwargs):
        retrieval.append(sorted(anchor_ids))
        return {str(i): [{'event_id': 2 if i == 1 else 1,
                 'vector_similarity': .85, 'related_score': .85, 'slot_type': 'pure_related'}]
                for i in anchor_ids}

    def audit(**kwargs):
        anchor = kwargs['anchor']['id']
        audits.append(anchor)
        if anchor in fail:
            raise RuntimeError('offline permanent failure')
        return {event['id']: {'llm_semantic_score': .9, 'confidence': .9,
                'reject': False, 'similarity_class': 'highly_similar'}
                for event in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'build_pgvector_related_chain', retrieve)
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)

    def run(anchors):
        return exporter.build_related(
            events, current_date='2026-11-15', related_mode='pgvector',
            cache_path=cache_path, gemma_verify=True, gemma_max_anchors=1, anchor_ids=anchors)

    first = run({6})
    assert retrieval == [[6]] and audits == [6]
    assert first['related']['6']['strict_verified']
    assert not first['related']['2']['strict_verified']
    run({6})
    assert retrieval == [[6]] and audits == [6]
    demanded = run({2})
    assert retrieval[-1] == [2] and audits == [6, 2]
    assert demanded['related']['2']['strict_verified']
    events[0]['title'] = 'Actual source change'
    fail.add(1)
    for _ in range(2):
        failed = run(set())
        assert retrieval[-1] == [1] and not failed['related']['1']['strict_verified']
        assert json.loads(cache_path.read_text())['event_fingerprints']['1'] == old_fp
    assert audits == [6, 2, 1, 1]
    fail.clear()
    completed = run(set())
    assert completed['related']['1']['strict_verified']
    assert audits == [6, 2, 1, 1, 1]
    run(set())
    assert audits == [6, 2, 1, 1, 1]
    before_change = json.loads(cache_path.read_text())['event_fingerprints']
    events[0]['title'] = 'Second actual change'
    events[1]['title'] = 'Other actual change'
    run(set())
    saved = json.loads(cache_path.read_text())['event_fingerprints']
    unfinished = [event for event in events[:2]
                  if saved[str(event['id'])] != exporter.event_fingerprint(event)]
    assert len(unfinished) == 1
    pending_id = str(unfinished[0]['id'])
    assert saved[pending_id] == before_change[pending_id]
    run(set())
    assert retrieval[-1] == [int(pending_id)]
    count = len(audits)
    run(set())
    assert len(audits) == count


def test_legacy_timed_cache_stays_warm_then_tracks_time_edits(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        'related_legacy_times', os.getenv('RELATED_EXPORTER_PATH') or
        Path(__file__).resolve().parents[1] / 'site/scripts/export-production-preview-data.py')
    exporter = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(exporter)
    monkeypatch.setenv('GOOGLE_API_KEY4', 'test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    events = [dict(id=i, title=f'Programme {i}', start_date='2026-12-01',
                   start_time='11:00' if i < 3 else None) for i in (1, 2, 3)]
    calls = []

    def retrieve(_events, **kwargs):
        kwargs['graph_meta_out'].update(event_count=3)
        return {str(i): [dict(event_id=1 if i != 1 else 2, score=.9)] for i in (1, 2, 3)}

    def audit(**kwargs):
        calls.append(kwargs['anchor']['id'])
        return {event['id']: dict(llm_semantic_score=.9, confidence=.9,
                reject=False, similarity_class='highly_similar') for event in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'build_pgvector_related_chain', retrieve)
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    path = tmp_path / 'cache.json'
    # Generated by exact parent 3fd48e3e exporter with mocked retrieval/model.
    fixture = Path(__file__).parent / 'fixtures/related-legacy-timed-cache.json'
    for scope in (None, {3}):
        path.write_text(fixture.read_text())
        calls.clear()
        kwargs = dict(current_date='2026-11-30', related_mode='pgvector',
                      cache_path=path, gemma_verify=True, gemma_max_anchors=1,
                      audit_priority_ids={3}, anchor_ids=scope)
        warm = exporter.build_related(events, **kwargs)
        assert calls == [], 'unchanged parent-built timed cache must stay warm'
        assert warm['strict_verified_related']
        events[2]['start_time'] = '14:00'
        edited = exporter.build_related(events, **kwargs)
        assert calls == [3], 'only the time-edited request needs a new verdict'
        assert edited['strict_verified_related']
        exporter.build_related(events, **kwargs)
        assert calls == [3], 'unchanged repeat must reuse the verdict'
        events[2]['start_time'] = None
        exporter.build_related(events, **kwargs)
        assert calls == [3, 3], 'reverting time needs a verdict after old-key retention pruned it'
        events[1]['start_time'] = None
        kwargs['anchor_ids'] = {2}
        cleared = exporter.build_related(events, **kwargs)
        assert calls == [3, 3, 2], 'timed to empty must invalidate the selected request'
        assert not cleared['related']['1']['strict_verified'], 'timed peer edit invalidates dependent verdict'
        exporter.build_related(events, **kwargs)
        assert calls == [3, 3, 2]
        events[1]['start_time'] = '11:00'
