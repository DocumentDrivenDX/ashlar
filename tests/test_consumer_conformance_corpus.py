# SPDX-License-Identifier: MIT OR Apache-2.0
"""Fast non-Spark validation of consumer-conformance.json and TP-001 plan coverage."""
import ast
import json
from pathlib import Path
import re

from ashlar.source import jsonl_batches, records_digest
from ashlar.whole_entity import changes_from_batch

ROOT = Path(__file__).resolve().parents[1]
CORPUS_PATH = ROOT / 'docs/helix/03-test/fixtures/consumer-conformance.json'
PLAN_PATH = ROOT / 'docs/helix/03-test/consumer-conformance-plan.md'

SIGNED64_MIN = -(2**63)
SIGNED64_MAX = 2**63 - 1
CRITERION_RE = re.compile(r'^(?:US-00[34]-AC\d+|PUB-\d{2}|QUERY-\d{2})$')


def _is_signed64(value):
    return type(value) is int and SIGNED64_MIN <= value <= SIGNED64_MAX


def _assert_native_identity(identity, *, context):
    assert isinstance(identity, dict), context
    assert set(identity) == {'source_system', 'entity_kind', 'type_id', 'id'}, (context, identity)
    assert isinstance(identity['source_system'], str) and identity['source_system'], context
    assert identity['entity_kind'] in ('object', 'edge'), context
    assert _is_signed64(identity['type_id']) and _is_signed64(identity['id']), context


def _test_node_exists(node_id):
    parts = node_id.split('::')
    if len(parts) not in (2, 3):
        return False
    file_path = ROOT / parts[0]
    if not file_path.is_file():
        return False
    tree = ast.parse(file_path.read_text(), filename=str(file_path))
    if len(parts) == 2:
        target_fn = parts[1]
        return any(
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == target_fn
            for node in tree.body
        )
    target_cls, target_method = parts[1], parts[2]
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == target_cls:
            return any(
                isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name == target_method
                for item in node.body
            )
    return False


def _parse_coverage_table(plan_text):
    section = re.search(r'^## Coverage Requirements\b(.*?)(?=^## |\Z)', plan_text, re.M | re.S)
    assert section is not None, 'Plan missing ## Coverage Requirements section'
    rows = []
    for line in section.group(1).splitlines():
        line = line.strip()
        if not line.startswith('|'):
            continue
        cells = [cell.strip() for cell in line.strip('|').split('|')]
        if len(cells) < 3 or cells[0].startswith('---') or cells[0] == 'Acceptance criterion':
            continue
        rows.append((cells[0], cells[1], cells[2]))
    assert rows, 'Coverage table has no rows'
    return rows


def test_every_case_has_valid_status_and_named_tests_exist():
    corpus = json.loads(CORPUS_PATH.read_text())
    assert corpus['profile'] == 'ashlar-whole-entity/0.1'
    assert corpus['tableProfile'] == 'ashlar-delta/0.3'
    assert corpus['transactionProfile'] == 'ashlar-jsonl-transactions/0.1'
    assert (ROOT / corpus['sourceFixture']).is_file()

    all_cases = corpus['publicationCases'] + corpus['readCases']
    assert len(corpus['publicationCases']) >= 13
    assert len(corpus['readCases']) == 24
    seen_ids = set()
    for case in all_cases:
        cid = case['id']
        assert isinstance(cid, str) and cid and cid not in seen_ids, f'Duplicate or empty case id: {cid}'
        seen_ids.add(cid)

        covers = case.get('covers')
        assert isinstance(covers, list) and covers, f'{cid}: covers must be a non-empty list'
        for criterion in covers:
            assert isinstance(criterion, str) and CRITERION_RE.match(criterion), f'{cid}: invalid criterion {criterion}'

        status = case.get('status')
        assert status in ('runs', 'not built'), f'{cid}: invalid status {status!r}'
        if status == 'runs':
            test_node = case.get('test')
            assert isinstance(test_node, str) and test_node, f'{cid}: runs case must name test'
            assert 'missingFeature' not in case, f'{cid}: runs case must not have missingFeature'
            assert _test_node_exists(test_node), f'{cid}: named test does not exist: {test_node}'
        else:
            missing = case.get('missingFeature')
            assert isinstance(missing, str) and missing.strip(), f'{cid}: not built case must name missingFeature'
            assert 'test' not in case, f'{cid}: not built case must not have test'


def test_plan_claimed_criteria_are_covered_and_consistent():
    corpus = json.loads(CORPUS_PATH.read_text())
    all_cases = corpus['publicationCases'] + corpus['readCases']
    by_id = {case['id']: case for case in all_cases}
    by_criterion = {}
    for case in all_cases:
        for criterion in case['covers']:
            by_criterion.setdefault(criterion, []).append(case)

    rows = _parse_coverage_table(PLAN_PATH.read_text())
    claimed_criteria = 0
    for criterion, fixture_col, status_col in rows:
        assert CRITERION_RE.match(criterion), f'Unexpected criterion in plan table: {criterion}'
        if fixture_col == 'No fixture substitute':
            continue
        claimed_criteria += 1
        assert criterion in by_criterion and by_criterion[criterion], (
            f'Plan claims {criterion} is covered, but no case in consumer-conformance.json covers it'
        )
        named_cases = re.findall(r'`((?:PUB|READ)-[a-z0-9-]+)`', fixture_col)
        assert named_cases, f'Plan row for {criterion} lists no fixture case IDs'
        for case_id in named_cases:
            assert case_id in by_id, f'Plan names unknown case {case_id} for {criterion}'
            assert criterion in by_id[case_id]['covers'], (
                f'Plan lists {case_id} under {criterion}, but {case_id}.covers is {by_id[case_id]["covers"]}'
            )
        statuses = {by_id[cid]['status'] for cid in named_cases}
        if statuses == {'runs'}:
            assert status_col == 'runs', f'{criterion}: expected status summary "runs", got {status_col!r}'
        elif statuses == {'not built'}:
            assert status_col == 'not built', f'{criterion}: expected status summary "not built", got {status_col!r}'
        else:
            assert status_col.startswith('partial'), f'{criterion}: expected partial summary, got {status_col!r}'

    assert claimed_criteria >= 17


def test_native_whole_entity_events_and_identities_are_well_formed():
    corpus = json.loads(CORPUS_PATH.read_text())
    publications = corpus['publications']

    for pub_name, pub in publications.items():
        assert pub['profile_version'] == 'ashlar-delta/0.3', pub_name
        assert isinstance(pub['source_progress'], dict) and pub['source_progress'], pub_name
        for obj in pub['object_current']:
            assert isinstance(obj['source_system'], str) and obj['source_system'], pub_name
            assert _is_signed64(obj['type_id']) and _is_signed64(obj['id']), pub_name
            assert _is_signed64(obj['entity_version']) and obj['entity_version'] >= 0, pub_name
        for edge in pub['edge_current']:
            assert isinstance(edge['source_system'], str) and edge['source_system'], pub_name
            for col in ('rel_type_id', 'id', 'source_type', 'source_id', 'target_type', 'target_id', 'entity_version'):
                assert _is_signed64(edge[col]), (pub_name, col)
        for tomb in pub['tombstone']:
            assert tomb['entity_kind'] in ('object', 'edge'), pub_name
            assert _is_signed64(tomb['type_id']) and _is_signed64(tomb['id']), pub_name

    # Validate every JSONL event inside publicationCases through Ashlar's actual pure parser.
    def check_events(feed, epoch, batch_id, events):
        encoded = [(json.dumps(event, separators=(',', ':')) + '\n').encode() for event in events]
        lines = [
            (json.dumps({'kind': 'begin', 'batch_id': batch_id}, separators=(',', ':')) + '\n').encode(),
            *encoded,
            (json.dumps({
                'kind': 'commit',
                'batch_id': batch_id,
                'record_count': len(encoded),
                'records_sha256': records_digest(encoded),
            }, separators=(',', ':')) + '\n').encode(),
        ]
        batch = next(jsonl_batches(lines, feed=feed, epoch=epoch))
        changes = changes_from_batch(batch)
        assert len(changes) == len(events)

    for case in corpus['publicationCases']:
        if case['initialPublication'] is not None:
            assert case['initialPublication'] in publications, case['id']
        for action in case['actions']:
            if action['action'] in ('batch', 'interruptBeforeManifestCommit') and 'events' in action:
                check_events(action['feed'], action['epoch'], action['batch_id'], action['events'])
            elif action['action'] == 'gap':
                for key in ('skipped_batch', 'submitted_batch'):
                    sub = action[key]
                    check_events(action['feed'], action['epoch'], sub['batch_id'], sub['events'])

    for case in corpus['readCases']:
        assert case['publication'] in publications, case['id']
        args = case['request']['args']
        if 'identity' in args:
            _assert_native_identity(args['identity'], context=case['id'])
        if 'start' in args:
            _assert_native_identity(args['start'], context=case['id'])
        for hidden in case.get('setup', {}).get('hiddenIdentities', ()):
            _assert_native_identity(hidden, context=case['id'])
