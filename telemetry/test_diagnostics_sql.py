"""Exercise diagnostic grouping against disposable PostgreSQL, including legacy reports."""
import copy
import json
import uuid
from pathlib import Path
import unittest
import test_alerts_sql


@unittest.skipUnless((test_alerts_sql.PG / 'initdb').exists(), 'PostgreSQL 16 binaries required')
class DiagnosticSQLTests(unittest.TestCase):
    # Reuse the existing disposable database setup, without inheriting its test cases.
    setUpClass = classmethod(test_alerts_sql.AlertSQLTests.setUpClass.__func__)
    cleanup = classmethod(test_alerts_sql.AlertSQLTests.cleanup.__func__)
    query = classmethod(test_alerts_sql.AlertSQLTests.query.__func__)
    setUp = test_alerts_sql.AlertSQLTests.setUp
    def insert_diagnostic(self, payload, identity=None):
        if identity is None and payload['diagnostics'].get('previous_run_unclean'):
            # An interrupted run on an installation already reporting two days ago, so
            # the restart counts toward attention like an established machine's.
            identity = uuid.uuid4().hex
            earlier = copy.deepcopy(payload)
            earlier['diagnostics'].update(previous_run_unclean=False, events=[])
            earlier['diagnostics'].pop('previous_run', None)
            earlier['diagnostics'].pop('previous_run_rebooted', None)
            text = json.dumps(earlier).replace("'", "''")
            self.query("INSERT INTO telemetry_reports VALUES "
                       f"('{uuid.uuid4().hex}','{identity}',now()-interval '2 days','{text}'::jsonb)")
        text = json.dumps(payload).replace("'", "''")
        self.query("INSERT INTO telemetry_reports VALUES "
                   f"('{uuid.uuid4().hex}','{identity or uuid.uuid4().hex}',now(),'{text}'::jsonb)")

    def diagnostics(self):
        result = json.loads(self.query((Path(__file__).parent / 'diagnostics.sql').read_text()))
        alerts = json.loads(self.query((Path(__file__).parent / 'diagnostic_alerts.sql').read_text()))
        for key, value in alerts.items():
            self.assertEqual(value, result[key], key)
        return result

    def test_missing_sample_context_keeps_connection_evidence_separate(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        for index in range(5):
            identity = uuid.uuid4().hex
            value = copy.deepcopy(fixture)
            value['backends'] = []
            value['diagnostics']['reason'] = 'periodic'
            value['diagnostics']['phase'] = 'mining'
            value['diagnostics']['events'] = []
            if index < 2:
                value['diagnostics']['events'] = [{
                    'detail': {'operation': 'pool_connect', 'reason': 'connection_timed_out'},
                }]
            for hour in (5, 3, 1):
                payload = json.dumps(value).replace("'", "''")
                self.query("INSERT INTO telemetry_reports VALUES "
                           f"('{uuid.uuid4().hex}','{identity}',now()-interval '{hour} hours','{payload}'::jsonb)")
        result = json.loads(self.query((Path(__file__).parent / 'data_quality.sql').read_text()))
        self.assertEqual(result['status'], 'error')
        self.assertEqual(result['versions'][0]['sustained_inventory_only_installations'], 5)
        clusters = result['inventory_only_clusters']
        self.assertEqual({c['connection_warning']: c['installations'] for c in clusters}, {True: 2, False: 3})
        self.assertTrue(all(c['observed_mining_phase'] for c in clusters))
        self.assertNotIn('installation_id', json.dumps(result))

    def test_quality_threshold_scales_without_masking_total_sample_loss(self):
        sql = (Path(__file__).parent / 'data_quality.sql').read_text()
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        fixture['diagnostics']['reason'] = 'periodic'
        fixture['miner_version'] = 'v0.3.1'
        payload = json.dumps(fixture).replace("'", "''")
        self.query(f"""
          INSERT INTO telemetry_reports
          SELECT md5(i::text || '/' || h::text), md5(i::text), now() - h * interval '1 hour',
                 jsonb_set('{payload}'::jsonb, '{{backends}}', '[]'::jsonb)
          FROM generate_series(1,5) i, unnest(array[0,3,5]) h;
          INSERT INTO telemetry_reports
          SELECT md5(i::text), md5(i::text), now() - interval '1 hour', '{payload}'::jsonb
          FROM generate_series(6,1001) i;
        """)
        missing = json.loads(self.query(sql))
        self.assertTrue(missing['all_samples_missing'])
        self.assertEqual(missing['status'], 'error')
        self.query("UPDATE telemetry_reports SET received_at=now() WHERE report_id=md5('6')")
        sparse = json.loads(self.query(sql))
        self.assertFalse(sparse['all_samples_missing'])
        self.assertEqual(sparse['status'], 'ok')
        self.query("DELETE FROM telemetry_reports WHERE report_id=md5('1001')")
        self.assertEqual(json.loads(self.query(sql))['status'], 'error')

    def test_errors_and_unclean_runs_scale_with_the_version_fleet(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        fixture['diagnostics']['previous_run_unclean'] = False
        def add(version, count, events=(), previous=None):
            value = copy.deepcopy(fixture)
            value['miner_version'] = version
            value['diagnostics']['events'] = [{'code': code, 'kind': 'general', 'count': 1} for code in events]
            if previous:
                value['diagnostics']['previous_run_unclean'] = True
                value['diagnostics']['previous_run'] = {
                    'miner_version': previous, 'build_commit': 'unknown', 'phase': 'mining', 'uptime_secs': 60}
            for _ in range(count):
                self.insert_diagnostic(value)
        # 4 of 100 newest-line installations with errors stays under 5%.
        add('v0.3.1', 96)
        add('v0.3.1', 4, events=['run_failed'])
        # Every one of ten installations on an older line errors and was interrupted.
        add('v0.2.45', 10, events=['error'], previous='v0.2.45')
        # Unattributed interrupted runs never raise attention.
        add('v0.3.1', 5, previous='unknown')
        result = self.diagnostics()
        errors = {r['version']: r for r in result['recent_error_versions']}
        self.assertEqual((errors['v0.3.1']['affected_installations'], errors['v0.3.1']['installations_24h']), (4, 105))
        self.assertFalse(errors['v0.3.1']['needs_attention'] or errors['v0.3.1']['legacy'])
        self.assertTrue(errors['v0.2.45']['legacy'])
        self.assertFalse(errors['v0.2.45']['needs_attention'])
        unclean = {r['version']: r for r in result['recent_unclean_versions']}
        self.assertFalse(unclean['v0.2.45']['needs_attention'] or unclean['unknown']['needs_attention'])
        self.assertEqual(result['status'], 'ok')
        # Two more failing installations pass 5% of the newest line.
        add('v0.3.1', 2, events=['backend_quarantined'])
        result = self.diagnostics()
        errors = {r['version']: r for r in result['recent_error_versions']}
        self.assertTrue(errors['v0.3.1']['needs_attention'])
        self.assertEqual(result['status'], 'attention')
        # 10% of the newest line interrupted is attention too.
        self.query('TRUNCATE telemetry_report_facts, telemetry_reports')
        add('v0.3.1', 27)
        add('v0.3.1', 3, previous='v0.3.1')
        result = self.diagnostics()
        self.assertTrue(result['recent_unclean_versions'][0]['needs_attention'])
        self.assertEqual(result['status'], 'attention')

    def test_reboots_and_single_restarts_of_new_installations_are_not_counted(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        fixture['miner_version'] = 'v0.3.1'
        fixture['diagnostics']['previous_run_unclean'] = False
        fixture['diagnostics'].pop('previous_run', None)
        def add(count, restarts=0, established=True, rebooted=None):
            for _ in range(count):
                identity = uuid.uuid4().hex
                if established:
                    text = json.dumps(fixture).replace("'", "''")
                    self.query("INSERT INTO telemetry_reports VALUES "
                               f"('{uuid.uuid4().hex}','{identity}',now()-interval '2 days','{text}'::jsonb)")
                self.insert_diagnostic(fixture, identity)
                for _ in range(restarts):
                    value = copy.deepcopy(fixture)
                    value['diagnostics']['previous_run_unclean'] = True
                    value['diagnostics']['previous_run'] = {
                        'miner_version': 'v0.3.1', 'build_commit': 'unknown', 'phase': 'mining', 'uptime_secs': 60}
                    if rebooted is not None:
                        value['diagnostics']['previous_run_rebooted'] = rebooted
                    self.insert_diagnostic(value, identity)
        add(20)
        # A farm bringing up new machines: one interrupted run each.
        add(4, restarts=1, established=False)
        # Established machines that rebooted.
        add(3, restarts=1, rebooted=True)
        result = self.diagnostics()
        row = result['recent_unclean_versions'][0]
        self.assertEqual((row['affected_installations'], row['counted_installations']), (7, 0))
        self.assertEqual((row['rebooted_installations'], row['new_installation_single_restarts']), (3, 4))
        self.assertFalse(row['needs_attention'])
        self.assertEqual(result['status'], 'ok')
        self.assertEqual(sum(c['installations_rebooted'] for c in result['unclean_run_clusters']), 3)
        # A new installation that keeps restarting counts, as do established ones on the same boot.
        add(1, restarts=2, established=False)
        add(2, restarts=1, rebooted=False)
        row = self.diagnostics()['recent_unclean_versions'][0]
        self.assertEqual((row['affected_installations'], row['counted_installations'], row['installations_24h']), (10, 3, 30))
        self.assertTrue(row['needs_attention'])

    def test_one_group_of_identical_machines_is_rated_apart(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        fixture['miner_version'] = 'v0.3.1'
        fixture['diagnostics'].pop('previous_run', None)
        def add(name, count, cpus, unclean, threads=2, models=1):
            # Each machine reported two days ago, then today, changing CPU model between hosts.
            fixture['hardware']['logical_cpus'] = cpus
            fixture['hardware']['resources']['requested_threads'] = threads
            texts = []
            for value in (False, unclean):
                fixture['diagnostics']['previous_run_unclean'] = value
                if value:
                    fixture['diagnostics']['previous_run'] = {
                        'miner_version': 'v0.3.1', 'build_commit': 'unknown', 'phase': 'mining', 'uptime_secs': 60}
                texts.append(json.dumps(fixture).replace("'", "''"))
                fixture['diagnostics'].pop('previous_run', None)
            self.query(f"""
              INSERT INTO telemetry_reports
              SELECT md5('{name}' || i || '/' || d), md5('{name}' || i), now() - d * interval '2 days',
                     jsonb_set(CASE d WHEN 0 THEN '{texts[1]}'::jsonb ELSE '{texts[0]}'::jsonb END,
                               '{{hardware,cpu_model}}', to_jsonb('CPU ' || i % {models}))
              FROM generate_series(1,{count}) i, generate_series(0,1) d;
            """)
        def row():
            result = self.diagnostics()
            return result['recent_unclean_versions'][0], result['status']
        add('fleet', 150, cpus=4, unclean=True, models=3)
        add('fleet-ok', 5, cpus=4, unclean=False)
        add('others', 95, cpus=16, unclean=False)
        add('others-bad', 5, cpus=32, unclean=True)
        rated, status = row()
        self.assertEqual((rated['counted_installations'], rated['installations_24h']), (155, 255))
        self.assertEqual(rated['identical_machines'], {
            'os': fixture['hardware']['os'], 'logical_cpus': 4, 'memory_gib': 64, 'requested_threads': 2,
            'counted_installations': 150, 'installations_24h': 155})
        self.assertFalse(rated['needs_attention'])
        self.assertEqual(status, 'ok')
        # The remaining installations still raise attention on their own rate.
        add('others-worse', 10, cpus=8, unclean=True)
        rated, status = row()
        self.assertTrue(rated['needs_attention'])
        self.assertEqual(status, 'attention')
        # The same CPUs with other requested threads are a different group, and 99 is too few.
        self.query('TRUNCATE telemetry_report_facts, telemetry_reports')
        add('a', 99, cpus=4, unclean=True, threads=2)
        add('b', 60, cpus=4, unclean=True, threads=3)
        rated, _ = row()
        self.assertIsNone(rated['identical_machines'])
        self.assertTrue(rated['needs_attention'])
        # A large group healthier than the rest is not set aside.
        self.query('TRUNCATE telemetry_report_facts, telemetry_reports')
        add('big-bad', 100, cpus=4, unclean=True)
        add('big-ok', 800, cpus=4, unclean=False)
        add('rest', 50, cpus=8, unclean=True)
        rated, _ = row()
        self.assertIsNone(rated['identical_machines'])
        self.assertTrue(rated['needs_attention'])

    def test_older_release_lines_are_reported_without_failing_data_quality(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        def add(version, backends):
            value = copy.deepcopy(fixture)
            value['miner_version'] = version
            value['diagnostics']['reason'] = 'periodic'
            value['diagnostics']['events'] = []
            if not backends:
                value['backends'] = []
            identity = uuid.uuid4().hex
            for hour in (5, 3, 1):
                payload = json.dumps(value).replace("'", "''")
                self.query("INSERT INTO telemetry_reports VALUES "
                           f"('{uuid.uuid4().hex}','{identity}',now()-interval '{hour} hours','{payload}'::jsonb)")
        # The newest release line comes from release builds; a source build of
        # a later line does not move it.
        add('v0.3.1', True)
        add('0.4.0', True)
        for _ in range(5):
            add('v0.2.45', False)
        result = json.loads(self.query((Path(__file__).parent / 'data_quality.sql').read_text()))
        self.assertEqual(result['status'], 'ok')
        self.assertEqual(result['newest_release_line'], 'v0.3')
        versions = {v['version']: v for v in result['versions']}
        self.assertEqual(versions['v0.2.45']['sustained_inventory_only_installations'], 5)
        self.assertTrue(versions['v0.2.45']['legacy'])
        self.assertFalse(versions['v0.3.1']['legacy'] or versions['0.4.0']['legacy'])
        self.assertTrue(all(c['legacy'] for c in result['inventory_only_clusters']))
        # The same gap on the newest line still fails.
        for _ in range(5):
            add('v0.3.1', False)
        self.assertEqual(json.loads(self.query(
            (Path(__file__).parent / 'data_quality.sql').read_text()))['status'], 'error')

    def test_alert_counts_keep_distinct_installations_and_time_windows(self):
        self.assertEqual(self.diagnostics()['status'], 'unavailable')
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        fixture['diagnostics']['previous_run_unclean'] = False
        fixture['diagnostics']['events'] = [
            {'code': 'run_failed', 'kind': 'general', 'count': 1},
            {'code': 'warning', 'kind': 'general', 'count': 1,
             'detail': {'operation': 'pool_login', 'reason': 'pool_connection_limit'}}]
        identity = uuid.uuid4().hex
        for hour, install in ((0.2, identity), (0.4, identity),
                              (2, uuid.uuid4().hex), (24.5, uuid.uuid4().hex),
                              (26, uuid.uuid4().hex)):
            text = json.dumps(fixture).replace("'", "''")
            self.query('INSERT INTO telemetry_reports VALUES '
                       f"('{uuid.uuid4().hex}','{install}',now()-interval '{hour} hours','{text}'::jsonb)")
        result = self.diagnostics()
        self.assertEqual(result['recent_error_versions'][0]['affected_installations'], 2)
        pool = result['pool_connection_warnings']
        self.assertEqual(pool['last_hour_installations'], 1)
        self.assertEqual(pool['last_hour_limit_installations'], 1)
        self.assertAlmostEqual(pool['baseline_hourly_installations'], 2 / 24)

    def test_one_fleet_losing_its_connection_is_rated_apart(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        fixture['diagnostics']['previous_run_unclean'] = False

        def add(count, cpus, hours_ago=0.2, reason='connection_closed'):
            value = copy.deepcopy(fixture)
            value['hardware']['logical_cpus'] = cpus
            value['hardware'].setdefault('resources', {})['requested_threads'] = 2
            value['diagnostics']['events'] = [
                {'code': 'warning', 'kind': 'connection', 'count': 1,
                 'detail': {'operation': 'pool_read', 'reason': reason}}]
            text = json.dumps(value).replace("'", "''")
            self.query('INSERT INTO telemetry_reports SELECT '
                       "md5(random()::text || g), md5(random()::text || g), "
                       f"now() - interval '{hours_ago} hours', '{text}'::jsonb FROM generate_series(1, {count}) g")

        def warnings():
            return self.diagnostics()['pool_connection_warnings']

        add(150, cpus=4)
        add(48, cpus=4, hours_ago=5)
        add(24, cpus=16, hours_ago=5)
        add(12, cpus=16)
        pool = warnings()
        self.assertEqual(pool['last_hour_installations'], 12)
        self.assertAlmostEqual(pool['baseline_hourly_installations'], 1.0)
        self.assertEqual(pool['identical_machines'], {
            'os': fixture['hardware']['os'], 'logical_cpus': 4,
            'memory_gib': fixture['hardware']['memory_gib'], 'requested_threads': 2, 'installations': 150})
        # A fault that reaches everyone else as well still counts them.
        add(130, cpus=8)
        self.assertEqual(warnings()['last_hour_installations'], 142)
        # Once the fleet is not most of the warnings, nothing is set apart.
        add(30, cpus=32)
        pool = warnings()
        self.assertIsNone(pool['identical_machines'])
        self.assertEqual(pool['last_hour_installations'], 322)
        # Refusals at the pool's connection limit are the pool's doing.
        self.query('TRUNCATE telemetry_report_facts, telemetry_reports')
        add(150, cpus=4)
        add(1, cpus=4, reason='pool_connection_limit')
        pool = warnings()
        self.assertIsNone(pool['identical_machines'])
        self.assertEqual((pool['last_hour_installations'], pool['last_hour_limit_installations']), (151, 1))

    def test_schema8_context_groups_loaded_software_and_interrupted_cleanup(self):
        fixture = json.loads((Path(__file__).parent / 'reliability-fixture.json').read_text())
        fixture['schema_version'] = 8
        fixture['diagnostics']['previous_run']['miner_version'] = fixture['miner_version']
        for version, stage in ((12080, 'stopping_backends'), (12090, 'stopping_tui')):
            value = copy.deepcopy(fixture)
            d = value['diagnostics']
            d['nvidia_software'] = {'driver_cuda_version': version, 'nvrtc_version': 12090}
            d['shutdown_request'] = 'api_stop'
            d['cleanup_stage'] = 'finalizing_telemetry'
            d['previous_run']['shutdown_request'] = 'tui_quit'
            d['previous_run']['cleanup_stage'] = stage
            d['previous_run']['nvidia_software'] = {'driver_cuda_version': 12060}
            self.insert_diagnostic(value)
        report = self.diagnostics()
        self.assertEqual({c['nvidia_software']['driver_cuda_version'] for c in report['issue_clusters']}, {12080, 12090})
        self.assertEqual({c['last_cleanup_stage'] for c in report['unclean_run_clusters']}, {'stopping_backends', 'stopping_tui'})
        for cluster in report['unclean_run_clusters']:
            self.assertEqual(cluster['previous_nvidia_software'], {'driver_cuda_version': 12060})
        self.assertEqual(report['shutdown_clusters'][0]['affected_installations'], 2)
        self.assertEqual(report['shutdown_clusters'][0]['shutdown_request'], 'api_stop')
        self.assertEqual(report['recent_unclean_versions'][0]['affected_installations'], 2)

    def test_shutdown_request_is_context_not_proof_of_clean_exit(self):
        fixture = json.loads((Path(__file__).parent / 'reliability-fixture.json').read_text())
        fixture['schema_version'] = 7
        fixture['diagnostics']['previous_run']['miner_version'] = fixture['miner_version']
        for reason in (None, 'console_close', 'interrupt'):
            value = copy.deepcopy(fixture)
            if reason:
                value['diagnostics']['previous_run']['shutdown_request'] = reason
            self.insert_diagnostic(value)
        result = self.diagnostics()
        self.assertEqual({c['shutdown_request'] for c in result['unclean_run_clusters']},
                         {None, 'console_close', 'interrupt'})
        self.assertEqual(result['recent_unclean_versions'][0]['affected_installations'], 3)
        self.assertEqual(result['status'], 'attention')

    def test_typed_causes_phases_and_legacy_fields_remain_distinct(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        fixture['diagnostics']['events'][0]['count'] = 100
        identity = uuid.uuid4().hex
        self.insert_diagnostic(fixture, identity)
        self.insert_diagnostic(fixture, identity)
        other = copy.deepcopy(fixture)
        other['diagnostics']['events'][0]['detail']['os_error'] = 13
        self.insert_diagnostic(other)
        legacy = copy.deepcopy(fixture)
        legacy['schema_version'] = 3
        legacy['diagnostics'].pop('phase')
        legacy['diagnostics'].pop('previous_run')
        legacy['diagnostics']['events'][0].pop('detail')
        legacy['diagnostics']['events'][0].pop('phase')
        legacy['backends'] = []
        self.insert_diagnostic(legacy)
        report = self.diagnostics()
        self.assertEqual(report['status'], 'ok')
        self.assertEqual(len(report['issue_clusters']), 3)
        causes = {c['detail']['os_error']: c for c in report['issue_clusters'] if c['detail']}
        self.assertEqual(causes[12]['affected_installations'], 1)
        self.assertEqual(causes[12]['occurrences'], 200)
        self.assertEqual(causes[12]['detail']['requested_bytes'], 2147483648)
        self.assertEqual(causes[12]['phase'], 'initializing_backends')
        counts = {r['version']: r['affected_installations'] for r in report['recent_unclean_versions']}
        self.assertEqual(counts, {fixture['miner_version']: 2, 'unknown': 1})
        observed = next(c for c in report['unclean_run_clusters'] if c['last_observed_phase'])
        self.assertEqual(observed['affected_installations'], 2)
        self.assertEqual(observed['installations_hashing_in_restart_report'], 2)
        self.assertEqual(observed['minimum_previous_uptime_secs'], 19)
        unknown = next(c for c in report['unclean_run_clusters'] if not c['last_observed_phase'])
        self.assertIsNone(unknown['previous_build_commit'])
        self.assertEqual(unknown['installations_hashing_in_restart_report'], 0)
        self.assertNotIn(identity, json.dumps(report))
        self.assertNotIn('installation_id', json.dumps(report))

    def test_upgrade_attributes_previous_build_and_unknown_is_not_new_release(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        fixture['miner_version'] = 'v0.2.35'
        fixture['diagnostics']['previous_run_unclean'] = False
        fixture['diagnostics'].pop('previous_run')
        fixture['diagnostics']['events'] = []
        self.insert_diagnostic(fixture)
        restart = copy.deepcopy(fixture)
        restart['miner_version'] = 'v0.2.36'
        restart['diagnostics']['build_commit'] = 'bbbbbbbbbbbb'
        restart['diagnostics']['previous_run_unclean'] = True
        restart['diagnostics']['previous_run'] = {
            'build_commit': 'abcdef123456', 'phase': 'mining', 'uptime_secs': 60}
        for _ in range(3):
            self.insert_diagnostic(restart)
        unknown = copy.deepcopy(restart)
        unknown['diagnostics']['previous_run']['build_commit'] = 'cccccccccccc'
        self.insert_diagnostic(unknown)
        result = self.diagnostics()
        counts = {r['version']: r['affected_installations'] for r in result['recent_unclean_versions']}
        self.assertEqual(counts, {'v0.2.35': 3, 'unknown': 1})
        self.assertEqual(result['status'], 'attention')
        self.assertEqual(result['recent_error_versions'], [])
        old = next(c for c in result['unclean_run_clusters'] if c['version'] == 'v0.2.35')
        self.assertEqual(old['reporting_versions'], ['v0.2.36'])

        # Conflicting source labels cannot resolve a historical checkpoint.
        fixture['miner_version'] = 'different-label'
        self.insert_diagnostic(fixture)
        self.assertEqual(self.diagnostics()['recent_unclean_versions'][0]['version'], 'unknown')

    def test_checkpoint_events_are_context_not_new_errors_and_explicit_version_survives(self):
        fixture = json.loads((Path(__file__).parent / 'reliability-fixture.json').read_text())
        fixture['diagnostics']['events'] = []
        fixture['diagnostics']['previous_run']['miner_version'] = 'v0.2.30'
        fixture['diagnostics']['previous_run']['events_truncated'] = True
        identity = uuid.uuid4().hex
        self.insert_diagnostic(fixture, identity)
        self.insert_diagnostic(fixture, identity)
        result = self.diagnostics()
        self.assertEqual(result['recent_error_versions'], [])
        self.assertEqual(result['issue_clusters'], [])
        cluster, = result['previous_run_issue_clusters']
        self.assertEqual(cluster['version'], 'v0.2.30')
        self.assertEqual(cluster['code'], 'rust_panic')
        self.assertEqual(cluster['affected_installations'], 1)
        self.assertNotIn('occurrences', cluster)
        self.assertEqual(result['unclean_run_clusters'][0]['installations_with_truncated_previous_events'], 1)
        self.assertNotIn(identity, json.dumps(result))

    def test_schema14_unsupported_work_is_a_typed_warning_cluster(self):
        fixture = json.loads((Path(__file__).parent / 'schema14-fixture.json').read_text())
        for _ in range(3):
            self.insert_diagnostic(fixture)
        report = self.diagnostics()
        cluster, = report['issue_clusters']
        self.assertEqual(cluster['detail'], {'reason': 'unsupported_work', 'operation': 'receive_work'})
        self.assertEqual(cluster['affected_installations'], 3)
        self.assertEqual(report['recent_error_versions'], [])
        # The fixture also pauses and fails an install on all three installations.
        self.assertEqual(report['status'], 'attention')

    def test_schema14_install_failures_and_pauses_reach_alert_counts(self):
        fixture = json.loads((Path(__file__).parent / 'schema14-fixture.json').read_text())
        for _ in range(3):
            self.insert_diagnostic(fixture)
        alerts = json.loads(self.query((Path(__file__).parent / 'diagnostic_alerts.sql').read_text()))
        version = fixture['miner_version']
        self.assertEqual(alerts['recent_install_failure_versions'],
                         [{'version': version, 'affected_installations': 3}])
        self.assertEqual(alerts['recent_unsupported_work_versions'],
                         [{'version': version, 'affected_installations': 3}])
        self.assertEqual(alerts['status'], 'attention')

    def test_unique_failure_is_not_hidden_by_common_warning_limit(self):
        fixture = json.loads((Path(__file__).parent / 'diagnostics-fixture.json').read_text())
        for line in range(40):
            value = copy.deepcopy(fixture)
            value['diagnostics']['events'][0].update(line=line, count=1000)
            value['diagnostics']['events'][0].pop('detail')
            self.insert_diagnostic(value)
        fixture['diagnostics']['events'][0]['code'] = 'run_failed'
        self.insert_diagnostic(fixture)
        report = self.diagnostics()
        self.assertEqual(len(report['issue_clusters']), 30)
        self.assertEqual(report['issue_clusters'][0]['code'], 'run_failed')


if __name__ == '__main__':
    unittest.main()
