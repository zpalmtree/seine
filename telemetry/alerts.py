#!/usr/bin/env python3
"""Bounded, stateful Discord alerts from aggregate telemetry checks (stdlib only)."""
import argparse
from datetime import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent
REPEAT_SECONDS = 4 * 3600
# Fleet findings remain visible in reports; only collector outages need nudges.
REMINDER_CATEGORIES = {'infrastructure', 'ingestion', 'monitor'}
CONFIRM_SECONDS = 240
MAX_SENDS = 10
POOL_OPEN_SECONDS = 15 * 60
POOL_CLEAR_SECONDS = 30 * 60
MONITOR_REPEAT_SECONDS = 24 * 3600
EASTERN = ZoneInfo('America/New_York')
# Installations with pool connection warnings in one hour, versus the prior day.
POOL_SPIKE_MIN_INSTALLATIONS = 20
POOL_SPIKE_FACTOR = 3


def identity(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()[:24]


def label(value):
    # Miner-controlled labels cannot inject mentions, markdown, or links.
    return ''.join(c if c.isalnum() or c in ' ._()-' else '_' for c in str(value))[:100]


def shape(group):
    parts = [label(group.get('os') or 'unknown OS'), f'{group.get("logical_cpus") or "?"} CPUs',
             f'{group.get("memory_gib") or "?"} GB RAM']
    if group.get('requested_threads'):
        parts.append(f'{group["requested_threads"]} threads')
    return ', '.join(parts)


def issue(category, key, summary, **presentation):
    return {'category': category, 'key': category + ':' + identity(key), 'summary': summary,
            **presentation}


def evaluate(results):
    """Unknown queries never resolve their previous incidents."""
    active, known = [], {'monitor'}
    for category, result in results.items():
        if result is None:
            active.append(issue('monitor', category, f'{category} check could not complete. Inspect the telemetry alert service journal.'))
        else:
            known.add(category)
    if results.get('infrastructure') is False:
        active.append(issue('infrastructure', 'health', 'Collector HTTPS, database, retention, disk or backup check failed. Run telemetry/deploy/check.sh --infrastructure-only.'))
    quality = results.get('quality')
    if quality is not None:
        if quality.get('all_samples_missing'):
            active.append(issue('quality', ['all_samples_missing'],
                                'At least five installations reported in 30 minutes and none supplied backend samples.',
                                title='No backend samples across the fleet', severity='critical'))
        for row in quality['versions']:
            count = row['sustained_inventory_only_installations']
            if count >= 5:
                # These shipped versions predate the pool sampling fix in v0.2.26.
                pool_bug = row['version'] in ('0.2.24', 'v0.2.24', '0.2.25', 'v0.2.25')
                legacy = pool_bug or bool(row.get('legacy'))
                if pool_bug:
                    action = 'Known pool-reporting bug in this release. Upgrade to v0.2.26 or later.'
                elif legacy:
                    action = 'Older release line; only an upgrade changes it.'
                else:
                    action = 'Inspect miner activity and the performance sampling path.'
                active.append(issue(
                    'quality', row['version'],
                    'Installations repeatedly send hardware inventory without hashrate samples. '
                    'Missing samples do not establish that mining stopped.',
                    version=label(row['version']), affected=count, action=action,
                    digest=legacy or count * 200 < row.get('installations', 0) or bool(quality.get('all_samples_missing')),
                    severity='info' if legacy else 'warning'))
    diagnostics = results.get('diagnostics')
    if diagnostics is not None:
        for field, title in [('recent_error_versions', 'miner errors/quarantines'), ('recent_unclean_versions', 'unclean previous runs (not proof of crashes)'),
                             ('recent_install_failure_versions', 'failed self-update installs'),
                             ('recent_unsupported_work_versions', 'mining paused on work this build cannot mine (these miners need an update)')]:
            for row in diagnostics.get(field, []):
                count = row['affected_installations']
                group = row.get('identical_machines')
                # One operator's fleet is rated apart, so it can neither raise this
                # alert alone nor hide a change among everyone else.
                if group and not row.get('legacy') and row['version'] != 'unknown':
                    active.append(issue('diagnostics', ['identical_machines', row['version']],
                                        f'{label(row["version"])}: {group["counted_installations"]} of '
                                        f'{group["installations_24h"]} identical machines ({shape(group)}) reported unclean '
                                        'exits. Rated apart from other installations. Cause unknown.',
                                        digest=True, affected=group['counted_installations'],
                                        version=label(row['version'])))
                # Errors and unclean runs carry a fleet-scaled verdict; install
                # failures and paused mining alert at three on any version.
                if row.get('needs_attention', count >= 3):
                    version = label(row['version'])
                    attribution = ''
                    presentation = {}
                    if field == 'recent_unclean_versions':
                        version = ('Unknown previous version' if row['version'] == 'unknown'
                                   else f'Previous run {version}')
                        attribution = ' The restarting version is not assumed to be the interrupted version.'
                        # Reboots and single restarts of new installations are not counted.
                        count = row.get('counted_installations', count)
                        total = row.get('installations_24h')
                        uncounted = row['affected_installations'] - count
                        if group:
                            count -= group['counted_installations']
                            total = max(total - group['installations_24h'], count)
                            attribution += (f' {group["counted_installations"]} more in one group of identical '
                                            'machines are rated apart.')
                        presentation = dict(digest=True, affected=count, version=label(row['version']))
                        if total:
                            presentation['unclean_rate'] = count / total
                        if uncounted:
                            attribution += f' {uncounted} more after a reboot or one restart of a new installation are not counted.'
                    active.append(issue('diagnostics', [field, row['version']], f'{version}: {count} installations with {title} in 24 hours.{attribution} Run telemetry/agent_report.py for issue clusters.', **presentation))
        pool = diagnostics.get('pool_connection_warnings')
        if pool is not None:
            known.add('pool')
            recent = pool['last_hour_installations']
            baseline = float(pool['baseline_hourly_installations'] or 0)
            # One operator's fleet is rated apart, as for unclean exits: its own
            # network can drop thousands of machines while everyone else is fine.
            group = pool.get('identical_machines')
            apart = ''
            if group:
                apart = f' {group["installations"]} more in one group of identical machines are rated apart.'
                active.append(issue('pool', 'identical_machines',
                                    f'{group["installations"]} identical machines ({shape(group)}) reported pool '
                                    'connection failures in one hour. Rated apart from other installations; '
                                    'their own network is the likely cause.',
                                    digest=True, affected=group['installations']))
            if recent >= max(POOL_SPIKE_MIN_INSTALLATIONS, POOL_SPIKE_FACTOR * baseline):
                active.append(issue('pool', 'connection_spike', f'{recent} installations reported pool connection failures in the last hour (prior-day average {baseline:.0f}/hour); {pool["last_hour_limit_installations"]} were refused at the pool connection limit.{apart} Check gateway and network health. Reports do not identify the pool.',
                                    title='Pool connection warnings increased', affected=recent))
    performance = results.get('performance')
    if performance is not None:
        known.add('ingestion')
        minutes = performance['minutes_since_last_report']
        if minutes is None or minutes >= 120:
            active.append(issue('ingestion', 'stale', 'No periodic release reports in the last two hours. Check ingest delivery and miner activity.'))
        for row in performance['performance_cohorts']:
            if row['median_ratio'] <= .8 and row['affected_installations'] >= max(3, .6 * row['installations']):
                key = {k: row[k] for k in ('version', 'baseline_version', 'hardware', 'build', 'settings')}
                summary = (f'{label(row["version"])} / {label(row["hardware"].get("cpu_model", "unknown CPU"))} / '
                           f'{label(row["settings"].get("backend"))}: paired median hashrate fell '
                           f'{100 * (1-row["median_ratio"]):.0f}% across {row["installations"]} installations')
                # The cohort is one exact resource and settings combination. The same
                # hardware across every combination shows whether the drop is general.
                model = ''
                if row.get('model_median_ratio') is not None and row.get('model_installations', 0) > row['installations']:
                    change = round(100 * (row['model_median_ratio'] - 1))
                    change = 'unchanged' if change == 0 else f'{"down" if change < 0 else "up"} {abs(change)}%'
                    model = f' All {row["model_installations"]} paired installations of this hardware: median {change}.'
                if row['version'] == row['baseline_version']:
                    # One release compared with itself is drift on those machines.
                    active.append(issue(
                        'performance', key,
                        f'{summary} with no version change.{model} The miner is the same, so check '
                        'the host or environment first.',
                        title='Hashrate drop on an unchanged version', digest=True))
                else:
                    active.append(issue(
                        'performance', key,
                        f'{summary} versus {label(row["baseline_version"])}.{model} '
                        'Observational signal; verify with controlled benchmarks.'))
    return active, known


def run(command, data=None):
    return subprocess.run(command, input=data, text=True, capture_output=True, timeout=45)


def check_failure(category, result=None, error=None):
    # Do not log SQL, connection strings, payloads or arbitrary stderr. Keep the
    # bounded failure class that operators need to distinguish query failures.
    detail = 'process failed'
    if isinstance(error, subprocess.TimeoutExpired):
        detail = 'process timeout'
    elif isinstance(error, ValueError):
        detail = 'invalid JSON response'
    elif isinstance(error, OSError):
        detail = 'process unavailable'
    elif result is not None:
        if 'canceling statement due to statement timeout' in result.stderr:
            detail = 'database statement timeout'
        elif 'canceling statement due to lock timeout' in result.stderr:
            detail = 'database lock timeout'
        else:
            detail = f'process exited {result.returncode}'
    print(f'Telemetry {category} check failed: {detail}.', file=sys.stderr)


def collect():
    results = {}
    try:
        health = run(['bash', str(ROOT / 'deploy/check.sh'), '--infrastructure-only'])
        results['infrastructure'] = health.returncode == 0
    except (OSError, subprocess.TimeoutExpired) as error:
        check_failure('infrastructure', error=error)
        results['infrastructure'] = None
    compose = ['docker', 'compose', '--project-directory', str(ROOT / 'deploy'),
               '--env-file', str(ROOT / 'deploy/.env'), '-f', str(ROOT / 'deploy/compose.yaml'),
               'exec', '-T', 'db', 'psql', '-X', '-U', 'telemetry', '-d', 'telemetry',
               '-qAt', '-v', 'ON_ERROR_STOP=1']
    for category, name in [('quality', 'data_quality.sql'), ('diagnostics', 'diagnostic_alerts.sql'), ('performance', 'alerts.sql')]:
        try:
            result = run(compose, (ROOT / name).read_text())
            results[category] = json.loads(result.stdout) if result.returncode == 0 else None
            if result.returncode:
                check_failure(category, result=result)
        except (OSError, subprocess.TimeoutExpired, ValueError) as error:
            check_failure(category, error=error)
            results[category] = None
    return results


def save(path, state):
    temporary = path.with_suffix('.tmp')
    with temporary.open('w') as stream:
        json.dump(state, stream)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def daily_summary(items):
    lines = []
    for item in items:
        if item['category'] == 'quality':
            lines.append(f"{item['version']}: {item['affected']} installations lack hashrate samples.")
        elif 'unclean_rate' in item:
            lines.append(f"{item['version']}: {item['affected']} installations "
                         f"({item['unclean_rate']:.1%}) reported unclean exits. Cause unknown.")
        else:
            lines.append(item['summary'])
    return issue('digest', 'daily', '\n'.join(lines), title='Fleet observations since the last summary', severity='info')


def advance(state, active, known, now, send, persist):
    """Confirm changes on observed checks only. Persist after each successful delivery."""
    incidents = state.setdefault('incidents', {})
    daily = state.setdefault('daily', {})
    gap = now - state.get('last_check', now) > 900
    state['last_check'] = now
    current = {}
    rates = state.setdefault('unclean_rates', {})
    if 'diagnostics' in known:
        observed = {item['key'] for item in active if 'unclean_rate' in item}
        for key in rates.keys() - observed:
            del rates[key]
    for item in active:
        key = item['key']
        # A new step up from the background rate needs attention even if
        # the release has been above the unclean-exit threshold for days.
        if 'unclean_rate' in item:
            rate = item['unclean_rate']
            prior = rates.setdefault(key, {'at': now, 'rate': rate})
            baseline = prior['rate']
            if rate - baseline >= 0.10 - 1e-9:
                item = dict(item, digest=False, title='Unclean exit rate increased',
                            summary=f'Rate rose from {baseline:.1%} to {rate:.1%}. ' + item['summary'])
            elif rate < baseline or now - prior['at'] >= 86400:
                rates[key] = {'at': now, 'rate': rate}
        if item.get('digest'):
            daily[key] = item
            # Legacy findings already posted before message IDs were stored
            # now belong to the digest. Avoid a misleading recovery on upgrade.
            if not incidents.get(key, {}).get('message_id'):
                incidents.pop(key, None)
            continue
        daily.pop(key, None)
        current[key] = item
        record = incidents.setdefault(key, {**item, 'first_seen': now, 'last_sent': None})
        record.update(item)
        record.pop('clear_since', None)
        record['last_seen'] = now

    sends = 0
    for key, record in sorted(list(incidents.items()), key=lambda pair: pair[1].get('last_sent') or 0):
        category = record['category']
        present = key in current
        if gap or category not in known:
            record.pop('clear_since', None)
            if record['last_sent'] is None:
                record['first_seen'] = now
        if category not in known:
            if record['last_sent'] is None:
                record['awaiting_observation'] = True
            continue
        if record.pop('awaiting_observation', False):
            record['first_seen'] = now
        if present:
            confirm = POOL_OPEN_SECONDS if category == 'pool' else CONFIRM_SECONDS
            if now - record['first_seen'] < confirm:
                continue
            if record['last_sent'] is not None:
                repeat = MONITOR_REPEAT_SECONDS if category == 'monitor' else REPEAT_SECONDS
                if category not in REMINDER_CATEGORIES or now - record['last_sent'] < repeat:
                    continue
            transition = 'FIRING' if record['last_sent'] is None else 'REMINDER'
        else:
            if record['last_sent'] is None:
                if category == 'pool' and record['last_seen'] - record['first_seen'] >= CONFIRM_SECONDS:
                    daily[key] = dict(record, summary='Brief connection spike. ' + record['summary'])
                del incidents[key]
                continue
            clear_since = record.setdefault('clear_since', now)
            if now - clear_since < (POOL_CLEAR_SECONDS if category == 'pool' else CONFIRM_SECONDS):
                continue
            transition = 'CLEARED'
        if sends >= MAX_SENDS:
            break
        message_id = send(transition, record, now)
        sends += 1
        if present:
            record['last_sent'] = now
            if message_id:
                record['message_id'] = message_id
        else:
            del incidents[key]
        persist(state)

    local = datetime.fromtimestamp(now, EASTERN)
    today = local.date().isoformat()
    if sends < MAX_SENDS and local.hour >= 9 and state.get('digest_day') != today:
        if daily:
            send('DIGEST', daily_summary(daily.values()), now)
            sends += 1
        state['digest_day'] = today
        daily.clear()
    persist(state)
    return sends


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def validate_webhook(url):
    parsed = urlsplit(url)
    if (parsed.scheme != 'https' or parsed.hostname not in ('discord.com', 'discordapp.com')
            or not parsed.path.startswith('/api/webhooks/') or parsed.username or parsed.password
            or parsed.port not in (None, 443) or parsed.fragment):
        raise ValueError('Expected an HTTPS Discord webhook URL')


def format_message(transition, record, now):
    """Build a bounded Discord embed using the pool relay's status colors."""
    titles = {
        'quality': 'Hashrate samples missing',
        'infrastructure': 'Telemetry infrastructure check failed',
        'ingestion': 'Telemetry reports overdue',
        'diagnostics': 'Miner reliability needs attention',
        'performance': 'Possible hashrate regression',
        'monitor': 'Telemetry check unavailable',
        'setup': 'Telemetry alerts enabled',
    }
    category = record['category']
    severity = record.get('severity', 'critical' if category == 'infrastructure' else 'warning')
    if category == 'setup':
        severity = 'info'
    colors = {'critical': 0xE74C3C, 'warning': 0xF39C12, 'info': 0x3498DB}
    cleared = transition == 'CLEARED'
    status = {'FIRING': 'Active', 'REMINDER': 'Reminder', 'CLEARED': 'Cleared',
              'DIGEST': 'Summary', 'SETUP TEST': 'Delivery test'}.get(transition, label(transition))
    fields = [
        {'name': 'Status', 'value': status, 'inline': True},
        {'name': 'Severity', 'value': severity.title(), 'inline': True},
    ]
    if 'version' in record:
        fields.append({'name': 'Version', 'value': label(record['version']) or 'Unknown', 'inline': True})
    if 'affected' in record:
        fields.append({'name': 'Previously affected installations' if cleared else 'Affected installations',
                       'value': label(record['affected']) or 'Unknown', 'inline': True})
    if cleared:
        fields.append({'name': 'What cleared means', 'value':
                       'Threshold cleared or observations aged out; this does not prove every miner recovered.'})
    elif record.get('action'):
        fields.append({'name': 'Next step', 'value': str(record['action'])[:1024]})
    stamp = datetime.fromtimestamp(now, ZoneInfo('America/New_York')).strftime('%Y-%m-%d %H:%M %Z')
    embed = {
        'author': {'name': 'Seine telemetry'},
        'title': f'[{status}] {label(record.get("title") or titles.get(category, label(category)))}'[:256],
        'description': (('Last observed: ' if cleared else '') + str(record['summary']))[:3000],
        'color': 0x2ECC71 if cleared else colors.get(severity, 0x3498DB),
        'fields': fields,
        'footer': {'text': f'{stamp} · Incident {str(record["key"])[:100]}'},
    }
    return {'allowed_mentions': {'parse': []}, 'embeds': [embed]}


def deliver(url, transition, record, now):
    validate_webhook(url)
    parsed = urlsplit(url)
    query = [(key, value) for key, value in parse_qsl(parsed.query) if key != 'wait']
    previous = record.get('message_id') if transition == 'CLEARED' else None
    if previous:
        if not previous.isdecimal():
            raise ValueError('Invalid Discord message ID')
        parsed = parsed._replace(path=parsed.path.rstrip('/') + '/messages/' + previous)
    else:
        query.append(('wait', 'true'))
    url = urlunsplit(parsed._replace(query=urlencode(query)))
    body = json.dumps(format_message(transition, record, now)).encode()
    request = urllib.request.Request(url, body, {'Content-Type': 'application/json', 'User-Agent': 'seine-telemetry-alerts/1'},
                                     method='PATCH' if previous else 'POST')
    try:
        with urllib.request.build_opener(NoRedirect).open(request, timeout=10) as response:
            if response.status != 200:
                raise RuntimeError('Notification delivery failed')
            result = json.loads(response.read(65536))
            if not result.get('id'):
                raise RuntimeError('Notification confirmation missing')
    except urllib.error.HTTPError as error:
        if previous and error.code == 404:
            # A deleted message has no active notification left to clear.
            print(f"Original notification unavailable for {record['key']}.")
            return None
        raise
    print(f"Delivered {transition} {record['key']}.")
    return result['id']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true', help='Read checks and print candidates; no state writes or messages')
    parser.add_argument('--state-dir', type=Path, default=Path('/var/lib/seine-telemetry-alerts'))
    args = parser.parse_args()
    os.umask(0o077)
    if args.dry_run:
        active, known = evaluate(collect())
        print(json.dumps({'active': active, 'observed_categories': sorted(known)}, indent=2))
        return 0
    url = os.environ.get('DISCORD_WEBHOOK_URL', '').strip()
    validate_webhook(url)
    args.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (args.state_dir / 'lock').open('w') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print('Another alert check is running; skipping.')
            return 0
        path = args.state_dir / 'state.json'
        state = json.loads(path.read_text()) if path.exists() else {'incidents': {}}
        active, known = evaluate(collect())
        sends = advance(state, active, known, time.time(),
                        lambda *values: deliver(url, *values), lambda value: save(path, value))
        print(f'Telemetry alerts: {len(active)} active thresholds, {sends} delivered, {len(known)} observed categories.')
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception as error:
        # urllib exceptions may contain the webhook token; never log their text.
        print(f'Telemetry alert check failed ({type(error).__name__}); delivery remains pending. Check configuration and service connectivity.', file=sys.stderr)
        sys.exit(1)
