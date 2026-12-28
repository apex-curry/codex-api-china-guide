"""Bounded Anthropic Messages smoke test. Never prints credentials."""
import argparse
import datetime as dt
import json
import math
import os
from pathlib import Path
import platform
import time
import urllib.error
import urllib.request


def load_config(path):
    cfg = {}
    for line in Path(path).read_text(encoding='utf-8-sig').splitlines():
        if '=' in line and not line.lstrip().startswith('#'):
            k, v = line.split('=', 1)
            cfg[k.strip()] = v.strip().strip('\"').strip("'")
    return cfg


def run(config):
    cfg = load_config(config)
    secret = cfg['TEST_API_KEY']
    model = cfg['TEST_MODEL']
    base = cfg['TEST_BASE_URL'].rstrip('/')
    api = base if base.endswith('/v1') else base + '/v1'
    output = Path('results') / (dt.datetime.now().strftime('%Y%m%d-%H%M%S') + '-claude')
    output.mkdir(parents=True, exist_ok=False)
    records = []

    def sanitize(value):
        if isinstance(value, str):
            return value.replace(secret, '[REDACTED]')
        if isinstance(value, list):
            return [sanitize(x) for x in value]
        if isinstance(value, dict):
            return {k: sanitize(v) for k, v in value.items()}
        return value

    def save():
        (output / 'requests.json').write_text(json.dumps(sanitize(records), ensure_ascii=False, indent=2), encoding='utf-8')

    def request(label, body):
        streaming = body.get('stream', False)
        record = {'test': label, 'started_at': dt.datetime.now(dt.timezone.utc).isoformat(), 'endpoint': '/messages', 'request': body, 'status': None, 'complete': False, 'first_text_s': None, 'text': '', 'usage': {}, 'events': []}
        started = time.perf_counter()
        data = None
        req = urllib.request.Request(api + '/messages', data=json.dumps(body).encode(), headers={'x-api-key': secret, 'anthropic-version': '2023-06-01', 'Content-Type': 'application/json', 'Accept': 'text/event-stream' if streaming else 'application/json', 'User-Agent': 'menghuan-api-test/1.0'})
        try:
            with urllib.request.urlopen(req, timeout=45) as response:
                record['status'] = response.status
                if streaming:
                    started_message = False
                    stopped_message = False
                    stop_reason = None
                    pending = []

                    def consume(lines):
                        nonlocal started_message, stopped_message, stop_reason
                        if not lines:
                            return
                        event = json.loads('\n'.join(lines))
                        elapsed = round(time.perf_counter() - started, 6)
                        record['events'].append({'elapsed_s': elapsed, 'data': event})
                        kind = event.get('type')
                        if kind == 'error':
                            raise ValueError('API stream error')
                        if kind == 'message_start':
                            started_message = True
                            record['response_model'] = event.get('message', {}).get('model')
                            record['usage'].update(event.get('message', {}).get('usage', {}))
                        if kind == 'content_block_delta':
                            delta = event.get('delta', {})
                            text = delta.get('text') if delta.get('type') == 'text_delta' else None
                            if text:
                                if record['first_text_s'] is None:
                                    record['first_text_s'] = elapsed
                                record['text'] += text
                        if kind == 'message_delta':
                            stop_reason = event.get('delta', {}).get('stop_reason', stop_reason)
                            record['usage'].update(event.get('usage', {}))
                        if kind == 'message_stop':
                            stopped_message = True

                    for raw in response:
                        if time.perf_counter() - started > 90:
                            raise TimeoutError('Stream exceeded 90 seconds')
                        line = raw.decode('utf-8').rstrip('\r\n')
                        if not line:
                            consume(pending)
                            pending = []
                            if stopped_message:
                                break
                        elif line.startswith('data:'):
                            pending.append(line[5:].lstrip(' '))
                    if pending:
                        consume(pending)
                    record['stop_reason'] = stop_reason
                    record['complete'] = started_message and stopped_message and stop_reason is not None
                else:
                    data = json.load(response)
                    record['response'] = data
                    record['response_model'] = data.get('model')
                    record['usage'] = data.get('usage', {})
                    record['complete'] = data.get('type') == 'message' and bool(data.get('stop_reason'))
                    record['text'] = ''.join(x.get('text', '') for x in data.get('content', []) if x.get('type') == 'text')
        except urllib.error.HTTPError as exc:
            record['status'] = exc.code
            record['error'] = exc.read(8192).decode('utf-8', errors='replace')
        except Exception as exc:
            record['error'] = type(exc).__name__ + ': ' + str(exc)
        record['elapsed_s'] = round(time.perf_counter() - started, 6)
        records.append(record)
        save()
        print(json.dumps(sanitize({k: record.get(k) for k in ('test', 'status', 'complete', 'elapsed_s', 'first_text_s', 'error')}), ensure_ascii=False), flush=True)
        return record, data

    for i in range(5):
        rec, _ = request('messages_stream_' + str(i + 1), {'model': model, 'max_tokens': 128, 'stream': True, 'messages': [{'role': 'user', 'content': 'Compute 17 * 19. Reply with the integer only.'}]})
        rec['content_check_passed'] = rec['text'].strip() == '323'
        save()
        if i == 0 and not rec['complete']:
            break

    messages = [{'role': 'user', 'content': 'Use the add tool to add 17 and 19. After receiving its result, reply with the integer only.'}]
    tool = {'name': 'add', 'description': 'Add two integers.', 'input_schema': {'type': 'object', 'properties': {'a': {'type': 'integer'}, 'b': {'type': 'integer'}}, 'required': ['a', 'b'], 'additionalProperties': False}}
    rec, data = request('messages_tool_request', {'model': model, 'max_tokens': 128, 'messages': messages, 'tools': [tool], 'tool_choice': {'type': 'tool', 'name': 'add'}})
    tool_ok = False
    if data:
        try:
            blocks = data['content']
            calls = [x for x in blocks if x.get('type') == 'tool_use']
            assert len(calls) == 1
            call = calls[0]
            assert call['name'] == 'add' and call['input'] == {'a': 17, 'b': 19}
            assert data.get('stop_reason') == 'tool_use'
            rec['tool_arguments_valid'] = True
            messages += [{'role': 'assistant', 'content': blocks}, {'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': call['id'], 'content': json.dumps({'result': call['input']['a'] + call['input']['b']})}]}]
            follow, _ = request('messages_tool_followup', {'model': model, 'max_tokens': 128, 'messages': messages, 'tools': [tool]})
            tool_ok = follow['complete'] and follow['text'].strip() == '36'
            follow['content_check_passed'] = tool_ok
        except (AssertionError, KeyError, TypeError, ValueError) as exc:
            rec['tool_validation_error'] = type(exc).__name__
    save()
    streams = [r for r in records if r['test'].startswith('messages_stream')]
    latencies = sorted(r['first_text_s'] for r in streams if r['complete'] and r['first_text_s'] is not None)

    def percentile(q):
        if not latencies:
            return None
        pos = (len(latencies) - 1) * q
        lo, hi = math.floor(pos), math.ceil(pos)
        return round(latencies[lo] + (latencies[hi] - latencies[lo]) * (pos - lo), 4)

    summary = {'configured_model': model, 'requested_model': model, 'base_url': base, 'protocol': 'Anthropic Messages', 'started_at': records[0]['started_at'], 'ended_at': dt.datetime.now(dt.timezone.utc).isoformat(), 'platform': platform.platform(), 'python': platform.python_version(), 'proxy_environment_present': any(os.environ.get(k) for k in ('HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY')), 'network_region': 'unverified', 'concurrency': 1, 'automatic_retries': 0, 'max_output_tokens_per_request': 128, 'generation_requests': len(records), 'http_2xx': sum(r['status'] is not None and 200 <= r['status'] < 300 for r in records), 'http_429': sum(r['status'] == 429 for r in records), 'http_5xx': sum(r['status'] is not None and r['status'] >= 500 for r in records), 'stream_requests': len(streams), 'stream_complete': sum(r['complete'] for r in streams), 'stream_content_pass': sum(r.get('content_check_passed', False) for r in streams), 'first_text_p50_s': percentile(.5), 'first_text_p95_s': percentile(.95), 'percentile_method': 'linear interpolation, complete streams only', 'tool_roundtrip_pass': tool_ok, 'tool_scenarios': 1, 'actual_cost': 'not verified', 'client_tasks': 'not tested', 'model_identity': 'not verified'}
    (output / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps({'summary': summary, 'results_directory': str(output)}, ensure_ascii=False), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--config', required=True)
    run(parser.parse_args().config)
