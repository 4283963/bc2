import os
import time
import json
import uuid
import signal
import logging
from queue import Queue, Empty
from threading import Thread, Lock, Event
from collections import deque, defaultdict

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from flask import Flask, request, jsonify
from gevent.pywsgi import WSGIServer

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = Flask(__name__)

SCHEDULER_URL = os.environ.get('SCHEDULER_URL', 'http://localhost:8080')
NODE_ID = os.environ.get('NODE_ID', f'phone-{uuid.uuid4().hex[:8]}')
GATEWAY_PORT = int(os.environ.get('GATEWAY_PORT', 5000))
GATEWAY_HOST = os.environ.get('GATEWAY_HOST', '0.0.0.0')
MAX_WORKERS = int(os.environ.get('MAX_WORKERS', 10))
MAX_QUEUE_SIZE = int(os.environ.get('MAX_QUEUE_SIZE', 100))
REQUEST_TIMEOUT = int(os.environ.get('REQUEST_TIMEOUT', 60))

HIGH_TEMP_THRESHOLD = float(os.environ.get('HIGH_TEMP_THRESHOLD', 45))
CRITICAL_TEMP_THRESHOLD = float(os.environ.get('CRITICAL_TEMP_THRESHOLD', 48))
SAFE_TEMP_THRESHOLD = float(os.environ.get('SAFE_TEMP_THRESHOLD', 38))
OVERCHARGE_LEVEL_THRESHOLD = int(os.environ.get('OVERCHARGE_LEVEL_THRESHOLD', 100))

MAX_BATTERY_HISTORY = 60
BATTERY_MONITOR_INTERVAL = 15

node_clients = {}
node_lock = Lock()
stop_event = Event()

battery_history = defaultdict(lambda: deque(maxlen=MAX_BATTERY_HISTORY))
cooling_clients = set()
cooling_lock = Lock()

request_queue = Queue(maxsize=MAX_QUEUE_SIZE)
active_requests = 0
requests_lock = Lock()


def create_session():
    session = requests.Session()
    retry_strategy = Retry(
        total=2,
        backoff_factor=0.5,
        status_forcelist=[500, 502, 503, 504],
        allowed_methods=["POST", "GET"]
    )
    adapter = HTTPAdapter(
        max_retries=retry_strategy,
        pool_connections=50,
        pool_maxsize=100
    )
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


http_session = create_session()


def handle_shutdown(signum, frame):
    logger.info(f"Received signal {signum}, shutting down gracefully...")
    stop_event.set()


signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)


def register_with_scheduler():
    try:
        resp = http_session.post(
            f'{SCHEDULER_URL}/register',
            json={
                'node_id': NODE_ID,
                'gateway_url': f'http://{GATEWAY_HOST}:{GATEWAY_PORT}'
            },
            timeout=10
        )
        logger.info(f'Registered with scheduler: {resp.json()}')
        return True
    except Exception as e:
        logger.error(f'Failed to register: {e}')
        return False


def notify_scheduler_node_status(client_id, status, reason=''):
    try:
        http_session.post(
            f'{SCHEDULER_URL}/node_status',
            json={
                'node_id': NODE_ID,
                'client_id': client_id,
                'status': status,
                'reason': reason
            },
            timeout=5
        )
    except Exception as e:
        logger.debug(f'Failed to notify scheduler: {e}')


def send_cooldown_command(client_id, duration=120, reason='overheat'):
    with node_lock:
        client_info = node_clients.get(client_id)
        if not client_info:
            return False

    try:
        resp = http_session.post(
            f"{client_info['url']}/cooldown",
            json={'duration': duration, 'reason': reason},
            timeout=10
        )
        if resp.status_code == 200:
            with cooling_lock:
                cooling_clients.add(client_id)
            logger.warning(f"⚠️  Sent cooldown command to {client_id}: {duration}s, reason: {reason}")
            notify_scheduler_node_status(client_id, 'cooling', reason)
            return True
    except Exception as e:
        logger.error(f"Failed to send cooldown to {client_id}: {e}")

    return False


def analyze_battery_data(client_id):
    history = battery_history[client_id]
    if len(history) < 3:
        return {'trend': 'unknown', 'avg_temp': 0, 'rising_rate': 0}

    temps = [h['temperature'] for h in history if h.get('temperature')]
    if len(temps) < 3:
        return {'trend': 'unknown', 'avg_temp': 0, 'rising_rate': 0}

    avg_temp = sum(temps) / len(temps)

    recent = temps[-5:] if len(temps) >= 5 else temps
    older = temps[:5] if len(temps) >= 5 else temps

    if len(recent) >= 2 and len(older) >= 2:
        recent_avg = sum(recent) / len(recent)
        older_avg = sum(older) / len(older)
        rising_rate = recent_avg - older_avg
    else:
        rising_rate = 0

    if rising_rate > 2:
        trend = 'rapidly_rising'
    elif rising_rate > 0.5:
        trend = 'rising'
    elif rising_rate < -0.5:
        trend = 'falling'
    else:
        trend = 'stable'

    return {
        'trend': trend,
        'avg_temp': avg_temp,
        'rising_rate': rising_rate,
        'current': temps[-1] if temps else 0
    }


def check_battery_protection(client_id, battery_data):
    if not battery_data:
        return {'should_block': False, 'reason': None, 'cooldown': None}

    temp = battery_data.get('temperature', 0)
    level = battery_data.get('level', 0)
    is_charging = battery_data.get('isCharging', False)
    current = battery_data.get('current', 0)

    if temp >= CRITICAL_TEMP_THRESHOLD:
        return {
            'should_block': True,
            'reason': f'critical temperature {temp:.1f}°C',
            'cooldown': 180,
            'severity': 'critical'
        }

    if temp >= HIGH_TEMP_THRESHOLD:
        analysis = analyze_battery_data(client_id)
        if analysis['trend'] in ['rising', 'rapidly_rising']:
            return {
                'should_block': True,
                'reason': f'high temperature {temp:.1f}°C and rising ({analysis["rising_rate"]:.2f}°C/interval)',
                'cooldown': 120,
                'severity': 'high'
            }
        else:
            return {
                'should_block': False,
                'reason': f'high temperature {temp:.1f}°C but stable',
                'severity': 'warning'
            }

    if level >= OVERCHARGE_LEVEL_THRESHOLD and is_charging and current > 0:
        return {
            'should_block': True,
            'reason': f'battery overcharged at {level}% with {current}mA inflow',
            'cooldown': 60,
            'severity': 'medium'
        }

    if temp >= HIGH_TEMP_THRESHOLD - 3:
        return {
            'should_block': False,
            'reason': f'temperature warning {temp:.1f}°C',
            'severity': 'low'
        }

    return {'should_block': False, 'reason': None, 'severity': 'normal'}


def process_battery_report(client_id, battery_data):
    if not battery_data:
        return

    battery_data['time'] = time.time()
    battery_history[client_id].append(battery_data)

    protection = check_battery_protection(client_id, battery_data)

    if protection['should_block']:
        with cooling_lock:
            if client_id not in cooling_clients:
                logger.warning(
                    f"🔥 Battery protection triggered for {client_id}: "
                    f"{protection['reason']}, "
                    f"temp={battery_data.get('temperature'):.1f}°C, "
                    f"level={battery_data.get('level')}%"
                )
                send_cooldown_command(
                    client_id,
                    duration=protection.get('cooldown', 120),
                    reason=protection['reason']
                )

    with node_lock:
        if client_id in node_clients:
            node_clients[client_id]['battery'] = battery_data
            node_clients[client_id]['battery_protection'] = protection
            node_clients[client_id]['last_seen'] = time.time()


def check_cooldown_complete():
    with cooling_lock:
        clients_to_check = list(cooling_clients)

    for client_id in clients_to_check:
        with node_lock:
            client_info = node_clients.get(client_id)

        if not client_info:
            with cooling_lock:
                cooling_clients.discard(client_id)
            continue

        try:
            resp = http_session.get(
                f"{client_info['url']}/health",
                timeout=5
            )
            data = resp.json()

            if data.get('status') != 'cooling':
                with cooling_lock:
                    cooling_clients.discard(client_id)
                logger.info(f"✅ Client {client_id} has completed cooldown")
                notify_scheduler_node_status(client_id, 'available', 'cooldown complete')
            else:
                battery = data.get('battery', {})
                temp = battery.get('temperature', 0)
                logger.debug(f"Client {client_id} still cooling: {temp:.1f}°C")

        except Exception as e:
            logger.debug(f"Failed to check cooldown status for {client_id}: {e}")


def heartbeat_loop():
    consecutive_failures = 0
    while not stop_event.is_set():
        try:
            http_session.get(
                f'{SCHEDULER_URL}/heartbeat',
                params={'node_id': NODE_ID},
                timeout=5
            )
            consecutive_failures = 0
        except Exception as e:
            consecutive_failures += 1
            logger.warning(f'Heartbeat failed ({consecutive_failures}): {e}')
            if consecutive_failures >= 5:
                logger.warning('Too many failures, re-registering...')
                register_with_scheduler()
                consecutive_failures = 0
        stop_event.wait(15)


def battery_monitor_loop():
    while not stop_event.is_set():
        try:
            check_cooldown_complete()
        except Exception as e:
            logger.error(f"Battery monitor error: {e}")
        stop_event.wait(BATTERY_MONITOR_INTERVAL)


def get_available_client():
    with node_lock:
        with cooling_lock:
            now = time.time()
            available = []
            for client_id, client_info in node_clients.items():
                if (client_id not in cooling_clients and
                    not client_info.get('busy', False) and
                    now - client_info['last_seen'] < 60):

                    protection = client_info.get('battery_protection', {})
                    if protection.get('should_block'):
                        continue

                    available.append((client_id, client_info))

        if available:
            import random
            client_id, client_info = random.choice(available)
            client_info['busy'] = True
            return client_id, client_info
        return None, None


def worker_thread(worker_id):
    logger.info(f"Worker {worker_id} started")
    while not stop_event.is_set():
        try:
            task = request_queue.get(timeout=1)
            if task is None:
                break

            data, response_callback = task
            client_id, client_info = get_available_client()

            if not client_id:
                with cooling_lock:
                    cooling_count = len(cooling_clients)

                error_msg = 'no available phone client'
                if cooling_count > 0:
                    error_msg += f' ({cooling_count} in cooldown)'

                response_callback({
                    'id': data.get('id'),
                    'error': error_msg,
                    'cooling_count': cooling_count
                }, 503)
                request_queue.task_done()
                continue

            try:
                result = execute_on_client(client_info['url'], data)
                result['node_id'] = NODE_ID
                response_callback(result, 200)
            except Exception as e:
                logger.error(f'Worker {worker_id} error: {e}')
                response_callback({
                    'id': data.get('id'),
                    'error': str(e)
                }, 500)
            finally:
                with node_lock:
                    if client_id in node_clients:
                        node_clients[client_id]['busy'] = False
                request_queue.task_done()

        except Empty:
            continue
        except Exception as e:
            logger.error(f"Worker {worker_id} unexpected error: {e}")

    logger.info(f"Worker {worker_id} stopped")


def execute_on_client(client_url, data):
    start_time = time.time()
    try:
        resp = http_session.post(
            f'{client_url}/execute',
            json=data,
            timeout=REQUEST_TIMEOUT
        )
        elapsed = time.time() - start_time
        logger.debug(f"Request to {client_url} took {elapsed:.2f}s")

        if resp.status_code != 200:
            raise Exception(f"Client returned {resp.status_code}")

        result = resp.json()

        if 'battery' in result:
            battery_before = result['battery'].get('before', {})
            if battery_before:
                process_battery_report(
                    data.get('client_id') or 'unknown',
                    battery_before
                )

        return result
    except requests.Timeout:
        raise Exception(f"Request timeout after {REQUEST_TIMEOUT}s")
    except requests.ConnectionError:
        raise Exception("Connection error - client may be offline")


@app.route('/register_client', methods=['POST'])
def register_client():
    data = request.json
    client_id = data.get('client_id')
    client_url = data.get('client_url')
    battery_data = data.get('battery', {})

    if not client_id or not client_url:
        return jsonify({'error': 'client_id and client_url required'}), 400

    with node_lock:
        node_clients[client_id] = {
            'url': client_url,
            'last_seen': time.time(),
            'busy': False,
            'registered_at': time.time(),
            'battery': battery_data
        }

    if battery_data:
        process_battery_report(client_id, battery_data)

    logger.info(f'Client registered: {client_id} -> {client_url}')
    logger.info(f'  Battery: {battery_data.get("temperature", 0):.1f}°C, '
                f'{battery_data.get("level", 0)}%, '
                f'{"charging" if battery_data.get("isCharging") else "discharging"}')

    return jsonify({
        'status': 'ok',
        'client_count': len(node_clients),
        'protection': {
            'high_temp_threshold': HIGH_TEMP_THRESHOLD,
            'critical_temp_threshold': CRITICAL_TEMP_THRESHOLD,
            'safe_temp_threshold': SAFE_TEMP_THRESHOLD
        }
    })


@app.route('/battery_report', methods=['POST'])
def battery_report():
    data = request.json
    client_id = data.get('client_id')
    battery_data = data.get('battery', {})

    if not client_id:
        return jsonify({'error': 'client_id required'}), 400

    process_battery_report(client_id, battery_data)
    return jsonify({'status': 'ok'})


@app.route('/proxy', methods=['POST'])
def proxy_request():
    data = request.json

    if request_queue.full():
        return jsonify({
            'id': data.get('id'),
            'error': 'queue full, please retry later'
        }), 503

    response_result = {}
    response_event = Event()

    def response_callback(result, status_code):
        response_result['data'] = result
        response_result['status'] = status_code
        response_event.set()

    try:
        request_queue.put_nowait((data, response_callback))
    except:
        return jsonify({
            'id': data.get('id'),
            'error': 'queue full'
        }), 503

    if not response_event.wait(timeout=REQUEST_TIMEOUT + 10):
        return jsonify({
            'id': data.get('id'),
            'error': 'gateway timeout'
        }), 504

    return jsonify(response_result['data']), response_result['status']


@app.route('/clients', methods=['GET'])
def list_clients():
    with node_lock:
        with cooling_lock:
            clients = {}
            for cid, cinfo in node_clients.items():
                battery = cinfo.get('battery', {})
                protection = cinfo.get('battery_protection', {})
                clients[cid] = {
                    'url': cinfo['url'],
                    'busy': cinfo.get('busy', False),
                    'last_seen': cinfo['last_seen'],
                    'uptime': time.time() - cinfo.get('registered_at', time.time()),
                    'cooling': cid in cooling_clients,
                    'battery': {
                        'temperature': battery.get('temperature', 0),
                        'level': battery.get('level', 0),
                        'charging': battery.get('isCharging', False)
                    },
                    'protection': protection
                }
    return jsonify({
        'clients': clients,
        'client_count': len(clients),
        'cooling_count': len(cooling_clients),
        'queue_size': request_queue.qsize(),
        'max_queue': MAX_QUEUE_SIZE
    })


@app.route('/battery_summary', methods=['GET'])
def battery_summary():
    with node_lock:
        with cooling_lock:
            summary = []
            for cid, cinfo in node_clients.items():
                battery = cinfo.get('battery', {})
                protection = cinfo.get('battery_protection', {})
                analysis = analyze_battery_data(cid)
                summary.append({
                    'client_id': cid,
                    'temperature': battery.get('temperature', 0),
                    'level': battery.get('level', 0),
                    'charging': battery.get('isCharging', False),
                    'current': battery.get('current', 0),
                    'cooling': cid in cooling_clients,
                    'trend': analysis['trend'],
                    'avg_temp': analysis['avg_temp'],
                    'severity': protection.get('severity', 'normal'),
                    'should_block': protection.get('should_block', False)
                })

    temps = [s['temperature'] for s in summary if s['temperature'] > 0]
    avg_temp = sum(temps) / len(temps) if temps else 0
    max_temp = max(temps) if temps else 0
    overheated = sum(1 for s in summary if s['temperature'] >= HIGH_TEMP_THRESHOLD)
    critical = sum(1 for s in summary if s['temperature'] >= CRITICAL_TEMP_THRESHOLD)

    return jsonify({
        'node_id': NODE_ID,
        'total_clients': len(summary),
        'cooling_count': len(cooling_clients),
        'avg_temperature': round(avg_temp, 1),
        'max_temperature': round(max_temp, 1),
        'overheated_count': overheated,
        'critical_count': critical,
        'thresholds': {
            'high': HIGH_TEMP_THRESHOLD,
            'critical': CRITICAL_TEMP_THRESHOLD,
            'safe': SAFE_TEMP_THRESHOLD
        },
        'clients': summary
    })


@app.route('/health', methods=['GET'])
def health():
    with cooling_lock:
        cooling_count = len(cooling_clients)

    return jsonify({
        'status': 'ok',
        'node_id': NODE_ID,
        'client_count': len(node_clients),
        'cooling_count': cooling_count,
        'queue_size': request_queue.qsize()
    })


@app.route('/stats', methods=['GET'])
def stats():
    with node_lock:
        busy_count = sum(1 for c in node_clients.values() if c.get('busy'))
        idle_count = len(node_clients) - busy_count

    with cooling_lock:
        cooling_count = len(cooling_clients)

    temps = []
    with node_lock:
        for cinfo in node_clients.values():
            battery = cinfo.get('battery', {})
            if battery.get('temperature', 0) > 0:
                temps.append(battery['temperature'])

    avg_temp = sum(temps) / len(temps) if temps else 0
    max_temp = max(temps) if temps else 0

    return jsonify({
        'node_id': NODE_ID,
        'total_clients': len(node_clients),
        'busy_clients': busy_count,
        'idle_clients': idle_count,
        'cooling_clients': cooling_count,
        'queue_size': request_queue.qsize(),
        'max_queue': MAX_QUEUE_SIZE,
        'workers': MAX_WORKERS,
        'battery_stats': {
            'avg_temp': round(avg_temp, 1),
            'max_temp': round(max_temp, 1),
            'monitored': len(temps)
        }
    })


@app.route('/force_cooldown', methods=['POST'])
def force_cooldown():
    data = request.json
    client_id = data.get('client_id')
    duration = data.get('duration', 120)
    reason = data.get('reason', 'manual')

    if not client_id:
        return jsonify({'error': 'client_id required'}), 400

    if client_id == 'all':
        with node_lock:
            clients = list(node_clients.keys())
        for cid in clients:
            send_cooldown_command(cid, duration, reason)
        return jsonify({'status': 'ok', 'clients': clients})

    success = send_cooldown_command(client_id, duration, reason)
    if success:
        return jsonify({'status': 'ok', 'client_id': client_id})
    else:
        return jsonify({'error': 'client not found or command failed'}), 404


def cleanup_stale_clients():
    while not stop_event.is_set():
        try:
            now = time.time()
            removed = 0
            with node_lock:
                stale_clients = [
                    cid for cid, cinfo in node_clients.items()
                    if now - cinfo['last_seen'] > 300
                ]
                for cid in stale_clients:
                    del node_clients[cid]
                    with cooling_lock:
                        cooling_clients.discard(cid)
                    removed += 1
            if removed > 0:
                logger.info(f"Removed {removed} stale clients")
        except Exception as e:
            logger.error(f"Cleanup error: {e}")
        stop_event.wait(60)


def main():
    logger.info(f'Python Gateway starting with battery protection...')
    logger.info(f'Node ID: {NODE_ID}')
    logger.info(f'Port: {GATEWAY_PORT}')
    logger.info(f'Max workers: {MAX_WORKERS}')
    logger.info(f'Max queue size: {MAX_QUEUE_SIZE}')
    logger.info('')
    logger.info(f'🔋 Battery Protection Settings:')
    logger.info(f'   High temp threshold: {HIGH_TEMP_THRESHOLD}°C')
    logger.info(f'   Critical temp threshold: {CRITICAL_TEMP_THRESHOLD}°C')
    logger.info(f'   Safe temp threshold: {SAFE_TEMP_THRESHOLD}°C')
    logger.info(f'   Overcharge threshold: {OVERCHARGE_LEVEL_THRESHOLD}%')
    logger.info('')

    register_with_scheduler()

    workers = []
    for i in range(MAX_WORKERS):
        t = Thread(target=worker_thread, args=(i,), daemon=True)
        t.start()
        workers.append(t)

    heartbeat_thread = Thread(target=heartbeat_loop, daemon=True)
    heartbeat_thread.start()

    battery_thread = Thread(target=battery_monitor_loop, daemon=True)
    battery_thread.start()

    cleanup_thread = Thread(target=cleanup_stale_clients, daemon=True)
    cleanup_thread.start()

    logger.info(f'Starting WSGI server on {GATEWAY_HOST}:{GATEWAY_PORT}')

    server = WSGIServer((GATEWAY_HOST, GATEWAY_PORT), app, log=None)

    def stop_server():
        stop_event.wait()
        logger.info("Stopping server...")
        server.stop()

    stop_thread = Thread(target=stop_server, daemon=True)
    stop_thread.start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received")
    finally:
        stop_event.set()
        logger.info("Gateway stopped")


if __name__ == '__main__':
    main()
