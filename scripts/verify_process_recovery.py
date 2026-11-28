#!/usr/bin/env python3
"""通过真实 HTTP 和独立 JAR 进程验证强杀、正常停机及恢复；仅使用 Python 标准库。"""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / 'target' / 'async-task-queue-1.0.0.jar'
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def main():
    if not JAR.is_file():
        raise SystemExit('Build first: ./mvnw package')
    with tempfile.TemporaryDirectory(prefix='queue-process-test-') as temp:
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        base = f'http://127.0.0.1:{port}/api/tasks'
        process = None
        logfile = open(Path(temp) / 'application.log', 'w')

        def call(path='', payload=None):
            data = None if payload is None else json.dumps(payload).encode()
            req = urllib.request.Request(base + path, data=data, headers={'Content-Type': 'application/json'})
            with HTTP.open(req, timeout=3) as response:
                return json.load(response)

        def wait(predicate, timeout=15):
            deadline = time.monotonic() + timeout
            last = None
            while time.monotonic() < deadline:
                try:
                    value = predicate()
                    if value:
                        return value
                except (OSError, urllib.error.URLError) as error:
                    last = error
                time.sleep(0.03)
            raise AssertionError(f'Condition timed out: {last}')

        def start():
            nonlocal process
            process = subprocess.Popen([
                os.environ.get('JAVA', 'java'), '-jar', str(JAR),
                '--server.address=127.0.0.1', f'--server.port={port}',
                f'--spring.datasource.url=jdbc:h2:file:{temp}/tasks;WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE',
                '--queue.workers=1', '--queue.capacity=2', '--queue.max-outstanding=20',
                '--queue.poll-ms=20', '--queue.retry-base-ms=3000', '--queue.retry-max-ms=3000',
                '--queue.shutdown-ms=100',
            ], cwd=ROOT, stdout=logfile, stderr=subprocess.STDOUT)
            wait(lambda: process.poll() is None and call('/metrics')['accepting'])

        def submit(key, work=0, failures=0, mode='NONE'):
            return call(payload={'businessKey': key, 'deviceId': 'ICM-DEMO',
                'anomalyType': 'UPLOAD_INTERRUPTED', 'priority': 5, 'workMs': work,
                'failFirstAttempts': failures, 'failureMode': mode})['taskId']

        def status(task_id):
            return call('/' + task_id)['task']

        try:
            start()
            retry = submit('process-retry', failures=1, mode='TRANSIENT_SYSTEM')
            wait(lambda: status(retry)['status'] == 'RETRY_WAIT')
            running = submit('process-running', work=1200)
            wait(lambda: status(running)['status'] == 'RUNNING')
            queued = submit('process-queued', work=10)
            assert status(queued)['status'] == 'QUEUED'
            process.kill()  # 强杀：没有机会执行停机钩子，直接验证持久化后的恢复能力。
            process.wait(timeout=5)
            start()
            for task_id in (retry, running, queued):
                wait(lambda: status(task_id)['status'] == 'SUCCEEDED')
                assert call('/' + task_id + '/result')['content']
            assert status(running)['attempts'] == 2
            assert status(running)['recoveryCount'] == 1
            assert status(queued)['attempts'] == 1
            assert status(retry)['attempts'] == 2
            assert submit('process-queued', work=10) == queued
            print('PASS: SIGKILL preserves QUEUED, RUNNING, RETRY_WAIT, results and idempotency')

            interrupted = submit('process-shutdown', work=1200)
            wait(lambda: status(interrupted)['status'] == 'RUNNING')
            began = time.monotonic()
            # 正常终止：验证停机回写，并确认恢复执行没有额外消耗尝试预算。
            process.send_signal(signal.SIGTERM)
            process.wait(timeout=8)
            assert time.monotonic() - began < 8
            start()
            wait(lambda: status(interrupted)['status'] == 'SUCCEEDED')
            assert status(interrupted)['recoveryCount'] == 1
            assert status(interrupted)['attempts'] == 1
            metrics = call('/metrics')
            assert metrics['outstanding'] == 0
            assert metrics['successCount'] == 4
            print('PASS: bounded SIGTERM shutdown, restart and durable metrics')
        except BaseException:
            logfile.flush()
            print((Path(temp) / 'application.log').read_text()[-16000:])
            raise
        finally:
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            logfile.close()


if __name__ == '__main__':
    main()
