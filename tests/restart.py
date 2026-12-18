"""python3 tests/restart.py target/release/nzbfast — no NNTP service needed."""
import concurrent.futures
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request


def api(mode):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}/api?apikey=test&output=json&mode={mode}', timeout=5) as response:
        return json.load(response)


def start():
    global proc
    proc = subprocess.Popen([binary, 'serve', '--config', 'test.toml'], cwd=root)
    deadline = time.monotonic() + 10
    while True:
        try:
            return [job['nzo_id'] for job in api('queue')['queue']['slots']]
        except OSError:
            if proc.poll() is not None or time.monotonic() >= deadline:
                raise
            time.sleep(0.05)


def submit(i):
    return api(f'addlocalfile&priority=-2&name=job.nzb&nzbname=job{i}')


binary = Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    (root / 'test.toml').write_text(f'''listen="127.0.0.1:{port}"
api_key="test"
state_dir="{root}/state"
staging_dir="{root}/stage"
complete_dir="{root}/complete"
[[servers]]
name="offline"
host="127.0.0.1"
port=119
tls=false
conns=1
''')
    (root / 'job.nzb').write_text('<nzb><file poster="x" date="1" subject="test.bin"><groups><group>test</group></groups>'
                                  '<segments><segment bytes="100" number="1">test@invalid</segment></segments></file></nzb>')
    try:
        assert start() == []
        with concurrent.futures.ThreadPoolExecutor(6) as pool:
            ids = [r['nzo_ids'][0] for r in pool.map(submit, range(6))]
        proc.kill()
        proc.wait()
        assert len(set(ids)) == 6 and sorted(start()) == sorted(ids)
        # Make the atomic rename path unwritable even when run as root.
        (root / 'state/queue.tmp').mkdir()
        assert not submit(7)['status']
        assert sorted(j['nzo_id'] for j in api('queue')['queue']['slots']) == sorted(ids)
    finally:
        proc.kill()
        proc.wait()
