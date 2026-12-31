"""Local-only lifecycle CLI; resolves all paths relative to this file."""
import argparse
import http.cookiejar
import json
import os
import secrets
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent
RUNTIME = ROOT / 'data/runtime'


# python ".\regime research\hades\dashboard\launch.py" start --mode real --port 8766
# python ".\regime research\hades\dashboard\launch.py" stop --mode real --port 8766

def control_file(mode, runtime_root=None):
    return (Path(runtime_root).resolve() if runtime_root is not None else RUNTIME) / f'{mode}-instance.json'


def dashboard_executable():
    relative = Path('Scripts/python.exe') if os.name == 'nt' else Path('bin/python')
    prepared = ROOT / '.venv' / relative
    return prepared.resolve() if prepared.is_file() else Path(sys.executable).resolve()


def validate_control_record(record, mode, runtime_root=None):
    if (not isinstance(record, dict) or record.get('mode') != mode
            or type(record.get('pid')) is not int or record['pid'] <= 0
            or type(record.get('port')) is not int or not 1024 <= record['port'] <= 65535
            or not isinstance(record.get('token'), str) or not 40 <= len(record['token']) <= 256
            or not isinstance(record.get('runtime_session_id'), str)
            or not record['runtime_session_id']
            or (runtime_root is not None and Path(runtime_root).resolve() != RUNTIME
                and record.get('runtime_root') != str(Path(runtime_root).resolve()))
            or (runtime_root is not None and record.get('runtime_root') is not None
                and Path(record['runtime_root']).resolve() != Path(runtime_root).resolve())):
        raise ValueError('Invalid owned-server control record.')
    return record


def write_control_record(path, record):
    temporary = path.with_name(path.name + '.' + uuid4().hex + '.tmp')
    try:
        with temporary.open('x', encoding='utf-8') as output:
            output.write(json.dumps(record, sort_keys=True))
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def request(url, token=None):
    headers = {}
    if token:
        headers={'Content-Type':'application/json','X-CSRF-Token':token,'Origin':url.rsplit('/api/',1)[0]}
    req=urllib.request.Request(url, data=b'{}' if token else None, headers=headers)
    # Local control must bypass any system HTTP proxy.
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=2) as response:
        return json.load(response)


def serve(mode, port, low_volatility_data_dir=None,
          dip_data_dir=None, crash_twap_data_dir=None, runtime_root=None, automatic_updates=True):
    import uvicorn
    from engine.app import create_app
    from engine.jobs import InstanceLock
    runtime = Path(runtime_root).resolve() if runtime_root is not None else RUNTIME
    runtime.mkdir(parents=True, exist_ok=True)
    launch_lock=InstanceLock(runtime / (mode+'-launcher.lock'))
    sock, app, path = None, None, None
    token=secrets.token_urlsafe(40)
    try:
        sock=socket.socket()
        try:
            sock.bind(('127.0.0.1',port))
            sock.listen(128)
        except OSError as exc:
            raise SystemExit(f'Cannot bind 127.0.0.1:{port}: port occupied or unavailable. {exc}')
        server=None
        app=create_app(mode,root=runtime,control_token=token,shutdown=lambda:setattr(server,'should_exit',True),
                       low_volatility_candle_data_path=low_volatility_data_dir,
                       dip_candle_data_path=dip_data_dir,
                       crash_twap_candle_data_path=crash_twap_data_dir,
                       automatic_updates=automatic_updates)
        server=uvicorn.Server(uvicorn.Config(app,host='127.0.0.1',port=port,workers=1,access_log=False,log_level='warning',log_config=None))
        record={'pid':os.getpid(),'port':port,'mode':mode,'token':token,'started_at':time.time(),
                'runtime_root':str(runtime),
                'runtime_session_id': app.state.runtime_session_id}
        path=control_file(mode, runtime)
        write_control_record(path, record)
        server.run(sockets=[sock])
    finally:
        try:
            if path is not None and path.exists() and json.loads(path.read_text()).get('token')==token:
                path.unlink()
        finally:
            if app is not None:
                if ((not app.state.jobs.thread or not app.state.jobs.thread.is_alive())
                        and (app.state.jobs.child is None or app.state.jobs.child.poll() is not None)):
                    app.state.store.close()
            if sock is not None:
                sock.close()
            launch_lock.close()


def start(mode,port,low_volatility_data_dir=None,
          dip_data_dir=None,crash_twap_data_dir=None,runtime_root=None,automatic_updates=True):
    runtime = Path(runtime_root).resolve() if runtime_root is not None else RUNTIME
    runtime.mkdir(parents=True, exist_ok=True)
    path=control_file(mode,runtime)
    if path.exists():
        if path.is_symlink() or path.stat().st_size > 4096:
            raise SystemExit('Invalid owned-server control record; start was refused.')
        try:
            old=validate_control_record(json.loads(path.read_text()),mode,runtime)
        except (ValueError,KeyError) as exc:
            raise SystemExit(f'Invalid owned-server control record; start was refused. {exc}') from exc
        try:
            health=request(f"http://127.0.0.1:{old['port']}/api/health")
            if (health.get('mode')==mode
                    and health.get('runtime_session_id')==old['runtime_session_id']):
                print(f"Already running: http://127.0.0.1:{old['port']} ({mode})")
                return
            raise SystemExit('Existing control record belongs to a different server session.')
        except (OSError, ValueError, KeyError):
            pass
    from engine.ownership import RuntimeOwnership
    log_folder=runtime/mode/'logs'
    with RuntimeOwnership(runtime, mode):
        log_folder.mkdir(parents=True,exist_ok=True)
        log_handle = (log_folder/'launcher.log').open('wb')
    # Launcher diagnostics are bounded between starts; application logs rotate separately.
    with log_handle as log:
        env={**os.environ,'PYTHONUTF8':'1','PYTHONPATH':str(ROOT)}
        argv=[str(dashboard_executable()),str(ROOT/'launch.py'),'serve','--mode',mode,'--port',str(port)]
        if runtime_root is not None:
            argv.extend(['--runtime-root', str(runtime)])
        if low_volatility_data_dir is not None:
            argv.extend(['--low-volatility-data-dir', str(low_volatility_data_dir)])
        if dip_data_dir is not None:
            argv.extend(['--dip-data-dir', str(dip_data_dir)])
        if crash_twap_data_dir is not None:
            argv.extend(['--crash-twap-data-dir', str(crash_twap_data_dir)])
        if not automatic_updates:
            argv.append('--no-auto-update')
        child=subprocess.Popen(argv,
            cwd=ROOT,env=env,stdout=log,stderr=log,creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
    for _ in range(120):
        if child.poll() is not None:
            raise SystemExit('Dashboard could not start. '+(log_folder/'launcher.log').read_text(errors='replace')[-3000:])
        try:
            health = request(f'http://127.0.0.1:{port}/api/health')
            record = validate_control_record(json.loads(path.read_text()),mode,runtime)
            if (health.get('mode')==mode
                    and health.get('runtime_session_id')==record['runtime_session_id']):
                stop_root = f' --runtime-root "{runtime}"' if runtime_root is not None else ''
                print(f'Started {mode}: http://127.0.0.1:{port}\nStop with: python "{ROOT / "launch.py"}" stop --mode {mode}{stop_root}')
                return
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(.1)
    child.terminate()  # Only this launcher-owned process, never a process-name scan.
    child.wait(timeout=5)
    raise SystemExit('Startup timed out. Inspect the mode-specific launcher log.')


def stop(mode,runtime_root=None):
    runtime = Path(runtime_root).resolve() if runtime_root is not None else RUNTIME
    path=control_file(mode,runtime)
    if not path.exists():
        print(f'No owned {mode} instance is recorded.')
        return
    if path.is_symlink() or path.stat().st_size > 4096:
        raise SystemExit('Invalid owned-server control record; no shutdown was sent.')
    try:
        record=validate_control_record(json.loads(path.read_text()),mode,runtime)
        health=request(f"http://127.0.0.1:{record['port']}/api/health")
        if (health.get('mode') != mode
                or health.get('runtime_session_id') != record['runtime_session_id']):
            raise ValueError('Owned-server session does not match its control record.')
    except (OSError,ValueError,KeyError) as exc:
        raise SystemExit(f'Owned instance could not be confirmed; no shutdown was sent. {exc}') from exc
    try:
        request(f"http://127.0.0.1:{record['port']}/api/shutdown",record['token'])
    except (OSError,ValueError) as exc:
        raise SystemExit(f'Owned instance did not accept shutdown; no PID was killed. {exc}')
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        if not path.exists():
            print(f'Stopped {mode} dashboard and its owned calculation child.')
            return
        time.sleep(.1)
    raise SystemExit('Shutdown requested but not yet confirmed. Check the mode-specific log.')


def backup(mode,runtime_root=None):
    """Keep SQLite-only backups compatible without constructing a second live Store."""
    from engine.db import Store
    from engine.ownership import RuntimeBusy
    runtime = Path(runtime_root).resolve() if runtime_root is not None else RUNTIME
    try:
        with Store(mode, runtime) as store:
            return store.backup()
    except RuntimeBusy:
        # A live mode performs its own writes; never bypass its runtime lock.
        path = control_file(mode,runtime)
        if not path.is_file() or path.stat().st_size > 4096:
            raise RuntimeError('Runtime is busy and no bounded owned-server record is available.') from None
        record = json.loads(path.read_text())
        port = record.get('port')
        if record.get('mode') != mode or type(port) is not int or not 1024 <= port <= 65535:
            raise ValueError('Invalid owned-server backup record.')
        url = f'http://127.0.0.1:{port}'
        health = request(url + '/api/health')
        if (health.get('mode') != mode or not record.get('runtime_session_id')
                or health.get('runtime_session_id') != record['runtime_session_id']):
            raise ValueError('Owned-server mode mismatch; backup was not requested.')
        jar = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPCookieProcessor(jar))
        with opener.open(url + '/live/summary', timeout=5) as response:
            # Consume no unbounded HTML; the normal response sets the mode CSRF cookie.
            if response.status != 200:
                raise ValueError('Could not establish a protected local backup session.')
        token = next((cookie.value for cookie in jar if cookie.name == 'dashboard_csrf_' + mode), None)
        if token is None:
            raise ValueError('Missing mode-specific backup CSRF cookie.')
        req = urllib.request.Request(url + '/api/backup', data=b'{}', headers={
            'Content-Type': 'application/json', 'Origin': url, 'X-CSRF-Token': token})
        with opener.open(req, timeout=30) as response:
            payload = response.read(16_385)
            if len(payload) > 16_384:
                raise ValueError('Oversized backup acknowledgement.')
            result = json.loads(payload)
        saved = Path(result['path']).resolve()
        if saved.parent != (runtime / mode / 'backups').resolve() or saved.suffix != '.sqlite3':
            raise ValueError('Unexpected SQLite backup acknowledgement.')
        return saved


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['start','serve','stop','backup'])
    parser.add_argument('--mode',choices=['demo','real'],required=True)
    parser.add_argument('--port',type=int,default=8765)
    parser.add_argument('--runtime-root',type=Path,
                        help='Explicit isolated runtime root for this CLI process.')
    parser.add_argument('--no-auto-update', action='store_true',
                        help='Disable startup and daily market data maintenance for this service lifetime.')
    parser.add_argument('--low-volatility-data-dir',type=Path,
                        help='Local USD-M Futures candle root for Low Volatility live evaluation.')
    parser.add_argument('--dip-data-dir',type=Path,
                        help='Local 5m candle root for Dip live evaluation (default: Strategies/data).')
    parser.add_argument('--crash-twap-data-dir',type=Path,
                        help='Local completed 1d candle root for Crash TWAP live evaluation (default: Strategies/data).')
    args=parser.parse_args()
    low_volatility_data_dir = (args.low_volatility_data_dir.resolve()
                               if args.low_volatility_data_dir is not None else None)
    dip_data_dir = args.dip_data_dir.resolve() if args.dip_data_dir is not None else None
    crash_twap_data_dir = (args.crash_twap_data_dir.resolve()
                           if args.crash_twap_data_dir is not None else None)
    runtime_options = ({'runtime_root': args.runtime_root.resolve()}
                       if args.runtime_root is not None else {})
    if args.no_auto_update and args.command in ('start', 'serve'):
        runtime_options['automatic_updates'] = False
    if not 1024 <= args.port <= 65535:
        parser.error('port must be between 1024 and 65535')
    if args.command == 'serve':
        if crash_twap_data_dir is not None:
            serve(args.mode, args.port, low_volatility_data_dir,
                  dip_data_dir, crash_twap_data_dir, **runtime_options)
        elif dip_data_dir is None:
            serve(args.mode, args.port, low_volatility_data_dir,
                  **runtime_options)
        else:
            serve(args.mode, args.port, low_volatility_data_dir,
                  dip_data_dir, **runtime_options)
    elif args.command == 'start':
        if crash_twap_data_dir is not None:
            start(args.mode, args.port, low_volatility_data_dir,
                  dip_data_dir, crash_twap_data_dir, **runtime_options)
        elif dip_data_dir is None:
            start(args.mode, args.port, low_volatility_data_dir,
                  **runtime_options)
        else:
            start(args.mode, args.port, low_volatility_data_dir,
                  dip_data_dir, **runtime_options)
    elif args.command == 'stop':
        stop(args.mode, **runtime_options)
    else:
        print(backup(args.mode, **runtime_options))


if __name__=='__main__':
    main()
