"""Actualizador systemd de unabasesii. Se transmite por SSH desde Windows."""
import base64
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import urllib.request

try:
    ENV_CONTENT_B64
except NameError:
    # El actualizador antepone esta variable solo cuando hay un .env local que
    # copiar. Si no la define, el .env del servidor se conserva tal cual: nunca
    # se reemplaza por uno vacio ni se borra.
    ENV_CONTENT_B64 = None


def env_snapshot(repo):
    path = repo / '.env'
    if path.is_symlink():
        raise RuntimeError('El .env es un enlace simbolico; no se modifica.')
    data = path.read_bytes() if path.exists() else None
    return {
        'sha256': hashlib.sha256(data).hexdigest() if data is not None else None,
        'content_base64': base64.b64encode(data or b'').decode('ascii'),
    }


def env_bindings(repo, content):
    """Validar con python-dotenv del venv, sin interpolar ni ejecutar el .env."""
    parser = '''import io, json, sys
from dotenv.parser import parse_stream
bindings = list(parse_stream(io.StringIO(sys.stdin.read())))
if any(b.error or (b.key is not None and b.value is None) for b in bindings):
    sys.exit(2)
json.dump([{'key': b.key, 'text': b.original.string} for b in bindings], sys.stdout)
'''
    result = subprocess.run(
        [str(repo / 'venv/bin/python'), '-B', '-c', parser], input=content,
        text=True, encoding='utf-8', capture_output=True, cwd=repo,
        timeout=30, check=False,
    )
    if result.returncode:
        raise RuntimeError('El .env tiene formato invalido o falta python-dotenv en el venv.')
    return json.loads(result.stdout)


def save_env(repo, content, expected_hash):
    """Escritura atomica, respaldo 0600 y rechazo de ediciones concurrentes."""
    current = env_snapshot(repo)
    if current['sha256'] != expected_hash:
        raise RuntimeError('El .env cambio desde su lectura. Vuelva a abrirlo; no se sobrescribio.')
    data = content.encode('utf-8')
    target = repo / '.env'
    if target.exists() and target.stat().st_uid != os.geteuid():
        raise RuntimeError('El .env pertenece a otro usuario. No se reemplazo.')
    if current['sha256'] == hashlib.sha256(data).hexdigest():
        os.chmod(target, 0o600)
        return False
    if current['sha256'] is not None:
        fd, backup = tempfile.mkstemp(prefix='.env.backup-', dir=repo)
        with os.fdopen(fd, 'wb') as fh:
            fh.write(base64.b64decode(current['content_base64']))
        say('Respaldo privado creado: ' + Path(backup).name)
    fd, pending = tempfile.mkstemp(prefix='.env.pending-', dir=repo)
    try:
        with os.fdopen(fd, 'wb') as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        if env_snapshot(repo)['sha256'] != expected_hash:
            raise RuntimeError('Se detecto otra edicion del .env. No se sobrescribio.')
        os.replace(pending, target)
    finally:
        if os.path.exists(pending):
            os.unlink(pending)
    return True


def say(message):
    print(message, flush=True)


def run(args, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


def output(args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def unit_properties(service):
    text = output(['systemctl', 'show', service, '--no-pager',
                   '-p', 'LoadState', '-p', 'ActiveState', '-p', 'SubState',
                   '-p', 'WorkingDirectory', '-p', 'ExecStart', '-p', 'MainPID'])
    return dict(line.split('=', 1) for line in text.splitlines() if '=' in line)


def validate_unit(service, repo):
    properties = unit_properties(service)
    if properties.get('LoadState') != 'loaded':
        raise RuntimeError('No existe la unidad systemd: ' + service)
    if Path(properties.get('WorkingDirectory', '')).resolve() != repo:
        raise RuntimeError('La unidad systemd pertenece a otro directorio. No se reinicio.')
    if 'app.main:app' not in properties.get('ExecStart', ''):
        raise RuntimeError('El comando de la unidad no corresponde a app.main:app.')
    return properties


def healthy(url):
    try:
        # El diagnóstico local no debe pasar por un proxy HTTP configurado en el servidor.
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url, timeout=3) as response:
            return response.status == 200
    except Exception:
        return False


def validate_checkout(repo, branch):
    run(['git', 'status', '--short', '--branch', '--untracked-files=no'], cwd=repo)
    current = output(['git', 'branch', '--show-current'], cwd=repo)
    if current != branch:
        raise RuntimeError('Rama actual %r; se esperaba %r.' % (current, branch))
    # Cache, PDF, CSV y capturas no versionados no bloquean el despliegue.
    # Nunca git add/commit/reset/clean ni borrado de archivos de ejecucion.
    dirty = output(['git', 'status', '--porcelain', '--untracked-files=no'], cwd=repo)
    if dirty:
        raise RuntimeError('Hay cambios en archivos versionados. Se conservaron; '
                           'revise esos cambios de codigo antes de actualizar. '
                           'Los temporales no versionados no bloquean esta comprobacion.')


def validate_code(repo, python):
    script = ('import uvicorn, dotenv, fastapi, playwright; from pathlib import Path; '
              '[compile(p.read_bytes(), str(p), "exec") for p in Path("app").rglob("*.py")]')
    run([str(python), '-B', '-c', script], cwd=repo, timeout=60)


def show_diagnostics(service):
    subprocess.run(['systemctl', 'status', service, '--no-pager', '--full'], check=False)
    subprocess.run(['sudo', '-n', 'journalctl', '-u', service, '-n', '60', '--no-pager'], check=False)


def wait_until_healthy(service, url, timeout):
    deadline = time.monotonic() + timeout
    successes = 0
    while time.monotonic() < deadline:
        props = unit_properties(service)
        active = props.get('ActiveState') == 'active' and props.get('SubState') == 'running'
        if active and props.get('MainPID', '0') != '0' and healthy(url):
            successes += 1
            if successes == 3:
                return
        else:
            successes = 0
        time.sleep(1)
    raise RuntimeError('El servicio no supero la comprobacion de arranque: ' + url)


def deploy(config, check=False, no_tail=False, env_content=None):
    repo = Path(config['RemoteDir']).expanduser().resolve(strict=True)
    service = config['ServiceName']
    if not re.fullmatch(r'[a-zA-Z0-9_-]+(?:\.service)?', service):
        raise RuntimeError('ServiceName invalido.')
    ports = config['Ports']
    if len(ports) != 1 or not 1024 <= int(ports[0]) <= 65535:
        raise RuntimeError('Configure el puerto de la unidad systemd en Ports.')
    health_path = config['HealthPath']
    if not health_path.startswith('/'):
        raise RuntimeError('HealthPath debe empezar con /.')
    url = 'http://127.0.0.1:%s%s' % (ports[0], health_path)
    python = repo / 'venv/bin/python'
    if not all(path.is_file() for path in (python, repo / 'app/main.py', repo / 'requirements.txt')):
        raise RuntimeError('Faltan venv/bin/python, app/main.py o requirements.txt.')
    props = validate_unit(service, repo)
    if not re.search(r'--port\s+%s(?:\s|;|$)' % int(ports[0]), props.get('ExecStart', '')):
        raise RuntimeError('Ports no coincide con el puerto de ExecStart en systemd.')
    say('Repositorio: %s | Unidad: %s | Salud: %s' % (repo, service, url))

    if check:
        validate_checkout(repo, config['Branch'])
        validate_code(repo, python)
        if props.get('ActiveState') != 'active' or not healthy(url):
            raise RuntimeError('El servicio no esta activo o /health no responde HTTP 200.')
        say('DIAGNOSTICO OK: SSH, Git, venv, codigo, systemd y salud HTTP. Sin actualizar ni reiniciar.')
        return

    lock_path = output(['git', 'rev-parse', '--git-path', 'unabasesii-deploy.lock'], cwd=repo)
    lock_path = repo / lock_path
    with lock_path.open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError('Ya hay otro despliegue en curso.')
        env_hash = None
        if env_content is not None:
            if not env_content.strip():
                raise RuntimeError('El .env local esta vacio. No se actualizo el servidor.')
            if output(['git', 'ls-files', '--', '.env'], cwd=repo):
                raise RuntimeError('El .env remoto esta versionado. No se guardaran secretos en Git.')
            env_content = env_content.lstrip('\ufeff').replace('\r\n', '\n')
            env_bindings(repo, env_content)
            env_hash = env_snapshot(repo)['sha256']
        validate_checkout(repo, config['Branch'])
        say('Actualizando desde origin/%s...' % config['Branch'])
        run(['git', 'pull', '--ff-only', 'origin', config['Branch']], cwd=repo, timeout=180)
        say('Instalando requirements.txt en el entorno virtual...')
        run([str(python), '-m', 'pip', 'install', '-r', 'requirements.txt'], cwd=repo, timeout=600)
        run([str(python), '-m', 'pip', 'check'], cwd=repo, timeout=60)
        validate_code(repo, python)
        validate_unit(service, repo)
        if env_content is not None:
            # Comprobar de nuevo tras el pull: origin tampoco debe versionar el .env.
            if output(['git', 'ls-files', '--', '.env'], cwd=repo):
                raise RuntimeError('El pull incorporo un .env versionado. No se subieron secretos.')
            save_env(repo, env_content, env_hash)
            say('.env local sincronizado con permisos privados.')
        else:
            say('Sin .env local: se conserva el .env del servidor sin cambios.')
        say('Habilitando y reiniciando la unidad systemd ' + service + '...')
        try:
            run(['sudo', '-n', 'systemctl', 'enable', service], timeout=60)
            run(['sudo', '-n', 'systemctl', 'restart', service], timeout=120)
            wait_until_healthy(service, url, int(config['StartupTimeout']))
        except Exception:
            show_diagnostics(service)
            raise
        run(['systemctl', 'status', service, '--no-pager', '--full'])
        say('SERVICIO ACTIVO Y VERIFICADO: ' + url)
    if not no_tail:
        say('Logs en vivo. Cerrar esta ventana desconecta los logs; systemd mantiene el servicio activo.')
        run(['sudo', '-n', 'journalctl', '-u', service, '-n', '60', '-f', '--no-pager'])


if __name__ == '__main__':
    try:
        if len(sys.argv) != 3 or sys.argv[1] not in ('--deploy', '--check', '--no-tail'):
            raise RuntimeError('Modo de ejecucion invalido.')
        config = json.loads(base64.b64decode(sys.argv[2]).decode('utf-8'))
        env_content = None
        # Vacio o ausente significa "no tocar el .env remoto", no "dejarlo vacio".
        if sys.argv[1] != '--check' and ENV_CONTENT_B64:
            env_content = base64.b64decode(ENV_CONTENT_B64).decode('utf-8-sig')
        deploy(config, check=sys.argv[1] == '--check', no_tail=sys.argv[1] == '--no-tail',
               env_content=env_content)
    except KeyboardInterrupt:
        say('\nConexion de logs cerrada.')
    except Exception as exc:
        say('ERROR: %s' % exc)
        sys.exit(1)
