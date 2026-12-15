"""Pruebas sin SSH, instalaciones ni reinicios reales."""
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch


spec = importlib.util.spec_from_file_location('unabasesii_remote', Path(__file__).with_name('remote.py'))
remote = importlib.util.module_from_spec(spec)
if sys.platform == 'win32':
    with patch.dict(sys.modules, {'fcntl': types.SimpleNamespace(LOCK_EX=2, LOCK_NB=4, flock=Mock())}):
        spec.loader.exec_module(remote)
else:
    spec.loader.exec_module(remote)


class DeployTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name).resolve()
        (self.repo / 'venv/bin').mkdir(parents=True)
        (self.repo / 'venv/bin/python').touch()
        (self.repo / 'app').mkdir()
        (self.repo / 'app/main.py').touch()
        (self.repo / 'requirements.txt').touch()
        (self.repo / 'downloads').mkdir()
        (self.repo / 'downloads/cache.json').write_text('keep cache')
        self.config = {'RemoteDir': str(self.repo), 'Branch': 'main', 'Ports': [8001],
                       'HealthPath': '/health', 'ServiceName': 'unabasesii', 'StartupTimeout': 3}
        self.branch = 'main'
        self.dirty = ''
        self.props = {'LoadState': 'loaded', 'ActiveState': 'active', 'SubState': 'running',
                      'MainPID': '123', 'WorkingDirectory': str(self.repo),
                      'ExecStart': 'uvicorn app.main:app --host 0.0.0.0 --port 8001 ;'}
        self.run = self.mock('run')
        self.output = self.mock('output', side_effect=self.git_output)
        self.mock('unit_properties', side_effect=lambda service: self.props)
        self.mock('healthy', return_value=True)
        self.mock('show_diagnostics')
        sleep = patch.object(remote.time, 'sleep')
        sleep.start()
        self.addCleanup(sleep.stop)

    def mock(self, name, **kwargs):
        item = patch.object(remote, name, **kwargs)
        result = item.start()
        self.addCleanup(item.stop)
        return result

    def git_output(self, args, **kwargs):
        if args[1] == 'branch':
            return self.branch
        if args[1] == 'status':
            self.assertIn('--untracked-files=no', args)
            return self.dirty
        if args[1] == 'rev-parse':
            return 'deploy.lock'
        if args[1] == 'ls-files':
            return ''
        raise AssertionError(args)

    def commands(self):
        return [call.args[0] for call in self.run.call_args_list]

    def test_check_has_no_mutations_or_lock_and_preserves_cache(self):
        remote.deploy(self.config, check=True)
        self.assertFalse((self.repo / 'deploy.lock').exists())
        self.assertFalse(any('sudo' in args or 'pull' in args or 'install' in args for args in self.commands()))
        self.assertEqual((self.repo / 'downloads/cache.json').read_text(), 'keep cache')

    def test_success_uses_systemd_pip_and_preserves_cache(self):
        remote.deploy(self.config, no_tail=True)
        commands = self.commands()
        pull = commands.index(['git', 'pull', '--ff-only', 'origin', 'main'])
        pip = commands.index([str(self.repo / 'venv/bin/python'), '-m', 'pip', 'install', '-r', 'requirements.txt'])
        restart = commands.index(['sudo', '-n', 'systemctl', 'restart', 'unabasesii'])
        self.assertLess(pull, pip)
        self.assertLess(pip, restart)
        self.assertIn(['sudo', '-n', 'systemctl', 'enable', 'unabasesii'], commands)
        self.assertFalse(any('nohup' in args or 'kill' in args or 'commit' in args for args in commands))
        self.assertEqual((self.repo / 'downloads/cache.json').read_text(), 'keep cache')

    def test_dirty_tracked_code_and_wrong_branch_do_not_restart(self):
        for branch, dirty in (('feature', ''), ('main', ' M app/main.py')):
            self.branch, self.dirty = branch, dirty
            with self.assertRaises(RuntimeError):
                remote.deploy(self.config)
        self.assertFalse(any('sudo' in args or 'pull' in args for args in self.commands()))

    def test_failed_pull_or_pip_does_not_restart(self):
        for failed in ('pull', 'install'):
            self.run.reset_mock()

            def fail(args, **kwargs):
                if failed in args:
                    raise subprocess.CalledProcessError(1, args)

            self.run.side_effect = fail
            with self.assertRaises(subprocess.CalledProcessError):
                remote.deploy(self.config)
            self.assertFalse(any('restart' in args for args in self.commands()))

    def test_other_service_directory_is_rejected(self):
        self.props['WorkingDirectory'] = str(self.repo / 'backpython')
        with self.assertRaisesRegex(RuntimeError, 'otro directorio'):
            remote.deploy(self.config)
        self.run.assert_not_called()

    def test_wrong_port_is_rejected(self):
        self.props['ExecStart'] = 'uvicorn app.main:app --port 8000 ;'
        with self.assertRaisesRegex(RuntimeError, 'Ports'):
            remote.deploy(self.config)
        self.run.assert_not_called()

    def test_restart_failure_shows_diagnostics(self):
        def fail(args, **kwargs):
            if 'restart' in args:
                raise subprocess.CalledProcessError(1, args)

        self.run.side_effect = fail
        with self.assertRaises(subprocess.CalledProcessError):
            remote.deploy(self.config)
        remote.show_diagnostics.assert_called_once_with('unabasesii')

    def test_health_requires_three_successes_and_running_service(self):
        self.props['ActiveState'] = 'failed'
        with patch.object(remote.time, 'monotonic', side_effect=[0, 1, 4]):
            with self.assertRaises(RuntimeError):
                remote.wait_until_healthy('unabasesii', 'http://127.0.0.1:8001/health', 3)
        self.props['ActiveState'] = 'active'
        remote.healthy.reset_mock()
        remote.wait_until_healthy('unabasesii', 'http://127.0.0.1:8001/health', 3)
        self.assertEqual(remote.healthy.call_count, 3)

    def test_default_mode_follows_systemd_journal(self):
        remote.deploy(self.config)
        self.assertEqual(self.commands()[-1], ['sudo', '-n', 'journalctl', '-u', 'unabasesii', '-n', '60', '-f', '--no-pager'])

    def test_env_is_validated_and_saved_before_restart(self):
        events = []
        self.run.side_effect = lambda args, **kwargs: events.append(args)
        with patch.object(remote, 'env_bindings') as validate, patch.object(remote, 'save_env') as save:
            save.side_effect = lambda *args: events.append(['save_env'])
            remote.deploy(self.config, no_tail=True, env_content='ROMA_API_KEY=test-key\n')
        validate.assert_called_once_with(self.repo, 'ROMA_API_KEY=test-key\n')
        save.assert_called_once_with(self.repo, 'ROMA_API_KEY=test-key\n', None)
        self.assertLess(events.index(['save_env']), events.index(['sudo', '-n', 'systemctl', 'restart', 'unabasesii']))

    def test_invalid_env_does_not_pull_or_restart(self):
        with patch.object(remote, 'env_bindings', side_effect=RuntimeError('Formato invalido')):
            with self.assertRaises(RuntimeError):
                remote.deploy(self.config, env_content='INVALID')
        self.run.assert_not_called()

    def test_failed_env_save_does_not_restart(self):
        with patch.object(remote, 'env_bindings'), patch.object(remote, 'save_env', side_effect=OSError('No permission')):
            with self.assertRaises(OSError):
                remote.deploy(self.config, env_content='KEY=test\n')
        self.assertFalse(any('restart' in args for args in self.commands()))

    def test_check_does_not_read_or_upload_local_env(self):
        with patch.object(remote, 'env_snapshot') as snapshot, patch.object(remote, 'save_env') as save:
            remote.deploy(self.config, check=True, env_content='KEY=test\n')
        snapshot.assert_not_called()
        save.assert_not_called()

    def test_deploy_without_local_env_keeps_remote_env_and_restarts(self):
        # Sin .env local no hay nada que copiar: el del servidor queda intacto
        # y el despliegue sigue igual. Nunca se escribe un .env vacio.
        with patch.object(remote, 'env_snapshot') as snapshot, \
                patch.object(remote, 'env_bindings') as validate, \
                patch.object(remote, 'save_env') as save:
            remote.deploy(self.config, no_tail=True, env_content=None)
        snapshot.assert_not_called()
        validate.assert_not_called()
        save.assert_not_called()
        self.assertIn(['sudo', '-n', 'systemctl', 'restart', 'unabasesii'], self.commands())

    def test_blank_env_content_aborts_instead_of_emptying_remote_env(self):
        with patch.object(remote, 'save_env') as save:
            with self.assertRaisesRegex(RuntimeError, 'vacio'):
                remote.deploy(self.config, no_tail=True, env_content='   \n')
        save.assert_not_called()
        self.run.assert_not_called()

    def test_versioned_env_is_not_overwritten(self):
        original = self.git_output
        self.output.side_effect = lambda args, **kwargs: '.env' if args[1] == 'ls-files' else original(args, **kwargs)
        with patch.object(remote, 'save_env') as save:
            with self.assertRaisesRegex(RuntimeError, 'versionado'):
                remote.deploy(self.config, env_content='KEY=test\n')
        save.assert_not_called()
        self.run.assert_not_called()


class EnvPayloadTests(unittest.TestCase):
    def test_payload_is_optional(self):
        # El actualizador antepone ENV_CONTENT_B64 solo cuando hay .env local.
        # Sin ese prefijo el script debe correr igual, no fallar con NameError.
        self.assertIsNone(remote.ENV_CONTENT_B64)


class EnvFileTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name)
        if sys.platform == 'win32':
            uid = patch.object(remote.os, 'geteuid', return_value=0, create=True)
            uid.start()
            self.addCleanup(uid.stop)

    def test_create_env_without_backup(self):
        self.assertTrue(remote.save_env(self.repo, 'KEY=test\n', None))
        self.assertEqual((self.repo / '.env').read_text(), 'KEY=test\n')
        self.assertEqual(list(self.repo.glob('.env.backup-*')), [])
        self.assertEqual(list(self.repo.glob('.env.pending-*')), [])

    def test_replace_entire_env_and_keep_private_backup(self):
        path = self.repo / '.env'
        path.write_text('OLD=keep-in-backup\n')
        previous = remote.env_snapshot(self.repo)['sha256']
        self.assertTrue(remote.save_env(self.repo, 'NEW=test\n', previous))
        self.assertEqual(path.read_text(), 'NEW=test\n')
        backups = list(self.repo.glob('.env.backup-*'))
        self.assertEqual(len(backups), 1)
        self.assertEqual(backups[0].read_text(), 'OLD=keep-in-backup\n')
        if sys.platform != 'win32':
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(backups[0].stat().st_mode & 0o777, 0o600)

    def test_concurrent_edit_is_preserved(self):
        path = self.repo / '.env'
        path.write_text('KEY=initial\n')
        previous = remote.env_snapshot(self.repo)['sha256']
        path.write_text('KEY=changed-on-server\n')
        with self.assertRaisesRegex(RuntimeError, 'cambio'):
            remote.save_env(self.repo, 'KEY=local\n', previous)
        self.assertEqual(path.read_text(), 'KEY=changed-on-server\n')

    def test_same_content_does_not_create_backup(self):
        remote.save_env(self.repo, 'KEY=test\n', None)
        previous = remote.env_snapshot(self.repo)['sha256']
        self.assertFalse(remote.save_env(self.repo, 'KEY=test\n', previous))
        self.assertFalse(list(self.repo.glob('.env.backup-*')))

    def test_dotenv_syntax_validation_keeps_values_private(self):
        original_run = subprocess.run

        def local_python(args, **kwargs):
            return original_run([sys.executable, *args[1:]], **kwargs)

        with patch.object(remote.subprocess, 'run', side_effect=local_python):
            bindings = remote.env_bindings(self.repo, 'KEY="test value"\nFLAG=false\n')
            self.assertEqual([binding['key'] for binding in bindings], ['KEY', 'FLAG'])
            with self.assertRaisesRegex(RuntimeError, 'formato invalido') as failure:
                remote.env_bindings(self.repo, 'KEY="unclosed-private-value\n')
            self.assertNotIn('unclosed-private-value', str(failure.exception))


if __name__ == '__main__':
    unittest.main(verbosity=2)
