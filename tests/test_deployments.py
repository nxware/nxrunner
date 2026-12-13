"""
Unittests fuer nxrunner.projects.deployments (Hosts-Tabelle, send/add_host)

    python -m unittest tests.test_deployments
"""
import unittest
from unittest import mock

from nwebclient import base as b

from nxrunner.projects import deployments as dm
from tests.test_fs import FakeNWeb
from tests.test_jobstore import create_root


def create(nweb=True, deployment=None):
    d = dm.Deployments()
    root = create_root(d)
    root.args = {} if deployment is None else {'deployment': deployment}
    if nweb:
        root.nweb = FakeNWeb()
    return d, root


class HostTableTestCase(unittest.TestCase):

    def test_add_host_in_table(self):
        d, root = create()
        res = d.execute({'type': 'deployments', 'op': 'add_host', 'host': 'handy', 'ssh': 'pi@10.0.0.5',
                         'mobile': '1'})
        self.assertTrue(res['success'], res)
        rows = root.nweb.select("SELECT host, ssh, mobile, remote FROM deployment_hosts")
        self.assertEqual([('handy', 'pi@10.0.0.5', 1, 1)], rows)
        hosts = d.hosts()
        self.assertEqual({'host': 'handy', 'ssh': 'pi@10.0.0.5', 'mobile': True, 'remote': True}, hosts['handy'])
        # erneut senden aendert nur die Werte
        d.add_host('handy', 'pi@10.0.0.9')
        self.assertEqual('pi@10.0.0.9', d.hosts()['handy']['ssh'])
        self.assertEqual(1, len(root.nweb.select("SELECT host FROM deployment_hosts")))

    def test_hosts_merge_config_and_table(self):
        d, root = create(deployment=[{'sshhost': 'raspi5', 'path': '/home/pi/app'}])
        d.add_host('handy', 'pi@10.0.0.5')
        hosts = d.hosts()
        self.assertEqual(['raspi5', 'handy'], list(hosts))
        self.assertFalse(hosts['raspi5']['mobile'])
        self.assertTrue(hosts['handy']['mobile'])

    def test_hostinfo_in_table_not_settings(self):
        d, root = create()
        d.add_host('handy', 'pi@10.0.0.5')
        with mock.patch.object(d, 'hostinfo_cmds', return_value={'py': 'python -V'}), \
                mock.patch.object(d, 'ssh', return_value=(0, dm.Deployments.HOSTINFO_MARK + 'py\nPython 3.11')) as ssh:
            d.query_hosts(['handy'])
        self.assertEqual('pi@10.0.0.5', ssh.call_args[0][0])
        self.assertEqual('Python 3.11', d.get_hostinfo('handy')['values']['py']['value'])
        # gesendeter Eintrag bleibt erhalten
        self.assertTrue(d.hosts()['handy']['remote'])
        # offline: alte Werte bleiben
        with mock.patch.object(d, 'hostinfo_cmds', return_value={'py': 'python -V'}), \
                mock.patch.object(d, 'ssh', return_value=(255, 'timeout')):
            info = d.query_host('handy')
        self.assertFalse(info['online'])
        self.assertEqual('Python 3.11', d.get_hostinfo('handy')['values']['py']['value'])

    def test_without_persistence(self):
        d, root = create(nweb=False)
        d.add_host('handy', 'pi@10.0.0.5')
        self.assertTrue(d.hosts()['handy']['mobile'])

    def test_remove_host(self):
        d, root = create()
        d.add_host('handy')
        self.assertTrue(d.remove_host('handy')['success'])
        self.assertNotIn('handy', d.hosts())
        self.assertFalse(d.remove_host('handy')['success'])

    def test_page_hosts(self):
        d, root = create()
        d.add_host('handy', 'pi@10.0.0.5')
        p = b.Page(owner=d)
        d.part_hosts(p, {})
        html = str(p)
        self.assertIn('handy', html)
        self.assertIn('gesendet', html)
        self.assertIn('remove_host', html)


class SendTestCase(unittest.TestCase):

    def test_send_creates_mobile_entry_on_other_instance(self):
        local, _ = create()
        other, other_root = create()

        def fake_remote(url, data={}, **kwargs):
            self.assertEqual('http://server:7070/', url)
            return other.execute(dict(data))

        with mock.patch.object(dm.r, 'remote', side_effect=fake_remote), \
                mock.patch.object(dm.nx, 'get_name', return_value='laptop'), \
                mock.patch.object(dm.getpass, 'getuser', return_value='pi'), \
                mock.patch.object(dm.nx, 'get_ip', return_value='10.0.0.5'):
            res = local.execute({'type': 'deployments', 'op': 'send', 'url': 'http://server:7070/'})
        self.assertTrue(res['success'], res)
        self.assertEqual({'host': 'laptop', 'ssh': 'pi@10.0.0.5', 'mobile': True, 'remote': True},
                         other.hosts()['laptop'])
        self.assertNotIn('laptop', local.hosts())

    def test_send_fail(self):
        d, _ = create()
        with mock.patch.object(dm.r, 'remote', return_value={'success': False, 'message': 'down'}):
            res = d.send('http://server:7070/', host='x', ssh='y')
        self.assertFalse(res['success'])
        self.assertFalse(d.send()['success'])

    def test_send_to_on_start(self):
        with mock.patch.object(dm.Deployments, 'delayed') as delayed:
            d = dm.Deployments(send_to='http://server:7070/')
        self.assertEqual(2, delayed.call_args[0][0])
        with mock.patch.object(d, 'send') as send:
            delayed.call_args[0][1]()
        send.assert_called_once_with('http://server:7070/')

    def send_to_other(self, local, other):
        def fake_remote(url, data={}, **kwargs):
            return other.execute(dict(data))

        with mock.patch.object(dm.r, 'remote', side_effect=fake_remote), \
                mock.patch.object(dm.nx, 'get_name', return_value='laptop'), \
                mock.patch.object(dm.getpass, 'getuser', return_value='pi'), \
                mock.patch.object(dm.nx, 'get_ip', return_value='10.0.0.5'), \
                mock.patch.object(local, 'local_hostinfo', return_value={'python_version': 'Python 3.11.2'}) as li:
            res = local.send('http://server:7070/')
        self.assertTrue(res['success'], res)
        return li

    def test_name_overrides_nxname(self):
        local = dm.Deployments(name='handy')
        create_root(local)
        other, _ = create()
        self.send_to_other(local, other)
        self.assertIn('handy', other.hosts())
        self.assertNotIn('laptop', other.hosts())

    def test_values_sent_with_cmds_of_target(self):
        local, _ = create()
        other, other_root = create()
        other_root.args = {'hostinfo': {'python_version': 'python -V'}}
        li = self.send_to_other(local, other)
        li.assert_called_once_with({'python_version': 'python -V'})
        info = other.get_hostinfo('laptop')
        self.assertTrue(info['online'])
        self.assertEqual('Python 3.11.2', info['values']['python_version']['value'])

    def test_existing_remote_host_is_updated(self):
        local, _ = create()
        other, other_root = create()
        other.add_host('laptop', 'pi@10.0.0.1', values='{"df": "50%", "python_version": "Python 3.9"}')
        self.send_to_other(local, other)
        self.assertEqual(1, len(other_root.nweb.select("SELECT host FROM deployment_hosts")))
        self.assertEqual('pi@10.0.0.5', other.hosts()['laptop']['ssh'])
        values = other.get_hostinfo('laptop')['values']
        self.assertEqual('Python 3.11.2', values['python_version']['value'])
        self.assertEqual('50%', values['df']['value'])  # nicht gesendete Werte bleiben

    def test_existing_config_host_keeps_ssh(self):
        local, _ = create()
        other, other_root = create(deployment=[{'sshhost': 'laptop', 'path': '/home/pi/app'}])
        self.send_to_other(local, other)
        host = other.hosts()['laptop']
        self.assertEqual('laptop', host['ssh'])
        self.assertFalse(host['remote'])
        self.assertEqual('Python 3.11.2', other.get_hostinfo('laptop')['values']['python_version']['value'])

    def test_local_hostinfo(self):
        d = dm.Deployments()
        with mock.patch.object(dm.subprocess, 'run') as run:
            run.return_value.stdout = dm.Deployments.HOSTINFO_MARK + 'py\nPython 3.11\n'
            self.assertEqual({'py': 'Python 3.11'}, d.local_hostinfo({'py': 'python -V'}))
        self.assertEqual({}, d.local_hostinfo({}))

    def test_keys_are_sent_additionally(self):
        local = dm.Deployments(keys={'kernel': 'uname -r'})
        create_root(local)
        other, other_root = create()
        other_root.args = {'hostinfo': {'python_version': 'python -V'}}
        li = self.send_to_other(local, other)
        li.assert_called_once_with({'python_version': 'python -V', 'kernel': 'uname -r'})

    def test_keys_parse(self):
        self.assertEqual({'kernel': 'uname -r'}, dm.Deployments.parse_keys('{"kernel": "uname -r"}'))
        self.assertEqual({}, dm.Deployments.parse_keys(None))
        with self.assertRaises(ValueError):
            dm.Deployments.parse_keys(['uname -r'])


class HostPageTestCase(unittest.TestCase):

    def test_part_host_shows_all_values(self):
        d, root = create(deployment=[{'sshhost': 'handy', 'path': '/data/app'}])
        root.args['hostinfo'] = {'python_version': 'python -V'}
        d.add_host('handy', 'pi@10.0.0.5', values='{"python_version": "Python 3.11", "kernel": "6.1.0-rpi"}')
        p = b.Page(owner=d)
        d.part_host(p, {'host': 'handy'})
        html = str(p)
        for text in ('Host handy', 'Python 3.11', 'kernel', '6.1.0-rpi', 'python -V', 'handy-app'):
            self.assertIn(text, html)
        # Host aus deployment: SSH-Ziel bleibt sshhost
        self.assertIn('SSH-Ziel: <span>handy</span>', html)
        self.assertNotIn('pi@10.0.0.5', html)

    def test_part_host_unknown(self):
        d, root = create()
        p = b.Page(owner=d)
        d.part_host(p, {'host': 'gibtsnicht'})
        self.assertIn('nicht gefunden', str(p))

    def test_hosts_grid_links_detail(self):
        d, root = create()
        d.add_host('handy')
        p = b.Page(owner=d)
        d.part_hosts(p, {})
        self.assertIn('host=handy', str(p))


if __name__ == '__main__':
    unittest.main()
