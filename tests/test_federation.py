import json
import time
import unittest

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from nxrunner.federation import Federation, FederationKey, TokenCodec, Instance


class FakeRoot:
    def __init__(self):
        self.jobs = []

    def execute(self, job):
        self.jobs.append(job)
        return {'success': True, 'value': 'ok'}


def make_federation(tmp_key_file=None, **cfg):
    keys = {'key1': {'type': 'v4_inner_secret', 'secret': 'geheim'}}
    if tmp_key_file:
        keys['key2'] = {'type': 'openssh', 'file': tmp_key_file}
    config = {'instances': [{'host': '192.168.178.78', 'port': 7070}], 'keys': keys, **cfg}
    fed = Federation(config=config, start=False)
    root = FakeRoot()
    fed.getRoot = lambda: root
    return fed, root


class FederationTest(unittest.TestCase):

    def write_ssh_key(self):
        import tempfile
        key = ed25519.Ed25519PrivateKey.generate()
        data = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.OpenSSH,
                                 serialization.NoEncryption())
        f = tempfile.NamedTemporaryFile(delete=False, suffix='.pri')
        f.write(data)
        f.close()
        return f.name

    def test_config(self):
        fed, _ = make_federation()
        self.assertIn('192.168.178.78:7070', fed.instances)
        self.assertEqual(fed.instance('192.168.178.78').port, 7070)
        self.assertEqual(fed.keys['key1'].algorithm, 'HS256')

    def test_hs256_roundtrip(self):
        fed, root = make_federation()
        token = fed.codec.encode({'type': 'x', 'op': 'y'}, fed.keys['key1'])
        self.assertTrue(fed.handle_token(token)['success'])
        self.assertEqual(root.jobs, [{'type': 'x', 'op': 'y'}])

    def test_replay_rejected(self):
        fed, _ = make_federation()
        token = fed.codec.encode({'op': 'y'}, fed.keys['key1'])
        fed.handle_token(token)
        self.assertFalse(fed.handle_token(token)['success'])

    def test_wrong_secret_rejected(self):
        fed, root = make_federation()
        other = FederationKey('key1', secret='falsch')
        token = TokenCodec({}).encode({'op': 'y'}, other)
        self.assertFalse(fed.handle_token(token)['success'])
        self.assertEqual(root.jobs, [])

    def test_expired_rejected(self):
        fed, _ = make_federation()
        token = jwt.encode({'job': {'op': 'y'}, 'exp': int(time.time()) - 400, 'jti': 'a'}, 'geheim',
                           algorithm='HS256', headers={'kid': 'key1'})
        self.assertFalse(fed.handle_token(token)['success'])

    def test_require_crypt(self):
        fed, root = make_federation(require_crypt=True)
        plain = fed.codec.encode({'op': 'y'}, fed.keys['key1'])
        self.assertFalse(fed.handle_token(plain)['success'])
        enc = fed.codec.encode({'op': 'z'}, fed.keys['key1'], crypt=True)
        self.assertNotIn('"op"', json.dumps(jwt.decode(enc, options={'verify_signature': False})))
        self.assertTrue(fed.handle_token(enc)['success'])
        self.assertEqual(root.jobs, [{'op': 'z'}])

    def test_openssh_key(self):
        fed, root = make_federation(self.write_ssh_key())
        key = fed.keys['key2']
        self.assertEqual(key.algorithm, 'EdDSA')
        token = fed.codec.encode({'op': 'e'}, key, crypt=True)
        self.assertTrue(fed.handle_token(token)['success'])
        self.assertEqual(root.jobs, [{'op': 'e'}])

    def test_crypt_runner_key(self):
        import tempfile
        from cryptography.fernet import Fernet
        from nxrunner.system.crypt import CryptRunner
        with tempfile.NamedTemporaryFile(delete=False, suffix='.key') as f:
            f.write(Fernet.generate_key())
        crypt = CryptRunner(key_file=f.name)
        config = {'keys': {'k': {'type': 'crypt', 'runner': 'crypt'}}}
        fed = Federation(config=config, start=False)
        root = FakeRoot()
        root.get_runner = lambda name: crypt if name == 'crypt' else None
        fed.getRoot = lambda: root
        token = fed.codec.encode({'op': 'c'}, fed.keys['k'])
        claims = jwt.decode(token, options={'verify_signature': False})
        self.assertIn('enc', claims)
        self.assertEqual(crypt.decrypt_base64(claims['enc']), '{"op": "c"}')
        self.assertTrue(fed.handle_token(token)['success'])
        self.assertEqual(root.jobs, [{'op': 'c'}])
        plain = jwt.encode({'job': {'op': 'x'}, 'exp': int(time.time()) + 60, 'jti': 'p'},
                           fed.keys['k'].sign_key(), algorithm='HS256', headers={'kid': 'k'})
        self.assertFalse(fed.handle_token(plain)['success'])

    def test_crypt_runner_missing(self):
        fed = Federation(config={'keys': {'k': {'type': 'crypt', 'runner': 'nope'}}}, start=False)
        self.assertRaises(ValueError, fed.codec.encode, {'op': 'c'}, fed.keys['k'])

    def test_call_unknown_instance(self):
        fed, _ = make_federation()
        self.assertFalse(fed.call_op(instance='nope', job='{}')['success'])

    def test_federate_calls_matching_runners(self):
        from nxrunner.federation import Federated
        from nwebclient import runner as rr

        class Fr(Federated, rr.BaseJobExecutor):
            def __init__(self, t):
                super().__init__(t)
                self.seen = []

            def on_federated_instance(self, federation, instance):
                self.seen.append(instance.id)

        fed, root = make_federation()
        a, b = Fr('a'), Fr('b')
        root.loaded = lambda: [fed, a, b]
        fed.send_job = lambda inst, job, key_name='': {'success': True, 'types': ['a']}
        self.assertEqual(fed.federate(), {'192.168.178.78:7070': ['a']})
        self.assertEqual((a.seen, b.seen), (['192.168.178.78:7070'], []))


    def test_sync_switch(self):
        from nxrunner.federation import Federated
        from nwebclient import runner as rr

        class Fr(Federated, rr.BaseJobExecutor):
            def __init__(self, t):
                super().__init__(t)
                self.seen = []

            def on_federated_instance(self, federation, instance):
                self.seen.append(instance.id)

        fed, root = make_federation()
        a = Fr('a')
        root.loaded = lambda: [fed, a]
        root.get_runner = lambda name: a if name == 'a' else None
        fed.send_job = lambda inst, job, key_name='': {'success': True, 'types': ['a']}
        fed.set_sync_op(enabled='0')
        self.assertEqual(fed.federate(), {})
        self.assertEqual(fed.federated_runners_op(types='a')['types'], [])
        fed.set_sync_op(enabled='1')
        self.assertEqual(fed.federate(), {'192.168.178.78:7070': ['a']})
        html = fed.page({fed.type: 'settings'})
        self.assertIn('Einstellungen', str(html))
        self.assertIn('Abschalten', str(html))

    def test_config_by_type(self):
        args = {'meinfed': {'instances': [{'host': '10.0.0.1', 'port': 7000}],
                           'keys': {'k': {'type': 'v4_inner_secret', 'secret': 'x' * 32}}}}
        self.assertEqual(Federation(args=args, start=False).instances, {})
        fed = Federation(type='meinfed', args=args, start=False)
        self.assertIn('10.0.0.1:7000', fed.instances)
        self.assertEqual(list(fed.keys), ['k'])

    def test_default_v4_key(self):
        from unittest import mock
        with mock.patch('nxrunner.federation.v4_inner_secret', return_value='s' * 32):
            fed = Federation(config={}, start=False)
        self.assertEqual(list(fed.keys), ['v4'])
        with mock.patch('nxrunner.federation.v4_inner_secret', side_effect=ValueError('fehlt')):
            fed = Federation(config={}, start=False)
        self.assertEqual(fed.keys, {})

    def test_caller_registered(self):
        fed, _ = make_federation()
        token = fed.codec.encode({'op': 'y'}, fed.keys['key1'], issuer='laptop', port=7071)
        self.assertTrue(fed.handle_token(token, '10.0.0.7')['success'])
        inst = fed.instances['10.0.0.7:7071']
        self.assertEqual(inst.name, 'laptop')
        self.assertIsNotNone(inst.last_seen)
        fed.instances['192.168.178.78:7070'].name = 'rpi4'
        token = fed.codec.encode({'op': 'y'}, fed.keys['key1'], issuer='rpi4')
        fed.handle_token(token, '172.31.80.1')
        self.assertEqual(len(fed.instances), 2)
        self.assertIsNotNone(fed.instances['192.168.178.78:7070'].last_seen)

    def test_rejected_caller_not_registered(self):
        fed, _ = make_federation()
        token = TokenCodec({}).encode({'op': 'y'}, FederationKey('key1', secret='falsch'), port=7071)
        fed.handle_token(token, '10.0.0.8')
        self.assertNotIn('10.0.0.8:7071', fed.instances)

    def test_clock_skew_tolerated(self):
        fed, _ = make_federation()
        now = int(time.time())
        token = jwt.encode({'job': {'op': 'y'}, 'iat': now + 120, 'exp': now + 180, 'jti': 'skew'}, 'geheim',
                           algorithm='HS256', headers={'kid': 'key1'})
        self.assertTrue(fed.handle_token(token)['success'])

class DeploymentsFederationTest(unittest.TestCase):

    def make(self, send_to=None, remote=None):
        from nxrunner.projects.deployments import Deployments
        dep = Deployments(send_to=None)
        dep.send_to = send_to
        fed, _ = make_federation()
        fed.send_job = lambda inst, job, key_name='': remote
        return dep, fed, fed.instances['192.168.178.78:7070']

    def test_merge_new_and_newer(self):
        remote = {'success': True, 'send_to': False, 'hosts': [
            {'host': 'h1', 'ssh': 'pi@h1', 'mobile': True, 'remote': False, 'info': {'checked': 10}},
            {'host': 'h2', 'ssh': None, 'mobile': False, 'remote': True, 'info': {'checked': 5}}]}
        dep, fed, inst = self.make(remote=remote)
        dep.hostdb.save('h2', remote=True, info={'checked': 7})
        dep.on_federated_instance(fed, inst)
        self.assertEqual(dep.hostdb.get('h1')['ssh'], 'pi@h1')
        self.assertIn('h1', dep.hosts())
        self.assertEqual(dep.hostdb.get('h2')['info'], {'checked': 7})

    def test_skip_send_to(self):
        remote = {'success': True, 'send_to': True, 'hosts': [{'host': 'h1', 'info': {}}]}
        dep, fed, inst = self.make(remote=remote)
        dep.on_federated_instance(fed, inst)
        self.assertEqual(dep.hostdb.get('h1'), {})
        dep, fed, inst = self.make(send_to='http://x/', remote={**remote, 'send_to': False})
        dep.on_federated_instance(fed, inst)
        self.assertEqual(dep.hostdb.get('h1'), {})

    def test_export(self):
        dep, _, _ = self.make()
        dep.hostdb.save('h3', remote=True)
        res = dep.federation_hosts_op()
        self.assertFalse(res['send_to'])
        self.assertEqual([h['host'] for h in res['hosts']], ['h3'])


if __name__ == '__main__':
    unittest.main()
