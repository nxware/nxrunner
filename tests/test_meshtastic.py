import types
"""
Unittests fuer nxrunner.devices.meshtastic (Jobs ueber Port 370), ohne Funkhardware

    python -m unittest tests.test_meshtastic
"""
import base64
import os
import tempfile
import threading
import time
import unittest

from nwebclient import base
from nwebclient import runner as r
from nwebclient.runner import LazyDispatcher

from nxrunner.devices import meshtastic as m
from nxrunner.system.crypt import CryptRunner


class Recorder(r.BaseJobExecutor):
    def __init__(self, type='rec'):
        super().__init__(type)
        self.jobs = []

    def execute(self, data):
        self.jobs.append(dict(data))
        return self.success(value=data.get('x'), echo=data.get('pad', ''))


class FakeIface:
    """ Funkstrecke im Speicher: sendData liefert das Paket beim Partner ab """

    def __init__(self, num):
        self.num = num
        self.peer = None
        self.bot = None
        self.isConnected = threading.Event()
        self.isConnected.set()
        self.nodes = {}
        self.sent = []
        self.dests = []
        self.drop = False
        self.closed = False
        self.texts = []

    def close(self):
        self.closed = True

    def sendText(self, text, destinationId='^all', **kw):
        self.texts.append((text, destinationId))

    def sendData(self, data, destinationId='^all', portNum=None, **kw):
        assert len(data) <= m.MAX_PAYLOAD or data.startswith(m.TEST_MAGIC), len(data)
        self.sent.append(bytes(data))
        self.dests.append(destinationId)
        sent = types.SimpleNamespace(id=1000 * self.num + len(self.sent))   # wie MeshPacket der Bibliothek
        if self.drop:
            return sent
        packet = {'from': self.num, 'fromId': f'!{self.num:08x}', 'to': destinationId,
                  'decoded': {'portnum': portNum, 'payload': bytes(data)}}
        self.peer.bot.onReceive(packet, self.peer)
        return sent


def make_key(path):
    from cryptography.fernet import Fernet
    with open(path, 'wb') as f:
        f.write(Fernet.generate_key())


def wait_for(cond, timeout=5.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.02)
    return False


class MeshJobTestCase(unittest.TestCase):

    def tearDown(self):
        for bot in (self.a, self.b):
            bot._periodic_stop.set()

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.key_a = os.path.join(self.tmp, 'a.key')
        make_key(self.key_a)
        self.a, self.ia, self.rec_a = self.node(1, self.key_a)
        self.b, self.ib, self.rec_b = self.node(2, self.key_a)
        self.ia.peer, self.ib.peer = self.ib, self.ia

    def node(self, num, key):
        disp = LazyDispatcher()
        disp.add_runner(CryptRunner(key_file=key))
        rec = Recorder()
        disp.add_runner(rec)
        bot = m.MeshtasticBot(fragment_delay=0)
        disp.add_runner(bot)
        iface = FakeIface(num)
        iface.bot = bot
        bot.iface = iface
        return bot, iface, rec

    def test_type(self):
        self.assertEqual('mb', self.a.type)

    def test_roundtrip(self):
        res = self.a.execute(dict(type='mb', op='send', dest='!00000002', job='{"type": "rec", "x": 7}'))
        self.assertTrue(res['success'], res)
        self.assertEqual(1, res['fragments'])
        self.assertTrue(wait_for(lambda: self.a.sent_jobs[res['id']]['replies']))
        self.assertEqual([{'type': 'rec', 'x': 7}], self.rec_b.jobs)
        reply = self.a.sent_jobs[res['id']]['replies'][0]
        self.assertEqual('!00000002', reply['src'])
        self.assertEqual(7, reply['r']['value'])
        self.assertEqual([], self.rec_a.jobs)   # Ergebnis wird nicht als rec-Job ausgefuehrt

    def test_long_job_fragmented(self):
        pad = os.urandom(400).hex()            # 800 Zeichen, kaum komprimierbar
        res = self.a.send_job(dict(type='rec', x=1, pad=pad), dest=2)
        self.assertTrue(res['success'], res)
        self.assertGreater(res['fragments'], 2)
        self.assertTrue(wait_for(lambda: self.a.sent_jobs[res['id']]['replies']))
        self.assertEqual(pad, self.rec_b.jobs[0]['pad'])
        self.assertEqual(pad, self.a.sent_jobs[res['id']]['replies'][0]['r']['echo'])

    def test_too_large(self):
        self.a.max_fragments = 2
        res = self.a.send_job(dict(type='rec', pad=os.urandom(600).hex()), dest=2)
        self.assertFalse(res['success'])
        self.assertEqual([], self.ia.sent)

    def test_wrong_key_not_executed(self):
        key_c = os.path.join(self.tmp, 'c.key')
        make_key(key_c)
        c, ic, rec_c = self.node(3, key_c)
        ic.peer, self.ib.peer = self.ib, ic
        c.send_job(dict(type='rec', x=1), dest=2)
        time.sleep(0.3)
        self.assertEqual([], self.rec_b.jobs)
        self.assertEqual([], self.ib.sent)     # keine Antwort an Unbekannte

    def test_replay_ignored(self):
        self.ia.drop = True
        self.a.send_job(dict(type='rec', x=1), dest=2)
        self.assertTrue(wait_for(lambda: self.ia.sent))
        packet = {'from': 1, 'fromId': '!00000001', 'decoded': {'portnum': m.JOB_PORT, 'payload': self.ia.sent[0]}}
        self.b.onReceive(packet, self.ib)
        self.assertTrue(wait_for(lambda: self.rec_b.jobs))
        self.b.onReceive(packet, self.ib)
        time.sleep(0.3)
        self.assertEqual(1, len(self.rec_b.jobs))

    def test_too_old_rejected(self):
        self.b.max_age = 0.5
        self.ia.drop = True
        self.a.send_job(dict(type='rec', x=1), dest=2)
        self.assertTrue(wait_for(lambda: self.ia.sent))
        time.sleep(1.6)                          # Fernet-Zeitstempel hat Sekundenaufloesung
        self.b.onReceive({'from': 1, 'fromId': '!00000001',
                          'decoded': {'portnum': m.JOB_PORT, 'payload': self.ia.sent[0]}}, self.ib)
        time.sleep(0.3)
        self.assertEqual([], self.rec_b.jobs)

    def test_invalid_json_not_executed(self):
        token = self.a.crypt('encrypt_file', m.deflate(b'kein json'))
        import base64
        frags = m.split_fragments(base64.urlsafe_b64decode(token), 5)
        for f in frags:
            self.b.onReceive({'from': 1, 'fromId': '!00000001', 'decoded': {'portnum': m.JOB_PORT, 'payload': f}},
                             self.ib)
        time.sleep(0.3)
        self.assertEqual([], self.rec_b.jobs)
        self.assertEqual([], self.ib.sent)

    def test_packet_log_marks_bad_job(self):
        token = self.a.crypt('encrypt_file', m.deflate(b'kein json'))
        import base64
        frag = m.split_fragments(base64.urlsafe_b64decode(token), 7)[0]
        self.b.onReceive({'from': 1, 'fromId': '!00000001', 'decoded': {'portnum': m.JOB_PORT, 'payload': frag}},
                         self.ib)
        entry = self.b.packet_log[0]
        self.assertEqual('Job', entry['kind'])
        self.assertTrue(wait_for(lambda: entry['status'] == m.PACKET_ERROR))
        self.assertIn('nicht entschlüsselbar', entry['notes'][0])

    def test_packet_log_all_packets(self):
        self.b.onReceive({'from': 1, 'fromId': '!00000001', 'encrypted': 'AAAAAAAA'}, self.ib)
        self.b.onReceive({'fromId': '!00000001', 'decoded': {'portnum': 'TEXT_MESSAGE_APP', 'payload': b'\xff'}},
                         self.ib)
        self.b.onReceive({'fromId': '!00000001', 'decoded': {'portnum': 'PRIVATE_APP', 'payload': b'xx1'}}, self.ib)
        self.b.onReceive({'fromId': '!00000001', 'decoded': {'portnum': 'TEXT_MESSAGE_APP', 'payload': b'hi'},
                          'hopStart': 3, 'hopLimit': 1}, self.ib)
        self.b.onReceive({'fromId': '!00000002', 'decoded': {'portnum': 'ROUTING_APP', 'requestId': 42,
                          'routing': {'errorReason': 'NONE'}}}, self.ib)
        self.assertEqual(m.PACKET_OK, self.b.packet_log[0]['status'])
        self.b.packet_log.popleft()
        self.b.onReceive({'fromId': '!00000002', 'decoded': {'portnum': 'ROUTING_APP', 'requestId': 42,
                          'routing': {'errorReason': 'DUTY_CYCLE_LIMIT'}}}, self.ib)
        self.assertIn('DUTY_CYCLE_LIMIT', self.b.packet_log.popleft()['notes'][0])
        self.b.packet_errors -= 1
        log = list(self.b.packet_log)
        self.assertEqual([m.PACKET_OK, m.PACKET_WARN, m.PACKET_ERROR, m.PACKET_ERROR], [e['status'] for e in log])
        self.assertEqual(2, log[0]['hops'])
        self.assertEqual(6, log[3]['size'])
        self.assertEqual(2, self.b.packet_errors)
        from nwebclient import base
        p = base.Page()
        self.b.part_packets(p, {'filter': 'errors'})
        html = str(p)
        self.assertIn('nicht entschlüsselt', html)
        self.assertIn('UnicodeDecodeError', html)
        self.assertNotIn('hopStart', html)
        self.assertTrue(self.b.execute(dict(type='mb', op='clear_packets'))['success'])
        self.assertEqual(0, len(self.b.packet_log))

    def test_devices_shows_connection_and_disconnect(self):
        from nwebclient import base
        self.a.target = 'TCP meshnode'
        self.a.find_devices = lambda: []
        p = base.Page()
        self.a.part_devices(p)
        html = str(p)
        self.assertIn('Verbundenes Gerät', html)
        self.assertIn('meshnode', html)
        self.assertIn('Trennen', html)
        res = self.a.execute(dict(type='mb', op='disconnect'))
        self.assertTrue(res['success'], res)
        self.assertTrue(self.ia.closed)
        self.assertIsNone(self.a.iface)
        self.assertFalse(self.a.is_connected())
        p = base.Page()
        self.a.part_devices(p)
        self.assertNotIn('Trennen', str(p))
        self.assertFalse(self.a.execute(dict(type='mb', op='disconnect'))['success'])

    def add_periodic(self, bot=None, **kw):
        res = (bot or self.a).execute(dict(type='mb', op='add_periodic', **kw))
        self.assertTrue(res['success'], res)
        return (bot or self.a)._periodic_item(res['id'])

    def test_periodic_text(self):
        item = self.add_periodic(interval='600', mode='text', text='Hallo Mesh', dest='!00000002')
        res = self.a.execute(dict(type='mb', op='run_periodic', id=item['id']))
        self.assertTrue(res['success'], res)
        self.assertEqual([('Hallo Mesh', '!00000002')], self.ia.texts)
        self.assertEqual(1, item['count'])

    def test_periodic_job_field(self):
        item = self.add_periodic(interval=60, mode='job', job_type='rec', job_op='status', job_key='message',
                                 text='Status: {value}!')
        self.assertTrue(self.a.execute(dict(type='mb', op='run_periodic', id=item['id']))['success'])
        self.assertEqual('Status: ok!', self.ia.texts[-1][0])
        self.assertEqual({'type': 'rec', 'op': 'status'}, self.rec_a.jobs[-1])
        # ohne {value} wird der Wert angehaengt, Zahlen als JSON
        item = self.add_periodic(interval=60, mode='job', job_type='rec', job_op='status', job_key='success')
        self.a.run_periodic_item(item)
        self.assertEqual('true', self.ia.texts[-1][0])
        # fehlendes Feld: Fehler merken, nichts senden
        item = self.add_periodic(interval=60, mode='job', job_type='rec', job_op='status', job_key='nope')
        sent = len(self.ia.texts)
        self.assertFalse(self.a.run_periodic_item(item)['success'])
        self.assertIn('nope', item['last_error'])
        self.assertEqual(sent, len(self.ia.texts))

    def test_periodic_validation_toggle_remove(self):
        self.assertFalse(self.a.execute(dict(type='mb', op='add_periodic', interval=5, text='x'))['success'])
        self.assertFalse(self.a.execute(dict(type='mb', op='add_periodic', interval=60, text=''))['success'])
        self.assertFalse(self.a.execute(dict(type='mb', op='add_periodic', interval=60, mode='job'))['success'])
        item = self.add_periodic(interval=60, text='x')
        self.a.execute(dict(type='mb', op='toggle_periodic', id=item['id']))
        self.assertFalse(item['active'])
        self.a.execute(dict(type='mb', op='remove_periodic', id=item['id']))
        self.assertEqual([], self.a.periodic_items)

    def test_periodic_scheduled_and_saved(self):
        path = os.path.join(self.tmp, 'auto.json')
        self.a.automations_file = path
        item = self.add_periodic(interval=60, text='tick')
        item['next'] = 0  # sofort faellig
        self.assertTrue(wait_for(lambda: item['count'] >= 1, timeout=3))
        self.assertEqual('tick', self.ia.texts[0][0])
        self.assertGreater(item['next'], time.time() + 50)
        loaded = m.MeshtasticBot(automations_file=path)
        self.assertEqual([('tick', 60.0)], [(i['text'], i['interval']) for i in loaded.periodic_items])
        loaded._periodic_stop.set()

    def test_stop_periodic(self):
        self.assertTrue(self.a.execute(dict(type='mb', op='stop_periodic'))['success'])
        item = self.add_periodic(interval=60, text='tick')
        item['next'] = 0
        self.assertFalse(wait_for(lambda: item['count'] >= 1, timeout=1.5))
        self.assertEqual([], self.ia.texts)
        p = base.Page()
        self.a.part_ops(p)
        self.assertIn('angehalten', str(p))
        self.assertIn('fortsetzen', str(p))
        self.assertTrue(self.a.execute(dict(type='mb', op='resume_periodic'))['success'])
        self.assertTrue(wait_for(lambda: item['count'] >= 1, timeout=3))
        self.assertTrue(self.a.chat_send('manuell')['success'])     # manuelles Senden immer erlaubt

    def test_deactivate_automations(self):
        item = self.add_periodic(interval=3600, text='x')
        res = self.a.execute(dict(type='mb', op='deactivate_automations'))
        self.assertTrue(res['success'], res)
        self.assertFalse(item['active'])
        self.assertEqual(0, self.a.ops_status()['automations'])

    def test_automations_page(self):
        from nwebclient import base
        self.add_periodic(interval=3600, mode='job', job_type='rec', job_op='status', job_key='message')
        p = base.Page()
        self.a.part_automations(p)
        html = str(p)
        self.assertIn('Periodic', html)
        self.assertIn('1 h', html)
        self.assertIn('mb_periodic_type', html)
        self.assertIn('rec', html)

    def test_pages_render(self):
        from nwebclient import base
        res = self.a.send_job(dict(type='rec', x=3), dest=2)
        self.assertTrue(wait_for(lambda: self.a.sent_jobs[res['id']]['replies']))
        p = base.Page()
        self.a.part_jobs(p)
        self.assertIn('rec', str(p))
        p = base.Page()
        self.b.part_jobs(p)
        self.assertIn('Empfangene Jobs', str(p))


def make_photo(w=1600, h=1200, mode='RGB', fmt='PNG') -> bytes:
    """ Testbild mit Verlauf und Rauschen, damit die JPEG nicht trivial klein wird """
    import io
    from PIL import Image
    im = Image.linear_gradient('L').resize((w, h)).convert('RGB')
    noise = Image.effect_noise((w, h), 40).convert('RGB')
    im = Image.blend(im, noise, 0.3).convert(mode)
    out = io.BytesIO()
    im.save(out, fmt)
    return out.getvalue()


class MeshImageTestCase(unittest.TestCase):

    def setUp(self):
        self.a = m.MeshtasticBot(fragment_delay=0)
        self.b = m.MeshtasticBot(fragment_delay=0)
        self.ia, self.ib = FakeIface(1), FakeIface(2)
        self.ia.bot, self.ib.bot = self.a, self.b
        self.ia.peer, self.ib.peer = self.ib, self.ia
        self.a.iface, self.b.iface = self.ia, self.ib

    def test_prepare_image(self):
        import io
        from PIL import Image
        jpeg, size, q = m.prepare_image(make_photo(), quality=30)
        im = Image.open(io.BytesIO(jpeg))
        self.assertEqual((600, 450), im.size)
        self.assertEqual('JPEG', im.format)
        self.assertTrue(im.info.get('progressive') or im.info.get('progression'))
        self.assertNotIn('exif', im.info)

    def test_prepare_image_rgba_and_quality_reduction(self):
        big, _, _ = m.prepare_image(make_photo(mode='RGBA'), quality=90)
        small, _, q = m.prepare_image(make_photo(mode='RGBA'), quality=90, max_bytes=len(big) // 2)
        self.assertLess(q, 90)
        self.assertLess(len(small), len(big))

    def test_transfer(self):
        res = self.a.execute(dict(type='mb', op='send_image', dest=2,
                                  data='data:image/png;base64,' + base64.b64encode(make_photo()).decode()))
        self.assertTrue(res['success'], res)
        self.assertEqual(600, res['width'])
        self.assertGreater(res['fragments'], 1)
        entry = lambda: next(iter(self.b.received_images.values()), None)
        self.assertTrue(wait_for(lambda: entry() is not None and entry()['done']))
        self.assertEqual(self.a.sent_images[res['id']]['jpeg'], self.b.image_data(entry()))
        self.assertEqual(res['fragments'], self.a.sent_images[res['id']]['sent'])

    def test_partial_preview(self):
        sent = []
        orig = self.ia.sendData

        def half(data, destinationId='^all', portNum=None, **kw):
            sent.append(data)
            if len(sent) <= 4:
                orig(data, destinationId, portNum, **kw)
        self.ia.sendData = half
        res = self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: len(sent) == res['fragments']))
        e = next(iter(self.b.received_images.values()))
        self.assertFalse(e['done'])
        self.assertEqual(4, self.b.contiguous_parts(e))
        self.assertIsNotNone(m.preview_jpeg(self.b.image_data(e)))

    def lossy(self, drop):
        """ Bildpakete von a nach b verwerfen, drop(index, versuch) -> True = verlieren """
        orig, tries = self.ia.sendData, {}

        def send(data, destinationId='^all', portNum=None, **kw):
            body = data[len(m.IMAGE_MAGIC):]
            if data.startswith(m.IMAGE_MAGIC) and body[:1] == bytes([m.IMAGE_VERSION]):
                idx = m.IMAGE_HEADER.unpack(body[:m.IMAGE_HEADER.size])[2]
                tries[idx] = tries.get(idx, 0) + 1
                if drop(idx, tries[idx]):
                    return
            orig(data, destinationId, portNum, **kw)
        self.ia.sendData = send

    def image_entry(self):
        return next(iter(self.b.received_images.values()), None)

    def test_resend_recovers(self):
        self.b.image_resend_timeout = 0.3
        self.lossy(lambda idx, n: idx in (1, 2, 3, 7) and n == 1)   # nur beim ersten Versuch verloren
        res = self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: self.image_entry() is not None and self.image_entry()['done']))
        e = self.image_entry()
        self.assertEqual(1, e['rounds'])
        self.assertEqual(4, e['requested'])
        self.assertEqual(4, self.a.sent_images[res['id']]['resent'])
        self.assertEqual(self.a.sent_images[res['id']]['jpeg'], self.b.image_data(e))

    def test_small_loss_accepted(self):
        self.b.image_resend_timeout = 0.3
        photo = make_photo()                    # dasselbe Bild zweimal: make_photo rauscht zufaellig
        res = self.a.send_image(photo, dest=2)
        last = res['fragments'] - 1             # erstes Bild ohne Verlust, nur um die Paketzahl zu kennen
        self.assertTrue(wait_for(lambda: self.image_entry() is not None and self.image_entry()['done']))
        self.b.received_images.clear()
        self.lossy(lambda idx, n: idx == last)  # nur das letzte Paket fehlt: > 90 % nutzbar
        res = self.a.send_image(photo, dest=2)
        self.assertTrue(wait_for(lambda: self.image_entry() is not None and self.image_entry()['state'] == 'accepted'))
        self.assertEqual(0, self.image_entry()['rounds'])
        self.assertEqual(0, self.a.sent_images[res['id']]['resent'])

    def test_gives_up(self):
        self.b.image_resend_timeout = 0.2
        self.a.image_max_rounds = self.b.image_max_rounds = 2
        self.lossy(lambda idx, n: idx == 1)     # Paket 1 kommt nie an
        res = self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: self.image_entry() is not None
                                 and self.image_entry()['state'] == 'given_up'))
        self.assertEqual(2, self.image_entry()['rounds'])
        self.assertEqual(2, self.a.sent_images[res['id']]['resent'])
        self.assertEqual(1, self.b.contiguous_parts(self.image_entry()))

    def test_best_variant_after_giving_up(self):
        self.b.image_resend_timeout = 0.2
        self.a.image_max_rounds = self.b.image_max_rounds = 1
        self.lossy(lambda idx, n: idx in (5, 6))  # Pakete 5 und 6 kommen nie an, die spaeteren schon
        self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: self.image_entry() is not None
                                 and self.image_entry()['state'] == 'given_up' and 'variants' in self.image_entry()))
        e = self.image_entry()
        self.assertEqual(2, e['missing'])
        keys = [v[0] for v in e['variants']]
        self.assertEqual('combined', keys[0])                           # beste Variante zuerst
        self.assertIn('zeros', keys)
        page = base.Page()
        self.b.part_received_image(page, e, self.b.image_data(e))
        html = str(page)
        self.assertIn('Scans bis zur Lücke', html)
        self.assertIn('Andere Varianten', html)

    def test_cancel_running_transfer(self):
        self.a.fragment_delay = 0.1
        res = self.a.send_image(make_photo(), dest=2)
        entry = self.a.sent_images[res['id']]
        self.assertTrue(wait_for(lambda: entry['sent'] >= 2))
        self.assertTrue(self.a.execute(dict(type='mb', op='cancel_transfers'))['success'])
        self.assertTrue(wait_for(lambda: 'abgebrochen' in (entry.get('error') or '')))
        self.assertLess(entry['sent'], res['fragments'])
        self.assertTrue(wait_for(lambda: self.a.ops_status()['transfers'] == 0))

    def test_port_name_and_foreign_payload(self):
        # die Python-Bibliothek liefert bekannte Ports als Namen
        self.assertEqual(256, m.MeshtasticBot.portnum({'decoded': {'portnum': 'PRIVATE_APP'}}))
        res = self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: self.a.sent_images[res['id']]['sent'] == res['fragments']))
        # Paket einer anderen privaten App auf Port 256 wird ignoriert
        self.b.received_images.clear()
        self.b.onReceive({'from': 1, 'fromId': '!00000001',
                          'decoded': {'portnum': 'PRIVATE_APP', 'payload': b'\x01\x00\x05\x00\x00\x00\x03xyz'}},
                         self.ib)
        self.assertEqual(0, len(self.b.received_images))
        self.assertTrue(all(len(f) <= 227 for f in self.ia.sent))

    def test_routing_error_assigned_to_image(self):
        self.ia.drop = True
        res = self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: self.a.sent_images[res['id']]['sent'] == res['fragments']))
        for n in (1, 2):   # das Funkmodul lehnt die ersten beiden Pakete ab
            self.a.onReceive({'fromId': '!00000001', 'decoded': {'portnum': 'ROUTING_APP', 'requestId': 1000 + n,
                              'routing': {'errorReason': 'DUTY_CYCLE_LIMIT'}}}, self.ia)
        entry = self.a.sent_images[res['id']]
        self.assertEqual({'DUTY_CYCLE_LIMIT': 2}, entry['rejected'])
        self.assertIn(f"Bild {res['id']} Paket 2/", self.a.packet_log[0]['notes'][0])
        from nwebclient import base
        p = base.Page()
        self.a.part_images(p)
        self.assertIn('2 vom Funkmodul abgelehnt', str(p))

    def test_max_payload(self):
        self.a.max_payload = 120
        self.a.image_chunk = 120 - len(m.IMAGE_MAGIC) - m.IMAGE_HEADER.size
        res = self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: self.image_entry() is not None and self.image_entry()['done']))
        self.assertTrue(all(len(f) <= 120 for f in self.ia.sent))
        self.assertEqual(self.a.sent_images[res['id']]['jpeg'], self.b.image_data(self.image_entry()))
        bot = m.MeshtasticBot(max_payload=500)
        self.assertEqual(m.MAX_PAYLOAD, bot.max_payload)

    def test_size_test(self):
        res = self.a.execute(dict(type='mb', op='size_test', sizes='60, 227,300', delay=0))
        self.assertTrue(res['success'], res)
        self.assertEqual([60, 227, 233], res['sizes'])
        self.assertTrue(wait_for(lambda: len(self.b.packet_log) == 3))
        self.assertEqual(['Größentest'] * 3, [e['kind'] for e in self.b.packet_log])
        self.assertIn('60 Byte angekommen', self.b.packet_log[-1]['notes'])
        from nwebclient import base
        p = base.Page()
        self.b.part_packets(p)
        self.assertIn('Größentest senden', str(p))

    def test_direct_message_smaller(self):
        # Direktnachrichten verschluesselt die Firmware zusaetzlich per PKI: 12 Byte weniger je Paket
        res = self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: self.a.sent_images[res['id']]['sent'] == res['fragments']))
        self.assertEqual(m.MAX_PAYLOAD - m.PKC_OVERHEAD, max(len(f) for f in self.ia.sent))
        self.ia.sent.clear()
        res = self.a.send_image(make_photo(), dest='^all')
        self.assertTrue(wait_for(lambda: self.a.sent_images[res['id']]['sent'] == res['fragments']))
        self.assertEqual(m.MAX_PAYLOAD, max(len(f) for f in self.ia.sent))

    def test_broadcast_resend_to_all(self):
        self.b.image_resend_timeout = 0.3
        self.lossy(lambda idx, n: idx in (1, 2) and n == 1)
        res = self.a.send_image(make_photo(), dest='^all')
        self.assertTrue(wait_for(lambda: self.image_entry() is not None and self.image_entry()['done']))
        self.assertEqual(2, self.a.sent_images[res['id']]['resent'])
        self.assertEqual({'^all'}, set(self.ia.dests))     # auch die Nachsendung geht an alle

    def test_duty_cycle_pause_and_retry(self):
        # die Firmware meldet DUTY_CYCLE_LIMIT: Bot pausiert und sendet die abgelehnten Pakete danach erneut
        self.a.duty_pause = 0.4
        self.ia.drop = True
        res = self.a.send_image(make_photo(), dest='^all')
        count = res['fragments']
        self.assertTrue(wait_for(lambda: self.a.sent_images[res['id']]['sent'] == count))
        for n in (1, 2):
            self.a.onReceive({'from': 1, 'decoded': {'portnum': 'ROUTING_APP', 'requestId': 1000 + n,
                              'routing': {'errorReason': 'DUTY_CYCLE_LIMIT'}}}, self.ia)
        self.assertGreater(self.a.duty_wait(), 0)
        self.assertIn('erneut gesendet', self.a.packet_log[0]['notes'][0])
        time.sleep(0.2)
        self.assertEqual(count, len(self.ia.sent))          # waehrend der Pause nichts senden
        self.assertTrue(wait_for(lambda: len(self.ia.sent) == count + 2))
        self.assertEqual(self.ia.sent[:2], self.ia.sent[count:])
        self.assertEqual(2, self.a.duty_errors)
        self.assertEqual({'DUTY_CYCLE_LIMIT': 2}, self.a.sent_images[res['id']]['rejected'])

    def test_own_telemetry(self):
        self.ia.myInfo = types.SimpleNamespace(my_node_num=1)
        self.a.onReceive({'from': 1, 'fromId': '!00000001', 'decoded': {'portnum': 'TELEMETRY_APP',
                          'telemetry': {'localStats': {'airUtilTx': 4.5, 'channelUtilization': 2.0}}}}, self.ia)
        self.a.onReceive({'from': 2, 'decoded': {'portnum': 'TELEMETRY_APP',
                          'telemetry': {'localStats': {'airUtilTx': 9.9}}}}, self.ia)   # fremder Knoten
        self.assertEqual(4.5, self.a.radio_stats['localStats']['airUtilTx'])

    def test_radio_page(self):
        from nwebclient import base
        from google.protobuf import descriptor_pb2
        p = base.Page()
        self.a.part_radio(p)
        self.assertIn('nicht geladen', str(p))           # FakeIface ohne localNode
        lora = descriptor_pb2.FieldDescriptorProto(name='lora', type=9)   # beliebige Protobuf-Nachricht
        settings = types.SimpleNamespace(name='', uplink_enabled=False, downlink_enabled=False)
        self.ia.localNode = types.SimpleNamespace(localConfig=types.SimpleNamespace(lora=lora), channels=[
            types.SimpleNamespace(index=0, role='PRIMARY', settings=settings)])
        self.a.radio_stats['localStats'] = {'airUtilTx': 1.5, 'numPacketsTx': 9}
        p = base.Page()
        self.a.part_radio(p)
        html = str(p)
        for text in ('TYPE_STRING', 'PRIMARY', 'numPacketsTx', 'LONG_FAST', '2.12 s'):
            self.assertIn(text, html)

    def test_nodes_page(self):
        from nwebclient import base
        now = time.time()
        self.ia.nodes = {
            '!00000001': {'num': 1, 'user': {'id': '!00000001', 'longName': 'Ich', 'shortName': 'ich'}, 'lastHeard': now},
            '!00000002': {'num': 2, 'user': {'id': '!00000002', 'longName': 'Nah', 'shortName': 'nah',
                                             'hwModel': 'TLORA_V2_1_1P6'}, 'lastHeard': now - 300, 'snr': 9.5,
                          'hopsAway': 0, 'deviceMetrics': {'batteryLevel': 101},
                          'position': {'latitude': 51.2, 'longitude': 6.8}},
            '!00000003': {'num': 3, 'user': {'id': '!00000003', 'longName': 'Fern'}, 'lastHeard': now - 86400 * 3}}
        self.ia.myInfo = types.SimpleNamespace(my_node_num=1)
        p = base.Page()
        self.a.part_nodes(p)
        html = str(p)
        for text in ('Bekannte Knoten (3)', 'eigener', 'erreichbar', 'still', 'vor 5 min', 'vor 3 d', 'USB',
                     '51.20000, 6.80000', 'TLORA_V2_1_1P6'):
            self.assertIn(text, html)
        self.assertLess(html.index('Ich'), html.index('Nah'))  # zuletzt gehoert zuerst

    def test_text_message_listed(self):
        # echte Pakete enthalten zusaetzlich 'raw' (MeshPacket mit numerischem Port)
        raw = types.SimpleNamespace(decoded=types.SimpleNamespace(portnum=1))
        for packet in ({'decoded': {'portnum': 'TEXT_MESSAGE_APP', 'payload': b'hallo'}, 'fromId': '!00000001', 'raw': raw},
                       {'decoded': {'portnum': 'TEXT_MESSAGE_APP', 'payload': b'welt'}, 'fromId': '!00000001'}):
            self.b.onReceive(packet, self.ib)
        self.assertEqual(['welt', 'hallo'], [msg['text'] for msg in self.b.messages])

    def test_to_ranges(self):
        self.assertEqual([(2, 3), (9, 1)], m.to_ranges([2, 3, 4, 9]))
        self.assertEqual([], m.to_ranges([]))

    def test_invalid_image(self):
        res = self.a.execute(dict(type='mb', op='send_image', data=base64.b64encode(b'kein bild').decode()))
        self.assertFalse(res['success'])

    def test_page_renders(self):
        from nwebclient import base
        res = self.a.send_image(make_photo(), dest=2)
        self.assertTrue(wait_for(lambda: self.a.sent_images[res['id']]['sent'] == res['fragments']))
        for bot in (self.a, self.b):
            p = base.Page()
            bot.part_images(p)
            self.assertIn('data:image/jpeg;base64,', str(p))
            self.assertIn('image_data', str(p))


if __name__ == '__main__':
    unittest.main()
