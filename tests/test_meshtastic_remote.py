import base64
import io
import os
import tempfile
import unittest

from nwebclient import base
from nwebclient import runner as r
from nwebclient.runner import op

from tests.test_meshtastic import MeshJobTestCase, make_key, wait_for


def jpeg_bytes() -> bytes:
    from PIL import Image
    out = io.BytesIO()
    Image.linear_gradient('L').resize((160, 120)).convert('RGB').save(out, 'JPEG')
    return out.getvalue()


class FakeCam(r.BaseJobExecutor):
    def __init__(self, type='cam', fail=False):
        super().__init__(type)
        self.fail_snapshot = fail

    @op("Testbild", result={'success': 'bool', 'image': 'str'})
    def snapshot(self):
        if self.fail_snapshot:
            return self.fail("Kamera aus")
        return self.success(image=base64.b64encode(jpeg_bytes()).decode('ascii'))


class MeshRemoteTestCase(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        key = os.path.join(self.tmp, 'a.key')
        make_key(key)
        self.a, self.ia, _ = MeshJobTestCase.node(self, 1, key)
        self.b, self.ib, _ = MeshJobTestCase.node(self, 2, key)
        self.ia.peer, self.ib.peer = self.ib, self.ia
        self.disp_b = self.b.getParentClass(r.LazyDispatcher)

    def tearDown(self):
        for bot in (self.a, self.b):
            bot._periodic_stop.set()

    def add_cam(self, **kw):
        cam = FakeCam(**kw)
        self.disp_b.add_runner(cam)
        self.disp_b.get_runner(cam.type)
        return cam

    def test_runner_names(self):
        self.add_cam()
        res = self.a.request_runner_names(dest='!00000002')
        self.assertTrue(res['success'], res)
        self.assertTrue(wait_for(lambda: self.a.sent_jobs[res['id']]['replies']))
        reply = self.a.sent_jobs[res['id']]['replies'][0]['r']
        self.assertIn('cam', reply['runners'])
        self.assertEqual(['cam'], reply['image_sources'])

    def test_request_first_image_source(self):
        self.add_cam()
        res = self.a.request_image(dest='!00000002')
        self.assertTrue(res['success'], res)
        self.assertTrue(wait_for(lambda: any(e['done'] for e in self.a.received_images.values())))

    def test_unknown_runner_sends_text(self):
        self.add_cam()
        self.a.request_image(dest='!00000002', runner='nope')
        self.assertTrue(wait_for(lambda: self.ib.texts))
        text, dest = self.ib.texts[0]
        self.assertIn('nope nicht gefunden', text)
        self.assertEqual('!00000001', dest)

    def test_no_image_source_and_failing_camera(self):
        self.a.request_image(dest='!00000002')
        self.assertTrue(wait_for(lambda: self.ib.texts))
        self.assertIn('kein geladener Runner', self.ib.texts[0][0])
        self.add_cam(type='cam2', fail=True)
        self.a.request_image(dest='!00000002', runner='cam2')
        self.assertTrue(wait_for(lambda: len(self.ib.texts) >= 2))
        self.assertIn('Kamera aus', self.ib.texts[1][0])

    def test_broadcast_rejected(self):
        self.assertFalse(self.a.request_image(dest='^all')['success'])
        self.assertFalse(self.a.request_runner_names(dest='')['success'])

    def test_node_page(self):
        self.add_cam()
        self.ia.nodes = {'!00000002': {'num': 2, 'user': {'id': '!00000002', 'longName': 'Kamera', 'shortName': 'K'},
                                       'lastHeard': None}}
        res = self.a.request_runner_names(dest='!00000002')
        self.assertTrue(wait_for(lambda: self.a.sent_jobs[res['id']]['replies']))
        p = base.Page()
        self.a.part_node(p, {'node': '!00000002'})
        html = str(p)
        self.assertIn('Kamera (K)', html)
        self.assertIn('Bildquellen: cam', html)
        self.assertIn('Runner-Namen anfordern', html)
        self.assertIn('Empfangene Pakete', html)
        p = base.Page()
        self.a.part_nodes(p)
        self.assertIn('mb=node', str(p).replace('&amp;', '&'))
        p = base.Page()
        self.a.part_ops(p)
        self.assertIn('Bild anfordern', str(p))
