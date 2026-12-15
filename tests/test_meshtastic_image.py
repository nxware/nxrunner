import io
import unittest

from nxrunner.devices import meshtastic_image as mi


def progressive_jpeg(w=320, h=240) -> bytes:
    from PIL import Image, ImageDraw
    im = Image.linear_gradient('L').resize((w, h)).convert('RGB')
    d = ImageDraw.Draw(im)
    d.ellipse((40, 40, 160, 160), fill=(240, 200, 40))
    d.rectangle((180, 60, 290, 200), fill=(200, 40, 40))
    noise = Image.effect_noise((w, h), 30).convert('RGB')
    im = Image.blend(im, noise, 0.15)
    out = io.BytesIO()
    im.save(out, 'JPEG', quality=40, progressive=True, optimize=True)
    return out.getvalue()


def split(data: bytes, chunk: int) -> dict:
    return {i: data[i * chunk:(i + 1) * chunk] for i in range((len(data) + chunk - 1) // chunk)}


class MeshImageStrategiesTestCase(unittest.TestCase):

    def setUp(self):
        self.jpeg = progressive_jpeg()
        self.chunk = 216
        self.parts = split(self.jpeg, self.chunk)

    def test_segments_complete_jpeg(self):
        segs = mi.jpeg_segments(self.jpeg)
        scans = [s for s in segs if s[0] == mi.SOS]
        self.assertGreater(len(scans), 3)                 # progressive: mehrere Scans
        self.assertEqual(len(self.jpeg) - 2, segs[-1][2])  # letzter Scan endet vor EOI

    def test_filled_bytes(self):
        parts = {0: b'xy', 2: b'zz'}
        data, gaps = mi.filled_bytes(parts, 2)
        self.assertEqual(b'xy\x00\x00zz', data)
        self.assertEqual([(2, 4)], gaps)
        self.assertEqual((b'', []), mi.filled_bytes({1: b'ab'}, 2))

    def test_without_gaps_skip_keeps_everything(self):
        out = mi.skip_broken_scans(self.jpeg, [])
        self.assertEqual(self.jpeg, out)

    def test_variants_best_first(self):
        n = len(self.parts)
        parts = {i: v for i, v in self.parts.items() if i != n // 2}
        variants = mi.partial_variants(parts, n, self.chunk)
        keys = [v[0] for v in variants]
        self.assertEqual('combined', keys[0])
        self.assertEqual([k for k, _, _ in mi.STRATEGIES if k in keys], keys)
        for _, _, _, jpeg in variants:
            self.assertTrue(jpeg.startswith(mi.SOI))

    def test_refinement_needs_base(self):
        levels = mi.CoefficientLevels()
        self.assertFalse(levels.usable((1,), 1, 63, 2))
        levels.apply((1,), 1, 5, 2)
        levels.apply((1,), 6, 63, 2)
        self.assertTrue(levels.usable((1,), 1, 63, 2))   # Verfeinerung ueber zwei getrennte Grund-Scans
        self.assertFalse(levels.usable((1,), 1, 63, 1))
