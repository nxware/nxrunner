import unittest

from nxrunner.devices import meshtastic_airtime as a


class AirtimeTestCase(unittest.TestCase):

    def test_lora_airtime(self):
        # LongFast, volles Paket (16 Kopf + 233 Data): ca. 2,1 s; ShortFast deutlich schneller
        self.assertAlmostEqual(2.115, a.lora_airtime(249, 11, 250, 5), places=2)
        self.assertLess(a.lora_airtime(249, 7, 250, 5), 0.3)
        airtime = a.LoraAirtime()
        self.assertGreater(airtime.packet_airtime(213, direct=True), airtime.packet_airtime(200))

    def test_configure(self):
        airtime = a.LoraAirtime()
        airtime.configure('EU_868', 'SHORT_FAST')
        self.assertEqual((7, 250, 5), airtime.params)
        self.assertIn('Region EU_868', airtime.status())
        airtime.configure('US', preset='custom', params=(9, 125, 5))
        self.assertEqual(('custom', (9, 125, 5)), (airtime.preset, airtime.params))
        airtime.configure('US', preset='custom', params=(0, 0, 0))    # unvollstaendig: bleibt
        self.assertEqual((9, 125, 5), airtime.params)
