import time
import unittest

from nxrunner.devices import meshtastic_airtime as a


class AirtimeTestCase(unittest.TestCase):

    def test_lora_airtime(self):
        # LongFast, volles Paket (16 Kopf + 233 Data): ca. 2,1 s; ShortFast deutlich schneller
        self.assertAlmostEqual(2.115, a.lora_airtime(249, 11, 250, 5), places=2)
        self.assertLess(a.lora_airtime(249, 7, 250, 5), 0.3)
        budget = a.AirtimeBudget()
        self.assertGreater(budget.packet_airtime(213, direct=True), budget.packet_airtime(200))

    def test_unlimited_without_region(self):
        budget = a.AirtimeBudget()
        self.assertIsNone(budget.left())
        self.assertIsNone(budget.packets_left(225))
        self.assertIn('keine Begrenzung', budget.status())

    def test_budget_eu(self):
        budget = a.AirtimeBudget()
        budget.configure('EU_868', 'LONG_FAST')
        full = budget.left()
        self.assertAlmostEqual(360 * a.SAFETY, full)
        budget.update(5.0)                               # Telemetrie: 5 % der Stunde genutzt
        self.assertAlmostEqual(full - 180, budget.left())
        for _ in range(200):                             # eigene Sendungen ueberholen die Telemetrie
            budget.note(225)
        self.assertEqual(0, budget.packets_left(225))
        budget2 = a.AirtimeBudget(duty_cycle=10)
        budget2.mark_exhausted()
        self.assertEqual(0, budget2.left())

    def test_custom_and_old_telemetry(self):
        budget = a.AirtimeBudget(duty_cycle=1)
        budget.configure('US', preset='custom', params=(7, 125, 5))
        self.assertEqual('custom', budget.preset)
        budget.update(50)
        budget.air_util_time = time.time() - a.TELEMETRY_MAX_AGE - 1
        self.assertEqual(0, budget.telemetry_seconds())
