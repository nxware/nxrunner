"""
Sendezeit (Airtime) von LoRa-Paketen und Duty-Cycle-Budget fuer den MeshtasticBot.

Im EU-868-Band darf ein Knoten hoechstens 10 % einer Stunde senden, die Firmware lehnt weitere Pakete mit
DUTY_CYCLE_LIMIT ab. Das Budget wird geschaetzt aus
  - airUtilTx der eigenen Telemetrie (Prozent Sendezeit der letzten Stunde, kommt etwa jede Minute) und
  - der berechneten Sendezeit der Pakete, die der Bot selbst in der letzten Stunde uebergeben hat;
der groessere Wert zaehlt, da die Telemetrie nachlaeuft.
"""
import math
import threading
import time
from collections import deque

HOUR = 3600
HEADER_LEN = 16             # Meshtastic-Paketkopf vor den verschluesselten Daten
DATA_OVERHEAD = 8           # Portnummer, Laengenfeld, bitfield im Data-Protobuf
PKC_OVERHEAD = 12           # PKI-Verschluesselung bei Direktnachrichten
PREAMBLE = 16               # Praeambel-Symbole bei Meshtastic
SAFETY = 0.9                # nur 90 % des Budgets einplanen
EXHAUSTED_HOLD = 120        # s nach DUTY_CYCLE_LIMIT gilt das Budget als erschoepft
TELEMETRY_MAX_AGE = 600     # s, aeltere Telemetrie wird ignoriert

# Preset -> (Spreading Factor, Bandbreite kHz, Coding Rate 4/x)
PRESETS = {
    'SHORT_TURBO': (7, 500, 5), 'SHORT_FAST': (7, 250, 5), 'SHORT_SLOW': (8, 250, 5),
    'MEDIUM_FAST': (9, 250, 5), 'MEDIUM_SLOW': (10, 250, 5), 'LONG_TURBO': (11, 500, 8),
    'LONG_FAST': (11, 250, 5), 'LONG_MODERATE': (11, 125, 8), 'LONG_SLOW': (12, 125, 8),
    'VERY_LONG_SLOW': (12, 62.5, 8),
}
DEFAULT_PRESET = 'LONG_FAST'
DUTY_REGIONS = {'EU_433': 10, 'EU_868': 10}     # Prozent, andere Regionen ohne Begrenzung


def lora_airtime(length: int, sf: int, bw_khz: float, cr: int = 5, preamble: int = PREAMBLE) -> float:
    """ Sendezeit in s fuer length Byte auf der Luft (Semtech-Formel, expliziter Header, CRC an) """
    tsym = 2 ** sf / (bw_khz * 1000)
    de = 1 if tsym > 0.016 else 0                  # Low Data Rate Optimize
    symbols = 8 + max(math.ceil((8 * length - 4 * sf + 28 + 16) / (4 * (sf - 2 * de))) * cr, 0)
    return (preamble + 4.25 + symbols) * tsym


class AirtimeBudget:

    def __init__(self, duty_cycle=None):
        """ :param duty_cycle: erlaubte Sendezeit in Prozent, None = aus der Region (EU 10 %, sonst unbegrenzt) """
        self.duty_cycle = None if duty_cycle is None else float(duty_cycle)
        self.region = None
        self.preset = DEFAULT_PRESET
        self.params = PRESETS[DEFAULT_PRESET]
        self.air_util_tx = None
        self.air_util_time = None
        self.exhausted_at = None
        self._log = deque()                         # (Zeitpunkt, Sendezeit s) eigener Pakete
        self._lock = threading.Lock()

    def configure(self, region=None, preset=None, params=None):
        """ Region und Preset aus der LoRa-Konfiguration des Knotens; params = (sf, bw, cr) ohne Preset """
        self.region = region
        if preset in PRESETS:
            self.preset, self.params = preset, PRESETS[preset]
        elif params and all(params):
            self.preset, self.params = preset or 'custom', tuple(params)

    def limit(self):
        """ erlaubte Sendezeit in Prozent oder None (unbegrenzt) """
        return self.duty_cycle if self.duty_cycle is not None else DUTY_REGIONS.get(self.region)

    def packet_airtime(self, size: int, direct: bool = False) -> float:
        """ Sendezeit eines Pakets mit size Byte Nutzdaten (Port 256) """
        length = HEADER_LEN + DATA_OVERHEAD + size + (PKC_OVERHEAD if direct else 0)
        return lora_airtime(min(length, 255), *self.params)

    def note(self, size: int, direct: bool = False):
        with self._lock:
            self._log.append((time.time(), self.packet_airtime(size, direct)))

    def update(self, air_util_tx):
        """ airUtilTx (Prozent) aus der Telemetrie des eigenen Knotens """
        self.air_util_tx, self.air_util_time = float(air_util_tx), time.time()

    def mark_exhausted(self):
        self.exhausted_at = time.time()

    def own_seconds(self) -> float:
        now = time.time()
        with self._lock:
            while self._log and now - self._log[0][0] > HOUR:
                self._log.popleft()
            return sum(t for _, t in self._log)

    def telemetry_seconds(self) -> float:
        if self.air_util_tx is None or time.time() - self.air_util_time > TELEMETRY_MAX_AGE:
            return 0.0
        return self.air_util_tx / 100 * HOUR

    def used(self) -> float:
        """ geschaetzte Sendezeit der letzten Stunde in s """
        return max(self.own_seconds(), self.telemetry_seconds())

    def left(self):
        """ noch verfuegbare Sendezeit in s, None = unbegrenzt """
        limit = self.limit()
        if limit is None:
            return None
        if self.exhausted_at is not None and time.time() - self.exhausted_at < EXHAUSTED_HOLD:
            return 0.0
        return max(0.0, limit / 100 * HOUR * SAFETY - self.used())

    def packets_left(self, size: int, direct: bool = False):
        """ wie viele Pakete mit size Byte noch ins Budget passen, None = unbegrenzt """
        left = self.left()
        return None if left is None else int(left // self.packet_airtime(size, direct))

    def status(self, size: int = 225) -> str:
        """ Kurzbeschreibung fuer die Oberflaeche """
        text = f"{self.preset}, {self.packet_airtime(size):.1f} s je volles Paket"
        limit = self.limit()
        if limit is None:
            return f"{text}, keine Begrenzung (Region {self.region or 'unbekannt'})"
        tele = '' if self.air_util_tx is None else f", Telemetrie {self.air_util_tx:.1f} %"
        return (f"{text}; {self.region or 'Limit'} {limit:g} %: genutzt ca. {self.used() / HOUR * 100:.1f} %{tele}, "
                f"frei ca. {int(self.left())} s ≈ {self.packets_left(size)} volle Pakete")
