"""
Sendezeit (Airtime) von LoRa-Paketen fuer die Anzeige im MeshtasticBot.

Ob gesendet werden darf (Duty Cycle, im EU-868-Band 10 % je Stunde), entscheidet allein die Firmware des Knotens:
Sie lehnt Pakete mit DUTY_CYCLE_LIMIT ab, der Bot wartet dann (siehe MeshtasticBot.duty_limit_hit).
"""
import math

HEADER_LEN = 16             # Meshtastic-Paketkopf vor den verschluesselten Daten
DATA_OVERHEAD = 8           # Portnummer, Laengenfeld, bitfield im Data-Protobuf
PKC_OVERHEAD = 12           # PKI-Verschluesselung bei Direktnachrichten
PREAMBLE = 16               # Praeambel-Symbole bei Meshtastic

# Preset -> (Spreading Factor, Bandbreite kHz, Coding Rate 4/x)
PRESETS = {
    'SHORT_TURBO': (7, 500, 5), 'SHORT_FAST': (7, 250, 5), 'SHORT_SLOW': (8, 250, 5),
    'MEDIUM_FAST': (9, 250, 5), 'MEDIUM_SLOW': (10, 250, 5), 'LONG_TURBO': (11, 500, 8),
    'LONG_FAST': (11, 250, 5), 'LONG_MODERATE': (11, 125, 8), 'LONG_SLOW': (12, 125, 8),
    'VERY_LONG_SLOW': (12, 62.5, 8),
}
DEFAULT_PRESET = 'LONG_FAST'


def lora_airtime(length: int, sf: int, bw_khz: float, cr: int = 5, preamble: int = PREAMBLE) -> float:
    """ Sendezeit in s fuer length Byte auf der Luft (Semtech-Formel, expliziter Header, CRC an) """
    tsym = 2 ** sf / (bw_khz * 1000)
    de = 1 if tsym > 0.016 else 0                  # Low Data Rate Optimize
    symbols = 8 + max(math.ceil((8 * length - 4 * sf + 28 + 16) / (4 * (sf - 2 * de))) * cr, 0)
    return (preamble + 4.25 + symbols) * tsym


class LoraAirtime:
    """ Region und Modem-Einstellungen des Knotens, Sendezeit je Paket """

    def __init__(self):
        self.region = None
        self.preset = DEFAULT_PRESET
        self.params = PRESETS[DEFAULT_PRESET]

    def configure(self, region=None, preset=None, params=None):
        """ Region und Preset aus der LoRa-Konfiguration des Knotens; params = (sf, bw, cr) ohne Preset """
        self.region = region
        if preset in PRESETS:
            self.preset, self.params = preset, PRESETS[preset]
        elif params and all(params):
            self.preset, self.params = preset or 'custom', tuple(params)

    def packet_airtime(self, size: int, direct: bool = False) -> float:
        """ Sendezeit eines Pakets mit size Byte Nutzdaten (Port 256) """
        length = HEADER_LEN + DATA_OVERHEAD + size + (PKC_OVERHEAD if direct else 0)
        return lora_airtime(min(length, 255), *self.params)

    def status(self, size: int = 225) -> str:
        return f"{self.preset}, Region {self.region or 'unbekannt'}, {self.packet_airtime(size):.1f} s je volles Paket"
