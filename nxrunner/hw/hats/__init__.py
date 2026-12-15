"""
HATs fuer den Raspberry Pi

    Config (runners):
        lora_hat: nxrunner.hw.hats:WaveshareLoRaWanHat()
        respeaker_hat: nxrunner.hw.hats:Respeaker2MicHat()
"""
from nxrunner.hw.hats.base import PiHat, check_result, read_text, OK, WARN, ERROR, LEVEL_KIND
from nxrunner.hw.hats.waveshare import WaveshareLoRaWanHat
from nxrunner.hw.hats.respeaker import Respeaker2MicHat

__all__ = ['PiHat', 'WaveshareLoRaWanHat', 'Respeaker2MicHat', 'check_result', 'read_text',
           'OK', 'WARN', 'ERROR', 'LEVEL_KIND']
