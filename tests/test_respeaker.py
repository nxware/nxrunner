import array
import os
import wave
import xml.etree.ElementTree as ET

import pytest
from nwebclient import base as b

from nxrunner.hw.hats import Respeaker2MicHat, respeaker, OK, WARN, ERROR

CARDS = """ 0 [vc4hdmi        ]: vc4-hdmi - vc4-hdmi
                      vc4-hdmi
 1 [seeed2micvoicec]: simple-card - seeed2micvoicec
                      seeed2micvoicec
"""


class FakeMixer:
    """ ersetzt run_cmd: amixer mit Zustand, andere Befehle werden nur gemerkt """

    def __init__(self, default='off'):
        self.values, self.default, self.cmds = {}, default, []

    def __call__(self, cmd, root=False, input=None, timeout=20):
        self.cmds.append(cmd)
        if cmd[0] == 'amixer':
            name = cmd[-2 if 'cset' in cmd else -1].split('=', 1)[1]
            if 'cset' in cmd:
                self.values[name] = cmd[-1]
            v = self.values.get(name, self.default)
            return 0, f"numid=1,iface=MIXER,name='{name}'\n  ; type=BOOLEAN,access=rw------,values=2\n  : values={v},{v}"
        return 0, ''


@pytest.fixture
def hat(tmp_path, monkeypatch):
    hat = Respeaker2MicHat(setup=False)
    (tmp_path / 'boot' / 'overlays').mkdir(parents=True)
    (tmp_path / 'boot' / 'config.txt').write_text("dtparam=audio=on\n[cm5]\ndtoverlay=dwc2\n")
    hat.BOOT_CONFIGS = [str(tmp_path / 'boot' / 'config.txt')]
    hat.ASOUND = hat.SND_DEV = str(tmp_path)
    hat.I2C_DEVICE = str(tmp_path / '1-001a')
    hat.SPI_DEVICE = str(tmp_path / 'spidev0.0')
    hat.test_file = str(tmp_path / 'test.wav')
    hat.run_cmd = FakeMixer()
    monkeypatch.setattr(respeaker.WaveshareLoRaWanHat, 'CONFIG_DIR', str(tmp_path / 'meshtasticd'))
    return hat


def config(hat):
    with open(hat.BOOT_CONFIGS[0]) as f:
        return f.read()


def install_overlay(hat):
    with open(hat.overlay_path(), 'w') as f:
        f.write('x')


def add_card(tmp_path):
    (tmp_path / 'cards').write_text(CARDS)


def test_boot_config_only_with_overlay(hat):
    assert not hat.setup_boot()['success']
    assert hat.OVERLAY not in config(hat)
    install_overlay(hat)
    assert hat.setup_boot()['success'] and hat.reboot_required
    lines = config(hat).splitlines()
    assert 'dtoverlay=respeaker-2mic-v1_0' in lines and 'dtparam=spi=on' in lines
    assert '[all]' in lines[lines.index('[cm5]'):lines.index('dtoverlay=respeaker-2mic-v1_0')]
    assert hat.check_boot_config()['level'] == OK
    assert not hat.setup_boot_config()


def test_conflicts(hat, tmp_path):
    install_overlay(hat)
    assert hat.check_conflicts()['level'] == OK
    with open(hat.BOOT_CONFIGS[0], 'a') as f:
        f.write("dtoverlay=wm8960-soundcard\n")
    assert hat.check_conflicts()['level'] == ERROR
    assert not hat.setup_boot()['success']
    (tmp_path / 'boot' / 'config.txt').write_text("")
    (tmp_path / 'meshtasticd' / 'config.d').mkdir(parents=True)
    (tmp_path / 'meshtasticd' / 'config.d' / 'waveshare-lorawan-hat.yaml').write_text("Lora:\n")
    assert 'LoRaWAN' in hat.check_conflicts()['message']


def test_next_step_until_card_is_present(hat, tmp_path):
    assert hat.check_soundcard()['action'] == 'install_overlay'
    install_overlay(hat)
    assert hat.check_soundcard()['action'] == 'setup_boot'
    hat.setup_boot_config()
    assert hat.check_soundcard()['action'] == 'reboot' and hat.check_codec()['action'] == 'reboot'
    (tmp_path / '1-001a').mkdir()
    assert '0x18' in hat.check_codec()['hint']  # Overlay geladen, Codec antwortet nicht: v2?
    (tmp_path / '1-001a' / 'driver').mkdir()
    add_card(tmp_path)
    assert hat.check_codec()['level'] == OK
    assert hat.card_index() == 1 and hat.check_soundcard()['level'] == OK


def test_install_overlay_steps(hat, monkeypatch):
    monkeypatch.setattr(respeaker.shutil, 'which', lambda exe: '/usr/bin/' + exe)
    hat.install_overlay_steps()
    dtc, cp = hat.run_cmd.cmds[:2]
    assert dtc[0] == 'dtc' and '-@' in dtc and os.path.isfile(dtc[-1])
    assert cp[0] == 'cp' and cp[2] == hat.overlay_path() and hat.reboot_required


def test_mixer_only_set_while_switched_off(hat, tmp_path):
    assert hat.check_mixer()['level'] == WARN
    add_card(tmp_path)
    assert hat.check_mixer()['action'] == 'setup_mixer'
    hat.boot_setup_enabled = False
    hat.setup_all()
    assert hat.check_mixer()['level'] == OK
    assert hat.run_cmd.values['Capture Volume'] == '39'
    assert ['alsactl', 'store', hat.CARD] in hat.run_cmd.cmds
    assert hat.set_volume(capture='20')['success']
    hat.setup_all()  # vom Nutzer gesetzter Pegel bleibt
    assert hat.run_cmd.values['Capture Volume'] == '20'
    assert not hat.set_volume(capture='64')['success'] and not hat.set_volume()['success']


def test_record_test_reports_peaks(hat):
    def run_cmd(cmd, **kwargs):
        with wave.open(cmd[-1], 'wb') as f:
            f.setnchannels(2)
            f.setsampwidth(2)
            f.setframerate(16000)
            f.writeframes(array.array('h', [16384, 0, -100, 0]).tobytes())
        return 0, ''
    hat.run_cmd = run_cmd
    res = hat.record_test(1)
    assert res['peaks'] == [50.0, 0.0] and 'stumm' in res['message']
    assert not hat.record_test(31)['success']


class FakeDispatcher:
    def __init__(self):
        self.runners = {}

    def get_runner(self, type):
        return self.runners.get(type)

    def get_runner_by_class(self, name):
        return [x for x in self.runners.values() if x.__class__.__name__ == name]

    def add_runner(self, runner):
        self.runners[runner.type] = runner


def test_connect_runner(hat, monkeypatch):
    d = FakeDispatcher()
    monkeypatch.setattr(hat, 'dispatcher', lambda: d)
    assert not hat.soundcard_runners()['runners'][0]['loaded']
    assert hat.connect_runner()['runner_type'] == 'morse_soundcard'
    assert d.runners['morse_soundcard'].device == hat.CARD
    assert hat.soundcard_runners()['runners'][0]['connected']
    d.runners['morse_soundcard'].device = 'USB'
    assert not hat.soundcard_runners()['runners'][0]['connected']
    assert hat.connect_runner()['success'] and len(d.runners) == 1
    assert hat.soundcard_runners()['runners'][0]['connected']
    assert not hat.connect_runner('gibtsnicht')['success']


def test_pages(hat, tmp_path, monkeypatch):
    add_card(tmp_path)
    monkeypatch.setattr(hat, 'dispatcher', lambda: None)
    hat.checks = [hat.check_overlay()]
    for part, text in ((hat.part_index, 'Overlay installieren'), (hat.part_audio, 'rs_capture'),
                       (hat.part_runners, 'MorseSoundcard'), (hat.part_pins, '<svg'), (hat.part_messages, 'Meldungen')):
        p = b.Page()
        part(p)
        assert text in str(p) and 'page_nav' in str(p)


def test_schematic_shows_connector_gpios():
    root = ET.parse(Respeaker2MicHat.SCHEMATIC).getroot()
    texts = ' '.join(root.itertext())
    for text in ('GPIO 3 (Stift 5)', 'GPIO 2 (Stift 3)', 'GPIO 12 (Stift 32)', 'GPIO 13 (Stift 33)', 'SPK_RP'):
        assert text in texts
