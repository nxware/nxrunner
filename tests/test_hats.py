import os

from nwebclient import base as b

from nxrunner.hw.hats import WaveshareLoRaWanHat, OK, ERROR


def make_hat(tmp_path, **kwargs):
    hat = WaveshareLoRaWanHat(setup=False, **kwargs)
    hat.CONFIG_DIR = str(tmp_path / 'meshtasticd')
    hat.BOOT_CONFIGS = [str(tmp_path / 'config.txt')]
    hat.BOOT_CMDLINES = [str(tmp_path / 'cmdline.txt')]
    return hat


def test_hat_config_contains_pins_and_gps(tmp_path):
    cfg = make_hat(tmp_path).hat_config()
    assert 'Module: sx1262' in cfg
    assert 'DIO2_AS_RF_SWITCH: true' in cfg
    for line in ('CS: 21', 'IRQ: 16', 'Busy: 20', 'Reset: 18', 'SX126X_ANT_SW: 6', 'SerialPath: /dev/ttyS0'):
        assert line in cfg
    assert 'GPS:' not in make_hat(tmp_path, gps=False).hat_config()


def test_boot_config_setup(tmp_path):
    (tmp_path / 'config.txt').write_text("[all]\ndtparam=spi=on\n")
    hat = make_hat(tmp_path)
    assert hat.check_boot_config()['level'] == ERROR
    assert hat.setup_boot_config()
    assert hat.reboot_required
    text = (tmp_path / 'config.txt').read_text()
    assert text.count('dtparam=spi=on') == 1
    assert 'dtoverlay=spi0-0cs' in text and 'enable_uart=1' in text
    assert hat.check_boot_config()['level'] == OK
    assert not hat.setup_boot_config()


def test_hat_config_setup_and_conflicts(tmp_path):
    hat = make_hat(tmp_path)
    assert not hat.setup_hat_config()  # meshtasticd nicht installiert
    os.makedirs(hat.CONFIG_DIR)
    assert hat.setup_hat_config()
    assert hat.check_hat_config()['level'] == OK
    assert not hat.setup_hat_config()
    (tmp_path / 'meshtasticd' / 'config.d' / 'lora-other.yaml').write_text("Lora:\n  Module: sx1262\n")
    assert hat.check_conflicts()['level'] != OK


def test_page_and_signatures(tmp_path):
    hat = make_hat(tmp_path)
    hat.checks = [hat.check_boot_config(), hat.check_hat_config()]
    p = b.Page()
    hat.part_index(p)
    html = str(p)
    assert 'Einrichten' in html and 'title=' in html
    assert hat.execute({'op': 'check'})['checks']
