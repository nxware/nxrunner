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


class FakeDispatcher:
    def __init__(self, runners=None):
        self.runners = dict(runners or {})

    def get_runner(self, type):
        return self.runners.get(type)

    def get_runner_by_class(self, cls_name):
        return [x for x in self.runners.values() if x.__class__.__name__ == cls_name]

    def add_runner(self, runner):
        self.runners[runner.type] = runner


def test_create_bot(tmp_path, monkeypatch):
    import sys
    import types
    hat = make_hat(tmp_path, bot_type='mesh', bot_args={'duty_pause': 5})
    d = FakeDispatcher()
    monkeypatch.setattr(hat, 'dispatcher', lambda: d)
    monkeypatch.setattr(hat, 'api_reachable', lambda timeout=1.0: False)
    assert not hat.create_bot()['success']  # API nicht erreichbar
    assert d.runners == {}

    class MeshtasticBot:
        def __init__(self, host=None, **kwargs):
            self.type, self.host, self.kwargs = 'mb', host, kwargs
    monkeypatch.setitem(sys.modules, 'nxrunner.devices.meshtastic',
                        types.SimpleNamespace(MeshtasticBot=MeshtasticBot))
    monkeypatch.setattr(hat, 'api_reachable', lambda timeout=1.0: True)
    res = hat.create_bot()
    assert res['success'] and res['bot_type'] == 'mesh'
    bot = d.runners['mesh']
    assert bot.host == 'localhost' and bot.kwargs == {'duty_pause': 5}
    assert hat.create_bot()['bot_type'] == 'mesh'  # vorhanden, nicht doppelt
    assert len(d.runners) == 1
    assert 'type=mesh' in hat.bot_link()


def test_remedy_buttons(tmp_path):
    hat = make_hat(tmp_path)
    from nxrunner.hw.hats import check_result
    hat.checks = [check_result("meshtasticd", ERROR, "fehlt", "installieren", 'install_meshtasticd'),
                  hat.check_hat_config()]
    p = b.Page()
    hat.part_index(p)
    html = str(p)
    assert 'meshtasticd installieren' in html and 'install_meshtasticd' in html
    assert 'Paketquelle' in html  # Tooltip
    assert "op&quot;: &quot;setup" in html or '"op": "setup"' in html


def test_ok_check_has_no_action():
    from nxrunner.hw.hats import check_result
    assert check_result("x", OK, "gut", "", 'setup')['action'] is None


def test_apt_dist(tmp_path, monkeypatch):
    import nxrunner.hw.hats as hats
    hat = make_hat(tmp_path)
    monkeypatch.setattr(hats, 'read_text', lambda path, default='': 'NAME="Debian GNU/Linux"\nVERSION_ID="12"\n')
    assert hat.apt_dist() == 'Debian_12'
    monkeypatch.setattr(hats, 'read_text', lambda path, default='': 'NAME="Raspbian GNU/Linux"\nVERSION_ID="13"\n')
    assert hat.apt_dist() == 'Raspbian_13'


def test_install_meshtasticd_steps(tmp_path, monkeypatch):
    hat = make_hat(tmp_path, bot=False)
    cmds, files = [], {}
    monkeypatch.setattr(hat, 'apt_dist', lambda: 'Debian_12')
    monkeypatch.setattr(hat, 'write_file', lambda path, content: files.setdefault(path, content) is not None)
    monkeypatch.setattr(hat, 'run_cmd', lambda cmd, root=False, input=None, timeout=20: (cmds.append(cmd), (0, ''))[1])
    monkeypatch.setattr(hat, 'setup_all', lambda: None)
    hat.install_meshtasticd_steps()
    assert files['/etc/apt/sources.list.d/network:Meshtastic:beta.list'] == \
        'deb http://download.opensuse.org/repositories/network:/Meshtastic:/beta/Debian_12/ /\n'
    assert 'network:Meshtastic:beta/Debian_12/Release.key' in cmds[0][2]
    assert cmds[1] == ['apt-get', 'update']
    assert 'apt-get install -y meshtasticd' in cmds[2][2]
