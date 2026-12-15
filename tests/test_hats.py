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
    from nxrunner.hw.hats import waveshare
    hat = make_hat(tmp_path)
    monkeypatch.setattr(waveshare, 'read_text', lambda path, default='': 'NAME="Debian GNU/Linux"\nVERSION_ID="12"\n')
    assert hat.apt_dist() == 'Debian_12'
    monkeypatch.setattr(waveshare, 'read_text', lambda path, default='': 'NAME="Raspbian GNU/Linux"\nVERSION_ID="13"\n')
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


class FakeEnum:
    def __init__(self, *names):
        self.names = list(names)

    def Name(self, value):
        return self.names[value]

    def Value(self, name):
        if name not in self.names:
            raise ValueError(f"unbekannt: {name}")
        return self.names.index(name)


def fake_meshtastic(monkeypatch):
    import sys
    import types
    lora = types.SimpleNamespace(RegionCode=FakeEnum('UNSET', 'US', 'EU_433', 'EU_868'),
                                 ModemPreset=FakeEnum('LONG_FAST', 'LONG_SLOW', 'VERY_LONG_SLOW', 'MEDIUM_SLOW'))
    config_pb2 = types.SimpleNamespace(Config=types.SimpleNamespace(LoRaConfig=lora))
    protobuf = types.SimpleNamespace(config_pb2=config_pb2)
    monkeypatch.setitem(sys.modules, 'meshtastic', types.SimpleNamespace(protobuf=protobuf))
    monkeypatch.setitem(sys.modules, 'meshtastic.protobuf', protobuf)


class FakeNode:
    def __init__(self, **lora):
        import types
        values = dict(region=0, modem_preset=0, tx_power=0, hop_limit=3, use_preset=True)
        values.update(lora)
        self.localConfig = types.SimpleNamespace(lora=types.SimpleNamespace(**values))
        self.written = []
        self.owner = None

    def writeConfig(self, name):
        self.written.append(name)

    def setOwner(self, long_name=None, short_name=None):
        self.owner = (long_name, short_name)


class FakeIface:
    def __init__(self, **lora):
        self.localNode = FakeNode(**lora)

    def getMyUser(self):
        return {'id': '!eb062aa3', 'longName': 'Meshtastic 2aa3', 'shortName': '2aa3'}


def test_lora_changes(tmp_path, monkeypatch):
    fake_meshtastic(monkeypatch)
    hat = make_hat(tmp_path)
    assert hat.lora_changes(tx_power='10', modem_preset='long_fast', hop_limit='', region='EU_868') == \
        {'tx_power': 10, 'modem_preset': 0, 'region': 3}
    assert hat.lora_changes() == {}
    for bad in (dict(tx_power='40'), dict(hop_limit='9'), dict(modem_preset='TURBO_X')):
        try:
            hat.lora_changes(**bad)
            assert False, bad
        except ValueError:
            pass


def test_lora_defaults_only_on_default_values(tmp_path, monkeypatch):
    fake_meshtastic(monkeypatch)
    hat = make_hat(tmp_path, region='EU_868')
    iface = FakeIface()
    hat.apply_lora_defaults(iface)
    assert iface.localNode.localConfig.lora.tx_power == 10
    assert iface.localNode.localConfig.lora.region == 3
    assert iface.localNode.written == ['lora']
    iface = FakeIface(tx_power=17)  # vom Nutzer gesetzt -> bleibt
    iface.localNode.localConfig.lora.region = 1
    hat.apply_lora_defaults(iface)
    assert iface.localNode.localConfig.lora.tx_power == 17 and iface.localNode.written == []


def test_settings_page_and_ops(tmp_path, monkeypatch):
    fake_meshtastic(monkeypatch)
    hat = make_hat(tmp_path)
    iface = FakeIface(tx_power=10, region=3)
    monkeypatch.setattr(hat, 'with_iface', lambda fn: fn(iface))
    p = b.Page()
    hat.part_settings(p)
    html = str(p)
    assert 'page_nav' in html and 'Einstellungen' in html and 'hat_tx_power' in html
    assert '!eb062aa3' in html and 'MAX_RETRANSMIT' in html
    assert hat.set_lora(tx_power='12')['success']
    assert iface.localNode.localConfig.lora.tx_power == 12
    assert not hat.set_lora()['success']
    assert hat.set_owner('rpiz HAT', 'HAT')['success'] and iface.localNode.owner == ('rpiz HAT', 'HAT')
    assert not hat.set_owner('x', 'zulang')['success']
    info = hat.node_info()
    assert info['region'] == 'EU_868' and info['tx_power'] == 12
