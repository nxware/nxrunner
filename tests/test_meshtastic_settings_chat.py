import types

from nwebclient import base as b

from nxrunner.devices import meshtastic_settings as ms
from nxrunner.devices.meshtastic_chat import MeshtasticChatPages
from nxrunner.devices.meshtastic_settings import MeshtasticSettingsPages
from tests.test_hats import fake_meshtastic, FakeIface


class Runner(MeshtasticSettingsPages, MeshtasticChatPages):
    """ Minimaler Runner fuer die Mixins """
    type = 'mb'

    def __init__(self, iface=None):
        self.iface = iface
        self.sent = []
        self.image_max_rounds = 3
        self.image_resend_timeout = 20.0
        self.image_min_complete = 0.9
        self.image_quality = 30
        self.max_image_fragments = 200
        self.fragment_delay = 3.0

    def nav(self, p, active=None):
        p.div('NAV ' + str(active))

    def link(self, part):
        return '?type=mb&mb=' + part.__name__.replace('part_', '') + '&'

    def success(self, msg='ok', **kw):
        return {'success': True, 'message': msg, **kw}

    def fail(self, msg='', **kw):
        return {'success': False, 'message': msg, **kw}

    def info(self, msg):
        pass

    def action_btn_parametric(self, title, data, hint=None, **kw):
        return f'<button title="{hint}">{title}</button>'

    def node_name(self, node_id):
        return f"Name {node_id}"

    def my_node_name(self):
        return "Ich"

    def sendText(self, message, dest='^all'):
        self.sent.append((message, dest))
        self.chat_sent(message, dest)
        return self.success()


def test_bot_settings():
    r = Runner()
    res = r.set_bot_settings(image_max_rounds='5', image_resend_timeout='30,5')
    assert res['success'] and r.image_max_rounds == 5 and r.image_resend_timeout == 30.5
    assert not r.set_bot_settings(image_max_rounds='99')['success']
    assert not r.set_bot_settings()['success']


def test_settings_page(monkeypatch):
    fake_meshtastic(monkeypatch)
    r = Runner(FakeIface(tx_power=10, region=3))
    p = b.Page()
    r.part_settings(p)
    html = str(p)
    assert 'Nachforderungen je Bild' in html and 'mb_set_tx_power' in html and 'Erkenntnisse' in html
    assert r.set_lora(tx_power='8')['success'] and r.iface.localNode.localConfig.lora.tx_power == 8
    assert r.set_owner('rpiz HAT', 'HAT')['success']


def test_chat():
    r = Runner()
    assert r.chat_send('Hallo')['success']
    assert not r.chat_send('   ')['success']
    assert not r.chat_send('x' * 300)['success']
    r.chat_received({'fromId': '!06f68e04', 'toId': '^all', 'rxSnr': 9.5}, 'Kanal')
    r.chat_received({'fromId': '!06f68e04', 'toId': '!eb062aa3'}, 'direkt')
    assert [m['text'] for m in r.chat_list('^all')] == ['Hallo', 'Kanal']
    assert [m['text'] for m in r.chat_list('!06f68e04')] == ['direkt']
    assert r.chat_peers() == ['^all', '!06f68e04']
    since = r.chat_list('^all')[0]['ts']
    assert [m['text'] for m in r.chat_messages(peer='^all', since=since)['messages']] in (['Kanal'], [])
    p = b.Page()
    r.part_chat(p, {'peer': '!06f68e04'})
    html = str(p)
    assert 'mb_chat_text' in html and 'MB_CHAT' in html and 'direkt' in html and 'NAV Chat' in html
