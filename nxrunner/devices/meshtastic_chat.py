"""
Chat-Seite des MeshtasticBot: Kanal (^all) und Direktnachrichten je Knoten, gesendete und empfangene Texte

    op=chat_send text [dest=^all]         Text senden und im Chat merken
    op=chat_messages [peer=^all] [since]  Nachrichten eines Gespraechs (fuer das Nachladen der Seite)
"""
import json
import time
from collections import deque

from nwebclient import base
from nwebclient import web as w
from nwebclient.runner import op

MAX_CHAT = 300          # gemerkte Chat-Nachrichten (alle Gespraeche)
MAX_TEXT_BYTES = 200    # Meshtastic erlaubt ca. 230 Byte je Textpaket
CHANNEL = '^all'

CHAT_CSS = """
.mb_chat { display: flex; flex-direction: column; gap: 6px; max-height: 60vh; overflow-y: auto; padding: 8px;
           border: 1px solid rgba(128,128,128,.4); }
.mb_msg { max-width: 75%; padding: 6px 10px; border-radius: 10px; background: rgba(128,128,128,.15); }
.mb_msg.out { align-self: flex-end; background: rgba(42,127,212,.25); }
.mb_msg .meta { font-size: 0.75em; opacity: .7; }
.mb_send { display: flex; gap: 6px; margin-top: 8px; }
.mb_send input { flex: 1; }
.mb_peers a { margin-right: 10px; }
.mb_peers a.active { font-weight: 600; }
"""

CHAT_JS = """
function mbChatRender(list) {
  const box = document.getElementById('mb_chat');
  for (const m of list) {
    const div = document.createElement('div');
    div.className = 'mb_msg ' + m.dir;
    const meta = document.createElement('div');
    meta.className = 'meta';
    meta.textContent = m.time_text + ' ' + m.sender + (m.snr !== null && m.snr !== undefined ? ' SNR ' + m.snr : '');
    const text = document.createElement('div');
    text.textContent = m.text;
    div.appendChild(meta); div.appendChild(text); box.appendChild(div);
    MB_CHAT.since = Math.max(MB_CHAT.since, m.ts);
  }
  if (list.length) box.scrollTop = box.scrollHeight;
}
function mbChatPoll() {
  fetch(base_url(), post({type: MB_CHAT.type, op: 'chat_messages', peer: MB_CHAT.peer, since: MB_CHAT.since}))
    .then(r => r.json()).then(r => { if (r.success) mbChatRender(r.messages); });
}
function mbChatSend() {
  const input = document.getElementById('mb_chat_text');
  const text = input.value.trim();
  if (!text) return;
  fetch(base_url(), post({type: MB_CHAT.type, op: 'chat_send', text: text, dest: MB_CHAT.peer}))
    .then(r => r.json()).then(r => {
      if (r.success) { input.value = ''; mbChatCount(); mbChatPoll(); }
      else { alert(r.message); }
    });
}
function mbChatCount() {
  const input = document.getElementById('mb_chat_text');
  const n = new TextEncoder().encode(input.value).length;
  document.getElementById('mb_chat_count').textContent = n + ' / ' + MB_CHAT.max + ' Byte';
}
document.addEventListener('DOMContentLoaded', function() {
  mbChatRender(MB_CHAT.initial);
  document.getElementById('mb_chat_text').addEventListener('keydown', e => { if (e.key === 'Enter') mbChatSend(); });
  document.getElementById('mb_chat_text').addEventListener('input', mbChatCount);
  setInterval(mbChatPoll, 3000);
});
"""


def chat_entry(direction: str, peer: str, sender: str, text: str, snr=None) -> dict:
    now = time.time()
    return {'ts': now, 'time_text': time.strftime('%d.%m. %H:%M:%S', time.localtime(now)), 'dir': direction,
            'peer': peer or CHANNEL, 'sender': sender or '?', 'text': text, 'snr': snr}


class MeshtasticChatPages:
    """
    Mixin fuer den MeshtasticBot. Erwartet self.sendText(text, dest), self.node_name(id), self.my_node_name(),
    self.nav(p, active), self.success, self.fail, self.type.
    """

    def chat_log(self) -> deque:
        if getattr(self, '_chat', None) is None:
            self._chat = deque(maxlen=MAX_CHAT)
        return self._chat

    def chat_received(self, packet, text: str):
        """ empfangene Textnachricht merken: Direktnachricht unter dem Absender, sonst im Kanal """
        from_id = packet.get('fromId')
        to_id = packet.get('toId')
        peer = from_id if to_id not in (None, '', CHANNEL, '!ffffffff') else CHANNEL
        self.chat_log().append(chat_entry('in', peer, self.node_name(from_id), text, packet.get('rxSnr')))

    def chat_sent(self, text: str, dest: str):
        self.chat_log().append(chat_entry('out', dest or CHANNEL, self.my_node_name(), text))

    def chat_peers(self) -> list:
        """ Kanal und alle Knoten mit Direktnachrichten, zuletzt aktive zuerst """
        peers = []
        for m in reversed(self.chat_log()):
            if m['peer'] != CHANNEL and m['peer'] not in peers:
                peers.append(m['peer'])
        return [CHANNEL] + peers

    def chat_list(self, peer: str = CHANNEL, since: float = 0) -> list:
        return [m for m in self.chat_log() if m['peer'] == (peer or CHANNEL) and m['ts'] > since]

    @op("Text an den Kanal (^all) oder einen Knoten (!id) senden und im Chat merken",
        result={'success': 'bool', 'message': 'str'})
    def chat_send(self, text: str = '', dest: str = CHANNEL):
        text = text.strip()
        if not text:
            return self.fail("Kein Text")
        if len(text.encode('utf-8')) > MAX_TEXT_BYTES:
            return self.fail(f"Text zu lang: hoechstens {MAX_TEXT_BYTES} Byte")
        return self.sendText(text, dest or CHANNEL)  # sendText merkt den Text im Chat

    @op("Chat-Nachrichten eines Gespraechs (peer ^all oder !id), nur neuere als since (Unix-Zeit)",
        result={'success': 'bool', 'message': 'str', 'messages': 'list'})
    def chat_messages(self, peer: str = CHANNEL, since: float = 0):
        return self.success(messages=self.chat_list(peer, float(since or 0)))

    def chat_peer_links(self, active: str) -> str:
        links = []
        for peer in self.chat_peers():
            title = "Kanal" if peer == CHANNEL else self.node_name(peer)
            cls = ' class="active"' if peer == active else ''
            links.append(f'<a{cls} href="{self.link(self.part_chat)}&peer={w.htmlentities(peer)}" '
                         f'title="{"Alle im Kanal" if peer == CHANNEL else "Direktnachrichten mit " + peer}">'
                         f'{w.htmlentities(title)}</a>')
        return '<div class="mb_peers">' + ''.join(links) + '</div>'

    def part_chat(self, p: base.Page, params={}):
        self.nav(p, "Chat")
        peer = params.get('peer') or CHANNEL
        p.style(CHAT_CSS)
        p(self.chat_peer_links(peer))
        p.div("Direktnachricht: Ziel !id eingeben oder ein Gespraech oben waehlen. "
              "Empfangen wird ab dem Start des Runners.")
        p('<div id="mb_chat" class="mb_chat"></div>')
        p('<div class="mb_send"><input id="mb_chat_text" maxlength="200" placeholder="Nachricht, Enter sendet" '
          'title="Text senden (hoechstens 200 Byte)"/>'
          '<button onclick="mbChatSend()" title="Nachricht senden">Senden</button></div>')
        p('<div id="mb_chat_count" class="meta"></div>')
        config = {'type': self.type, 'peer': peer, 'since': 0, 'max': MAX_TEXT_BYTES,
                  'initial': self.chat_list(peer)}
        p.script('const MB_CHAT = ' + json.dumps(config, default=str) + ';' + CHAT_JS)
        p.form_input('dest', "Neue Direktnachricht an", id='mb_chat_dest', placeholder='!a1b2c3d4',
                     hint="Knoten-ID, oeffnet das Gespraech mit diesem Knoten")
        p('<button onclick="location.href=\'' + self.link(self.part_chat) +
          '&peer=\'+encodeURIComponent(document.getElementById(\'mb_chat_dest\').value)" '
          'title="Gespraech mit diesem Knoten oeffnen">Oeffnen</button>')
