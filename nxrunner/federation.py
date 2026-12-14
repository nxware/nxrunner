"""
Federation: Jobs zwischen nxrunner-Instanzen austauschen, abgesichert per JWT

    Config (z.B. /home/pi/nx.d/federation.yml):
        runners:
          federation: nxrunner.federation:Federation   # oder per Entry-Point: federation

        federation:                   # Schluessel = Typ des Runners (Name unter runners); fehlt er: Standardwerte
          require_crypt: false        # eingehende Jobs muessen verschluesselt sein
          instances:
            - host: 192.168.178.78
              port: 7070
              require_crypt: false    # Jobs an diese Instanz verschluesseln
          keys:                       # ohne keys: V4_INNER_SECRET, wenn vorhanden
            key1:
              type: v4_inner_secret   # HS256 mit V4_INNER_SECRET (nweb.yml, siehe ../n-py)
            key2:
              type: openssh
              file: /home/pi/fog.pri  # privater OpenSSH-Schluessel (ed25519, rsa, ecdsa)
            key3:
              type: crypt             # Verschluesselung ueber den Crypt-Runner (nxrunner.system.crypt)
              runner: crypt           # Name des Runners, Jobs werden immer verschluesselt
            key4:
              type: aes256gcm         # HKDF-SHA256 + HS256 + AES-256-GCM, siehe docs/NXJ.md
              secret: mysecretverylongkey

    Endpoint /api/nxj (POST): nimmt nur Jobs an, die als JWT mit einem der Schluessel signiert sind.
    Token als Form-/JSON-Feld token oder Header "Authorization: Bearer <jwt>". Details: docs/NXJ.md

    Job:
        {"type": "federation", "op": "call", "instance": "192.168.178.78:7070", "job": "{\"type\": \"nx\"}"}
        {"type": "federation", "op": "ping", "instance": "192.168.178.78:7070"}
        {"type": "federation", "op": "instances"}
"""
import base64
import hashlib
import json
import os
import re
import threading
import time
import uuid

import requests

from nwebclient import base
from nwebclient import nx
from nwebclient import runner as r
from nwebclient import util as u
from nwebclient import web as w
from nwebclient.runner import op

TOKEN_TTL = 60
CLOCK_LEEWAY = 300  # Sekunden Toleranz fuer abweichende Uhren der Instanzen (iat/exp)
DEFAULT_INTERVAL = 3267
V4_KEY = 'v4'


class FederationKey:
    """ Schluessel zum Signieren/Pruefen der Tokens (und optional zum Verschluesseln) """

    always_crypt = False

    def __init__(self, name, type='v4_inner_secret', file=None, secret=None, **kwargs):
        self.name = str(name)
        self.type = str(type)
        self.file = file
        if self.type == 'v4_inner_secret':
            self.secret = secret if secret is not None else v4_inner_secret()
            self.algorithm = 'HS256'
        elif self.type == 'openssh':
            self.private_key, self.algorithm = load_openssh_key(file)
            self.secret = None
        else:
            raise ValueError(f"Unbekannter Schluesseltyp {self.type} ({self.name})")

    def sign_key(self):
        return self.secret if self.secret is not None else self.private_key

    def verify_key(self):
        return self.secret if self.secret is not None else self.private_key.public_key()

    def crypt_material(self) -> bytes:
        if self.secret is not None:
            return str(self.secret).encode('utf-8')
        from cryptography.hazmat.primitives import serialization
        return self.private_key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                                              serialization.NoEncryption())

    def fernet(self):
        from cryptography.fernet import Fernet
        digest = hashlib.sha256(b'nxj:' + self.crypt_material()).digest()
        return Fernet(base64.urlsafe_b64encode(digest))

    def encrypt(self, data: bytes) -> str:
        return self.fernet().encrypt(data).decode('ascii')

    def decrypt(self, token: str) -> bytes:
        return self.fernet().decrypt(token.encode('ascii'))

    def to_dict(self):
        return {'name': self.name, 'type': self.type, 'algorithm': self.algorithm, 'file': self.file}


class CryptRunnerKey(FederationKey):
    """
    Schluessel type: crypt, runner: <name> - Ver-/Entschluesselung ueber den CryptRunner (nxrunner.system.crypt)
    mit dessen Schluesseldatei; Jobs werden immer verschluesselt. Das JWT wird per HS256 mit einem aus der
    Schluesseldatei abgeleiteten Secret signiert.
    """

    always_crypt = True

    def __init__(self, name, runner='crypt', resolve=None, **kwargs):
        self.name = str(name)
        self.type = 'crypt'
        self.runner_name = str(runner or 'crypt')
        self.file = None
        self.algorithm = 'HS256'
        self.secret = None
        self.resolve = resolve

    def runner(self):
        runner = self.resolve(self.runner_name) if self.resolve else None
        if runner is None or not hasattr(runner, 'encrypt_to_base64'):
            raise ValueError(f"Crypt-Runner {self.runner_name} nicht gefunden")
        return runner

    def sign_key(self):
        runner = self.runner()
        with open(runner.key_file, 'rb') as f:
            return hashlib.sha256(b'nxj-sign:' + f.read().strip()).hexdigest()

    def verify_key(self):
        return self.sign_key()

    def encrypt(self, data: bytes) -> str:
        return self.runner().encrypt_to_base64(data)

    def decrypt(self, token: str) -> bytes:
        return self.runner().decrypt_base64(token).encode('utf-8')

    def to_dict(self):
        return {'name': self.name, 'type': self.type, 'algorithm': self.algorithm, 'file': None,
                'runner': self.runner_name}


class Aes256GcmKey(FederationKey):
    """
    Schluessel type: aes256gcm, secret: <langes Geheimnis> - nur Standardverfahren, in allen Sprachen verfuegbar:

      Ableitung:      HKDF-SHA256(secret, salt leer, info "nxj-sig" bzw. "nxj-enc", 32 Byte)
      Signatur:       JWT HS256 mit dem nxj-sig-Schluessel
      Verschluesseln: AES-256-GCM mit dem nxj-enc-Schluessel, 12 Byte Zufalls-Nonce, AAD = Schluesselname (kid);
                      enc = base64url(nonce || ciphertext || tag) ohne Padding
    Jobs werden immer verschluesselt.
    """

    always_crypt = True
    MIN_SECRET = 16

    def __init__(self, name, secret=None, **kwargs):
        self.name = str(name)
        self.type = 'aes256gcm'
        self.file = None
        self.algorithm = 'HS256'
        if not secret or len(str(secret)) < self.MIN_SECRET:
            raise ValueError(f"aes256gcm braucht secret mit mindestens {self.MIN_SECRET} Zeichen")
        raw = str(secret).encode('utf-8')
        self.sig_key = hkdf_sha256(raw, b'nxj-sig')
        self.enc_key = hkdf_sha256(raw, b'nxj-enc')
        self.secret = self.sig_key

    def encrypt(self, data: bytes) -> str:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        nonce = os.urandom(12)
        ct = AESGCM(self.enc_key).encrypt(nonce, data, self.name.encode('utf-8'))
        return base64.urlsafe_b64encode(nonce + ct).decode('ascii').rstrip('=')

    def decrypt(self, token: str) -> bytes:
        from cryptography.exceptions import InvalidTag
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        try:
            raw = base64.urlsafe_b64decode(token + '=' * (-len(token) % 4))
            return AESGCM(self.enc_key).decrypt(raw[:12], raw[12:], self.name.encode('utf-8'))
        except (InvalidTag, ValueError, TypeError) as e:
            raise ValueError(f"AES-GCM: {type(e).__name__}")


def hkdf_sha256(secret: bytes, info: bytes) -> bytes:
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=None, info=info).derive(secret)


def make_key(name, entry: dict, resolve=None) -> FederationKey:
    entry = dict(entry or {})
    if entry.get('type') == 'crypt':
        return CryptRunnerKey(name, resolve=resolve, **entry)
    if entry.get('type') == 'aes256gcm':
        return Aes256GcmKey(name, **entry)
    return FederationKey(name, **entry)


def v4_inner_secret():
    try:
        from nwebclient import nweb
        secret = nweb.nweb_cfg.get('V4_INNER_SECRET', '')
    except Exception:
        secret = ''
    if not secret:
        raise ValueError("V4_INNER_SECRET nicht gesetzt")
    return secret


def load_openssh_key(file):
    """ privater OpenSSH-Schluessel -> (key, JWT-Algorithmus) """
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ed25519, rsa, ec
    if not file:
        raise ValueError("openssh-Schluessel braucht file")
    with open(file, 'rb') as f:
        data = f.read()
    try:
        key = serialization.load_ssh_private_key(data, password=None)
    except ValueError:
        key = serialization.load_pem_private_key(data, password=None)
    if isinstance(key, ed25519.Ed25519PrivateKey):
        return key, 'EdDSA'
    if isinstance(key, rsa.RSAPrivateKey):
        return key, 'RS256'
    if isinstance(key, ec.EllipticCurvePrivateKey):
        return key, 'ES256'
    raise ValueError(f"Schluesseltyp in {file} nicht unterstuetzt")


class Instance:
    """ Eine entfernte nxrunner-Instanz """

    def __init__(self, host, port=7070, require_crypt=False, name=None, runner=None, **kwargs):
        self.host = str(host).strip()
        if not self.host:
            raise ValueError("Instanz braucht host")
        self.port = int(port)
        self.require_crypt = as_bool(require_crypt)
        self.name = name or ''
        self.last_seen = None
        self.runner = {str(k): str(v or k) for k, v in (runner or {}).items()}  # {entfernt: lokaler Name}

    @property
    def id(self):
        return f"{self.host}:{self.port}"

    def url(self, path='/api/nxj'):
        return f"http://{self.host}:{self.port}{path}"

    def to_dict(self):
        return {'id': self.id, 'host': self.host, 'port': self.port, 'name': self.name,
                'require_crypt': self.require_crypt, 'last_seen': self.last_seen, 'runner': dict(self.runner)}


def as_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ('1', 'true', 'yes', 'on', 'ja')


class TokenCodec:
    """ Erzeugt und prueft die JWTs fuer /api/nxj """

    def __init__(self, keys: dict):
        self.keys = keys
        self.nonces = {}
        self.lock = threading.Lock()

    def encode(self, job: dict, key: FederationKey, crypt=False, issuer='', port=None) -> str:
        import jwt
        now = int(time.time())
        claims = {'iss': issuer, 'iat': now, 'exp': now + TOKEN_TTL, 'jti': uuid.uuid4().hex}
        if port:
            claims['port'] = int(port)  # damit die Gegenseite diese Instanz eintragen kann
        if crypt or key.always_crypt:
            claims['enc'] = key.encrypt(json.dumps(job).encode('utf-8'))
        else:
            claims['job'] = job
        return jwt.encode(claims, key.sign_key(), algorithm=key.algorithm, headers={'kid': key.name})

    def decode(self, token: str, require_crypt=False) -> dict:
        """ Job aus dem Token; ValueError bei ungueltigem Token """
        return self.decode_with_claims(token, require_crypt)[0]

    def decode_with_claims(self, token: str, require_crypt=False) -> tuple:
        """ (job, claims) aus dem Token; ValueError bei ungueltigem Token """
        import jwt
        try:
            kid = jwt.get_unverified_header(token).get('kid')
        except jwt.PyJWTError as e:
            raise ValueError(f"Token ungueltig: {e}")
        key = self.keys.get(kid)
        if key is None:
            raise ValueError(f"Unbekannter Schluessel {kid}")
        try:
            claims = jwt.decode(token, key.verify_key(), algorithms=[key.algorithm], options={'require': ['exp', 'jti']},
                                leeway=CLOCK_LEEWAY)
        except jwt.PyJWTError as e:
            raise ValueError(f"Token ungueltig: {e}")
        self.check_replay(claims['jti'], claims['exp'] + CLOCK_LEEWAY)
        return self.job_of(claims, key, require_crypt), claims

    @staticmethod
    def job_of(claims, key, require_crypt) -> dict:
        if 'enc' in claims:
            from cryptography.fernet import InvalidToken
            try:
                job = json.loads(key.decrypt(claims['enc']))
            except (InvalidToken, ValueError) as e:
                raise ValueError(f"Entschluesseln fehlgeschlagen: {e or type(e).__name__}")
        elif require_crypt or key.always_crypt:
            raise ValueError("Unverschluesselter Job nicht erlaubt (require_crypt)")
        else:
            job = claims.get('job')
        if not isinstance(job, dict):
            raise ValueError("Token enthaelt keinen Job")
        return job

    def check_replay(self, jti, exp):
        now = time.time()
        with self.lock:
            for k in [k for k, e in self.nonces.items() if e < now]:
                del self.nonces[k]
            if jti in self.nonces:
                raise ValueError("Token bereits verwendet")
            self.nonces[jti] = exp


class FederatedRunner(r.BaseJobExecutor):
    """
      Proxy: Jobs an diesen Runner gehen signiert an den Runner remote_type der Instanz instance
      (Config: instances[].runner {entfernt: lokal} oder Seite Federation -> Instanz -> "Als Proxy")
    """

    def __init__(self, federation: "Federation", instance: "Instance", remote_type: str, type=None):
        super().__init__(type or remote_type)
        self.federation = federation
        self.instance = instance
        self.remote_type = remote_type

    def execute(self, data):
        return self.federation.send_job(self.instance, {**data, 'type': self.remote_type})

    def execute_job(self, data):
        return self.execute(data)

    def page(self, params={}):
        """ Seite des entfernten Runners per Job {'page': name} abrufen, Links/Buttons auf diesen Proxy umschreiben """
        page_name = str(params.get(self.type) or 'index')
        job = {k: v for k, v in params.items() if isinstance(v, (str, int, float)) and k not in ('type', self.type)}
        res = self.execute({**job, 'page': page_name, self.remote_type: page_name})
        p = base.Page(owner=self)
        p.h1(f"{self.type} ({self.remote_type} auf {self.instance.name or self.instance.id})")
        if not res.get('success'):
            p.div("Fehler: " + w.escape(str(res.get('message', res))), _class='error')
            self.part_proxy_info(p)
            return p.nxui()
        p(self.rewrite_html(str(res.get('content', ''))))
        p(self.rewrite_html(str(res.get('intern_links', ''))))
        self.part_proxy_info(p)
        return p.nxui()

    def part_proxy_info(self, p: base.Page):
        p.prop("Entfernter Runner", w.escape(self.remote_type))
        p.prop("Instanz", w.escape(f"{self.instance.id} ({self.instance.name})"))

    def rewrite_html(self, html_text: str) -> str:
        """ type=<entfernt> und <entfernt>=<seite> in Links sowie "type": "<entfernt>" in Buttons -> lokaler Name """
        remote, local = re.escape(self.remote_type), self.type
        html_text = re.sub(r'(?<=[?&;])type=' + remote + r'(?=[&"\'#\s]|$)', 'type=' + local, html_text)
        html_text = re.sub(r'(?<=[?&;])' + remote + r'=', local + '=', html_text)
        quote = r'("|\'|&quot;|&#34;|&#x27;|&#39;)'
        return re.sub(quote + r'type\1(\s*:\s*)\1' + remote + r'\1',
                      lambda m: f"{m.group(1)}type{m.group(1)}{m.group(2)}{m.group(1)}{local}{m.group(1)}", html_text)


class Federated:
    """
      Mixin fuer Runner, die mit anderen Instanzen ueber die Federation (/api/nxj) zusammenarbeiten.

      Die Federation ruft periodisch (interval, Standard 3267 s) on_federated_instance fuer jede Instanz auf,
      auf der ein Runner mit demselben Typ laeuft, der ebenfalls Federated ist.
    """

    def on_federated_instance(self, federation: "Federation", instance: "Instance"):
        """ Abgleich mit dem gleichnamigen Runner auf instance, z.B. per federated_call """
        pass

    def federated_call(self, federation: "Federation", instance: "Instance", op_name: str, **kwargs) -> dict:
        """ Op op_name des gleichnamigen Runners auf instance signiert ausfuehren """
        return federation.send_job(instance, {'type': self.type, 'op': op_name, **kwargs})


class Federation(r.BaseJobExecutor):
    """
      nxrunner.federation:Federation
      Jobs signiert an andere Instanzen senden und ueber /api/nxj annehmen
    """

    def __init__(self, type=None, args: u.Args = None, config=None, start=True):
        """
        :param type: Typ des Runners, zugleich Schluessel des Abschnitts in den Args (Standard federation)
        :param config: Konfiguration statt des Abschnitts aus den Args
        """
        super().__init__(type or 'federation')
        self.args = args
        self.config = config if config is not None else self.read_config()
        self.keys = self.load_keys(self.config.get('keys') or {})
        self.codec = TokenCodec(self.keys)
        self.instances = {}
        for entry in self.config.get('instances') or []:
            try:
                self.add_instance(Instance(**entry))
            except (TypeError, ValueError) as e:
                self.error(f"Instanz ungueltig: {entry!r} ({e})")
        self.require_crypt = as_bool(self.config.get('require_crypt', False))
        self.interval = int(self.config.get('interval', DEFAULT_INTERVAL) or DEFAULT_INTERVAL)
        self.sync = True
        self.define_vars('require_crypt', 'interval', 'sync')
        if start:
            self.periodic(self.interval, self.federate, daemon=True)
            self.delayed(1, self.register_proxies)  # erst nach dem Einhaengen in den Dispatcher

    # ------------------------------------------------------------------
    # Konfiguration
    # ------------------------------------------------------------------

    def read_config(self) -> dict:
        """ Abschnitt mit dem Typ des Runners als Schluessel, fehlt er: leere Konfiguration """
        args = self.args
        if args is None or not hasattr(args, 'get'):
            args = u.Args()
        value = args.get(self.type, None)
        if isinstance(value, str) and value.strip()[:1] == '{':
            value = json.loads(value)
        return value if isinstance(value, dict) else {}

    def load_keys(self, entries: dict) -> dict:
        """ konfigurierte Schluessel; ohne Schluessel wird V4_INNER_SECRET genutzt, wenn vorhanden """
        keys = {}
        for name, entry in entries.items():
            try:
                keys[str(name)] = make_key(name, entry, resolve=self.find_runner)
            except Exception as e:
                self.error(f"Schluessel {name} nicht geladen: {e}")
        if not entries:
            try:
                keys[V4_KEY] = FederationKey(V4_KEY, type='v4_inner_secret')
            except ValueError:
                pass  # kein V4_INNER_SECRET: keine Schluessel, /api/nxj lehnt alles ab
        return keys

    def find_runner(self, name):
        """ Runner name des Root-Dispatchers (z.B. der Crypt-Runner fuer Schluessel type: crypt) """
        d = self.dispatcher()
        return d.get_runner(name) if d is not None and hasattr(d, 'get_runner') else None

    def dispatcher(self):
        """ LazyDispatcher, in dem dieser Runner haengt (getRoot ist ggf. ein Objekt darueber), sonst None """
        d = self.getParentClass(r.LazyDispatcher)
        if d is None:
            root = self.getRoot()
            d = root if hasattr(root, 'get_runner') or hasattr(root, 'loaded') else None
        return d

    def add_instance(self, inst: Instance) -> Instance:
        existing = self.instances.get(inst.id)
        if existing is not None:
            existing.name = inst.name or existing.name
            existing.last_seen = inst.last_seen or existing.last_seen
            return existing
        self.instances[inst.id] = inst
        return inst

    def instance(self, ident) -> Instance:
        ident = str(ident or '').strip()
        if ident in self.instances:
            return self.instances[ident]
        for inst in self.instances.values():
            if ident in (inst.host, inst.name):
                return inst
        raise KeyError(f"Instanz {ident} nicht gefunden")

    def default_key(self, name='') -> FederationKey:
        if name:
            if name not in self.keys:
                raise KeyError(f"Schluessel {name} nicht vorhanden")
            return self.keys[name]
        if not self.keys:
            raise KeyError("Kein Schluessel konfiguriert")
        return next(iter(self.keys.values()))

    # ------------------------------------------------------------------
    # Senden
    # ------------------------------------------------------------------

    def send_job(self, inst: Instance, job: dict, key_name='') -> dict:
        try:
            key = self.default_key(key_name)
            token = self.codec.encode(job, key, crypt=inst.require_crypt, issuer=nx.get_name(),
                                     port=self.own_port())
        except (KeyError, ValueError) as e:
            return {'success': False, 'message': str(e).strip("'")}
        try:
            resp = requests.post(inst.url(), data={'token': token}, timeout=30)
            res = resp.json()
        except Exception as e:
            return {'success': False, 'message': f"{inst.id}: {e}"}
        if resp.status_code == 200:  # Token angenommen: erfolgreicher Kontakt
            inst.last_seen = time.time()
        return res if isinstance(res, dict) else {'success': True, 'value': res}

    @staticmethod
    def parse_job(job) -> dict:
        if isinstance(job, dict):
            return job
        value = json.loads(job) if str(job or '').strip() else None
        if not isinstance(value, dict):
            raise ValueError("job muss ein JSON-Objekt sein")
        return value

    @op("Job signiert an eine Instanz senden (/api/nxj)", success={'result': 'dict'}, name='call')
    def call_op(self, instance: str = '', job: str = '', key: str = ''):
        """
        :param instance: host:port, host oder Name der Instanz
        :param job: Job als JSON, z.B. {"type": "nx", "op": "get_nxname"}
        :param key: Name des Schluessels (leer = erster)
        """
        try:
            inst = self.instance(instance)
            data = self.parse_job(job)
            res = self.send_job(inst, data, key)
        except (KeyError, ValueError) as e:
            return self.fail(str(e))
        return self.success(f"Antwort von {inst.id}", result=res)

    def ping_instance(self, inst: Instance) -> dict:
        """ signierter get_nxname-Job, Ergebnis {'success', 'name' | 'message'} """
        res = self.send_job(inst, {'op': 'get_nxname'})
        if not res.get('success'):
            return {'success': False, 'message': str(res.get('message', res))}
        inst.name = str(res.get('value') or inst.name)
        return {'success': True, 'name': inst.name}

    @op("Instanz anpingen (signierter get_nxname-Job), leer = alle Instanzen", success={'results': 'dict'},
        name='ping')
    def ping_op(self, instance: str = ''):
        try:
            targets = [self.instance(instance)] if str(instance or '').strip() else list(self.instances.values())
        except KeyError as e:
            return self.fail(str(e))
        if not targets:
            return self.fail("Keine Instanzen konfiguriert")
        results = {inst.id: self.ping_instance(inst) for inst in targets}
        msg = ', '.join(f"{i}: {r['name'] if r['success'] else r['message']}" for i, r in results.items())
        ok = all(r['success'] for r in results.values())
        return (self.success if ok else self.fail)(msg, results=results, ui_reload=True)

    @op("Bekannte Instanzen", success={'instances': 'list'}, name='instances')
    def instances_op(self):
        return self.success(instances=[i.to_dict() for i in self.instances.values()])

    @op("Konfigurierte Schluessel", success={'keys': 'list'}, name='keys')
    def keys_op(self):
        return self.success(keys=[k.to_dict() for k in self.keys.values()])

    # ------------------------------------------------------------------
    # Federated-Runner abgleichen
    # ------------------------------------------------------------------

    def local_federated(self) -> list:
        """ geladene Runner des Root-Dispatchers mit dem Mixin Federated """
        d = self.dispatcher()
        runners = d.loaded() if d is not None and hasattr(d, 'loaded') else []
        return [rn for rn in runners if isinstance(rn, Federated) and rn is not self]

    @op("Welche der Typen (kommagetrennt) laufen hier als Federated-Runner", success={'types': 'list'},
        name='federated_runners')
    def federated_runners_op(self, types: str = ''):
        found = []
        for name in [t.strip() for t in str(types or '').split(',') if t.strip()]:
            try:
                runner = self.find_runner(name)
            except Exception:
                runner = None
            if isinstance(runner, Federated) and self.sync:
                found.append(name)
        return self.success(types=found)

    def federate_instance(self, inst: Instance, runners: list) -> list:
        """ on_federated_instance fuer alle runners, die auf inst ebenfalls laufen; Ergebnis: deren Typen """
        res = self.send_job(inst, {'type': self.type, 'op': 'federated_runners',
                                   'types': ','.join(rn.type for rn in runners)})
        if not res.get('success'):
            self.error(f"Federation {inst.id}: {res.get('message', res)}")
            return []
        remote = set(res.get('types') or [])
        done = []
        for runner in runners:
            if runner.type not in remote:
                continue
            try:
                runner.on_federated_instance(self, inst)
                done.append(runner.type)
            except Exception as e:
                self.error(f"{runner.type}.on_federated_instance({inst.id}): {e}")
        return done

    def federate(self) -> dict:
        """ periodisch: alle Federated-Runner mit allen Instanzen abgleichen, Ergebnis {instanz: [typen]} """
        if not self.sync:
            return {}
        self.info("periodic: federate()")
        runners = self.local_federated()
        if not runners:
            return {}
        return {inst.id: self.federate_instance(inst, runners) for inst in list(self.instances.values())}

    @op("Sync aller Federated-Runner ein-/ausschalten (nur im RAM)", success={'enabled': 'bool'}, name='set_sync')
    def set_sync_op(self, enabled: str = '1'):
        self.sync = as_bool(enabled)
        return self.success(f"Sync {'an' if self.sync else 'aus'}", enabled=self.sync, ui_reload=True)

    @op("Federated-Runner jetzt mit allen Instanzen abgleichen", success={'result': 'dict'}, name='federate')
    def federate_op(self):
        result = self.federate()
        return self.success(f"{len(result)} Instanzen abgeglichen", result=result)

    # ------------------------------------------------------------------
    # Empfangen: /api/nxj
    # ------------------------------------------------------------------

    def handle_token(self, token: str, remote_addr: str = None) -> dict:
        """ prueft das Token, traegt die aufrufende Instanz ein und fuehrt den Job auf dieser Instanz aus """
        if not token:
            return {'success': False, 'message': 'Token fehlt'}
        try:
            job, claims = self.codec.decode_with_claims(token, require_crypt=self.require_crypt)
        except ValueError as e:
            self.error(f"/api/nxj abgelehnt: {e}")
            return {'success': False, 'message': str(e)}
        self.register_caller(remote_addr, claims)
        root = self.getRoot() or self
        return root.execute(job)

    def register_caller(self, remote_addr: str, claims: dict):
        """ aufrufende Instanz (IP, Port und Name aus dem Token) eintragen bzw. letzten Kontakt aktualisieren """
        name = str(claims.get('iss') or '')
        known = self.instance_by_name(name)
        if known is not None:  # Instanz mit diesem Namen schon bekannt: kein weiterer Eintrag
            known.last_seen = time.time()
            return known
        if not remote_addr:
            return None
        try:
            inst = Instance(remote_addr, claims.get('port') or 7070, name=claims.get('iss') or '')
        except (TypeError, ValueError):
            return None
        inst.last_seen = time.time()
        return self.add_instance(inst)

    def instance_by_name(self, name: str):
        """ bekannte Instanz mit diesem Namen oder None """
        if not name:
            return None
        return next((i for i in self.instances.values() if i.name == name), None)

    # ------------------------------------------------------------------
    # Proxies: Runner entfernter Instanzen lokal verfuegbar machen
    # ------------------------------------------------------------------

    @op("Runner dieser Instanz (fuer die Proxy-Auswahl einer anderen Instanz)", success={'runners': 'list'},
        name='runners')
    def runners_op(self):
        d = self.dispatcher()
        entries = getattr(d, 'entries', {}) if d is not None else {}
        rows = [{'type': t, 'loaded': bool(e.loaded),
                 'proxy': isinstance(e.instance, FederatedRunner)} for t, e in sorted(entries.items())]
        return self.success(runners=[row for row in rows if row['type'] != self.type])

    def register_proxy(self, inst: Instance, remote_type: str, local_type: str) -> str:
        """ Proxy-Runner local_type im Dispatcher eintragen; Fehlermeldung oder '' """
        d = self.dispatcher()
        if d is None or not hasattr(d, 'load_runner'):
            return "kein Dispatcher"
        existing = d.entries.get(local_type) if hasattr(d, 'entries') else None
        if existing is not None and not isinstance(existing.instance, FederatedRunner):
            return f"Runner {local_type} gibt es hier schon"
        d.load_runner(local_type, FederatedRunner(self, inst, remote_type, type=local_type))
        return ''

    def register_proxies(self):
        """ alle Proxies aus instances[].runner eintragen """
        for inst in list(self.instances.values()):
            for remote_type, local_type in inst.runner.items():
                error = self.register_proxy(inst, remote_type, local_type)
                if error:
                    self.error(f"Proxy {local_type} ({remote_type}@{inst.id}): {error}")

    @op("Runner einer Instanz hier als Proxy verfuegbar machen (nur im RAM)", success={'type': 'str'},
        name='add_proxy')
    def add_proxy_op(self, instance: str = '', runner: str = '', name: str = ''):
        """
        :param instance: host:port, host oder Name der Instanz
        :param runner: Typ des Runners auf der Instanz
        :param name: Name hier (leer = runner)
        """
        try:
            inst = self.instance(instance)
        except KeyError as e:
            return self.fail(str(e))
        runner, name = str(runner or '').strip(), str(name or runner or '').strip()
        if not runner:
            return self.fail("runner fehlt")
        error = self.register_proxy(inst, runner, name)
        if error:
            return self.fail(error)
        inst.runner[runner] = name
        return self.success(f"{runner}@{inst.id} ist hier als {name} verfuegbar", type=name, ui_reload=True)

    def remote_runners(self, inst: Instance) -> list:
        res = self.send_job(inst, {'type': self.type, 'op': 'runners'})
        if not res.get('success'):
            raise ValueError(str(res.get('message', res)))
        return res.get('runners') or []

    def part_instance(self, p: base.Page, params={}):
        self.nav(p, "Instanz")
        try:
            inst = self.instance(params.get('instance', ''))
        except KeyError as e:
            p.div(w.escape(str(e)), _class='error')
            return
        p.h2(f"Runner von {inst.name or inst.id}")
        try:
            runners = self.remote_runners(inst)
        except ValueError as e:
            p.div("Fehler: " + w.escape(str(e)), _class='error')
            return
        rows = [['Runner', 'Geladen', 'Hier als', '']]
        for row in runners:
            rows.append(self.remote_runner_row(inst, row))
        p(w.table(rows))

    def remote_runner_row(self, inst: Instance, row: dict) -> list:
        remote = row['type']
        local = inst.runner.get(remote, '')
        if local:
            btn = w.a("oeffnen", f"?type={local}", title=f"Proxy {local} oeffnen")
        else:
            btn = self.action_btn({'type': self.type, 'op': 'add_proxy', 'instance': inst.id, 'runner': remote},
                                  label="Als Proxy", hint=f"{remote} von {inst.id} hier als {remote} verfuegbar machen")
        return [w.escape(remote) + (' (Proxy)' if row.get('proxy') else ''), 'ja' if row.get('loaded') else 'nein',
                w.escape(local), btn]

    def own_port(self) -> int:
        """ Port dieser Instanz (Arg port, Standard 7070) """
        args = self.args if self.args is not None and hasattr(self.args, 'get') else {}
        try:
            return int(args.get('port', 7070) or 7070)
        except (TypeError, ValueError):
            return 7070

    @staticmethod
    def token_of(request) -> str:
        auth = request.headers.get('Authorization', '')
        if auth.startswith('Bearer '):
            return auth[7:].strip()
        token = request.form.get('token') or request.args.get('token')
        if not token and request.is_json:
            token = (request.get_json(silent=True) or {}).get('token')
        return str(token or '')

    def nxj_http(self):
        from flask import request, Response
        res = self.handle_token(self.token_of(request), request.remote_addr)
        status = 401 if not res.get('success', True) and self.is_auth_error(res) else 200
        return Response(json.dumps(res, default=str, ensure_ascii=False), status=status,
                        mimetype='application/json')

    @staticmethod
    def is_auth_error(res) -> bool:
        msg = str(res.get('message', ''))
        return any(t in msg for t in ('Token', 'Schluessel', 'require_crypt', 'Entschluesseln'))

    def setupRestApp(self, app):
        try:
            app.add_url_rule('/api/nxj', 'nxrunner_api_nxj', view_func=self.nxj_http, methods=['POST'])
            self.info('Federation: /api/nxj eingerichtet')
        except Exception as e:
            self.error('/api/nxj nicht eingerichtet: ' + str(e))

    # ------------------------------------------------------------------
    # Seite
    # ------------------------------------------------------------------

    def nav(self, p: base.Page, active=None):
        p.nav(("Uebersicht", self.link(self.part_index), "Instanzen und Schluessel"),
              ("Einstellungen", self.link(self.part_settings), "Abgleich (Sync) der Federated-Runner ein-/ausschalten"),
              ("Instanz", None, "Runner einer Instanz, ueber den Link in der Instanzen-Tabelle"),
              active=active)

    def part_index(self, p: base.Page, params={}):
        self.nav(p, "Uebersicht")
        p.h2("Instanzen")
        p(self.instances_table())
        p.h2("Schluessel")
        rows = [[k.name, k.type, k.algorithm, k.file or ''] for k in self.keys.values()]
        p(w.table([['Name', 'Typ', 'Algorithmus', 'Datei']] + rows))
        p.p(f"Eingehend: POST /api/nxj, require_crypt={self.require_crypt}")

    def part_settings(self, p: base.Page, params={}):
        self.nav(p, "Einstellungen")
        p.h2("Sync")
        p.p(f"Federated-Runner werden alle {self.interval} s mit den Instanzen abgeglichen. "
            f"Sync ist {'an' if self.sync else 'aus'} (gilt bis zum Neustart).")
        p.div(self.action_btn({'type': self.type, 'op': 'set_sync', 'enabled': '0' if self.sync else '1'},
                              label="Abschalten" if self.sync else "Einschalten",
                              hint="Abgleich aller Federated-Runner " + ("abschalten" if self.sync else "einschalten")))

    def instances_table(self):
        rows = [['Instanz', 'Name', 'Verschluesselt', 'Letzter Kontakt', 'Proxies', '']]
        for inst in self.instances.values():
            btn = self.action_btn({'type': self.type, 'op': 'ping', 'instance': inst.id}, label="Ping",
                                  hint=f"Signierten Test-Job an {inst.id} senden")
            link = w.a(inst.id, self.link(self.part_instance, instance=inst.id),
                       title="Runner dieser Instanz anzeigen und als Proxy auswaehlen")
            proxies = ', '.join(f"{r} → {l}" for r, l in inst.runner.items())
            rows.append([link, inst.name, 'ja' if inst.require_crypt else 'nein',
                         self.format_time(inst.last_seen), proxies, btn])
        return w.table(rows)

    @staticmethod
    def format_time(ts) -> str:
        """ Zeitstempel als Datum/Uhrzeit mit Abstand, z.B. 13.12.2026 14:05:03 (vor 5 min) """
        if not ts:
            return 'nie'
        ago = max(0, int(time.time() - ts))
        if ago < 60:
            rel = f"{ago} s"
        elif ago < 3600:
            rel = f"{ago // 60} min"
        elif ago < 86400:
            rel = f"{ago // 3600} h"
        else:
            rel = f"{ago // 86400} d"
        return time.strftime('%d.%m.%Y %H:%M:%S', time.localtime(ts)) + f" (vor {rel})"
