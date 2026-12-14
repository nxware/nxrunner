# /api/nxj – signierte Jobs zwischen Instanzen

Runner: `nxrunner.federation:Federation` Entry-Point `federation`.
Der Abschnitt in den Args hat als Schluessel den Typ des Runners (Name unter `runners`); fehlt er, gelten
Standardwerte. Ohne `keys` wird `V4_INNER_SECRET` als Schluessel `v4` genutzt, wenn vorhanden.

```yaml
runners:
  federation: nxrunner.federation:Federation

federation:
  interval: 3267             # Sekunden zwischen den Abgleichen der Federated-Runner
  require_crypt: false       # eingehend nur verschluesselte Jobs annehmen
  instances:
    - host: 192.168.178.78
      port: 7070
      require_crypt: false   # ausgehend an diese Instanz verschluesseln
  keys:
    key1:
      type: v4_inner_secret  # HS256 mit V4_INNER_SECRET (nweb.yml)
    key2:
      type: openssh
      file: /home/pi/fog.pri # ed25519 -> EdDSA, rsa -> RS256, ecdsa -> ES256
    key3:
      type: crypt            # Verschluesselung ueber den Crypt-Runner
      runner: crypt          # Runner-Name, z.B. crypt: nxrunner.system.crypt:CryptRunner
```

Bei `type: crypt` wird der Job immer verschluesselt: `enc` = `encrypt_to_base64` des Crypt-Runners (Fernet mit
dessen `key_file`), entschluesselt mit `decrypt_base64`. Das JWT ist HS256-signiert mit
sha256("nxj-sign:" + Inhalt der Schluesseldatei). Beide Instanzen brauchen dieselbe Schluesseldatei.

## Anfrage

`POST /api/nxj` mit dem JWT als Form-/JSON-Feld `token` oder Header `Authorization: Bearer <jwt>`.

- Header: `kid` = Name des Schluessels (muss auf beiden Seiten gleich konfiguriert sein)
- Claims: `iss` (Absender-Name), `iat`, `exp` (60 s), `jti` (Einmal-ID, Replay-Schutz)
- `job`: der Job als Objekt, **oder** `enc`: Job-JSON per Fernet verschluesselt,
  Schluessel = sha256("nxj:" + Secret bzw. privater Schluessel als PKCS8-DER)

Der Job wird auf dem Root-Dispatcher ausgefuehrt, die Antwort ist dessen JSON-Ergebnis.
Abgelehnte Tokens liefern HTTP 401 mit `{"success": false, "message": ...}`.

## Federated-Runner

Runner mit dem Mixin `nxrunner.federation:Federated` werden alle `interval` Sekunden abgeglichen: Die Federation
fragt jede Instanz per `federated_runners`, welche der lokalen Federated-Typen dort ebenfalls laufen, und ruft
dann `on_federated_instance(federation, instance)` auf. Mit `federated_call(federation, instance, op, ...)`
ruft der Runner eine Op seines Gegenstuecks auf.

- `Deployments` gleicht so die Hosttabelle `deployment_hosts` ab: neue Hosts werden uebernommen, bei bekannten
  die Host-Infos, wenn sie neuer sind (`info.checked`). Instanzen mit `send_to` (lokal oder entfernt) werden
  ausgelassen.
- `Kassenbuch` (nxbot) uebernimmt Bons mit Positionen, die es lokal noch nicht gibt (per guid, Ops
  `federation_bon_guids` und `federation_bons`). Die Warteschlange `jobq` mit den Bildern bleibt lokal;
  Aenderungen und Loeschungen bekannter Bons werden nicht abgeglichen.

## Schluesseltyp aes256gcm

```yaml
  keys:
    key4:
      type: aes256gcm
      secret: mysecretverylongkey   # mind. 16 Zeichen, auf allen Instanzen gleich
```

Nur Standardverfahren (Web Crypto, Java, .NET, Go, Node, OpenSSL), Jobs werden immer verschluesselt:

1. Schluessel ableiten: HKDF-SHA256 (RFC 5869), IKM = secret (UTF-8), Salt leer, Laenge 32 Byte;
   `info = "nxj-sig"` fuer die Signatur, `info = "nxj-enc"` fuer die Verschluesselung.
2. Job-JSON mit AES-256-GCM verschluesseln: 12 Byte Zufalls-Nonce, AAD = Schluesselname (`kid`, UTF-8),
   Tag 16 Byte. Claim `enc` = base64url ohne Padding von `nonce || ciphertext || tag`.
3. JWT mit Header `{"alg": "HS256", "kid": "<name>"}` und den Claims `iss`, `iat`, `exp`, `jti`, `enc`
   (optional `port`) mit dem nxj-sig-Schluessel signieren.

## Proxies: Runner anderer Instanzen

```yaml
  instances:
    - host: 192.168.178.78
      port: 7070
      runner:
        runner_a: remote_runner_a   # runner_a der Instanz ist hier als remote_runner_a verfuegbar
```

Jobs an `remote_runner_a` gehen signiert ueber `/api/nxj` an `runner_a` der Instanz (`type` wird ersetzt).
Auf der Seite Federation -> Instanz (Link in der Instanzen-Tabelle) stehen die Runner der Instanz (Op `runners`);
"Als Proxy" (Op `add_proxy`) macht einen davon bis zum Neustart hier verfuegbar. Ein vorhandener lokaler Runner
mit demselben Namen wird nicht ueberschrieben.

Die Seiten des Proxys kommen per Job `{"type": "<entfernt>", "page": "<seite>", ...}` (`api_page`) von der
Instanz. Links (`type=<entfernt>`, `<entfernt>=<seite>`) und Buttons (`"type": "<entfernt>"`) werden auf den
lokalen Namen umgeschrieben, damit Folgeaufrufe wieder ueber den Proxy laufen. Nur `part_*`-Seiten gehen so,
eigene `page_*`-Methoden des entfernten Runners nicht.

## Ops

| Op | Beschreibung |
|----|--------------|
| `call` | `instance`, `job` (JSON), `key` – Job signiert senden |
| `ping` | signierter `get_nxname`-Job |
| `instances`, `keys` | Uebersicht |
| `runners` | Runner dieser Instanz |
| `add_proxy` | `instance`, `runner`, `name` – Runner einer Instanz hier als Proxy |
| `federate` | Federated-Runner sofort abgleichen |
| `federated_runners` | `types` (kommagetrennt) – welche davon hier Federated sind |
