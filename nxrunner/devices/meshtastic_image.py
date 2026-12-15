"""
Unvollstaendig empfangene Bilder (progressive JPEG) moeglichst gut anzeigen.

Strategien fuer fehlende Pakete, in der Reihenfolge, in der die erste dekodierbare angezeigt wird:
  - combined: unbeschaedigte Scans vollstaendig, beschaedigte bis zur ersten Luecke (der Decoder ergaenzt
              den Rest des Scans mit Nullen). Im Vergleich mit dem Original (48 Faelle, 6 Bilder) in 40 Faellen
              die beste, sonst fast gleichauf.
  - skip:     Scans mit Luecken ganz weglassen: eher unscharf als gestoert.
  - prefix:   nur der lueckenlose Anfang.
  - zeros:    fehlende Pakete mit Nullbytes auffuellen. Einzige Moeglichkeit, wenn Tabellen vor dem ersten Scan
              fehlen; sonst entstehen Bloecke und Farbstoerungen.
"""
import io

SOI = b'\xff\xd8'
EOI = b'\xff\xd9'
SOS = 0xDA
DHT = 0xC4

STRATEGIES = [
    ('combined', "Scans bis zur Lücke", "Unbeschädigte Scans vollständig, beschädigte bis zur ersten Lücke"),
    ('skip', "Scans übersprungen", "Scans mit Lücken weggelassen: eher unscharf als gestört"),
    ('prefix', "nur Anfang", "Nur der lückenlose Anfang bis zum ersten fehlenden Paket"),
    ('zeros', "mit 0 aufgefüllt", "Fehlende Pakete durch Nullbytes ersetzt: fehlende Bereiche zeigen Blöcke "
                                  "oder Störungen"),
]


def decode_jpeg(data: bytes):
    """ (auch abgeschnittene) JPEG dekodieren und als vollstaendige JPEG liefern, None wenn nichts dekodierbar ist """
    if not data:
        return None
    from PIL import Image, ImageFile
    old = ImageFile.LOAD_TRUNCATED_IMAGES
    ImageFile.LOAD_TRUNCATED_IMAGES = True
    try:
        im = Image.open(io.BytesIO(data))
        im.load()
        out = io.BytesIO()
        im.convert('RGB').save(out, 'JPEG', quality=85)
        return out.getvalue()
    except Exception:
        return None
    finally:
        ImageFile.LOAD_TRUNCATED_IMAGES = old


def chunk_size(parts: dict, count: int, default: int) -> int:
    """ Groesse eines vollen Pakets (das letzte ist meist kuerzer) """
    sizes = [len(v) for i, v in parts.items() if i < count - 1]
    return max(sizes) if sizes else default


def filled_bytes(parts: dict, chunk: int) -> tuple:
    """
    Pakete 0..letztes empfangenes in Reihenfolge, fehlende mit Nullbytes aufgefuellt.
    :return: (daten, [(start, ende), ...] der aufgefuellten Bereiche)
    """
    if 0 not in parts:
        return b'', []
    out, gaps, pos = [], [], 0
    for i in range(max(parts) + 1):
        part = parts.get(i)
        if part is None:
            part = bytes(chunk)
            gaps.append((pos, pos + chunk))
        out.append(part)
        pos += len(part)
    return b''.join(out), gaps


def prefix_bytes(parts: dict) -> bytes:
    out, i = [], 0
    while i in parts:
        out.append(parts[i])
        i += 1
    return b''.join(out)


def entropy_end(data: bytes, pos: int) -> int:
    """ Ende der komprimierten Daten eines Scans: naechster Marker ausser Stuffing (FF00) und Restart (FFD0-D7) """
    n = len(data)
    while pos < n - 1:
        if data[pos] == 0xFF and data[pos + 1] != 0x00 and not 0xD0 <= data[pos + 1] <= 0xD7:
            return pos
        pos += 1
    return n


def next_marker(data: bytes, pos: int) -> int:
    """ naechster echter Marker ab pos (zum Wiederaufsetzen hinter einer kaputten Stelle) """
    return entropy_end(data, pos)


def jpeg_segments(data: bytes) -> list:
    """
    JPEG in Segmente zerlegen: [(marker, start, ende), ...]; ein SOS-Segment umfasst die folgenden Scan-Daten.
    An kaputten Stellen (z.B. aufgefuellte Luecke im Header eines Segments) geht es am naechsten Marker weiter.
    """
    segments, pos, n = [], 2, len(data)
    while pos + 4 <= n:
        if data[pos] != 0xFF:
            pos = next_marker(data, pos + 1)
            continue
        marker = data[pos + 1]
        if marker == 0xD9:
            break
        length = int.from_bytes(data[pos + 2:pos + 4], 'big')
        end = pos + 2 + length
        if length < 2 or end > n:
            pos = next_marker(data, pos + 2)
            continue
        if marker == SOS:
            end = entropy_end(data, end)
        segments.append((marker, pos, end))
        pos = end
    return segments


def overlaps(start: int, end: int, gaps: list) -> bool:
    return any(start < g_end and g_start < end for g_start, g_end in gaps)


def scan_header(data: bytes, start: int) -> tuple:
    """ (Komponenten, Ss, Se, Ah, Al) aus dem SOS-Header """
    ns = data[start + 4]
    comps = tuple(data[start + 5 + 2 * k] for k in range(ns))
    params = start + 5 + 2 * ns
    ss, se, ahl = data[params], data[params + 1], data[params + 2]
    return comps, ss, se, ahl >> 4, ahl & 0x0F


class CoefficientLevels:
    """
    Merkt je Komponente und Koeffizient, bis zu welcher Bit-Stufe (Al) die Daten vorliegen. Ein Verfeinerungs-Scan
    (Ah > 0) ist nur nutzbar, wenn alle seine Koeffizienten genau auf Stufe Ah stehen.
    """

    def __init__(self):
        self.levels = {}

    def usable(self, comps, ss, se, ah) -> bool:
        if ah == 0:
            return True
        return all(self.levels.get((c, k)) == ah for c in comps for k in range(ss, se + 1))

    def apply(self, comps, ss, se, al):
        for c in comps:
            for k in range(ss, se + 1):
                self.levels[(c, k)] = al


def scan_cut(data: bytes, start: int, end: int, gaps: list):
    """
    Ende des nutzbaren Teils eines beschaedigten Scans: Beginn der ersten Luecke hinter dem SOS-Header,
    None wenn schon der Header betroffen ist
    """
    header_end = start + 2 + int.from_bytes(data[start + 2:start + 4], 'big')
    if overlaps(start, header_end, gaps):
        return None
    cuts = [g_start for g_start, g_end in gaps if g_start < end and g_end > header_end]
    return min(cuts) if cuts else end


def skip_broken_scans(data: bytes, gaps: list, keep_partial: bool = False) -> bytes:
    """
    Scans, die einen aufgefuellten Bereich beruehren, weglassen, ebenso Verfeinerungen, deren Grundlage fehlt;
    alle anderen behalten. Die Header-Segmente vor dem ersten Scan muessen vollstaendig sein, sonst b''.
    """
    if not data.startswith(SOI):
        return b''
    out, pending_tables, levels, seen_scan = [SOI], [], CoefficientLevels(), False
    for marker, start, end in jpeg_segments(data):
        broken = overlaps(start, end, gaps)
        if marker != SOS:
            if not seen_scan and broken:
                return b''
            if not seen_scan:
                out.append(data[start:end])
            elif not broken:
                pending_tables.append(data[start:end])  # z.B. DHT vor dem naechsten Scan
            continue
        seen_scan = True
        comps, ss, se, ah, al = scan_header(data, start)
        cut = scan_cut(data, start, end, gaps) if broken and keep_partial else (None if broken else end)
        if cut is None or not levels.usable(comps, ss, se, ah):
            continue
        out.extend(pending_tables)
        pending_tables = []
        out.append(data[start:cut])  # abgeschnittener Scan: der Decoder ergaenzt den Rest mit Nullen
        levels.apply(comps, ss, se, al)
    return b''.join(out) + EOI if seen_scan else b''


def partial_variants(parts: dict, count: int, default_chunk: int) -> list:
    """
    Alle Strategien fuer ein unvollstaendiges Bild, die erste ist die beste (Reihenfolge von STRATEGIES).
    :return: [(schluessel, titel, tooltip, jpeg), ...] nur dekodierbare
    """
    filled, gaps = filled_bytes(parts, chunk_size(parts, count, default_chunk))
    sources = {
        'combined': skip_broken_scans(filled, gaps, keep_partial=True) if gaps else b'',
        'skip': skip_broken_scans(filled, gaps) if gaps else b'',
        'zeros': filled if gaps else b'',
        'prefix': prefix_bytes(parts),
    }
    result = []
    for key, title, hint in STRATEGIES:
        jpeg = decode_jpeg(sources[key])
        if jpeg:
            result.append((key, title, hint, jpeg))
    return result
