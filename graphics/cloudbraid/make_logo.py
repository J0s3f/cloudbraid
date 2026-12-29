#!/usr/bin/env python3
"""Generate the Cloudbraid logo files (standard library only).

Three strands woven into a braid. Run from the repository root.
"""
import math
import struct
import zlib

BG = (30, 27, 75)
STRANDS = [(56, 189, 248), (45, 212, 191), (167, 139, 250)]  # sky, teal, violet
SIZE = 64.0
TOP, BOTTOM, CX, AMP, PERIOD = 10.0, 54.0, 32.0, 14.0, 44.0
WIDTH, GAP = 8.5, 4.0
STEPS = 96


def strands():
    """The points (x, y, depth) of each strand, from top to bottom."""
    out = []
    for i in range(len(STRANDS)):
        phase = 2 * math.pi * i / 3
        pts = []
        for k in range(STEPS + 1):
            y = TOP + (BOTTOM - TOP) * k / STEPS
            a = 2 * math.pi * y / PERIOD + phase
            # a flat figure-eight path: sideways sin(a), depth sin(2a)
            pts.append((CX + AMP * math.sin(a), y, math.sin(2 * a)))
        out.append(pts)
    return out


def hexa(c):
    return "#%02x%02x%02x" % c


def layers():
    """The strokes making up the braid, back to front: (colour, width, points, round cap)."""
    lines = strands()
    out = [(colour, WIDTH, pts, True) for colour, pts in zip(STRANDS, lines)]
    # redraw each strand where it passes over another, with a gap around it
    for colour, pts in zip(STRANDS, lines):
        run = []
        for p in pts + [(0, 0, -1)]:
            if p[2] > 0.15:
                run.append(p)
                continue
            if len(run) > 20:
                # the gap is shorter than the strand, which so stays in one piece
                out.append((BG, WIDTH + GAP, run[8:-8], False))
                out.append((colour, WIDTH, run, False))
            run = []
    return out


def svg_mark():
    out = ['<rect width="64" height="64" rx="14" fill="%s"/>' % hexa(BG)]
    for colour, width, pts, round_cap in layers():
        out.append('<path d="M%s" fill="none" stroke="%s" stroke-width="%.1f" stroke-linecap="%s"/>'
                   % (" L".join("%.1f %.1f" % p[:2] for p in pts), hexa(colour), width,
                      "round" if round_cap else "butt"))
    return "".join(out)


def svg_icon():
    return '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">%s</svg>\n' % svg_mark()


def svg_logo(text_colour):
    return ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 64" role="img" aria-label="Cloudbraid">'
            '%s<text x="78" y="44" font-family="Segoe UI,Inter,Helvetica,Arial,sans-serif" '
            'font-size="38" font-weight="600" fill="%s">Cloudbraid</text></svg>\n' % (svg_mark(), text_colour))


def covers(px, py, width, pts, round_cap):
    """Whether a stroke along pts covers the point."""
    half = width / 2
    if not pts[0][1] - half <= py <= pts[-1][1] + half:
        return False
    for i, (a, b) in enumerate(zip(pts, pts[1:])):
        dx, dy = b[0] - a[0], b[1] - a[1]
        t = ((px - a[0]) * dx + (py - a[1]) * dy) / (dx * dx + dy * dy)
        if not round_cap and ((i == 0 and t < 0) or (i == len(pts) - 2 and t > 1)):
            continue
        t = max(0.0, min(1.0, t))
        if (px - a[0] - t * dx) ** 2 + (py - a[1] - t * dy) ** 2 <= half * half:
            return True
    return False


def render(width, height, mark, offset, bg_fill, supersample=3):
    """Rasterise the mark, mark pixels wide, at offset on a canvas."""
    scale = mark / SIZE
    strokes = layers()[::-1]  # front first
    rows = []
    for y in range(height):
        row = bytearray()
        for x in range(width):
            acc = [0, 0, 0, 0]
            for sy in range(supersample):
                for sx in range(supersample):
                    px = (x + (sx + 0.5) / supersample - offset[0]) / scale
                    py = (y + (sy + 0.5) / supersample - offset[1]) / scale
                    r = 14.0
                    qx = max(abs(px - 32) - (32 - r), 0.0)
                    qy = max(abs(py - 32) - (32 - r), 0.0)
                    inside = math.hypot(qx, qy) <= r
                    colour, alpha = (BG, 255) if inside else (bg_fill, 255) if bg_fill else ((0, 0, 0), 0)
                    if inside and TOP - WIDTH < py < BOTTOM + WIDTH and CX - AMP - WIDTH < px < CX + AMP + WIDTH:
                        colour = next((c for c, w, pts, cap in strokes if covers(px, py, w, pts, cap)), BG)
                    for i in range(3):
                        acc[i] += colour[i] * alpha
                    acc[3] += alpha
            n = supersample * supersample
            if acc[3]:
                row += bytes([acc[0] // acc[3], acc[1] // acc[3], acc[2] // acc[3], acc[3] // n])
            else:
                row += b"\0\0\0\0"
        rows.append(bytes(row))
    raw = b"".join(b"\0" + r for r in rows)

    def chunk(tag, data):
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data))

    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 6, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b""))


def ico(sizes):
    images = [render(s, s, s, (0, 0), None) for s in sizes]
    head = struct.pack("<HHH", 0, 1, len(sizes))
    offset = 6 + 16 * len(sizes)
    entries = b""
    for size, data in zip(sizes, images):
        entries += struct.pack("<BBBBHHII", size % 256, size % 256, 0, 0, 1, 32, len(data), offset)
        offset += len(data)
    return head + entries + b"".join(images)


def write(path, data):
    with open(path, "wb") as f:
        f.write(data.encode() if isinstance(data, str) else data)


if __name__ == "__main__":
    img = "docs/static/img/"
    write(img + "cloudbraid-icon.svg", svg_icon())
    write(img + "cloudbraid-logo-on-dark.svg", svg_logo("#ffffff"))
    write(img + "cloudbraid-logo-on-light.svg", svg_logo("#1e1b4b"))
    write(img + "cloudbraid-32x32.png", render(32, 32, 32, (0, 0), None))
    write(img + "cloudbraid-256x256.png", render(256, 256, 256, (0, 0), None))
    write(img + "cloudbraid-1200x630.png", render(1200, 630, 420, (390, 105), (30, 27, 75), supersample=2))
    write("graphics/cloudbraid/braid.ico", ico([16, 32, 48, 64, 128, 256]))
