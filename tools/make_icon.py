from __future__ import annotations

import struct
import zlib
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "codex_queue" / "assets" / "codex-queue.ico"
PNG32_OUT = OUT.with_name("codex-queue-32.png")
PNG128_OUT = OUT.with_name("codex-queue-128.png")


def rgba(size: int) -> bytearray:
    scale = 4
    working_size = size * scale
    pixels = bytearray(working_size * working_size * 4)
    dark = (19, 44, 39, 255)
    mint = (121, 233, 178, 255)
    white = (241, 252, 246, 255)
    muted = (142, 175, 164, 255)

    def capsule(x: float, y: float, ax: float, ay: float, bx: float, by: float, radius: float) -> bool:
        dx, dy = bx - ax, by - ay
        t = max(0, min(1, ((x - ax) * dx + (y - ay) * dy) / (dx * dx + dy * dy)))
        return (x - ax - t * dx) ** 2 + (y - ay - t * dy) ** 2 <= radius ** 2

    for row in range(working_size):
        y = (row + 0.5) * 64 / working_size
        for column in range(working_size):
            x = (column + 0.5) * 64 / working_size
            dx = max(12 - x, x - 52, 0)
            dy = max(12 - y, y - 52, 0)
            if dx * dx + dy * dy > 12 ** 2:
                continue
            color = dark
            # Terminal prompt, followed by two queued lines.
            if capsule(x, y, 15, 17, 24, 24, 2.8) or capsule(x, y, 24, 24, 15, 31, 2.8):
                color = mint
            elif capsule(x, y, 33, 30, 47, 30, 2.8):
                color = white
            elif capsule(x, y, 16, 43, 40, 43, 2.5):
                color = white
            elif capsule(x, y, 16, 52, 34, 52, 2.5):
                color = muted
            offset = (row * working_size + column) * 4
            pixels[offset : offset + 4] = bytes(color)

    data = bytearray(size * size * 4)
    for y in range(size):
        for x in range(size):
            samples = [
                (py * working_size + px) * 4
                for py in range(y * scale, (y + 1) * scale)
                for px in range(x * scale, (x + 1) * scale)
            ]
            opaque = [offset for offset in samples if pixels[offset + 3]]
            if opaque:
                index = (y * size + x) * 4
                color = [round(sum(pixels[offset + channel] for offset in opaque) / len(opaque)) for channel in range(3)]
                data[index : index + 4] = bytes([*color, round(255 * len(opaque) / len(samples))])
    return data


def png_from_rgba(size: int, pixels: bytes) -> bytes:
    def chunk(kind: bytes, payload: bytes) -> bytes:
        return struct.pack(">I", len(payload)) + kind + payload + struct.pack(">I", zlib.crc32(kind + payload) & 0xFFFFFFFF)

    raw = bytearray()
    stride = size * 4
    for y in range(size):
        raw.append(0)
        raw.extend(pixels[y * stride : (y + 1) * stride])
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(bytes(raw), 9)) + chunk(b"IEND", b"")


def write_ico() -> None:
    images = []
    for size in (16, 32, 48, 256):
        images.append((size, png_from_rgba(size, rgba(size))))

    header = struct.pack("<HHH", 0, 1, len(images))
    directory = bytearray()
    offset = 6 + 16 * len(images)
    payload = bytearray()
    for size, png in images:
        width = 0 if size == 256 else size
        height = 0 if size == 256 else size
        directory.extend(struct.pack("<BBBBHHII", width, height, 0, 0, 1, 32, len(png), offset))
        payload.extend(png)
        offset += len(png)

    ico = header + bytes(directory) + bytes(payload)
    png32 = png_from_rgba(32, rgba(32))
    png128 = png_from_rgba(128, rgba(128))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_bytes(ico)
    PNG32_OUT.write_bytes(png32)
    PNG128_OUT.write_bytes(png128)
    print(OUT)
    print(PNG32_OUT)
    print(PNG128_OUT)


if __name__ == "__main__":
    write_ico()
