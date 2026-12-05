from __future__ import annotations

import struct
import zlib
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "codex_queue" / "assets" / "codex-queue.ico"
PNG32_OUT = OUT.with_name("codex-queue-32.png")
PNG128_OUT = OUT.with_name("codex-queue-128.png")


def rgba(size: int) -> bytearray:
    data = bytearray(size * size * 4)

    def set_px(x: int, y: int, color: tuple[int, int, int, int]) -> None:
        if 0 <= x < size and 0 <= y < size:
            i = (y * size + x) * 4
            data[i : i + 4] = bytes(color)

    def rounded_rect(x0: int, y0: int, x1: int, y1: int, radius: int, color: tuple[int, int, int, int]) -> None:
        for y in range(y0, y1):
            for x in range(x0, x1):
                dx = max(x0 + radius - x, 0, x - (x1 - radius - 1))
                dy = max(y0 + radius - y, 0, y - (y1 - radius - 1))
                if dx * dx + dy * dy <= radius * radius:
                    set_px(x, y, color)

    rounded_rect(0, 0, size, size, size // 5, (18, 48, 40, 255))
    for row in range(3):
        y = size * (4 + 4 * row) // 18
        height = max(1, size // 9)
        color = (116, 234, 176, 255) if row == 0 else (228, 248, 239, 255)
        rounded_rect(size // 5, y, size // 3, y + height, height // 3, color)
        rounded_rect(size * 2 // 5, y, size * (14 - row) // 18, y + height, height // 3, color)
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
