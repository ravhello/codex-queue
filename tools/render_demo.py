"""Turn screenshots from the isolated demo into a captioned MP4 and GIF.

Requires Pillow and ffmpeg on PATH. Pass the directory of numbered captures.
"""
from __future__ import annotations

import argparse
import math
import os
import subprocess
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


FPS = 24
SCENES = (
    ("01-open", 2.2, 1, "Select an existing Codex chat", "Weekly usage is exhausted. The dashboard shows the next reset.", (109, 169)),
    ("02-selected", 1.2, 1, "Select an existing Codex chat", "The task keeps its model and settings.", (109, 169)),
    ("03-first-prompt", 1.3, 2, "Write the next prompts", "Keep working while the account waits for its weekly reset.", (620, 160)),
    ("04-two-prompts", 2.6, 2, "Write the next prompts", "A line with three dashes separates the two messages.", (467, 357)),
    ("05-waiting", 2.4, 3, "Queue the prompts", "Both messages are saved for the selected chat.", (454, 357)),
    ("06-scheduled", 3.8, 3, "Wait for the weekly reset", "The queue holds both prompts until the reset plus one minute.", (130, 517)),
    ("07-resuming", 2.0, 4, "Reset passed. Sending now.", "Recorded wait shortened. The runner sends the prompts in order.", None),
    ("08-completed", 3.7, 4, "Both prompts reached the same chat", "The last message in the task and the completed queue confirm delivery.", None),
)


def font(size: int, bold: bool = False):
    family = "SegoeUI" if os.name == "nt" else "DejaVuSans"
    names = ("segoeuib.ttf", "Segoe UI Bold.ttf") if bold else ("segoeui.ttf", "Segoe UI.ttf")
    font_dir = Path(os.environ.get("WINDIR", "/usr/share/fonts/truetype/dejavu")) / ("Fonts" if os.name == "nt" else "")
    for candidate in (*names, "DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf", family):
        try:
            return ImageFont.truetype(str(font_dir / candidate), size)
        except OSError:
            continue
    return ImageFont.load_default(size=size)


def interpolate(start, end, amount):
    progress = amount * amount * (3 - 2 * amount)
    return tuple(round(a + (b - a) * progress) for a, b in zip(start, end))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    captures = [
        Image.open(args.captures / f"{name}.png").convert("RGB")
        for name, *_ in SCENES
    ]
    width, height = captures[0].size
    if any(img.size != (width, height) for img in captures):
        raise ValueError("All captures must use the same viewport.")
    width -= width % 2
    height -= height % 2
    footer = 86
    output_size = (width, height + footer)
    font_heading = font(25, bold=True)
    font_caption = font(15)
    font_tag = font(13, bold=True)
    frame_counts = [round(scene[1] * FPS) for scene in SCENES]
    total = sum(frame_counts)
    args.output.mkdir(parents=True, exist_ok=True)
    video = args.output / "weekly-reset.mp4"
    gif = args.output / "weekly-reset.gif"
    encoder = [
        "ffmpeg", "-y", "-loglevel", "error", "-f", "rawvideo", "-pixel_format", "rgb24",
        "-video_size", f"{output_size[0]}x{output_size[1]}", "-framerate", str(FPS), "-i", "-",
        "-an", "-c:v", "libx264", "-crf", "16", "-pix_fmt", "yuv420p", "-movflags", "+faststart",
        str(video),
    ]
    previous_cursor = (66, 130)
    frame_index = 0
    with subprocess.Popen(encoder, stdin=subprocess.PIPE) as process:
        for scene, capture, count in zip(SCENES, captures, frame_counts):
            name, _, step, title, caption, cursor = scene
            base = Image.new("RGB", output_size, "#152b25")
            base.paste(capture.crop((0, 0, width, height)))
            draw = ImageDraw.Draw(base)
            draw.text((24, height + 12), f"0{step} / 04", font=font_tag, fill="#7be9b2")
            draw.text((108, height + 8), title, font=font_heading, fill="#f3fbf7")
            draw.text((108, height + 44), caption, font=font_caption, fill="#c6d9d2")
            draw.text((width - 164, height + 18), "SIMULATED QUOTA", font=font_tag, fill="#9ebeb2")
            for frame_no in range(count):
                frame = base.copy()
                draw = ImageDraw.Draw(frame)
                draw.rectangle((0, height + footer - 4, round(width * (frame_index + 1) / total), height + footer), fill="#7be9b2")
                if cursor is not None:
                    x, y = interpolate(previous_cursor, cursor, min(frame_no / (FPS * 0.6), 1))
                    if name in {"02-selected", "05-waiting"} and frame_no < FPS / 2:
                        radius = 8 + round(frame_no * 1.25)
                        draw.ellipse((x - radius, y - radius, x + radius, y + radius), outline="#008e67", width=2)
                    draw.polygon(
                        [(x, y), (x, y + 22), (x + 5, y + 17), (x + 10, y + 25),
                         (x + 14, y + 23), (x + 9, y + 15), (x + 18, y + 15)],
                        fill="#15241d", outline="#ffffff", width=1,
                    )
                process.stdin.write(frame.tobytes())
                frame_index += 1
            if cursor is not None:
                previous_cursor = cursor
        process.stdin.close()
        if process.wait():
            raise RuntimeError("MP4 encoding failed.")
    subprocess.run([
        "ffmpeg", "-y", "-loglevel", "error", "-i", str(video), "-filter_complex",
        "[0:v]fps=12,split[a][b];[a]palettegen=stats_mode=diff[p];[b][p]paletteuse=dither=bayer:diff_mode=rectangle",
        "-loop", "0", str(gif),
    ], check=True)
    social = Image.new("RGB", (1280, 640), "#152b25")
    logo_path = Path(__file__).resolve().parents[1] / "codex_queue" / "assets" / "codex-queue-128.png"
    logo = Image.open(logo_path).convert("RGBA").resize((74, 74), Image.Resampling.LANCZOS)
    social.paste(logo, (54, 58), logo)
    draw = ImageDraw.Draw(social)
    draw.text((57, 159), "Codex Queue", font=font(58, bold=True), fill="#f3fbf7")
    draw.multiline_text(
        (60, 277), "Queue prompts in\nyour Codex chat.", font=font(34, bold=True), fill="#f3fbf7", spacing=4,
    )
    draw.multiline_text(
        (60, 391), "Send them after the\nweekly usage reset.", font=font(30), fill="#7be9b2", spacing=6,
    )
    draw.text((61, 547), "github.com/ravhello/codex-queue", font=font(17), fill="#b9d1c7")
    preview = captures[5].resize((744, 424), Image.Resampling.LANCZOS)
    draw.rounded_rectangle((469, 106, 1233, 550), radius=13, fill="#345249")
    social.paste(preview, (479, 116))
    social.save(args.output / "social-preview.png", optimize=True)
    print(f"{math.ceil(total / FPS)} seconds; {video.stat().st_size:,} bytes MP4; {gif.stat().st_size:,} bytes GIF")


if __name__ == "__main__":
    main()
