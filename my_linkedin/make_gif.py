"""
make_gif.py — LinkedIn post GIF generator (common template)
============================================================
Usage:
    python make_gif.py posts/day6_spark_diagnostic.html
    python make_gif.py posts/day6_spark_diagnostic.html --width 900

Rules:
  - Elements with class 'gif-exclude' are hidden before capture
    (use this for LinkedIn post text that should NOT appear in the GIF)
  - Auto-measures diagram height after hiding gif-exclude elements
  - Captures 40 frames over one animation cycle
  - Auto-crops excess background and adds uniform padding
  - Saves <filename>.gif in the same folder as the HTML
"""
import asyncio, io, sys
from pathlib import Path
from PIL import Image, ImageChops

# ── config ────────────────────────────────────────────────────────────────────
FRAMES   = 40        # number of frames to capture
INTERVAL = 50        # ms between frames
WIDTH    = 820       # default canvas width
PAD      = 20        # px padding added after auto-crop
BG_COLOR = None      # auto-detected from corner pixel


# ── helpers ───────────────────────────────────────────────────────────────────

def parse_args():
    html_path, width = None, WIDTH
    for arg in sys.argv[1:]:
        if arg.endswith('.html'):
            html_path = Path(arg)
        elif arg == '--width' and sys.argv.index(arg) + 1 < len(sys.argv):
            width = int(sys.argv[sys.argv.index(arg) + 1])
    if html_path is None:
        raise SystemExit('Usage: python make_gif.py <path/to/post.html> [--width N]')
    return html_path.resolve(), width


def detect_bg(img: Image.Image):
    """Sample the top-left corner pixel as the background colour."""
    return img.convert('RGB').getpixel((2, 2))


def nonbg_bbox(img: Image.Image, bg):
    r, g, b, _ = img.split()
    diff = ImageChops.difference(
        Image.merge('RGB', (r, g, b)),
        Image.new('RGB', img.size, bg)
    )
    return diff.getbbox()


def autocrop(frames, pad):
    """Find the tightest content bbox across all frames, crop + add padding."""
    bg = detect_bg(frames[0])
    union = None
    for f in frames:
        bb = nonbg_bbox(f, bg)
        if bb is None:
            continue
        union = bb if union is None else (
            min(union[0], bb[0]), min(union[1], bb[1]),
            max(union[2], bb[2]), max(union[3], bb[3]),
        )
    if union is None:
        return frames  # nothing to crop

    W, H = frames[0].size
    l = max(0, union[0] - pad)
    t = max(0, union[1] - pad)
    r = min(W, union[2] + pad)
    b = min(H, union[3] + pad)
    print(f"Cropped: {W}x{H} -> {r-l}x{b-t}  (pad={pad}px)")
    return [f.crop((l, t, r, b)) for f in frames]


# ── main ──────────────────────────────────────────────────────────────────────

async def capture(html_path: Path, width: int):
    from playwright.async_api import async_playwright

    HIDE_JS = "document.querySelectorAll('.gif-exclude').forEach(e => e.style.display='none')"

    # measure height with gif-exclude hidden
    async with async_playwright() as p:
        browser = await p.chromium.launch()
        page = await browser.new_page(viewport={'width': width, 'height': 2000})
        await page.goto(html_path.as_uri())
        await page.wait_for_timeout(300)
        await page.evaluate(HIDE_JS)
        height = await page.evaluate('document.body.scrollHeight')
        await browser.close()

    print(f"Diagram: {width} x {height}  |  {html_path.name}")

    # capture frames
    raw_frames = []
    async with async_playwright() as p:
        browser = await p.chromium.launch()
        page = await browser.new_page(viewport={'width': width, 'height': height})
        await page.goto(html_path.as_uri())
        await page.wait_for_timeout(300)
        await page.evaluate(HIDE_JS)
        for i in range(FRAMES):
            png = await page.screenshot(full_page=False)
            raw_frames.append(Image.open(io.BytesIO(png)).convert('RGBA'))
            await page.wait_for_timeout(INTERVAL)
        await browser.close()

    # crop + palette convert
    cropped = autocrop(raw_frames, PAD)
    palette_frames = [
        f.convert('P', palette=Image.ADAPTIVE, colors=256) for f in cropped
    ]

    out = html_path.with_suffix('.gif')
    palette_frames[0].save(
        out,
        save_all=True,
        append_images=palette_frames[1:],
        loop=0,
        duration=INTERVAL,
        optimize=False,
    )
    print(f"GIF saved: {out}  ({out.stat().st_size // 1024} KB)")


if __name__ == '__main__':
    html, width = parse_args()
    asyncio.run(capture(html, width))
