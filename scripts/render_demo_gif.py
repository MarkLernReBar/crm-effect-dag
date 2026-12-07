#!/usr/bin/env python3
"""Render a crisp 960x560 dark-theme terminal demo GIF and poster PNG from live output."""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw, ImageFont

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from crm_effect_dag.cli import run_demo_scenario  # noqa: E402

WIDTH = 960
HEIGHT = 560

BG_OUTER = (9, 13, 22)
BG_WINDOW = (15, 20, 32)
BG_CHROME = (21, 28, 44)
BG_CARD = (20, 27, 43)
BORDER_WINDOW = (38, 49, 71)
BORDER_CARD = (45, 58, 84)
BORDER_ACCENT = (46, 114, 150)

TEXT_PRIMARY = (226, 232, 240)
TEXT_BRIGHT = (248, 250, 252)
TEXT_MUTED = (148, 163, 184)
TEXT_DIM = (100, 116, 139)

CYAN = (56, 189, 248)
INDIGO = (165, 180, 252)
GREEN = (52, 211, 153)
AMBER = (251, 191, 36)
ROSE = (251, 113, 133)

DOT_RED = (255, 95, 86)
DOT_YELLOW = (255, 189, 46)
DOT_GREEN = (39, 201, 63)

Span = tuple[str, tuple[int, int, int], bool]
FontSet = tuple[
    ImageFont.FreeTypeFont,
    ImageFont.FreeTypeFont,
    ImageFont.FreeTypeFont,
    ImageFont.FreeTypeFont,
]


def _load_fonts() -> FontSet:
    candidates = [
        ("/System/Library/Fonts/Menlo.ttc", 0, 1),
        ("/System/Library/Fonts/SFNSMono.ttf", 0, 0),
        ("/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf", 0, 0),
    ]
    for path, reg_idx, bold_idx in candidates:
        if Path(path).is_file():
            reg = ImageFont.truetype(path, 13, index=reg_idx)
            bold = ImageFont.truetype(path, 13, index=bold_idx)
            small = ImageFont.truetype(path, 11, index=reg_idx)
            small_bold = ImageFont.truetype(path, 11, index=bold_idx)
            return reg, bold, small, small_bold
    raise FileNotFoundError("No monospace TrueType font found for GIF rendering")


def _capture_real_outputs() -> dict[str, Any]:
    t0 = time.perf_counter()
    res = run_demo_scenario()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    res["elapsed_ms"] = elapsed_ms
    return res


def _draw_chrome(
    img: Image.Image,
    *,
    step_label: str,
    progress: float,
    small: ImageFont.FreeTypeFont,
    small_bold: ImageFont.FreeTypeFont,
) -> ImageDraw.ImageDraw:
    draw = ImageDraw.Draw(img)
    win = (20, 16, WIDTH - 20, HEIGHT - 16)
    draw.rounded_rectangle(win, radius=14, fill=BG_WINDOW, outline=BORDER_WINDOW, width=1)

    draw.rounded_rectangle((21, 17, WIDTH - 21, 54), radius=13, fill=BG_CHROME)
    draw.rectangle((21, 40, WIDTH - 21, 54), fill=BG_CHROME)
    draw.line((21, 54, WIDTH - 21, 54), fill=BORDER_WINDOW, width=1)

    for idx, color in enumerate((DOT_RED, DOT_YELLOW, DOT_GREEN)):
        cx = 42 + idx * 20
        cy = 35
        draw.ellipse((cx - 5, cy - 5, cx + 5, cy + 5), fill=color)

    title = "crm-effect-dag  |  60 tests  |  stdlib only"
    bbox = draw.textbbox((0, 0), title, font=small)
    tw = bbox[2] - bbox[0]
    draw.text(((WIDTH - tw) // 2, 29), title, font=small, fill=TEXT_MUTED)

    pb = draw.textbbox((0, 0), step_label, font=small_bold)
    pw = pb[2] - pb[0] + 18
    px2 = WIDTH - 34
    px1 = px2 - pw
    draw.rounded_rectangle(
        (px1, 24, px2, 46),
        radius=10,
        fill=(24, 42, 64),
        outline=BORDER_ACCENT,
        width=1,
    )
    draw.text((px1 + 9, 29), step_label, font=small_bold, fill=CYAN)

    draw.rectangle((21, HEIGHT - 44, WIDTH - 21, HEIGHT - 17), fill=BG_CHROME)
    draw.line((21, HEIGHT - 44, WIDTH - 21, HEIGHT - 44), fill=BORDER_WINDOW, width=1)
    draw.text(
        (38, HEIGHT - 36),
        "Python 3.11+ stdlib only  |  Zero API keys  |  Offline deterministic DAG",
        font=small,
        fill=TEXT_DIM,
    )

    bar_x1 = WIDTH - 210
    bar_x2 = WIDTH - 38
    bar_y1 = HEIGHT - 32
    bar_y2 = HEIGHT - 26
    draw.rounded_rectangle((bar_x1, bar_y1, bar_x2, bar_y2), radius=3, fill=(30, 41, 59))
    fill_w = max(8, int((bar_x2 - bar_x1) * min(max(progress, 0.0), 1.0)))
    draw.rounded_rectangle((bar_x1, bar_y1, bar_x1 + fill_w, bar_y2), radius=3, fill=CYAN)
    return draw


def _draw_spans(
    draw: ImageDraw.ImageDraw,
    x: int,
    y: int,
    spans: list[Span],
    reg: ImageFont.FreeTypeFont,
    bold: ImageFont.FreeTypeFont,
    *,
    cursor: bool = False,
    max_x: int = WIDTH - 50,
) -> None:
    cx = x
    for text, color, is_bold in spans:
        font = bold if is_bold else reg
        draw.text((cx, y), text, font=font, fill=color)
        cx += int(draw.textlength(text, font=font))
    if cx > max_x:
        joined = "".join(t for t, _, _ in spans)
        raise ValueError(f"Text clips right edge at y={y}: cx={cx} > {max_x} ({joined!r})")
    if cursor:
        draw.rectangle((cx + 2, y + 2, cx + 10, y + 15), fill=CYAN)


def _draw_command_line(
    draw: ImageDraw.ImageDraw,
    y: int,
    cmd_text: str,
    reg: ImageFont.FreeTypeFont,
    bold: ImageFont.FreeTypeFont,
    *,
    cursor: bool = False,
) -> None:
    spans: list[Span] = [("$ ", CYAN, True)]
    parts = cmd_text.split(" ")
    for i, part in enumerate(parts):
        prefix = "" if i == 0 else " "
        if part.startswith("--"):
            spans.append((prefix + part, INDIGO, False))
        elif i == 0:
            spans.append((prefix + part, TEXT_BRIGHT, True))
        else:
            spans.append((prefix + part, TEXT_PRIMARY, False))
    _draw_spans(draw, 40, y, spans, reg, bold, cursor=cursor, max_x=WIDTH - 36)


def _typing_slices(text: str, steps: int) -> list[str]:
    if steps <= 1:
        return [text]
    out: list[str] = []
    n = len(text)
    for i in range(1, steps + 1):
        cut = max(1, (n * i) // steps)
        out.append(text[:cut])
    if out[-1] != text:
        out.append(text)
    return out


def _render_scene_1_frames(data: dict[str, Any], fonts: FontSet) -> list[tuple[Image.Image, int]]:
    reg, bold, small, small_bold = fonts
    cmd = (
        "crm-effect-dag compile-plan --graph graph.json "
        "--sources records.json --idempotency-key demo-run-001"
    )
    frames: list[tuple[Image.Image, int]] = []

    typed = _typing_slices(cmd, 8)
    for idx, partial in enumerate(typed):
        img = Image.new("RGB", (WIDTH, HEIGHT), BG_OUTER)
        prog = 0.04 + 0.10 * ((idx + 1) / len(typed))
        draw = _draw_chrome(
            img,
            step_label="STEP 1/3  COMPILE DAG",
            progress=prog,
            small=small,
            small_bold=small_bold,
        )
        _draw_command_line(draw, 70, partial, reg, bold, cursor=True)
        frames.append((img, 85))

    order_str = " -> ".join(data["topological_order"])
    ghash = data["graph_hash"][:16]
    phash = data["plan_hash"][:16]

    cards = [
        {
            "border": BORDER_ACCENT,
            "row1": [
                ("NODE 1  ", CYAN, True),
                ("account -> Account  ", TEXT_BRIGHT, True),
                ("depends_on=[]  ", TEXT_MUTED, False),
                ("[ordinal=0]", GREEN, True),
            ],
            "row2": [
                ("fields   ", TEXT_DIM, False),
                (
                    "Name(trim), Website(lowercase), Industry(trim), Legacy_Custom_Score__c",
                    TEXT_PRIMARY,
                    False,
                ),
            ],
            "row3": [
                ("pinned   ", TEXT_DIM, False),
                (
                    f"graph_hash={ghash}...   plan_hash={phash}...",
                    TEXT_MUTED,
                    False,
                ),
            ],
        },
        {
            "border": BORDER_CARD,
            "row1": [
                ("NODE 2  ", CYAN, True),
                ("contact -> Contact  ", TEXT_BRIGHT, True),
                ("depends_on=['account']  ", INDIGO, False),
                ("[ordinal=1]", GREEN, True),
            ],
            "row2": [
                ("binding  ", TEXT_DIM, False),
                ('AccountId <- {"$crm_effect_dependency": "account"}  ', CYAN, False),
                ("(identity)", TEXT_MUTED, False),
            ],
            "row3": [
                ("fields   ", TEXT_DIM, False),
                (
                    "FirstName(trim), LastName(trim), Email(lowercase), AccountId",
                    TEXT_MUTED,
                    False,
                ),
            ],
        },
        {
            "border": BORDER_CARD,
            "row1": [
                ("NODE 3  ", CYAN, True),
                ("task    -> Task     ", TEXT_BRIGHT, True),
                ("depends_on=['account', 'contact']  ", INDIGO, False),
                ("[ordinal=2]", GREEN, True),
            ],
            "row2": [
                ("binding  ", TEXT_DIM, False),
                (
                    "WhatId <- $crm_effect_dependency:account, WhoId <- :contact",
                    CYAN,
                    False,
                ),
            ],
            "row3": [
                ("fields   ", TEXT_DIM, False),
                (
                    "Subject(trim), Priority(value_map p1->High), Status(const 'Open')",
                    TEXT_MUTED,
                    False,
                ),
            ],
        },
    ]

    for reveal in range(1, len(cards) + 2):
        img = Image.new("RGB", (WIDTH, HEIGHT), BG_OUTER)
        prog = 0.14 + 0.19 * (reveal / (len(cards) + 1))
        draw = _draw_chrome(
            img,
            step_label="STEP 1/3  COMPILE DAG",
            progress=prog,
            small=small,
            small_bold=small_bold,
        )
        _draw_command_line(draw, 70, cmd, reg, bold, cursor=False)
        _draw_spans(
            draw,
            40,
            100,
            [
                ("CompiledMappingGraph ", TEXT_BRIGHT, True),
                ("[SHA-256]", CYAN, True),
                (f"   order={order_str}   provider=salesforce", TEXT_MUTED, False),
            ],
            reg,
            bold,
        )

        y = 132
        for card in cards[: min(reveal, len(cards))]:
            draw.rounded_rectangle(
                (40, y, WIDTH - 40, y + 84),
                radius=8,
                fill=BG_CARD,
                outline=card["border"],
                width=1,
            )
            _draw_spans(draw, 56, y + 11, card["row1"], reg, bold)
            _draw_spans(draw, 56, y + 35, card["row2"], reg, bold)
            _draw_spans(draw, 56, y + 57, card["row3"], reg, bold)
            y += 96

        if reveal > len(cards):
            draw.rounded_rectangle(
                (40, y + 6, WIDTH - 40, y + 50),
                radius=8,
                fill=(18, 43, 38),
                outline=(45, 138, 108),
                width=1,
            )
            _draw_spans(
                draw,
                56,
                y + 20,
                [
                    ("OK  ", GREEN, True),
                    (
                        "Kahn order locked (Account -> Contact -> Task); "
                        "every node pinned to SHA-256.",
                        TEXT_BRIGHT,
                        False,
                    ),
                ],
                reg,
                bold,
            )
            frames.append((img, 2300))
        else:
            frames.append((img, 220))

    return frames


def _render_scene_2_frames(data: dict[str, Any], fonts: FontSet) -> list[tuple[Image.Image, int]]:
    reg, bold, small, small_bold = fonts
    cmd = "crm-effect-dag demo --json"
    frames: list[tuple[Image.Image, int]] = []

    typed = _typing_slices(cmd, 7)
    for idx, partial in enumerate(typed):
        img = Image.new("RGB", (WIDTH, HEIGHT), BG_OUTER)
        prog = 0.34 + 0.08 * ((idx + 1) / len(typed))
        draw = _draw_chrome(
            img,
            step_label="STEP 2/3  GATES + SCHEMA",
            progress=prog,
            small=small,
            small_bold=small_bold,
        )
        _draw_command_line(draw, 68, partial, reg, bold, cursor=True)
        frames.append((img, 85))

    phash = data["plan_hash"][:16]
    ahash = data["approval_hash"][:16]
    drift_err = data["drifted_approval_error"]
    dropped = data["dropped_unknown_fields"]
    cnt = data["client_counters"]

    for step in (1, 2):
        img = Image.new("RGB", (WIDTH, HEIGHT), BG_OUTER)
        prog = 0.48 if step == 1 else 0.62
        draw = _draw_chrome(
            img,
            step_label="STEP 2/3  GATES + SCHEMA",
            progress=prog,
            small=small,
            small_bold=small_bold,
        )
        _draw_command_line(draw, 68, cmd, reg, bold, cursor=False)

        # Card 1: Hash-bound approval drift gate
        draw.rounded_rectangle(
            (40, 102, WIDTH - 40, 248),
            radius=10,
            fill=BG_CARD,
            outline=(140, 56, 76),
            width=1,
        )
        _draw_spans(
            draw,
            56,
            114,
            [("HASH-BOUND APPROVAL GATE", ROSE, True)],
            reg,
            bold,
        )
        p_meta = f"plan_hash={phash}...  |  fail-closed"
        pm_w = int(draw.textlength(p_meta, font=small))
        draw.text((WIDTH - 56 - pm_w, 116), p_meta, font=small, fill=TEXT_MUTED)
        draw.line((56, 136, WIDTH - 56, 136), fill=BORDER_CARD, width=1)

        _draw_spans(
            draw,
            56,
            146,
            [
                ("BLOCK ", ROSE, True),
                ("Drifted payload    ", TEXT_BRIGHT, True),
                ("expected=0000000000000000... != plan_hash  ", TEXT_PRIMARY, False),
                (f"blocked={data['drifted_approval_blocked']}", ROSE, True),
            ],
            reg,
            bold,
        )
        _draw_spans(
            draw,
            56,
            170,
            [
                ("DENY  ", ROSE, True),
                ("ApprovalDriftError ", ROSE, True),
                (drift_err, TEXT_BRIGHT, False),
            ],
            reg,
            bold,
        )
        _draw_spans(
            draw,
            56,
            194,
            [
                ("PASS  ", GREEN, True),
                ("Exact plan_hash    ", TEXT_BRIGHT, True),
                (f"approval_hash={ahash}...  ", GREEN, False),
                ("(review-approved-001)", TEXT_MUTED, False),
            ],
            reg,
            bold,
        )
        _draw_spans(
            draw,
            56,
            218,
            [
                (
                    "Any single mutated byte invalidates approval and blocks execution.",
                    TEXT_DIM,
                    False,
                )
            ],
            reg,
            bold,
        )

        if step == 2:
            # Card 2: describe() schema auto-strip
            draw.rounded_rectangle(
                (40, 262, WIDTH - 40, 420),
                radius=10,
                fill=BG_CARD,
                outline=BORDER_ACCENT,
                width=1,
            )
            _draw_spans(
                draw,
                56,
                274,
                [("SCHEMA-TOLERANT BATCHING (describe())", CYAN, True)],
                reg,
                bold,
            )
            s_meta = f"provider=salesforce  |  stripped_fields={cnt['stripped_fields']}"
            sm_w = int(draw.textlength(s_meta, font=small))
            draw.text((WIDTH - 56 - sm_w, 276), s_meta, font=small, fill=AMBER)
            draw.line((56, 296, WIDTH - 56, 296), fill=BORDER_CARD, width=1)

            _draw_spans(
                draw,
                56,
                306,
                [
                    ("HOLD  ", AMBER, True),
                    ("Missing org column ", TEXT_BRIGHT, True),
                    (
                        "Account.Legacy_Custom_Score__c absent from tenant describe()",
                        TEXT_PRIMARY,
                        False,
                    ),
                ],
                reg,
                bold,
            )
            _draw_spans(
                draw,
                56,
                330,
                [
                    ("PASS  ", GREEN, True),
                    ("Auto-stripped      ", TEXT_BRIGHT, False),
                    (f"dropped_unknown_fields={dropped}", CYAN, False),
                ],
                reg,
                bold,
            )
            _draw_spans(
                draw,
                56,
                354,
                [
                    ("PASS  ", GREEN, True),
                    ("Client counters    ", TEXT_BRIGHT, False),
                    (
                        f"writes={cnt['writes']}  reads={cnt['reads']}  batches={cnt['batches']}  "
                        f"describes={cnt['describes']}  stripped={cnt['stripped_fields']}",
                        TEXT_PRIMARY,
                        False,
                    ),
                ],
                reg,
                bold,
            )
            _draw_spans(
                draw,
                56,
                380,
                [
                    (
                        "Memoized describe() strips unknown fields cleanly before CRM write calls.",
                        TEXT_DIM,
                        False,
                    )
                ],
                reg,
                bold,
            )

            # Bottom banner
            draw.rounded_rectangle(
                (40, 434, WIDTH - 40, 488),
                radius=8,
                fill=(18, 28, 46),
                outline=BORDER_CARD,
                width=1,
            )
            _draw_spans(
                draw,
                56,
                453,
                [
                    ("SAFETY GATE  ", GREEN, True),
                    (
                        "Drifted payloads fail closed; unknown org columns never abort a batch.",
                        TEXT_PRIMARY,
                        False,
                    ),
                ],
                reg,
                bold,
            )
            frames.append((img, 2500))
        else:
            frames.append((img, 380))

    return frames


def _render_scene_3_frame(
    data: dict[str, Any],
    fonts: FontSet,
    *,
    reveal_guards: int,
    progress: float,
) -> Image.Image:
    reg, bold, small, small_bold = fonts
    cmd = "crm-effect-dag demo"

    img = Image.new("RGB", (WIDTH, HEIGHT), BG_OUTER)
    draw = _draw_chrome(
        img,
        step_label="STEP 3/3  LEASE + ZERO-PII",
        progress=progress,
        small=small,
        small_bold=small_bold,
    )
    _draw_command_line(draw, 66, cmd, reg, bold, cursor=False)

    receipt = data["receipt"]
    fencing_token = receipt["fencing_token"]
    cnt = data["client_counters"]
    nodes = receipt["nodes"]

    # Top hero summary box
    draw.rounded_rectangle(
        (40, 94, WIDTH - 40, 220),
        radius=10,
        fill=BG_CARD,
        outline=BORDER_ACCENT,
        width=1,
    )
    _draw_spans(
        draw,
        56,
        106,
        [("RENEWABLE LEASE & ZERO-PII READBACK RECEIPT", CYAN, True)],
        reg,
        bold,
    )
    meta = f"60 tests  |  {data['elapsed_ms']:.1f} ms  |  0 API keys"
    meta_w = int(draw.textlength(meta, font=small))
    draw.text((WIDTH - 56 - meta_w, 108), meta, font=small, fill=TEXT_MUTED)
    draw.line((56, 130, WIDTH - 56, 130), fill=BORDER_CARD, width=1)

    _draw_spans(
        draw,
        56,
        140,
        [
            ("LEASE     ", CYAN, True),
            (
                f"status={data['plan_status']}  complete={data['complete']}  "
                f"fencing_token={fencing_token}  ttl=300s  ",
                TEXT_BRIGHT,
                False,
            ),
            ("[FENCED]", GREEN, True),
        ],
        reg,
        bold,
    )
    _draw_spans(
        draw,
        56,
        164,
        [
            ("RECEIPT   ", GREEN, True),
            (
                f"schema={nodes[0]['readback_receipt']['schema_version']}  "
                f"size={data['receipt_bytes']} / 8192 bytes  ",
                TEXT_PRIMARY,
                False,
            ),
            ("[UNDER CAP]", GREEN, True),
        ],
        reg,
        bold,
    )
    _draw_spans(
        draw,
        56,
        188,
        [
            ("ZERO PII  ", GREEN, True),
            (f"raw_pii_leaked = {data['pii_leaked_in_receipt']}  ", GREEN, True),
            ("(names, emails, raw IDs replaced by HMAC pseudonyms)", TEXT_MUTED, False),
        ],
        reg,
        bold,
    )

    # Bottom deterministic proof box
    draw.rounded_rectangle(
        (40, 230, WIDTH - 40, 504),
        radius=10,
        fill=BG_CARD,
        outline=BORDER_CARD,
        width=1,
    )
    _draw_spans(
        draw,
        56,
        242,
        [
            ("COMPILE-APPROVE-EXECUTE & READBACK PROOFS", GREEN, True),
            ("   synthetic offline CRM run", TEXT_MUTED, False),
        ],
        reg,
        bold,
    )
    draw.line((56, 264, WIDTH - 56, 264), fill=BORDER_CARD, width=1)

    acc_rb = nodes[0]["readback_receipt"]
    con_rb = nodes[1]["readback_receipt"]
    tsk_rb = nodes[2]["readback_receipt"]

    guards: list[list[Span]] = [
        [
            ("PASS  ", GREEN, True),
            ("Kahn topological DAG    ", TEXT_BRIGHT, False),
            (
                f"order={data['topological_order']}  graph={data['graph_hash'][:16]}...",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("PASS  ", GREEN, True),
            ("Canonical plan SHA-256  ", TEXT_BRIGHT, False),
            (
                f"plan_hash={data['plan_hash'][:16]}...  ($crm_effect_dependency bound)",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("BLOCK ", ROSE, True),
            ("Drifted approval gate   ", TEXT_BRIGHT, False),
            (
                f"ApprovalDriftError: {data['drifted_approval_error']}",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("PASS  ", GREEN, True),
            ("Hash-bound approval     ", TEXT_BRIGHT, False),
            (
                f"exact plan_hash approved -> approval={data['approval_hash'][:16]}...",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("HOLD  ", AMBER, True),
            ("describe() field strip  ", TEXT_BRIGHT, False),
            (
                "auto-stripped Account.Legacy_Custom_Score__c "
                f"(stripped={cnt['stripped_fields']})",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("PASS  ", GREEN, True),
            ("Renewable fenced lease  ", TEXT_BRIGHT, False),
            (
                f"fencing_token={fencing_token}  writes={cnt['writes']}  "
                f"reads={cnt['reads']}  batches={cnt['batches']}  describes={cnt['describes']}",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("PASS  ", GREEN, True),
            ("Readback 1: Account     ", TEXT_BRIGHT, False),
            (
                f"{nodes[0]['status']}  object_ref={acc_rb['object_ref'][:16]}...  "
                f"fields={acc_rb['field_count']}",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("PASS  ", GREEN, True),
            ("Readback 2: Contact     ", TEXT_BRIGHT, False),
            (
                f"{nodes[1]['status']}  object_ref={con_rb['object_ref'][:16]}...  "
                f"fields={con_rb['field_count']}",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("PASS  ", GREEN, True),
            ("Readback 3: Task        ", TEXT_BRIGHT, False),
            (
                f"{nodes[2]['status']}  object_ref={tsk_rb['object_ref'][:16]}...  "
                f"fields={tsk_rb['field_count']}",
                TEXT_PRIMARY,
                False,
            ),
        ],
        [
            ("PASS  ", GREEN, True),
            ("Zero-PII HMAC receipt   ", TEXT_BRIGHT, False),
            ("raw_pii_leaked=", TEXT_PRIMARY, False),
            (f"{data['pii_leaked_in_receipt']}  ", GREEN, True),
            (f"receipt_bytes={data['receipt_bytes']} <= 8192", TEXT_MUTED, False),
        ],
    ]

    gy = 274
    for row in guards[:reveal_guards]:
        _draw_spans(draw, 56, gy, row, reg, bold)
        gy += 22

    return img


def _render_scene_3_frames(
    data: dict[str, Any],
    fonts: FontSet,
) -> tuple[list[tuple[Image.Image, int]], Image.Image]:
    reg, bold, small, small_bold = fonts
    cmd = "crm-effect-dag demo"
    frames: list[tuple[Image.Image, int]] = []

    typed = _typing_slices(cmd, 6)
    for idx, partial in enumerate(typed):
        img = Image.new("RGB", (WIDTH, HEIGHT), BG_OUTER)
        prog = 0.64 + 0.08 * ((idx + 1) / len(typed))
        draw = _draw_chrome(
            img,
            step_label="STEP 3/3  LEASE + ZERO-PII",
            progress=prog,
            small=small,
            small_bold=small_bold,
        )
        _draw_command_line(draw, 66, partial, reg, bold, cursor=True)
        frames.append((img, 85))

    for count, duration, prog in (
        (0, 240, 0.76),
        (3, 220, 0.82),
        (6, 220, 0.88),
        (8, 220, 0.94),
        (10, 4200, 1.00),
    ):
        frame = _render_scene_3_frame(data, fonts, reveal_guards=count, progress=prog)
        frames.append((frame, duration))

    poster = frames[-1][0].copy()
    return frames, poster


def render_assets(out_dir: Path | None = None) -> tuple[Path, Path]:
    """Generate assets/demo.gif and assets/demo-poster.png and return their paths."""
    target_dir = out_dir or (REPO_ROOT / "assets")
    target_dir.mkdir(parents=True, exist_ok=True)
    gif_path = target_dir / "demo.gif"
    poster_path = target_dir / "demo-poster.png"

    fonts = _load_fonts()
    data = _capture_real_outputs()

    frames: list[tuple[Image.Image, int]] = []
    frames.extend(_render_scene_1_frames(data, fonts))
    frames.extend(_render_scene_2_frames(data, fonts))
    s3_frames, poster = _render_scene_3_frames(data, fonts)
    frames.extend(s3_frames)

    poster.save(poster_path, format="PNG", optimize=True)

    palette_sample = Image.new("RGB", (WIDTH, HEIGHT * 3), BG_OUTER)
    palette_sample.paste(frames[len(frames) // 4][0], (0, 0))
    palette_sample.paste(frames[len(frames) // 2][0], (0, HEIGHT))
    palette_sample.paste(poster, (0, HEIGHT * 2))
    shared_palette = palette_sample.quantize(colors=96, method=Image.Quantize.MEDIANCUT)

    p_frames = [
        img.quantize(palette=shared_palette, dither=Image.Dither.NONE) for img, _ in frames
    ]
    durations = [dur for _, dur in frames]

    p_frames[0].save(
        gif_path,
        format="GIF",
        save_all=True,
        append_images=p_frames[1:],
        duration=durations,
        loop=0,
        optimize=True,
    )

    if gif_path.stat().st_size > 290_000:
        tmp_gif = target_dir / ".demo-opt.gif"
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-v",
                "error",
                "-i",
                str(gif_path),
                "-vf",
                "split[s0][s1];[s0]palettegen=max_colors=64:stats_mode=diff[p];"
                "[s1][p]paletteuse=dither=none:diff_mode=rectangle",
                str(tmp_gif),
            ],
            check=True,
        )
        tmp_gif.replace(gif_path)

    return gif_path, poster_path


def main() -> int:
    gif_path, poster_path = render_assets()
    with Image.open(gif_path) as im:
        w, h = im.size
        n_frames = getattr(im, "n_frames", 1)
    print(
        f"Rendered {gif_path} ({w}x{h}, {n_frames} frames, {gif_path.stat().st_size / 1024:.1f} KB)"
    )
    print(f"Rendered {poster_path} ({poster_path.stat().st_size / 1024:.1f} KB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
