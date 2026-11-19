# -*- coding: utf-8 -*-
from pathlib import Path
from rapidocr_onnxruntime import RapidOCR

ocr = RapidOCR()
base = Path(r"D:\过往项目汇总\AI\南京银行agent开发")
out = base / "_ocr_parse_raw.txt"
chunks = []
for i in range(1, 6):
    name = f"parse{i}.jpg"
    result, _ = ocr(str(base / name))
    chunks.append(f"==== {name} ====")
    items = []
    if result:
        for box, text, score in result:
            ys = [p[1] for p in box]
            xs = [p[0] for p in box]
            items.append((sum(ys) / 4, min(xs), text))
        items.sort()
        for _, _, text in items:
            chunks.append(text)
    chunks.append("")
out.write_text("\n".join(chunks), encoding="utf-8")
print("wrote", out, "bytes", out.stat().st_size)
