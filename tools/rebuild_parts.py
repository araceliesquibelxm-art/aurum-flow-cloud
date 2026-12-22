#!/usr/bin/env python3
"""Join downloaded AURUM FLOW Drive parts in their numeric order."""
import argparse, re
from pathlib import Path

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--input-folder', required=True, type=Path)
p.add_argument('--prefix', required=True, help='Part prefix, e.g. trades_raw')
p.add_argument('--output', required=True, type=Path)
a = p.parse_args()
rx = re.compile(re.escape(a.prefix) + r'__part(\d{4})of(\d{4})\.bin$')
found = []
for f in a.input_folder.iterdir():
    m = rx.fullmatch(f.name)
    if m: found.append((int(m.group(1)), int(m.group(2)), f))
if not found:
    raise SystemExit('No se encontraron partes con ese prefijo.')
found.sort()
total = found[0][1]
if len(found) != total or [x[0] for x in found] != list(range(1, total+1)):
    raise SystemExit(f'Faltan partes: encontradas {len(found)} de {total}. No se creó el archivo.')
a.output.parent.mkdir(parents=True, exist_ok=True)
with a.output.open('wb') as out:
    for i, (_, _, f) in enumerate(found, 1):
        with f.open('rb') as inp:
            while True:
                block = inp.read(1024*1024)
                if not block: break
                out.write(block)
        print(f'Parte {i}/{total} agregada')
print(f'Archivo reconstruido: {a.output} ({a.output.stat().st_size:,} bytes)')
