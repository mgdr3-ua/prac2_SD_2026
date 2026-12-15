#!/usr/bin/env python3
"""Compila contra stubs de Kafka (NO es una prueba con el cliente Kafka real)."""
from pathlib import Path
import subprocess
root=Path(__file__).resolve().parents[1]
tests=root/'tests';b=tests/'.build'
stubs=list((tests/'kafka_stub_sources').rglob('*.java'))
for name,source in (
 ('central',root/'WM_Central/src/main/java'),
 ('engine',root/'WM_WS/WM_WS_E/src/main/java'),
 ('fo',root/'WM_FO/src/main/java')):
 target=b/f'{name}-classes';target.mkdir(parents=True,exist_ok=True)
 files=stubs+list(source.rglob('*.java'))
 if name=='central':files+=list((root/'WM_Central/src/test/java').rglob('*.java'))
 subprocess.run(['javac','--release','17','-encoding','UTF-8','-d',str(target),*[str(f) for f in files]],check=True)
 print('Compilacion con STUBS OK:',name)
for name,src in (('monitor',root/'WM_WS/WM_WS_M'),('registry',root/'WM_Registry/src/main/java'),('weather',root/'WM_W/src/main/java')):
 target=b/f'{name}-classes';target.mkdir(parents=True,exist_ok=True)
 files=list(src.rglob('*.java'))
 subprocess.run(['javac','--release','17','-encoding','UTF-8','-d',str(target),*[str(f) for f in files]],check=True)
 print('Compilacion real sin dependencias externas OK:',name)
