#!/usr/bin/env python3
"""Validaciones locales reproducibles, sin necesidad de Docker.
ATENCION: usa API Kafka SIMULADA para compilar Central/Engine/FO.
"""
from pathlib import Path
import subprocess, sys, os, tempfile, shutil
root=Path(__file__).resolve().parents[1]
tests=root/'tests';b=tests/'.build'
def run(args,**kw):
 print('\n+',' '.join(map(str,args)),flush=True)
 subprocess.run(list(map(str,args)),check=True,**kw)
run([sys.executable,tests/'test_release2_macarena.py'])
run([sys.executable,tests/'compilar_pruebas_sin_maven.py'])
sep=os.pathsep
central=b/'central-classes';engine=b/'engine-classes'
run(['javac','--release','17','-cp',str(central)+sep+str(engine),'-d',b/'central-classes',tests/'java/PruebaInteroperabilidadR2.java'])
with tempfile.TemporaryDirectory() as td:
 env=dict(os.environ,WM_WS_KEY_FILE=str(Path(td)/'ws.key'),WM_WS_NONCES_FILE=str(Path(td)/'nonces.log'))
 run(['java','-cp',str(central)+sep+str(engine),'PruebaInteroperabilidadR2'],env=env)
run(['java','-cp',str(central),'PruebaCifradoWS'])
# Los tests de SQLite requieren las dos partes del JAR proporcionado en el main.
nat=root/'WM_Central/lib/sqlite-jdbc-3.53.4.0-natives-all.jar';code=root/'WM_Central/lib/sqlite-jdbc-3.53.4.0-without-natives.jar'
with tempfile.TemporaryDirectory() as td:
 for cls in ('PruebaHistorialRiegos','PruebaRevocacionSeguridad'):
  run(['java','-cp',sep.join(map(str,(central,nat,code))),cls],cwd=td)
run([sys.executable,tests/'test_strict_end_to_end.py'])
if shutil.which('node'):
 for f in ('server.js','panel.js','db.js'):
  run(['node','--check',root/'API_Central'/f])
print('\nTODAS LAS PRUEBAS LOCALES DISPONIBLES SUPERADAS. Pendientes: Maven/Docker/Kafka real/AWS/laboratorio.')
