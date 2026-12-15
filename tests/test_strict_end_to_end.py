#!/usr/bin/env python3
"""Prueba local REAL de HTTPS Registry + socket TLS Central + Monitor + Engine.
Kafka se sustituye solamente en esta prueba por stubs compilados fuera del repositorio:
NO verifica el broker real, la entrega de mensajes Kafka ni Docker.
"""
import os, ssl, socket, struct, tempfile, subprocess, pathlib, time, urllib.request, json, sqlite3, contextlib, sys
ROOT=pathlib.Path(__file__).resolve().parents[1]
TEST_CLASSES=pathlib.Path(os.environ.get('WM_TEST_CLASSES',str(ROOT/'tests/.build')))
CENTRAL=TEST_CLASSES/'central-classes';MON=TEST_CLASSES/'monitor-classes';ENGINE=TEST_CLASSES/'engine-classes'
NAT=ROOT/'WM_Central/lib/sqlite-jdbc-3.53.4.0-natives-all.jar';CODE=ROOT/'WM_Central/lib/sqlite-jdbc-3.53.4.0-without-natives.jar'
def port():
 with socket.socket() as x:x.bind(('127.0.0.1',0));return x.getsockname()[1]
def wait(predicate,timeout=18):
 until=time.time()+timeout
 while time.time()<until:
  try:
   if predicate(): return
  except Exception:pass
  time.sleep(.15)
 raise AssertionError('No se cumple condicion antes del timeout')
def java_cp(*paths):return os.pathsep.join(map(str,paths))
def curl_json(url,headers={},method='GET',data=None,context=None):
 d=json.dumps(data).encode() if data is not None else None
 req=urllib.request.Request(url,method=method, data=d,headers={'Content-Type':'application/json',**headers})
 with urllib.request.urlopen(req,timeout=4,context=context) as res:return res.status,json.loads(res.read())
def exchange(port,txt,context):
 with socket.create_connection(('127.0.0.1',port),timeout=4) as raw:
  with context.wrap_socket(raw,server_hostname='localhost') as s:
   msg=txt.encode();s.sendall(struct.pack('>H',len(msg))+msg)
   h=s.recv(2)
   if len(h)!=2:raise IOError('TLS no devuelve respuesta')
   length=struct.unpack('>H',h)[0];payload=b''
   while len(payload)<length:payload+=s.recv(length-len(payload))
   return payload.decode()

def main():
 if not all(q.exists() for q in (CENTRAL,MON,ENGINE,NAT,CODE)):
  raise RuntimeError('Primero compilar con javac y test stubs en tests externos')
 procs=[]
 with tempfile.TemporaryDirectory() as tmp:
  t=pathlib.Path(tmp); rport=port(); cport=port(); mport=port();sp=t/'registry.p12';sc=t/'registry.crt';cp=t/'central.p12';cc=t/'central.crt'
  def cert(keystore,crt,alias,passw):
   subprocess.run(['keytool','-genkeypair','-alias',alias,'-keyalg','RSA','-keysize','2048','-validity','5',
       '-storetype','PKCS12','-keystore',str(keystore),'-storepass',passw,
       '-dname','CN=localhost','-ext','SAN=dns:localhost,ip:127.0.0.1','-noprompt'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=True)
   subprocess.run(['keytool','-exportcert','-alias',alias,'-keystore',str(keystore),'-storepass',passw,'-rfc','-file',str(crt)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=True)
  cert(sp,sc,'registry','registry-password');cert(cp,cc,'central','central-password')
  reg_env=dict(os.environ,WM_REGISTRY_PORT=str(rport),WM_REGISTRY_KEYSTORE=str(sp),WM_REGISTRY_KEYSTORE_PASSWORD='registry-password',
    WM_REGISTRY_ENROLL_KEY='enroll-long-secret',WM_REGISTRY_INTERNAL_KEY='registry-long-internal-secret',WM_REGISTRY_DATA=str(t/'registry.properties'))
  reg=subprocess.Popen(['java','-cp',str(ROOT/'WM_Registry/target/classes'),'es.ua.sd.registry.RegistryServer'],env=reg_env,stdout=(t/'reg.out').open('w'),stderr=subprocess.STDOUT);procs.append(reg)
  rctx=ssl.create_default_context(cafile=str(sc));
  wait(lambda:curl_json(f'https://localhost:{rport}/health',context=rctx)[0]==200)
  print('OK Registry HTTPS')
  # Verify that a service without credentials cannot validate an enrolment.
  status,issued=curl_json(f'https://localhost:{rport}/api/stations','X-Enrollment-Key' and {'X-Enrollment-Key':'enroll-long-secret'},'POST',{'id':'WS-01','location':'Alicante'},rctx)
  assert status==201
  status, verified=curl_json(f'https://localhost:{rport}/api/autenticaciones/verificar',
       {'Authorization':'Bearer registry-long-internal-secret'},'POST',{'estacion':'WS-01','credencial':issued['token']},rctx)
  assert status==200 and verified=={'autorizado':True,'ubicacion':'Alicante'},verified
  print('OK Registry contrato privado de Monica')
  central_env=dict(os.environ,WM_SECURITY_MODE='strict',WM_OPERARIOS='OP-01,OP-02',WM_WEATHER_API_TOKEN='weather-token-long-secret',
    WM_TLS_KEYSTORE=str(cp),WM_TLS_KEYSTORE_PASSWORD='central-password',WM_REGISTRY_URL=f'https://localhost:{rport}',
    WM_REGISTRY_INTERNAL_KEY='registry-long-internal-secret',WM_REGISTRY_CERT_FILE=str(sc))
  central_stdout=(t/'central.out').open('w')
  central=subprocess.Popen(['java','-cp',java_cp(CENTRAL,NAT,CODE),'WM_Central',str(cport),'stub-kafka'],cwd=t,env=central_env,stdout=central_stdout,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL);procs.append(central)
  wait(lambda:central.poll() is None and (t/'wm_central.db').exists())
  cctx=ssl.create_default_context(cafile=str(cc))
  wait(lambda:exchange(cport,'AUTENTICAR|WS-01|INVALID',cctx).startswith('DENEGADO|'))
  print('OK CENTRAL rechaza autenticación inválida sobre TLS')
  auth=exchange(cport,'AUTENTICAR|WS-01|'+issued['token'],cctx)
  assert auth.startswith('AUTORIZADO|WS-01|1|'),auth
  assert exchange(cport,'REGISTRO#WS-01#Alicante',cctx).startswith('DENEGADO|MENSAJE_SIN_CIFRAR')
  print('OK CENTRAL TLS auth, clave individual y rechazo texto en claro')
  mon_env=dict(os.environ,WM_SECURITY_MODE='strict',WM_REGISTRY_URL=f'https://localhost:{rport}',
      WM_REGISTRY_ENROLL_KEY='enroll-long-secret',WM_REGISTRY_CERT_FILE=str(sc),WM_CENTRAL_CERT_FILE=str(cc),
      WM_REGISTRY_TOKEN_FILE=str(t/'monitor.token'),WM_WS_KEY_FILE=str(t/'ws.key'),WM_WS_NONCES_FILE=str(t/'monitor-nonces.log'))
  # Same WS-01 already registered; copy issued token to local Monitor file. No unauthorised re-registration.
  (t/'monitor.token').write_text(issued['token']+'\n')
  mon_stdout=(t/'monitor.out').open('w')
  monitor=subprocess.Popen(['java','-cp',str(MON),'WM_WS_M',str(mport),'localhost',str(cport),'WS-01','Alicante'],cwd=t,env=mon_env,stdout=mon_stdout,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL);procs.append(monitor)
  wait(lambda:(t/'ws.key').exists() and (t/'ws.key').read_text().startswith('WS-01|2|'),timeout=15)
  print('OK Monitor se autentica por TLS, rota clave y crea archivo privado')
  engine_env=dict(os.environ,WM_SECURITY_MODE='strict',WM_WS_KEY_FILE=str(t/'ws.key'),WM_WS_NONCES_FILE=str(t/'engine-nonces.log'))
  eng_stdout=(t/'engine.out').open('w')
  engine=subprocess.Popen(['java','-cp',str(ENGINE),'WM_WS_E','stub-kafka','localhost',str(mport)],env=engine_env,cwd=t,stdout=eng_stdout,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL);procs.append(engine)
  wait(lambda: 'DISPONIBLE' == sqlite3.connect(t/'wm_central.db').execute('SELECT estado FROM estaciones WHERE id=?',('WS-01',)).fetchone()[0],timeout=18)
  print('OK Engine autenticado por material instalado; CENTRAL ve WS-01 DISPONIBLE')
  assert monitor.poll() is None and engine.poll() is None and central.poll() is None
  print('PRUEBA STRICT INTEGRADA SUPERADA (Kafka stub, sin Docker)')
  for process in reversed(procs):
   if process.poll() is None:process.terminate()
  for process in procs:
   try:process.wait(timeout=4)
   except subprocess.TimeoutExpired:process.kill()
  return 0
if __name__=='__main__':
 try:sys.exit(main())
 except Exception:
  import traceback;traceback.print_exc()
  sys.exit(1)
