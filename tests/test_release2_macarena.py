#!/usr/bin/env python3
"""Pruebas reproducibles sin Internet, Maven ni Docker (JDK17+ y Python3).
Simula OpenWeather y API_Central sin falsear que la integración real está acabada.
"""
import contextlib
import http.server
import json
import os
import pathlib
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
REG = ROOT / 'WM_Registry'
WEATHER = ROOT / 'WM_W'
MON = ROOT / 'WM_WS/WM_WS_M'


def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def wait(url, ctx=None, timeout=12):
    end=time.time()+timeout
    while time.time()<end:
        try:
            with urllib.request.urlopen(url, context=ctx, timeout=1) as r:
                if r.status==200:
                    return
        except (urllib.error.URLError, OSError):
            time.sleep(.15)
    raise AssertionError('No inicia el servicio: '+url)


def request_json(url, method='GET', obj=None, headers=None, ctx=None, timeout=4):
    hdr = headers or {}
    if obj is not None:
        hdr=dict(hdr,**{'Content-Type':'application/json'})
    req=urllib.request.Request(url, data=json.dumps(obj).encode() if obj is not None else None,
                               method=method, headers=hdr)
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=timeout) as response:
            return response.status, json.loads(response.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def compile_sources():
    for module in (REG, WEATHER):
        output=module/'target/classes'
        output.mkdir(parents=True, exist_ok=True)
        src=[str(f) for f in (module/'src/main/java').rglob('*.java')]
        subprocess.run(['javac','--release','17','-d',str(output),*src],check=True,capture_output=True)
    output=MON/'target/classes'
    output.mkdir(parents=True,exist_ok=True)
    subprocess.run(['javac','--release','17','-d',str(output),str(MON/'WM_WS_M.java'),str(MON/'RegistryClient.java')],check=True,capture_output=True)


class WeatherMock(http.server.BaseHTTPRequestHandler):
    requests = []
    failure = False
    def log_message(self, fmt, *a): pass
    def do_GET(self):
        if self.path.startswith('/data/weather'):
            from urllib.parse import parse_qs, urlsplit
            city=parse_qs(urlsplit(self.path).query).get('q',[''])[0]
            self.__class__.requests.append((time.monotonic(),city))
            if 'Down' in city:
                self._send(503,{'error':'OpenWeather no disponible'});return
            temp=-5.0 if 'Cold' in city else 9.0
            code=500 if 'Rain' in city else 800
            self._send(200,{'main':{'temp':temp},'weather':[{'id':code,'main':'Rain' if code==500 else 'Clear'}]})
        elif self.path=='/health': self._send(200,{'status':'UP'})
        else: self._send(404,{'error':'not found'})
    def do_POST(self):
        if self.path == '/api/weather/alerts':
            body=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            if self.headers.get('X-WM-Weather-Key') != 'weather-central-shared-test-key':
                self._send(401,{'error':'bad key'});return
            if self.__class__.failure:
                self._send(503,{'error':'central unavailable'});return
            self.__class__.requests.append(('ALERT',body))
            self._send(200,{'accepted':True})
        else: self._send(404,{'error':'not found'})
    def _send(self, status, data):
        body=json.dumps(data).encode()
        self.send_response(status)
        self.send_header('Content-Type','application/json')
        self.send_header('Content-Length',str(len(body)))
        self.end_headers();self.wfile.write(body)


def eventually(predicate, timeout=10):
    end=time.time()+timeout
    while time.time()<end:
        if predicate(): return
        time.sleep(.15)
    raise AssertionError('No se cumple condicion antes del timeout')


class IntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        compile_sources()
        cls.tmp=tempfile.TemporaryDirectory()
        cls.base=pathlib.Path(cls.tmp.name)
        cls.reg_port=port();cls.weather_port=port();cls.mock_port=port()
        cls.ks=cls.base/'registry.p12';cls.cert=cls.base/'registry.crt'
        subprocess.run(['keytool','-genkeypair','-alias','registry','-keyalg','RSA','-keysize','2048',
             '-storetype','PKCS12','-keystore',str(cls.ks),'-storepass','testing-password',
             '-dname','CN=localhost','-ext','SAN=dns:localhost,ip:127.0.0.1','-validity','20','-noprompt'],
              check=True,capture_output=True)
        subprocess.run(['keytool','-exportcert','-alias','registry','-keystore',str(cls.ks),
              '-storepass','testing-password','-rfc','-file',str(cls.cert)],check=True,capture_output=True)
        cls.context=ssl.create_default_context(cafile=str(cls.cert))
        reg_env=dict(os.environ,WM_REGISTRY_PORT=str(cls.reg_port),WM_REGISTRY_KEYSTORE=str(cls.ks),
          WM_REGISTRY_KEYSTORE_PASSWORD='testing-password', WM_REGISTRY_ENROLL_KEY='enrollment-test-long-secret',
          WM_REGISTRY_INTERNAL_KEY='registry-internal-long-secret', WM_REGISTRY_ADMIN_KEY='registry-admin-long-secret',
          WM_REGISTRY_TOKEN_TTL_SECONDS='60',WM_REGISTRY_DATA=str(cls.base/'registry.properties'))
        cls.reg_env=reg_env
        cls.regproc=subprocess.Popen(['java','-cp',str(REG/'target/classes'),'es.ua.sd.registry.RegistryServer'],env=reg_env,
              stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,text=True)
        wait(f'https://localhost:{cls.reg_port}/health',cls.context)
        cls.mock=http.server.ThreadingHTTPServer(('127.0.0.1',cls.mock_port),WeatherMock)
        cls.mock_thread=threading.Thread(target=cls.mock.serve_forever,daemon=True);cls.mock_thread.start()
        WeatherMock.requests=[]; WeatherMock.failure=False
        cls.weather_env=dict(os.environ,OPENWEATHER_API_KEY='fake-test-api-key',
                WM_WEATHER_API_URL=f'http://127.0.0.1:{cls.mock_port}/data/weather',
                WM_WEATHER_CENTRAL_URL=f'http://127.0.0.1:{cls.mock_port}/api/weather/alerts',
                WM_WEATHER_CENTRAL_KEY='weather-central-shared-test-key',
                WM_WEATHER_ADMIN_KEY='weather-administration-test-key',
                WM_WEATHER_STATIONS='WS-01=SunnyCity,ES',
                WM_WEATHER_ADMIN_PORT=str(cls.weather_port),WM_WEATHER_DATA=str(cls.base/'cities.properties'))
        cls.weatherproc=subprocess.Popen(['java','-cp',str(WEATHER/'target/classes'),'es.ua.sd.weather.WeatherOffice'],
                       env=cls.weather_env, stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        wait(f'http://127.0.0.1:{cls.weather_port}/health')
    @classmethod
    def tearDownClass(cls):
        for p in (cls.regproc,cls.weatherproc):
            if p.poll() is None: p.terminate()
            try: p.communicate(timeout=3)
            except subprocess.TimeoutExpired: p.kill();p.communicate()
        cls.mock.shutdown();cls.mock.server_close();cls.tmp.cleanup()
    def test_01_registry_secure_flow(self):
        base=f'https://localhost:{self.reg_port}'
        enroll={'X-Enrollment-Key':'enrollment-test-long-secret'}
        code,_=request_json(base+'/api/stations','POST',{'id':'WS-01','location':'Alicante'},ctx=self.context)
        self.assertEqual(code,401)
        code,r=request_json(base+'/api/stations','POST',{'id':'WS-01','location':'Alicante'},headers=enroll,ctx=self.context)
        self.assertEqual(code,201,r)
        self.__class__.token=r['token']
        self.assertGreaterEqual(len(self.token),40)
        disk=(self.base/'registry.properties').read_text()
        self.assertNotIn(self.token,disk)
        code,_=request_json(base+'/api/stations','POST',{'id':'WS-01','location':'Alicante'},headers=enroll,ctx=self.context)
        self.assertEqual(code,409)
        code,_=request_json(base+'/api/stations/WS-01/verify','POST',headers={'X-Internal-Key':'registry-internal-long-secret','Authorization':'Bearer invalid'},ctx=self.context)
        self.assertEqual(code,401)
        code,_=request_json(base+'/api/stations/WS-01/verify','POST',headers={'Authorization':'Bearer '+self.token},ctx=self.context)
        self.assertEqual(code,401)
        code,r=request_json(base+'/api/stations/WS-01/verify','POST',headers={'X-Internal-Key':'registry-internal-long-secret','Authorization':'Bearer '+self.token},ctx=self.context)
        self.assertEqual(code,200,r)
        code,r=request_json(base+'/api/stations/WS-01','GET',headers={'Authorization':'Bearer '+self.token},ctx=self.context)
        self.assertEqual(code,200)
        self.assertNotIn('token',r)
    def test_02_registry_restart_persistence(self):
        self.regproc.terminate();self.regproc.communicate(timeout=4)
        self.__class__.regproc=subprocess.Popen(['java','-cp',str(REG/'target/classes'),'es.ua.sd.registry.RegistryServer'],env=self.reg_env,
             stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        base=f'https://localhost:{self.reg_port}'
        wait(base+'/health',self.context)
        code,r=request_json(base+'/api/stations/WS-01/verify','POST',headers={'X-Internal-Key':'registry-internal-long-secret','Authorization':'Bearer '+self.token},ctx=self.context)
        self.assertEqual(code,200,r)
    def test_02a_registry_token_renewal(self):
        base=f'https://localhost:{self.reg_port}'
        old=self.token
        code,r=request_json(base+'/api/stations/WS-01/renew','POST',headers={'Authorization':'Bearer '+old},ctx=self.context)
        self.assertEqual(code,200,r)
        self.__class__.token=r['token']
        self.assertNotEqual(old,self.token)
        code,_=request_json(base+'/api/stations/WS-01/verify','POST',headers={'X-Internal-Key':'registry-internal-long-secret','Authorization':'Bearer '+old},ctx=self.context)
        self.assertEqual(code,401)
        code,r=request_json(base+'/api/stations/WS-01/verify','POST',headers={'X-Internal-Key':'registry-internal-long-secret','Authorization':'Bearer '+self.token},ctx=self.context)
        self.assertEqual(code,200,r)

    def test_03_registry_delete(self):
        base=f'https://localhost:{self.reg_port}'
        code,_=request_json(base+'/api/stations/WS-01','DELETE',headers={'Authorization':'Bearer wrong'},ctx=self.context)
        self.assertEqual(code,401)
        code,r=request_json(base+'/api/stations/WS-01','DELETE',headers={'Authorization':'Bearer '+self.token},ctx=self.context)
        self.assertEqual(code,200,r)
        code,_=request_json(base+'/api/stations/WS-01/verify','POST',headers={'X-Internal-Key':'registry-internal-long-secret','Authorization':'Bearer '+self.token},ctx=self.context)
        self.assertEqual(code,401)
    def test_03a_registry_expired_token(self):
        expiry_port=port()
        env=dict(self.reg_env,WM_REGISTRY_PORT=str(expiry_port),
                 WM_REGISTRY_TOKEN_TTL_SECONDS='1',WM_REGISTRY_DATA=str(self.base/'expired-registry.properties'))
        process=subprocess.Popen(['java','-cp',str(REG/'target/classes'),'es.ua.sd.registry.RegistryServer'],
                     env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        base=f'https://localhost:{expiry_port}'
        try:
            wait(base+'/health',self.context)
            code,r=request_json(base+'/api/stations','POST',{'id':'WS-EXP','location':'Alicante'},
                headers={'X-Enrollment-Key':'enrollment-test-long-secret'},ctx=self.context)
            self.assertEqual(code,201,r)
            token=r['token'];time.sleep(1.2)
            code,_=request_json(base+'/api/stations/WS-EXP/verify','POST',
                headers={'X-Internal-Key':'registry-internal-long-secret','Authorization':'Bearer '+token},ctx=self.context)
            self.assertEqual(code,401)
            # Un administrador puede emitir credenciales nuevas sin aceptar el token caducado.
            code,r=request_json(base+'/api/stations/WS-EXP/renew','POST',
                headers={'X-Admin-Key':'registry-admin-long-secret'},ctx=self.context)
            self.assertEqual(code,200,r)
        finally:
            process.terminate();process.communicate(timeout=4)

    def test_04_weather_poll_and_change_city(self):
        base=f'http://127.0.0.1:{self.weather_port}'
        eventually(lambda: len([r for r in WeatherMock.requests if isinstance(r[0],float)])>=1)
        code,r=request_json(base+'/api/weather/stations/WS-01','PUT',{'city':'RainCity,ES'})
        self.assertEqual(code,401)
        code,r=request_json(base+'/api/weather/stations/WS-01','PUT',{'city':'RainCity,ES'},headers={'X-WM-Admin-Key':'weather-administration-test-key'})
        self.assertEqual(code,200,r)
        eventually(lambda: any(r[0]=='ALERT' and r[1]['stationId']=='WS-01' and r[1]['alert']==True and r[1]['reason']=='PRECIPITACION' for r in WeatherMock.requests), timeout=12)
        code,r=request_json(base+'/api/weather/status')
        self.assertEqual(code,200)
        self.assertTrue(r['WS-01']['alert'])
        self.assertEqual(r['WS-01']['city'],'RainCity,ES')
        code,_=request_json(base+'/api/weather/stations/WS-01','PUT',{'city':'SunnyCity,ES'},headers={'X-WM-Admin-Key':'weather-administration-test-key'})
        self.assertEqual(code,200)
        eventually(lambda: any(r[0]=='ALERT' and r[1]['stationId']=='WS-01' and r[1]['alert']==False and r[1]['city']=='SunnyCity,ES' for r in WeatherMock.requests), timeout=12)
        code,_=request_json(base+'/api/weather/stations/WS-01','PUT',{'city':'ColdCity,ES'},headers={'X-WM-Admin-Key':'weather-administration-test-key'})
        self.assertEqual(code,200)
        eventually(lambda: any(r[0]=='ALERT' and r[1]['reason']=='HELADA' for r in WeatherMock.requests),timeout=12)
        self.assertIn('ColdCity,ES',(self.base/'cities.properties').read_text())
    def test_05_weather_openweather_error_and_recovery(self):
        base=f'http://127.0.0.1:{self.weather_port}'
        code,_=request_json(base+'/api/weather/stations/WS-01','PUT',{'city':'DownCity,ES'},headers={'X-WM-Admin-Key':'weather-administration-test-key'})
        self.assertEqual(code,200)
        eventually(lambda: (request_json(base+'/api/weather/status')[1].get('WS-01') or {}).get('error') is not None,timeout=12)
        before=len([x for x in WeatherMock.requests if x[0]=='ALERT' and x[1]['city']=='DownCity,ES'])
        self.assertEqual(before,0)
        code,_=request_json(base+'/api/weather/stations/WS-01','PUT',{'city':'SunnyCity,ES'},headers={'X-WM-Admin-Key':'weather-administration-test-key'})
        self.assertEqual(code,200)
        eventually(lambda: (request_json(base+'/api/weather/status')[1].get('WS-01') or {}).get('error') is None,timeout=12)


    def test_06_weather_retry_if_central_unavailable(self):
        base=f'http://127.0.0.1:{self.weather_port}'
        WeatherMock.failure=True
        try:
            code,_=request_json(base+'/api/weather/stations/WS-01','PUT',{'city':'RainRetryCity,ES'},headers={'X-WM-Admin-Key':'weather-administration-test-key'})
            self.assertEqual(code,200)
            eventually(lambda: any(isinstance(r[0],float) and r[1]=='RainRetryCity,ES' for r in WeatherMock.requests), timeout=12)
            self.assertFalse(any(x[0]=='ALERT' and x[1]['city']=='RainRetryCity,ES' for x in WeatherMock.requests))
        finally:
            WeatherMock.failure=False
        eventually(lambda: any(x[0]=='ALERT' and x[1]['city']=='RainRetryCity,ES' for x in WeatherMock.requests), timeout=12)

    def test_07_monitor_uses_https_registry_and_persists_token(self):
        from socketserver import ThreadingTCPServer,BaseRequestHandler
        received=[]
        class CentralStub(BaseRequestHandler):
            def handle(self):
                import struct
                head=self.request.recv(2)
                if len(head)!=2: return
                size=struct.unpack('>H',head)[0]
                payload=b''
                while len(payload)<size:
                    payload+=self.request.recv(size-len(payload))
                text=payload.decode('utf8')
                received.append(text)
                body='STATUS#OK#Registrado'.encode()
                self.request.sendall(struct.pack('>H',len(body))+body)
        class Server(ThreadingTCPServer): allow_reuse_address=True
        central_port=port();monitor_port=port()
        server=Server(('127.0.0.1',central_port),CentralStub)
        threading.Thread(target=server.serve_forever,daemon=True).start()
        tokenfile=self.base/'monitor-ws77.token'
        env=dict(os.environ,WM_REGISTRY_URL=f'https://localhost:{self.reg_port}',
            WM_REGISTRY_CERT_FILE=str(self.cert),WM_REGISTRY_ENROLL_KEY='enrollment-test-long-secret',
            WM_REGISTRY_TOKEN_FILE=str(tokenfile))
        try:
            cmd=['java','-cp',str(MON/'target/classes'),'WM_WS_M',str(monitor_port),'127.0.0.1',str(central_port),'WS-77','Alicante']
            monitor=subprocess.Popen(cmd,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            eventually(lambda: tokenfile.exists() and 'REGISTRO#WS-77#Alicante' in received,timeout=12)
            token=tokenfile.read_text().strip()
            self.assertGreater(len(token),30)
            code,r=request_json(f'https://localhost:{self.reg_port}/api/stations/WS-77/verify',
                'POST',headers={'X-Internal-Key':'registry-internal-long-secret','Authorization':'Bearer '+token},ctx=self.context)
            self.assertEqual(code,200,r)
            monitor.terminate();monitor.communicate(timeout=4)
            received.clear()
            # Un reinicio utiliza el token conservado, sin crear un segundo alta.
            monitor=subprocess.Popen(cmd,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            eventually(lambda: 'REGISTRO#WS-77#Alicante' in received,timeout=12)
        finally:
            if 'monitor' in locals() and monitor.poll() is None:
                monitor.terminate();monitor.communicate(timeout=4)
            server.shutdown();server.server_close()


if __name__=='__main__':
    unittest.main(verbosity=2)
