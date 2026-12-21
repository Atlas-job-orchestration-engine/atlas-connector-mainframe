"""Linux test with temporary keys, fake Vault, fake native backends and offline Kafka."""
import hashlib, base64, http.client, http.server, json, os, socket, ssl, subprocess, tempfile, threading, time
from pathlib import Path

if os.access('/bin/submit', os.X_OK):
    raise RuntimeError("Run smoke tests on a development host without native submit")

deck = b"//DEMO JOB TEST\n//STEP EXEC PGM=IEFBR14\n"
submissions = []
reads = []

class MvsMf(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        reads.append(self.path)
        if self.path != '/zosmf/restfiles/ds/USER.TEST(DEMO)':
            self.send_error(404)
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(deck)

    def do_PUT(self):
        body = self.rfile.read(int(self.headers['Content-Length']))
        submissions.append((self.path, self.headers['Content-Type'], json.loads(body)))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"jobname":"DEMO","jobid":"JOB00005"}')

    def log_message(self, *args):
        pass

class Vault(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(dict(data=dict(data=secret))).encode())

def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1',0))
        return s.getsockname()[1]

def post(ctx, payload):
    c=http.client.HTTPSConnection('127.0.0.1',agent_port,context=ctx,timeout=4)
    c.request('POST','/agent/jobs',json.dumps(payload),{'Content-Type':'application/json'})
    r=c.getresponse()
    assert r.read()==b''
    c.close()
    return r.status

def wait(check):
    for _ in range(120):
        if check(): return
        time.sleep(.05)
    raise AssertionError('Timed out')

def ready():
    if proc.poll() is not None: raise RuntimeError('Agent exited')
    with socket.socket() as s:
        return s.connect_ex(('127.0.0.1',agent_port))==0

with tempfile.TemporaryDirectory() as directory:
    d=Path(directory)
    def run(cmd):
        subprocess.run(cmd.split(),cwd=d,check=True,stderr=subprocess.DEVNULL)
    run('openssl req -newkey rsa:2048 -nodes -x509 -days 1 -subj /CN=localhost -addext subjectAltName=IP:127.0.0.1 -keyout key -out crt')
    run('openssl pkcs12 -export -in crt -inkey key -out ks -passout pass:testpass')
    run('keytool -importcert -noprompt -file crt -keystore ts -storetype PKCS12 -storepass testpass')
    secret={}
    for name,f in [('keystore','ks'),('truststore','ts')]:
        secret[name+'_b64']=base64.b64encode((d/f).read_bytes()).decode()
        secret[name+'_type']='PKCS12'
        secret[name+'_password']='testpass'
    vault=http.server.HTTPServer(('127.0.0.1',0),Vault)
    threading.Thread(target=vault.serve_forever,daemon=True).start()
    ctx=ssl.create_default_context(cafile=str(d/'crt'))
    ctx.load_cert_chain(d/'crt',d/'key')
    # Local files must never be consulted, even when the member is missing.
    (d/'demo.jcl').write_text('//WRONG JOB LOCAL\n')
    (d/'missing.jcl').write_bytes(deck)
    for exe,cmd in [('dcat', '''echo "$1" >> "$AGENT_STATE_DIR/reads"
[ "$1" = "USER.TEST(DEMO)" ] || exit 1
echo "//DEMO JOB TEST"'''),
                    ('submit', '''echo "$@" >> "$AGENT_STATE_DIR/count"
echo JOB00001'''),
                    ('tsocmd','case "$1" in STATUS*) echo "DEMO JOB00001 ON OUTPUT QUEUE";; *) echo "COND CODE 0004";; esac')]:
        (d/exe).write_text('#!/bin/sh\n'+cmd+'\n')
        (d/exe).chmod(0o700)
    (d/'hardcopy.log').touch()
    digest=hashlib.sha256(deck).hexdigest()
    (d/'manifest').write_text('USER.TEST(DEMO)@1='+digest+'\n')
    (d/'guard').mkdir()
    mvs=http.server.HTTPServer(('127.0.0.1',0),MvsMf)
    threading.Thread(target=mvs.serve_forever,daemon=True).start()
    for kind in ['hercules','zos']:
        state=d/kind
        agent_port=port()
        env=dict(os.environ,PATH=directory+':'+os.environ['PATH'],AGENT_STATE_DIR=str(state),AGENT_PORT=str(agent_port),
                 LPAR_ID='t001',LPAR_SID='PRD1',MVSMF_URL='http://127.0.0.1:'+str(mvs.server_port),MVSMF_USER='USER',MVSMF_PASS='test',
                 JCL_DIR=directory,HERC_ATTEMPT_GUARD_DIR=str(d/'guard'),HERC_JCL_MANIFEST=str(d/'manifest'),HERC_HARDCOPY_FILE=str(d/'hardcopy.log'),HERC_MAX_ACTIVE='2',PRT_FILE=str(d/'prt'),KAFKA_BOOTSTRAP_SERVERS='127.0.0.1:'+str(port()),
                 KAFKA_OBSERVATION_TOPIC='test',VAULT_ADDR='http://127.0.0.1:'+str(vault.server_port),
                 ALLOW_HTTP_VAULT='true',VAULT_TOKEN='test',AGENT_MTLS_REF='test',POLL_INTERVAL_MS='50')
        payload=dict(eventId='e',tenantId='t',applicationId='a',workflowRunId='w',nodeId='n',jobRunId='r',
                     attemptId='attempt',targetRef='target',correlationId='corr',jclDsn='USER.TEST(DEMO)',systemRef='sys',
                     submissionDeadlineAt='2099-01-01T00:00:00Z',targetVersion=1,jobDefinitionVersion=1,maxAllowedRc=4,
                     lparId='t001',sid='PRD1',agentType=kind.upper()+'_AGENT')
        for restart in [False,True]:
            proc=subprocess.Popen(['java','-jar',str(next(Path(kind+'-agent').glob('*.jar')))],env=env)
            try:
                wait(ready)
                try: post(ssl.create_default_context(cafile=str(d/'crt')),payload)
                except OSError: pass
                else: raise AssertionError('missing client cert accepted')
                assert post(ctx,dict(payload,sid='wrong'))==400
                assert post(ctx,dict(payload,attemptId='old',submissionDeadlineAt='2000-01-01T00:00:00Z'))==410
                for invalid in ('USER.TEST', '/tmp/demo.jcl', '//DEMO JOB TEST', 'USER.TEST(*)', 'USER.TEST(DEMO) EXTRA'):
                    assert post(ctx,dict(payload,attemptId='invalid',jclDsn=invalid))==400
                for missing in ('USER.TEST(MISSING)', 'OTHER.TEST(DEMO)'):
                    assert post(ctx,dict(payload,attemptId='missing',jclDsn=missing))==(404 if kind=='hercules' else 422)
                if kind=='hercules':
                    assert reads[-2:]==['/zosmf/restfiles/ds/USER.TEST(MISSING)', '/zosmf/restfiles/ds/OTHER.TEST(DEMO)']
                    assert post(ctx,dict(payload,attemptId='unapproved',jobDefinitionVersion=2))==422
                assert post(ctx,payload)==202
                assert post(ctx,payload)==202
                assert post(ctx,dict(payload,maxAllowedRc=8))==409
                if kind=='hercules':
                    assert submissions==[('/zosmf/restjobs/jobs','application/json',{"file":"//'USER.TEST(DEMO)'"})], submissions
                if kind=='hercules' and not restart:
                    assert post(ctx,dict(payload,attemptId='concurrent'))==409
                    continue
                if kind=='hercules':
                    (d/'prt').write_text('COND CODE 0012\nEND JOB 4 OTHER\nCOND CODE 0004\nEND JOB 5 DEMO\n')
                    time.sleep(.2)
                    assert not list(state.glob('*.2.pending')), 'Accepted application text'
                    assert post(ctx,dict(payload,attemptId='concurrent'))==409
                    (d/'hardcopy.log').write_text(
                        '0200  6.11.14 JOB   6  $HASP100 DEMO ON READER1\n'
                        '0200  6.11.14 JOB   5  $HASP100 DEMO     ON INTRDR\n'
                        '4000  6.11.14 JOB   5  $HASP373 DEMO STARTED - INIT 1\n'
                        '0004  6.11.14 JOB   6  DEMO STEP IEBGENER RC= 0012\n'
                        '0004  6.11.14 JOB   5  DEMO STEP IEFBR14 RC= 0004\n'
                        '4000  6.11.14 JOB   5  $HASP395 DEMO ENDED\n')
                else:
                    assert (state/'count').read_text()=="-j //'USER.TEST(DEMO)'\n"
                    assert (state/'reads').read_text().splitlines()[:3]==["USER.TEST(MISSING)", "OTHER.TEST(DEMO)", "USER.TEST(DEMO)"]
                wait(lambda:list(state.glob('*.2.pending')))
                event=json.loads(json.loads(next(state.glob('*.2.pending')).read_text())['payload'])
                assert event['executionStatus']=='SUCCEEDED' and event['causationId']=='e',event
                if kind=='hercules':
                    assert event['evidence']['nativeEventId']=='JOB00005'
                    wait(lambda:not (state/'DEMO.hold').exists())
            finally:
                proc.kill()
                proc.wait()
        if kind=='hercules':
            standby=dict(env,AGENT_STATE_DIR=str(d/'standby'))
            proc=subprocess.Popen(['java','-jar','hercules-agent/hercules-lpar-agent.jar'],env=standby)
            try:
                wait(ready)
                assert post(ctx,payload)==409, 'Second agent accepted same attempt'
            finally:
                proc.kill()
                proc.wait()
            # Reconstruct the persisted cut between mvsMF submission and local acceptance.
            accepted=next(state.glob('*.accepted'))
            orphan=json.loads(accepted.read_text())
            orphan.pop('_monitor')
            (state/'DEMO.hold').write_text(json.dumps(orphan))
            accepted.unlink()
            next(state.glob('*.2.pending')).unlink()
            proc=subprocess.Popen(['java','-jar','hercules-agent/hercules-lpar-agent.jar'],env=env)
            try:
                wait(ready)
                assert post(ctx,payload)==409
                assert post(ctx,dict(payload,attemptId='replacement'))==409
                event=json.loads(json.loads(next(state.glob('*.2.pending')).read_text())['payload'])
                assert event['executionStatus']=='UNKNOWN' and event['error']['code']=='SUBMISSION_UNCONFIRMED'
            finally:
                proc.kill()
                proc.wait()
        print(kind,'passed')
