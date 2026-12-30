import json
import os
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

base=Path(tempfile.gettempdir())
binary=Path('target/release/matrixark_rust_datanode').resolve()
token=secrets.token_hex(16)
def rpc(addr,path,body=None):
    r=urllib.request.Request('http://'+addr+path,data=json.dumps(body).encode() if body else None,headers={'Content-Type':'application/json','Authorization':'Bearer '+token,'X-TS-Raft-Token':token})
    try:
        with urllib.request.urlopen(r,timeout=5) as f:return json.load(f)
    except urllib.error.HTTPError as e:raise RuntimeError((e.code,e.read()[:500]))
def cluster(run,n=3,seed_wal=None,extra_flags=None,peer_map=None):
    root=Path(tempfile.mkdtemp(dir=base,prefix=f'rf{n}.'))
    print(root,flush=True)
    if seed_wal is not None:
        import shutil
        for i in range(1,n+1):
            shutil.copytree(seed_wal/str(i)/'raft',root/str(i)/'raft')
    sockets=[socket.socket() for i in range(n)]
    for s in sockets:s.bind(('127.0.0.1',0))
    addrs={i+1:'127.0.0.1:'+str(s.getsockname()[1]) for i,s in enumerate(sockets)}
    peers=','.join(f'{i}={a}' for i,a in addrs.items())
    children={}
    def start(i):
        a=addrs[i]
        d=root/str(i);d.mkdir(exist_ok=True)
        env={k:v for k,v in os.environ.items() if not k.startswith('TS_')}
        flags=dict(RAFT_ENABLE_LOCAL_ADMIN=os.getenv('TEST_SNAPSHOT_ADMIN','0'),RAFT_MAX_APPLIED_LOG_BYTES=os.getenv('TS_RAFT_MAX_APPLIED_LOG_BYTES','8388608'),STANDALONE=1,META_ADDR='none',STORAGE_BACKEND='raft',SERVER_RAFT=1,SERVER_BIND_ADDR=a,SERVER_ADVERTISE_ADDR=a,RAFT_BIND_ADDR=a,RAFT_NODES=peers,RAFT_NODE_ID=i,SERVER_NODE_ID=i,SHARD_ID=1,RAFT_SHARD_ID=1,DATA_RAFT_READ_MODE='linearizable',RAFT_ALLOW_PLAINTEXT=1,RAFT_AUTH_TOKEN=token,META_ADMIN_TOKEN=token,RAFT_WAL_DIR=d/'raft',CACHE_MEMORY_BYTES=67108864,CACHE_DISK_TIER=0,CACHE_DIR=d/'cache',BLOCK_STORE_DIR=d/'blocks',INDEX_DIR=d/'indexes')
        if os.getenv('TEST_NATIVE_FEATURE_RANGE') == '1':
            flags['FEATURE_QUERY_INCLUSIVE_END'] = 1
        flags.update(extra_flags or {})
        if peer_map is not None:
            flags["RAFT_NODES"] = peer_map(i, addrs)
        env.update({'TS_'+k:str(v) for k,v in flags.items()})
        with open(d/'server.log','ab') as log:children[i]=subprocess.Popen([binary],cwd=d,env=env,stdout=log,stderr=subprocess.STDOUT)
    def leader():
        until=time.monotonic()+35
        err=None
        while time.monotonic()<until:
            try:
                states={i:rpc(a,'/raft/status') for i,a in addrs.items() if children[i].poll() is None}
                if len(states)>=n//2+1 and len({s['leader_id'] for s in states.values()})==1:
                    l=next(iter(states.values()))['leader_id']
                    if l in states and states[l]['has_majority']:
                        local = next(r for r in states[l]['nodes'] if r['node_id'] == l)
                        if local['role'].lower() == 'leader':
                            return l
                err=states
            except Exception as e:err=e
            time.sleep(.1)
        raise RuntimeError(str(err)[:500])
    try:
        for i,s in enumerate(sockets,1):s.close();start(i)
        run(root,children,addrs,leader,start)
    finally:
        for p in children.values():p.kill()
        for p in children.values():p.wait()
