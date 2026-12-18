#!/usr/bin/env bash
# Linux, bash + Python 3, prebuilt native DataNode, no root or external network.
# Usage: DIR=/bins bash tools/dn-crash-e2e.sh
set -euo pipefail
DIR="${DIR:-/bins}"
test -x "$DIR/datanode" || { echo "missing executable $DIR/datanode" >&2; exit 1; }
work="$(mktemp -d /tmp/dn-crash-e2e.XXXXXXXX)"
trap 'rm -rf -- "$work"' EXIT
python3 - "$DIR/datanode" "$work" <<'PY'
import os
import pathlib
import signal
import socket
import struct
import subprocess
import sys
import time
import zlib

binary, work = pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2])
processes = []
logs = []
deadline = time.monotonic() + 50

def vi(n):
    out = bytearray()
    while n > 127:
        out.append((n & 127) | 128); n >>= 7
    out.append(n)
    return bytes(out)

def v(field, n): return vi(field << 3) + vi(n)
def b(field, value): return vi(field << 3 | 2) + vi(len(value)) + value
def exact(s, n):
    out = bytearray()
    while len(out) < n:
        data = s.recv(n-len(out))
        if not data: raise EOFError('unexpected connection close')
        out.extend(data)
    return bytes(out)

def varint(read):
    n = 0
    for shift in range(0, 70, 7):
        x = read(1)[0]; n |= (x & 127) << shift
        if x < 128: return n
    raise AssertionError('oversized varint')

def fields(data):
    pos = 0
    def read(n):
        nonlocal pos
        out = data[pos:pos+n]; pos += n
        if len(out) != n: raise EOFError('truncated protobuf')
        return out
    result = {}
    while pos < len(data):
        tag = varint(read); wire = tag & 7
        if wire == 0: value = varint(read)
        elif wire == 1: value = read(8)
        elif wire == 2: value = read(varint(read))
        elif wire == 5: value = read(4)
        else: raise AssertionError('invalid protobuf wire type')
        result[tag >> 3] = value
    return result

def message(s):
    size = varint(lambda n: exact(s,n))
    assert size < 16*1024*1024
    return fields(exact(s,size))

def send_message(s, data): s.sendall(vi(len(data))+data)
def operation(s, code, data): s.sendall(struct.pack('>HB',28,code)+vi(len(data))+data)
def header(block):
    pool, ident, gen = block
    extended = b(1,pool.encode())+v(2,ident)+v(3,gen)
    return b(1,b(1,extended))+b(2,b'crash-e2e')

def packet(s, offset, seq, data=b'', last=False, corrupt=False):
    h = b'\x09'+struct.pack('<q',offset)+b'\x11'+struct.pack('<q',seq)
    h += v(3,int(last))+b'\x25'+struct.pack('<i',len(data))+v(5,1)
    crc = b''.join(struct.pack('>I',zlib.crc32(data[i:i+512])) for i in range(0,len(data),512))
    if corrupt: crc = bytes([crc[0]^1])+crc[1:]
    s.sendall(struct.pack('>IH',4+len(crc)+len(data),len(h))+h+crc+data)

def connect(port):
    s = socket.create_connection(('127.0.0.1',port),timeout=3)
    s.settimeout(4)
    return s

def begin_write(port, block):
    s = connect(port)
    req = b(1,header(block))+v(4,6)+v(5,1)+v(6,0)+v(7,0)+v(8,block[2])+b(9,v(1,1)+v(2,512))
    operation(s,80,req)
    assert message(s)[1] == 0
    return s

def write(port, block, data):
    with begin_write(port,block) as s:
        packet(s,0,0,data)
        assert message(s)[2] == 0
        packet(s,len(data),1,last=True)
        assert message(s)[2] == 0

def read(port, block, offset=0, length=(1<<64)-1):
    with connect(port) as s:
        operation(s,81,b(1,header(block))+v(2,offset)+v(3,length)+v(4,1))
        response = message(s)
        if response[1] != 0: raise ValueError('read rejected: '+str(response[1]))
        checksum = fields(fields(response[4])[1]); bpc = checksum[2]
        start = fields(response[4])[2]
        data = bytearray(); seq = 0
        while True:
            n, hn = struct.unpack('>IH',exact(s,6)); assert 4 <= n <= 16*1024*1024 and hn <= 1024
            h = fields(exact(s,hn)); count = struct.unpack('<i',h[4])[0]
            assert struct.unpack('<q',h[1])[0] == start+len(data)
            assert struct.unpack('<q',h[2])[0] == seq
            crc = exact(s,n-4-count); chunk = exact(s,count)
            assert crc == b''.join(struct.pack('>I',zlib.crc32(chunk[i:i+bpc])) for i in range(0,count,bpc))
            data.extend(chunk); seq += 1
            if h[3]: break
        send_message(s,v(1,6))  # CHECKSUM_OK
        skip = offset-start
        return bytes(data[skip:skip+length])

def rejected(action):
    try: action()
    except (OSError,EOFError,ValueError,AssertionError): return
    raise AssertionError('unsafe request unexpectedly succeeded')

def launch(root, expect_failure=False):
    assert time.monotonic() < deadline, 'overall deadline exceeded'
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0)); port=sock.getsockname()[1]
    log = open(work/('process-%d.log'%len(processes)), 'wb'); logs.append(log)
    p = subprocess.Popen([str(binary),'--bind','127.0.0.1:%d'%port,'--data-dir',str(root)],stdout=log,stderr=subprocess.STDOUT)
    processes.append(p)
    if expect_failure:
        assert p.wait(timeout=4) != 0, 'unsafe store startup succeeded'
        return p,port
    for _ in range(100):
        if p.poll() is not None:
            log.flush(); raise AssertionError('DataNode failed: '+pathlib.Path(log.name).read_text())
        try:
            with connect(port): return p,port
        except OSError: time.sleep(.03)
    raise AssertionError('DataNode did not listen')

def stop(p, crash=False):
    if p.poll() is None: p.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
    p.wait(timeout=4)

def paths(root, block):
    pool,ident,gen = block
    return root/pool/('blk_%d'%ident),root/pool/('blk_%d_%d.meta'%(ident,gen))

def persisted(root, block, data):
    dp,mp = paths(root,block); dp.parent.mkdir(parents=True,exist_ok=True)
    dp.write_bytes(data)
    mp.write_bytes(struct.pack('>HBI',1,1,512)+b''.join(struct.pack('>I',zlib.crc32(data[i:i+512])) for i in range(0,len(data),512)))
    return dp,mp

try:
    root=work/'live'; block=('BP-crash',71,73); data=bytes(i%251 for i in range(8192+137))
    p,port=launch(root)
    launch(root,expect_failure=True)
    # SIGKILL after a sync packet ACK but before the terminal packet.
    s=begin_write(port,block); packet(s,0,0,data[:4096]); assert message(s)[2]==0
    stop(p,crash=True); s.close()
    assert not paths(root,block)[0].exists(), 'unfinished write became canonical'
    assert list((root/'.rbw').rglob('blk_*')), 'crash did not exercise persisted staging'
    p,port=launch(root); rejected(lambda:read(port,block))
    write(port,block,data); assert read(port,block,317,7012)==data[317:7329]
    write(port,block,data)  # idempotent completed replay
    rejected(lambda:write(port,block,b'conflicting payload'))
    assert read(port,block)==data
    stop(p,crash=True); p,port=launch(root); assert read(port,block)==data
    # Stored truncation and checksum corruption never produce a successful read.
    dp,mp=paths(root,block)
    with dp.open('r+b') as f: f.truncate(100)
    rejected(lambda:read(port,block))
    persisted(root,block,data)
    with dp.open('r+b') as f: f.seek(400); f.write(b'\xff')
    rejected(lambda:read(port,block,0,1))  # full containing chunk must be checked
    stop(p)
    print('PASS: actual process exclusion, sync-ACK SIGKILL, incomplete staging isolation, replay, restart, truncation and range CRC')

    # Reproduce the exact durable commit states on disk before startup. No fault
    # injection build or extra administration endpoint is required.
    for window in range(3):
        root=work/('window-%d'%window); root.mkdir()
        stage=root/'.rbw'/'BP-crash-71-73'/'session-crash'
        sd,sm=persisted(stage,block,data)
        (stage/'COMMIT').write_text('BP-crash\n71\n73\n')
        dd,dm=paths(root,block); dd.parent.mkdir()
        if window>=1: os.link(sm,dm)
        if window>=2: os.link(sd,dd)
        p,port=launch(root); assert read(port,block)==data
        assert not (stage/'COMMIT').exists(), 'recovery left resurrection intent'
        stop(p,crash=True); p,port=launch(root); assert read(port,block)==data; stop(p)
    root=work/'corrupt-intent'; root.mkdir()
    stage=root/'.rbw'/'BP-crash-71-73'; sd,sm=persisted(stage,block,data)
    (stage/'COMMIT').write_text('BP-crash\n71\n73\n'); sd.write_bytes(b'truncated committed data')
    launch(root,expect_failure=True)
    print('PASS: all three durable publication windows recover idempotently; damaged committed staging fails closed')
    print('PASS: native DataNode crash e2e completed in %.2fs'%(50-(deadline-time.monotonic())))
finally:
    for p in processes:
        if p.poll() is None:
            p.kill(); p.wait(timeout=4)
    for log in logs: log.close()
PY
