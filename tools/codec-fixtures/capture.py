#!/usr/bin/env python3
"""Bounded 100% loopback fixture peer; no Kafka broker compatibility claim.
The real librdkafka producer serializes batches. We implement only enough pinned
fallback-version negotiation to capture them, returning synthetic fixture ACKs.
"""
import argparse, hashlib, json, pathlib, socket, struct, subprocess, threading
I=lambda n:struct.pack('>i',n)
H=lambda n:struct.pack('>h',n)
Q=lambda n:struct.pack('>q',n)
def S(s):
 b=s.encode();return H(len(b))+b
def A(values):return I(len(values))+b''.join(values)
def read(sock,n):
 b=b''
 while len(b)<n:
  v=sock.recv(n-len(b))
  if not v:raise EOFError()
  b+=v
 return b
class Reader:
 def __init__(self,b):self.b=b;self.p=0
 def get(self,n):
  if n<0 or self.p+n>len(self.b):raise ValueError('fixture framing')
  b=self.b[self.p:self.p+n];self.p+=n;return b
 def num(self,f):return struct.unpack(f,self.get(struct.calcsize(f)))[0]
 def string(self):
  n=self.num('>h');return None if n==-1 else self.get(n).decode()
def generate(executable,out,codec):
 captured=[];errors=[];requests=[];handlers=[];stop=threading.Event()
 server=socket.socket();server.bind(('127.0.0.1',0));server.listen(4);server.settimeout(.2);port=server.getsockname()[1]
 def handle(sock):
  with sock:
   sock.settimeout(12)
   try:
    while not stop.is_set():
     n=struct.unpack('>i',read(sock,4))[0]
     if not 0<n<=1048576:raise ValueError('oversized fixture request')
     r=Reader(read(sock,n));api=r.num('>h');version=r.num('>h');correlation=r.num('>i');r.string();requests.append([api,version])
     if len(requests)>32:raise ValueError('bounded fixture request count')
     if api==18:
      # Modern client probes v3 even with deprecated api.version.request=false.
      # Unsupported v3 uses v0 error body; its retry negotiates only these APIs.
      reply=H(35)+I(0) if version!=0 else H(0)+A([H(0)+H(3)+H(7),H(1)+H(0)+H(4),H(3)+H(0)+H(4),H(10)+H(0)+H(0),H(18)+H(0)+H(0)])
     elif api==3 and 0<=version<=7:
      broker=I(1)+S('127.0.0.1')+I(port)+(H(-1) if version>=1 else b'')
      part=H(0)+I(0)+I(1)+(I(0) if version>=7 else b'')+A([I(1)])+A([I(1)])+(A([]) if version>=5 else b'')
      topic=H(0)+S('fixture')+(b'\0' if version>=1 else b'')+A([part])
      reply=(I(0) if version>=3 else b'')+A([broker])+(H(-1) if version>=2 else b'')+(I(1) if version>=1 else b'')+A([topic])
     elif api==0 and 0<=version<=7:
      if version>=3:r.string()
      r.num('>h');r.num('>i');topics=r.num('>i')
      if topics!=1:raise ValueError('fixture topics')
      name=r.string();parts=r.num('>i')
      if name!='fixture' or parts!=1:raise ValueError('fixture partitions')
      partition=r.num('>i');size=r.num('>i');batch=r.get(size)
      if r.p!=len(r.b):raise ValueError('fixture trailing produce')
      if captured:raise ValueError('exactly one fixture batch')
      captured.append(batch)
      pr=I(partition)+H(0)+Q(0)+(Q(-1) if version>=2 else b'')+(Q(0) if version>=5 else b'')
      reply=A([S(name)+A([pr])])+(I(0) if version>=1 else b'')
     else:raise ValueError(f'unimplemented fixture API {api}/{version}')
     body=I(correlation)+reply;sock.sendall(I(len(body))+body)
   except EOFError:pass
   except Exception as e:errors.append(repr(e))
 def accept():
  while not stop.is_set():
   try:sock,_=server.accept()
   except socket.timeout:continue
   except OSError:break
   if len(handlers)>=4:
    sock.close();errors.append('bounded fixture connection count');stop.set();break
   t=threading.Thread(target=handle,args=(sock,));handlers.append(t);t.start()
 thread=threading.Thread(target=accept);thread.start()
 try:r=subprocess.run([str(executable),f'127.0.0.1:{port}',codec],capture_output=True,text=True,timeout=15)
 finally:
  stop.set();server.close();thread.join()
  for t in handlers:t.join()
 if r.returncode or errors or len(captured)!=1:raise RuntimeError((r.returncode,r.stdout,r.stderr,errors,len(captured)))
 path=out/f'librdkafka-{codec}.batch';path.write_bytes(captured[0])
 return {'generator':'librdkafka','version':r.stdout.strip(),'codec':codec,'requests':requests,'file':path.name,'bytes':len(captured[0]),'sha256':hashlib.sha256(captured[0]).hexdigest(),'stderr':r.stderr,'scope':'Real producer serialization to synthetic loopback fixture peer; not Kascada broker compatibility'}
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('executable',type=pathlib.Path);p.add_argument('output',type=pathlib.Path);args=p.parse_args();args.output.mkdir(parents=True,exist_ok=True)
 reports=[generate(args.executable.resolve(),args.output,c) for c in ('none','lz4')]
 (args.output/'librdkafka-provenance.json').write_text(json.dumps(reports,indent=2)+'\n')
