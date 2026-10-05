#!/usr/bin/env python3
"""Decode actual framed journals with independent storage and Kafka readers."""
import argparse
import hashlib
import json
from pathlib import Path
import struct
import subprocess
from storage_oracle import NativeReferences,native_stream

BASE=Path(__file__).resolve().parent
JARS=("org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar",
      "org/lz4/lz4-java/1.8.0/lz4-java-1.8.0.jar",
      "org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar")
def sha(path): return hashlib.sha256(path.read_bytes()).hexdigest()
def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("images",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--scope",choices=("cpu", "core", "actor"),default="cpu")
    parser.add_argument("--sources",choices=("java", "librdkafka"),default="java")
    parser.add_argument("--maven",type=Path,default=Path.home()/".m2/repository")
    args=parser.parse_args()
    jars=[args.maven/x for x in JARS]
    decoder=BASE/"codec-fixtures/Decode.java"
    frozen={str(path):sha(path) for path in [decoder,*jars]}
    def decode(path):
        result=subprocess.run(["java","-cp",":".join(map(str,jars)),str(decoder),str(path)],
            check=True,capture_output=True,text=True,timeout=30)
        return json.loads(result.stdout)
    reports=[]
    for name in (args.sources+"-none",args.sources+"-lz4"):
        source=BASE/"codec-fixtures/vectors"/(name+".batch")
        image=args.images/(name+".framed.log")
        extracted=args.images/(name+".framed.batch")
        before={str(path):sha(path) for path in [source,image,extracted]}
        original=decode(source)
        assigned=decode(extracted)
        raw=image.read_bytes()
        # Derive the native payload independently from the actual journal, not
        # from the exported batch's asserted association.
        if len(raw)<352 or raw[320:324]!=b"KFR1" or struct.unpack_from("<H",raw,324)[0]!=1:
            raise ValueError("expected native frame after actual epoch seal")
        length=struct.unpack_from("<Q",raw,328)[0]
        native=raw[352:352+length]
        if len(native)!=length or native!=extracted.read_bytes():
            raise ValueError("exported native source mismatch")
        if native[61:]!=source.read_bytes()[61:]:
            raise ValueError("original compressed payload changed")
        normalized=dict(assigned)
        if assigned["base_offset"]!=0 or assigned["leader_epoch"]!=7:
            raise ValueError("assigned offsets/epoch")
        normalized["leader_epoch"]=original["leader_epoch"]
        if normalized!=original:
            raise ValueError("real Java-decoded metadata changed")
        reference={"source_sha256":sha(source),"decoded_original":original}
        journal=native_stream(raw,NativeReferences([(source.read_bytes(),reference)]))
        if journal["c"]!=3 or journal["epoch"]!=7 or len(journal["groups"])!=2 or journal["truncate_to"] is not None:
            raise ValueError("independent committed journal mismatch")
        if args.sources=="librdkafka" and (assigned["producer_id"]!=-1 or journal["producers"] or journal["groups"][1]["count"]!=1):
            raise ValueError("non-idempotent native unexpectedly paired with activity")
        if before!={str(path):sha(path) for path in [source,image,extracted]}:
            raise ValueError("artifact changed during verification")
        reports.append({"source":str(source),"source_sha256":sha(source),
            "journal_sha256":sha(image),"native_sha256":sha(extracted),
            "java_original":original,"java_framed":assigned,"storage":journal,
            "compressed_body_exact":True,"record_metadata_equal":True})
    if frozen!={path:sha(Path(path)) for path in frozen}:
        raise ValueError("reference decoder changed")
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps({"success":True,"reference_sha256":frozen,"reports":reports,
        "scope":{
            "cpu":"Actual CPU framing output; no fsync, broker protocol or Arcstream acceptance",
            "core":"Actual canonical core disk output after fdatasync and committed readback; no broker protocol or Arcstream acceptance",
            "actor":"Actual canonical actor disk output after fdatasync and commit receipt; no broker protocol or Arcstream acceptance",
        }[args.scope]},indent=2)+"\n")
if __name__=="__main__":main()
