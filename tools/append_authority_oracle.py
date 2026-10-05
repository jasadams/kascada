#!/usr/bin/env python3
"""Independent qualification-only authority decoder. Never issues broker grants."""
import struct

def crc32c(data):
    value = 0xffffffff
    for byte in data:
        value ^= byte
        for _ in range(8):
            value = (value >> 1) ^ (0x82f63b78 if value & 1 else 0)
    return value ^ 0xffffffff

def decode(data, *, device, inode, epoch, incarnation, first, last):
    if len(data) != 192:
        raise ValueError("exact record length required")
    if data[:8] != b"KASCQAA1" or struct.unpack_from("<HHI", data, 8) != (1,192,0):
        raise ValueError("header")
    if crc32c(data[:188]) != struct.unpack_from("<I",data,188)[0]:
        raise ValueError("checksum")
    if data[160:188] != bytes(28):
        raise ValueError("reserved")
    expected = {
        "device":device, "inode":inode, "cluster":bytes([1])*16,
        "topic":bytes([2])*16, "broker":bytes([3])*16,
        "directory":bytes([4])*16, "partition":0, "epoch":epoch,
        "operation":bytes([5])*16, "revision":9, "config":1,
        "incarnation":incarnation, "first":first, "last":last,
    }
    result = dict(zip(("device","inode"),struct.unpack_from("<QQ",data,16)))
    for name, at in (("cluster",32),("topic",48),("broker",64),("directory",80),("operation",104)):
        result[name]=data[at:at+16]
    result["partition"],result["epoch"] = struct.unpack_from("<ii",data,96)
    for name,at in (("revision",120),("config",128),("incarnation",136)):
        result[name]=struct.unpack_from("<Q",data,at)[0]
    result["first"],result["last"] = struct.unpack_from("<qq",data,144)
    if result != expected or first < 0 or last < first or epoch < 0 or incarnation <= 0:
        raise ValueError("foreign authority")
    return result
