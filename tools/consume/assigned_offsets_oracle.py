#!/usr/bin/env python3
"""Independent assigned offsets: production catalog layout + sealed native history.

Reuses the independently authored frozen Python codec/model, never Rust codecs.
Runs only after the real broker has closed. Does not mutate the catalog or log.
"""
import hashlib
import json
from pathlib import Path
import sqlite3
import struct
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from coordinator_recovery_oracle import disk
from storage_oracle import CoordinatorModel, coordinator_key, require, segment


def verify(root, expected):
    catalog = sqlite3.connect(f'file:{root / "catalog.sqlite"}?mode=ro', uri=True)
    internal, buckets, mapping, boot = catalog.execute(
        'SELECT internal_topic,buckets,mapping_version,incarnation FROM authority').fetchone()
    require(mapping == 1 and buckets == 2, 'persisted two-bucket mapping v1')
    tables = [row[0] for row in catalog.execute("SELECT name FROM sqlite_schema WHERE type='table'")]
    require(not any('offset' in name or 'group' in name for name in tables), 'catalog is not coordinator state journal')
    cluster, broker, directory_id = catalog.execute(
        "SELECT cluster,broker,directory FROM authority").fetchone()
    expected_identities = [value.hex() for value in (cluster, internal, broker, directory_id)]
    user_topics = catalog.execute("SELECT id,name FROM topics WHERE id<>?", (internal,)).fetchall()
    require(len(user_topics) == 1, "focused fixture exact single user topic authority")
    topic_id, topic_name = user_topics[0]
    catalog.close()
    wire_commands = None
    wire_authorities = None
    if isinstance(expected, dict):
        from assigned_offsets_wire_oracle import ledger
        expected, wire_commands, wire_authorities = ledger(expected['wire'])
        require(all([a['cluster'],a['internal_topic'],a['broker'],a['directory']] == expected_identities for a in wire_authorities), 'each lifetime catalog identity equals canonical catalog authority')
    actual = []
    native_commands = []
    operations = set()
    commands = 0
    history = []
    for bucket in range(buckets):
        class Model(CoordinatorModel):
            def apply(self, data, receipt, outer_key=None):
                nonlocal commands
                command = super().apply(data, receipt, outer_key)
                operation = command['operation']
                require(operation not in operations, 'unique accepted operation identity')
                operations.add(operation)
                incarnation, encoded_bucket, sequence = struct.unpack('>QII', operation)
                require(0 < incarnation <= boot and encoded_bucket == bucket and sequence > 0,
                        'catalog boot/bucket/checked sequence provenance')
                require(command['time'] >= getattr(self, 'last_time', 0), 'nonregressing assigned command time')
                self.last_time = command['time']
                require(command['kind'] == 4, 'assigned clients only ordinary commit vectors')
                groups = {entry[1] for entry in command['entries']}
                require(len(groups) == 1, 'one exact group per atomic command')
                group, = groups
                native_commands.append(dict(group=group, incarnation=incarnation, bucket=bucket,
                    entries=[dict(topic=topic_name,partition=entry[3],offset=entry[5][2],
                                  epoch=entry[5][3],metadata=None if entry[5][4] is None else entry[5][4].decode())
                             for entry in command['entries']]))
                history.append({"bucket": bucket, "operation": operation.hex(), "time": command["time"],
                                "command": repr(command)})
                commands += 1
                return command
        model = Model()
        directory = root / f'topic-{internal.hex()}-partition-{bucket:010}'
        files = sorted(directory.glob('segment-*.log'))
        require(bool(files), 'actual coordinator bucket source')
        # This focused fixture retains genesis; replacement/rebase is independently
        # qualified by KAS-63. Refuse rather than infer an omitted snapshot here.
        for index, path in enumerate(files):
            header = segment(path.read_bytes()[:160])
            require(header["identities"] == expected_identities and header["partition"] == bucket,
                    "every segment exact cluster/broker/directory/topic/partition catalog authority")
            if index == 0:
                # disk(model=...) normally denotes a successor. This genesis
                # observer supplies the exact predecessor0 explicitly.
                model.disk_generation = 0
                model.disk_sequence = 0
            model = disk(path, model)
        for key, value in model.values.items():
            kind, group, topic, partition = coordinator_key(key)
            mapped = int.from_bytes(hashlib.sha256(group.encode()).digest()[:8], 'big') % buckets
            require(mapped == bucket, 'full exact GroupId routed to persisted bucket')
            if kind == 1:
                require((value[1], value[2], value[3]) == (-1, -1, 1), 'standalone floors retained')
            elif kind == 2:
                require(value[2] == 1 and not value[3] and not value[7], 'standalone Empty state without invented membership')
            elif kind == 3:
                require(topic == topic_id and value[1] == 1, 'current-incarnation live ordinary offset')
                metadata = value[4].decode() if value[4] is not None else None
                actual.append({'group': group, 'partition': partition, 'offset': value[2],
                               'epoch': value[3], 'metadata': metadata, 'version': value[5]})
            else:
                raise AssertionError('no fixture topic fence')
    if wire_commands is not None:
        print(json.dumps({'successful_wire_vectors': wire_commands}, sort_keys=True), flush=True)
        for bucket in range(buckets):
            native = [command for command in native_commands if command['bucket'] == bucket]
            wire = [command for command in wire_commands if int.from_bytes(hashlib.sha256(command['group'].encode()).digest()[:8], 'big') % buckets == bucket]
            require(len(native) == len(wire), 'every admitted vector matches successful wire ledger; no extra or missing journal command')
            incarnations = {}
            for stored, observed in zip(native, wire):
                require(stored['incarnation'] == wire_authorities[observed['boot_index']]['incarnation'], 'EVERY operation exact independently persisted lifetime incarnation')
                require(stored['group'] == observed['group'], 'per-bucket exact command order/group')
                ordered = sorted(observed['entries'], key=lambda entry: struct.pack('<i', entry['partition']))
                require(stored['entries'] == ordered, 'exact canonical eligible vector from independently captured wire')
                incarnations.setdefault(observed['boot_index'], set()).add(stored['incarnation'])
            require(all(len(values) == 1 for values in incarnations.values()), 'one boot identity per wire lifetime')
            require(max(incarnations[0]) < min(incarnations[1]), 'post-restart operation incarnation strictly advances')
    sort = lambda row: (row['group'], row['partition'])
    print(json.dumps({'observed_commands': history, 'observed_offsets': actual}, sort_keys=True), flush=True)
    require(sorted(actual, key=sort) == sorted(expected, key=sort), 'exact independently reduced durable offsets')
    return {'buckets': buckets, 'commands': commands, 'offsets': len(actual), 'operations': len(operations)}


if __name__ == '__main__':
    print(json.dumps(verify(Path(sys.argv[1]), json.loads(Path(sys.argv[2]).read_text())), sort_keys=True))
