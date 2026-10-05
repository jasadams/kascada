#!/usr/bin/env python3
"""Host-only independent Java and reducer verification of actual actor exports.

No engine imports or filesystem publication. Derivative client vectors and JSON
are evidence outputs, never durable authority or an engine recovery assertion.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / 'tools'))
import checkpoint_oracle as c
import storage_oracle as o


def bounded(path, maximum=1024 * 1024):
    if path.stat().st_size > maximum:
        raise ValueError('actual artifact exceeds qualified bound')
    return path.read_bytes()


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(65536), b''):
            h.update(chunk)
    return h.hexdigest()


def inspect(root, prefix, derivatives):
    outputs = {}
    provenance = json.loads(bounded(REPO / 'tools/codec-fixtures/vectors/java-decoder-evidence.json'))
    if provenance['client_version'] != '3.4.0':
        raise ValueError('pinned Java version')
    generation_path = REPO / 'tools/codec-fixtures/vectors/generation-provenance.json'
    generation = json.loads(bounded(generation_path))
    jars = [Path(path) for path in provenance['command'][2].split(':')]
    decoder = Path(provenance['command'][-2])
    for jar in jars:
        if digest(jar) != generation['maven_artifacts'][str(jar)]:
            raise ValueError('pinned generation jar changed')
    if digest(decoder) != generation['generators']['Decode.java']:
        raise ValueError('pinned generation decoder changed')
    fixed = [decoder, *jars, generation_path,
             REPO / 'tools/codec-fixtures/vectors/java-decoder-evidence.json',
             REPO / 'tools/storage_oracle.py', REPO / 'tools/checkpoint_oracle.py',
             Path(__file__).resolve()]
    artifacts = []
    for codec in ('none', 'lz4'):
        stem = prefix + codec
        artifacts.extend(root / (stem + suffix) for suffix in
                         ('.segment.log', '.partition.state', '-g3.checkpoint', '-g4.checkpoint'))
        artifacts.append(REPO / ('tools/codec-fixtures/vectors/java-' + codec + '.batch'))
        artifacts.extend(path for index in range(6)
                         if (path := root / (stem + '-native' + str(index) + '.batch')).exists())
    before = {str(path): digest(path) for path in fixed + artifacts}
    for codec in ('none', 'lz4'):
        stem = prefix + codec
        journal_path = root / (stem + '.segment.log')
        journal = bounded(journal_path)
        original = bounded(REPO / ('tools/codec-fixtures/vectors/java-' + codec + '.batch'))
        entries, java, at, index = [], [], 160, 0
        while at < len(journal):
            if len(journal) - at < 32:
                raise ValueError('partial actual frame header')
            kind = struct.unpack_from('<H', journal, at + 4)[0]
            length = struct.unpack_from('<Q', journal, at + 8)[0]
            payload = journal[at + 32:at + 32 + length]
            at += 32 + length
            if at > len(journal):
                raise ValueError('partial actual frame')
            if kind != 1:
                continue
            # Restore client assignment fields from the original independently
            # generated vector, while preserving the actual client sequence/body.
            client = bytearray(original)
            client[53:57] = payload[53:57]
            client[17:21] = struct.pack('>I', o.crc32c(client[21:]))
            client = bytes(client)
            if client[61:] != original[61:] or payload[61:] != original[61:]:
                raise ValueError('changed immutable original Kafka record body')
            client_path = derivatives / (stem + '-client-' + str(index) + '.batch')
            stored_path = derivatives / (stem + '-stored-' + str(index) + '.batch')
            client_path.write_bytes(client)
            stored_path.write_bytes(payload)
            command = list(provenance['command'])
            command[-1] = str(client_path)
            client_command = list(command)
            decoded = json.loads(subprocess.run(command, cwd=REPO, capture_output=True,
                                                 text=True, check=True, timeout=30).stdout)
            entry = dict(source=client_path.name, source_sha256=hashlib.sha256(client).hexdigest(),
                         decoded_original=decoded)
            entries.append((client, entry))
            command[-1] = str(stored_path)
            stored = json.loads(subprocess.run(command, cwd=REPO, capture_output=True,
                                                text=True, check=True, timeout=30).stdout)
            header = o.native_header(payload)
            assert (stored['base_offset'], stored['leader_epoch'], stored['producer_id'],
                    stored['producer_epoch'], stored['base_sequence'], stored['last_sequence']) == (
                        header['base'], 7, 42, 2, header['first_sequence'], header['last_sequence'])
            assert stored['max_timestamp'] == decoded['max_timestamp']
            assert len(stored['records']) == len(decoded['records']) == 3
            for assigned, source in zip(stored['records'], decoded['records']):
                assert assigned['offset'] == source['offset'] - decoded['base_offset'] + stored['base_offset']
                for key in ('timestamp', 'sequence', 'key_hex', 'value_bytes', 'value_sha256', 'headers'):
                    assert assigned[key] == source[key]
            exported = root / (stem + '-native' + str(index) + '.batch')
            if exported.exists():
                assert bounded(exported) == payload
            java.append(dict(client=entry, client_command=client_command,
                             stored_sha256=hashlib.sha256(payload).hexdigest(),
                             decoded_stored=stored, stored_command=list(command)))
            index += 1
        assert at == len(journal) and index == 6
        references = o.NativeReferences(entries)
        replay = o.native_stream(journal, references)
        assert replay['c'] == 18 and replay['truncate_to'] is None and len(replay['groups']) == 7
        snapshots = {}
        for generation, committed in ((3, 15), (4, 18)):
            path = root / (stem + '-g' + str(generation) + '.checkpoint')
            raw = bounded(path)
            parsed = o.snapshot(raw)
            source = c.verify_source(raw, journal, references)
            assert source['c'] == committed and source['sequence'] == committed // 3 + 1
            assert len(parsed['checkpoint']['producers']) == 1
            assert len(parsed['checkpoint']['producers'][0]['retries']) == 5
            assert parsed['checkpoint']['producers'][0]['activity'] == committed // 3
            assert parsed['revision'] == generation - 1
            snapshots[str(generation)] = dict(snapshot=parsed, source=source)
        state = c.state_control(bounded(root / (stem + '.partition.state')))
        assert state['revision'] == 5 and state['state']['high_water'] == 4
        assert state['state']['checkpoint_generation'] == 4
        assert state['state']['checkpoint_sha256'] == snapshots['4']['snapshot']['sha256']
        assert (state['state']['checkpoint_c'], state['state']['checkpoint_sequence'],
                state['state']['checkpoint_position']) == (18, 7, len(journal))
        assert state['operation'] == '05' * 16 and state['config'] == 1
        outputs[codec] = dict(snapshots=snapshots, state=state, journal=replay,
                             journal_sha256=hashlib.sha256(journal).hexdigest(), java=java)
    after = {str(path): digest(path) for path in fixed + artifacts}
    if before != after:
        raise ValueError('reference/source/artifact changed during Java verification')
    return dict(scope='actual actor artifacts; separate pinned Java decode and exact source-prefix replay; no engine restart/recovery or power-loss claim',
                success=True, client_version='3.4.0', artifact_root=str(root), prefix=prefix,
                sha256_before=before, sha256_after=after, unchanged=True, codecs=outputs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifacts', type=Path, required=True)
    parser.add_argument('--prefix', default='')
    parser.add_argument('--derivatives', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.derivatives.mkdir(parents=True, exist_ok=True)
    result = inspect(args.artifacts.resolve(), args.prefix, args.derivatives.resolve())
    args.output.write_text(json.dumps(result, sort_keys=True, indent=2) + '\n')


if __name__ == '__main__':
    main()
