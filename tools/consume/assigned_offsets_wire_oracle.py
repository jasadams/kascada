"""Independent literal Kafka3.4 commit8/fetch7 wire ledger, not broker codecs."""
import hashlib
import json
from pathlib import Path
import struct


def require(value, reason):
    if not value:
        raise AssertionError(reason)


class Reader:
    def __init__(self, value):
        self.value, self.at = value, 0
    def take(self, size):
        require(0 <= size <= len(self.value)-self.at, 'wire bounds')
        value = self.value[self.at:self.at+size]
        self.at += size
        return value
    def num(self, fmt):
        return struct.unpack('>'+fmt, self.take(struct.calcsize(fmt)))[0]
    def vi(self):
        value = 0
        for shift in range(0, 35, 7):
            byte = self.num('B')
            value |= (byte & 127) << shift
            if byte < 128:
                return value
        raise AssertionError('varint width')
    def text(self):
        size = self.vi()
        return None if size == 0 else self.take(size-1).decode()
    def tags(self):
        previous = -1
        for _ in range(self.vi()):
            tag, size = self.vi(), self.vi()
            require(tag > previous, 'strict wire tag IDs')
            previous = tag
            self.take(size)
    def end(self):
        require(self.at == len(self.value), 'exact wire consumption')


def request(data):
    r = Reader(data)
    require(r.num('i') == len(data)-4, 'request length')
    key, version, correlation = r.num('h'), r.num('h'), r.num('i')
    if (key,version) not in ((8,8),(9,7)):
        return None
    client = r.num('h')
    require(client >= -1, 'client ID nullability')
    if client >= 0:
        r.take(client).decode()
    r.tags()
    group = r.text()
    require(group is not None, 'nonnull group')
    if key == 8:
        generation, member, instance = r.num('i'), r.text(), r.text()
        require(generation < 0 and member is not None and instance is None, 'actual assigned consumer eligibility')
    topics = r.vi()
    entries = []
    if topics:
        for _ in range(topics-1):
            topic = r.text()
            for _ in range(r.vi()-1):
                partition = r.num('i')
                if key == 8:
                    entry = dict(topic=topic, partition=partition, offset=r.num('q'), epoch=r.num('i'), metadata=r.text())
                else:
                    entry = dict(topic=topic, partition=partition)
                entries.append(entry)
                if key == 8:
                    r.tags()
            r.tags()
    if key == 9:
        require(r.num('B') in (0,1), 'RequireStable boolean')
    r.tags()
    r.end()
    return dict(key=key, group=group, entries=entries, correlation=correlation)


def response(data, key):
    r = Reader(data)
    require(r.num('i') == len(data)-4, 'response length')
    correlation = r.num('i')
    r.tags()
    r.num('i')  # throttle
    entries = []
    for _ in range(r.vi()-1):
        topic = r.text()
        for _ in range(r.vi()-1):
            entry = dict(topic=topic, partition=r.num('i'))
            if key == 9:
                entry.update(offset=r.num('q'), epoch=r.num('i'), metadata=r.text())
            entry['error'] = r.num('h')
            r.tags()
            entries.append(entry)
        r.tags()
    if key == 9:
        require(r.num('h') == 0, 'fetch top-level success')
    r.tags()
    r.end()
    return correlation, entries


def ledger(paths):
    values, commands, checkpoints, boots, authorities = {}, [], set(), [], []
    for boot_index, directory in enumerate(paths):
        directory = Path(directory)
        capture = json.loads((directory/'capture.json').read_text())
        authority = json.loads((directory/'authority.json').read_text())
        require(authority['incarnation'] > 0 and authority['mapping_version'] == 1 and authority['buckets'] == 2, 'exact persisted catalog lifetime authority')
        authorities.append(authority)
        require(not capture['failures'] and capture['joined_workers'] == capture['connections']*2, 'finite joined transparent observer')
        pending = {}
        boot_commands = 0
        for event in capture['events']:
            if 'file' not in event:
                continue
            data = (directory/event['file']).read_bytes()
            require(hashlib.sha256(data).hexdigest() == event['sha256'], 'exact captured frame pin')
            connection = event['connection']
            if event['direction'] == 'request':
                decoded = request(data)
                if decoded is not None:
                    identity = connection, decoded['correlation']
                    require(identity not in pending, 'connection/correlation uniqueness while outstanding')
                    pending[identity] = decoded
            else:
                identity = connection, event['correlation']
                decoded = pending.pop(identity, None)
                if decoded is None:
                    continue
                correlation, entries = response(data, decoded['key'])
                require(correlation == decoded['correlation'] and event['forwarded'], 'actual correlated forwarded response')
                group = decoded['group']
                require(all(e['error'] == 0 for e in entries), 'actual Java requests all succeeded; refuse to infer refused/unknown mutations')
                requested = {(e['topic'],e['partition']) for e in decoded['entries']}
                require(len(requested) == len(decoded['entries']) == len(entries) and requested == {(e['topic'],e['partition']) for e in entries}, 'complete unique exact response keys')
                if decoded['key'] == 8:
                    command = dict(group=group, entries=decoded['entries'], boot_index=boot_index)
                    commands.append(command)
                    boot_commands += 1
                    exact = {e['partition']:(e['offset'],e['epoch'],e['metadata']) for e in decoded['entries']}
                    if exact == {0:(17,3,'checkpoint-a'),1:(29,-1,'checkpoint-b')}:
                        checkpoints.add((boot_index,group))
                    for entry in decoded['entries']:
                        key = group, entry['partition']
                        require(entry['topic'] == 'deployment-events', 'actual assigned topic')
                        old = values.get(key)
                        values[key] = dict(group=group, partition=entry['partition'], offset=entry['offset'],
                            epoch=entry['epoch'], metadata=entry['metadata'], version=1 if old is None else old['version']+1)
                else:
                    for entry in entries:
                        expected = values.get((group,entry['partition']), dict(offset=-1,epoch=-1,metadata=''))
                        require(all(entry[field] == expected[field] for field in ('offset','epoch','metadata')), 'wire fetch equals prior successful wire ledger')
        require(not pending, 'no commit/fetch response loss silently reclassified; UNKNOWN remains failure')
        boots.append(boot_commands)
    require(all((boot,group) in checkpoints for boot in range(len(paths)) for group in ('a','é')), 'explicit atomic checkpoint vector on both groups before/after restart')
    require(all(boots), 'actual post-restart commits')
    return list(values.values()), commands, authorities


if __name__ == '__main__':
    import sqlite3
    import sys
    root, destination = Path(sys.argv[1]), Path(sys.argv[2])
    catalog = sqlite3.connect(f'file:{root / "catalog.sqlite"}?mode=ro', uri=True)
    columns = ['cluster','broker','directory','internal_topic','buckets','mapping_version','incarnation']
    row = catalog.execute('SELECT '+','.join(columns)+' FROM authority').fetchone()
    authority = {key: value.hex() if isinstance(value,bytes) else value for key,value in zip(columns,row)}
    catalog.close()
    (destination/'authority.json').write_text(json.dumps(authority,sort_keys=True)+'\n')
    print(json.dumps(authority,sort_keys=True))
