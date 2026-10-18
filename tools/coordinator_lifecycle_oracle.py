"""Independent inputs/actual receipts -> complete live and reopened projection.

The Rust observation carries no expected values. All frozen typed rows, scalar
initial states, operation IDs, offsets, expiry and fences are independently
reduced here. Canonical file framing/recovery is separately checked by Rust's
actual storage path; this oracle does not claim to independently decode seals.
"""
import pathlib
import sys
from coordinator_recovery_oracle import request_envelope, observation
from storage_oracle import CoordinatorModel, require

root = pathlib.Path(sys.argv[1])
model = CoordinatorModel()
for line in (root / 'inputs.txt').read_text().splitlines():
    offset, generation, sequence, end, frontier, native = line.split()
    key, value = request_envelope(bytes.fromhex(native))
    require(int(frontier) == int(offset) + 1, 'exact committed one-command frontier')
    model.apply(value, dict(offset=int(offset), generation=int(generation),
                           sequence=int(sequence), end=int(end), c=int(frontier)), key)
require(model.offset == 270, 'all 271 supplied commands applied')
for name in ('live.txt', 'recovered.txt'):
    require(observation(root / name, expected_version=271) == model.values,
            name + ': all persisted values')
directory = root / 'topic-02020202020202020202020202020202-partition-0000000000'
require(len(list(directory.glob('segment-*.log'))) <= 2, 'bounded surviving sources')
require(len(list(directory.glob('checkpoint-*'))) <= 1, 'replaced checkpoint reclaimed')
print('Independent lifecycle oracle:271 commands,135 checkpoint/roll replacements, '
      'live == actual reopen; <=2 sources and <=1 checkpoint')
