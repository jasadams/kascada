"""Independent actual native disk -> complete frozen snapshot comparison."""
import pathlib
import sys
from coordinator_recovery_oracle import disk, observation
from storage_oracle import coordinator_snapshot, require

root = pathlib.Path(sys.argv[1])
model = disk(root / 'topic-02020202020202020202020202020202-partition-0000000000'
             / 'segment-0000000000000001.log')
offset, rows = coordinator_snapshot((root / 'coordinator.snapshot').read_bytes())
require(offset == model.offset, 'snapshot exact committed command offset')
require(rows == model.values, 'all snapshot rows equal independently decoded native history')
for name in ('live.txt', 'restored.txt'):
    require(observation(root / name) == rows, name + ': exact snapshot projection')
print(f'Independent snapshot oracle: {offset+1} commands, {len(rows)} complete rows; native == snapshot == live == restored')
