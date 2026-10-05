# Engine regression after unified namespace inspection — KAS-18

The source set in source.json remained unchanged throughout these GNU host checks.
The unified scanner replaces the old six-name implementation; this regression
qualifies the existing canonical engine path on the final namespace source rather
than relying on the earlier current-integrated snapshot.

Both polling and native passed the unchanged multiroll scenario (two codecs), nine
checkpoint tests with both independent oracle flags enabled, four roll trigger
checks, all 24 attempted-publication fault cases and all six actual SIGKILL roll
boundaries. Commands, exact environment, full logs, files and independent oracle
outputs are preserved here. Artifact hashes exclude this explanatory README and
the artifact manifest itself. Relative evidence paths in historical logs refer to
the original /tmp capture; the corresponding directories are copied here.

These checks do not implement exact Preparing reconciliation, physical custody
import, recovered actors, Kafka Serving or power-loss durability. Final current
source constrained qualification remains outstanding. The namespace primitive's
own independent source verdict is recorded separately when available.
