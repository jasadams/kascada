# Local reusable timer extension

Upstream: crates.io compio-runtime 0.12.6, package VCS commit
1ff9aedeaf69939459fa45aef664d0a7eec856a0 (path compio-runtime),
https://github.com/compio-rs/compio. MIT; retained notice in LICENSE.

The package sources and generated upstream Cargo metadata are retained.
Local changes add src/time/reusable.rs, reexport ReusableTimer in time/mod.rs,
and merge its timeout/expiration into time/runtime.rs. Ordinary BTreeMap timers,
executor and driver APIs are unchanged. The broker funds exact fixed arena
allocation before install and owns one noncloneable dormant slot per actor.
See ../../docs/design/collection-timer.md for contract and initial admission cap.
