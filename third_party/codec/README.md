# Reed-Solomon dependencies

HRKV constructs both component codes directly with Jerasure over GF(256).
The level-2 code operates on original data columns for the hierarchical layout.
The dependency archives are pinned and built locally by `cmake/CodecDependencies.cmake`.

| Library | Commit | Archive SHA-256 |
|---|---|---|
| Jerasure | de1739cc8483696506829b52e7fda4f6bb195e6a | d62ecc384ea9c0f03193fb78d6265f6e96928673aef0d59de12ca515370f6350 |
| GF-Complete | a6862d10c9db467148f20eef2c6445ac9afd94d8 | a4491182ac4618ba8ece9ae7e19ebc57a4602ea34d1b457370699a6e5e64e1ff |

The archives and their upstream license files are unmodified.
Upstream projects: https://github.com/ceph/jerasure and https://github.com/ceph/gf-complete.
