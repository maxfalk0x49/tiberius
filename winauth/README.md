# winauth (vendored)

Copy of [winauth 0.0.5](https://github.com/steffengy/winauth-rs) (MIT/Apache-2.0), which is
unmaintained. Changes from upstream:

- `rand` 0.7 replaced with `getrandom` for the NTLM client challenge (RUSTSEC-2026-0097).
- The `http` module (and its `base64` dependency) removed; tiberius doesn't use it.
