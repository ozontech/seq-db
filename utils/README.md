# seq-db CLI helpers

`with-config.sh` runs a seq-db CLI tool (`cmd/replay`, `cmd/fraction`) with `--config`
pointing to the config file of the seq-db process running in the same
container, so the tool generates document IDs, tokenizes and maps fields
exactly like the running instance does.

The seq-db process is found by scanning `/proc`; the value of its `--config`
flag (or the flag default `config.yaml` resolved against the process working
directory) is appended to the command arguments unless the command already
passes `--config` itself. Without a running seq-db (e.g. on a dev machine)
the command runs as-is and the tool falls back to its defaults.

In the container image (built from `build/package/Dockerfile`) the binaries
live next to seq-db in `/seq-db` and the script is shipped as
`/seq-db/with-config.sh`; it resolves bare tool names like `replay` and `fraction`
against its own directory when they are not on `PATH`. For local runs,
`make build` puts the binaries into `bin/<os>-<arch>/`.

## Replay

```bash
# inside a seq-db container: re-ingest docs of a fraction through the proxy
/seq-db/with-config.sh replay ./data/proxy/frac_000123

# same, but straight to a store (mapping from the running seq-db config is
# used to build metas)
/seq-db/with-config.sh replay ./data/store/frac_000123 --mode=store --address=localhost:9003
```

Without the wrapper the explicit flags are equivalent:

```bash
replay ./data/store/frac_000123 --mode=store --address=localhost:9003 \
  --config=/etc/seq-db/config.yaml
```

## Fraction

```bash
# inside a seq-db container: seal JSON docs with the config of the running
# instance
cat docs.jsonl | /seq-db/with-config.sh fraction seal ./frac_000123

# decode (does not need a config)
go run ./cmd/fraction decode --only=info,docs ./frac_000123
```

## Notes

- The wrapper resolves the config only on Linux with `/proc`; on macOS it
  always falls back to tool defaults.
- `mapping.path: auto` from the config is ignored: the tools cannot reproduce
  the index-all-fields mode, so `seal` falls back to its built-in default
  mapping and `replay --mode=store` asks for `--mapping`.
