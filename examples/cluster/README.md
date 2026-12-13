# Three nodes on one machine

Start each node in its own terminal (from the repository root):

```sh
python -m miniredis.server --config examples/cluster/node-a.toml
python -m miniredis.server --config examples/cluster/node-b.toml
python -m miniredis.server --config examples/cluster/node-c.toml
```

Then talk to the primary with `python -m miniredis.cli_client --port 7380`.

Any setting can be overridden without editing the files, for example quorum writes on node-a:

```sh
python -m miniredis.server --config examples/cluster/node-a.toml --write-mode quorum
MINIREDIS_WRITE_MODE=quorum python -m miniredis.server --config examples/cluster/node-a.toml
```

Precedence is CLI flag > `MINIREDIS_<KEY>` > TOML file > default. See
[`../miniredis.toml`](../miniredis.toml) for every key.
