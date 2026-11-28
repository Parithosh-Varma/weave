# Fleet (Cloud Shell burst nodes)

`weave-fleet` provisions one Cloud Shell per Google account and drives it from
your machine over `gcloud cloud-shell ssh/scp`. Shells are free, ephemeral,
and weak — good for burst map tasks, bad for state. They join `--ephemeral`:
burst work only, never vote, never hold raft state.

```sh
weave-fleet add cs1 you@gmail.com [--home /tmp/whome]  # register (use --home when $HOME is full)
weave-fleet ls                                        # reachability: arch, cpus, mem
weave-fleet up --join <token>                         # build agent, upload, join, auto-approve, serve
weave-fleet ssh cs1 -- <command>                      # run something on the shell
weave-fleet logs cs1                                  # tail ~/.weave/agent.log
weave-fleet down cs1|all                              # stop the agent
```

What `up` does: kills any old agent, detects arch, cross-builds `weave`
(`GOOS=linux`), requires a staged DuckDB at `~/.weave/duckdb/linux-<arch>/`,
uploads both (skips re-upload when hashes match), then `weave join --ephemeral`
in the background and approves it from the head.

## Constraints (learned the hard way)

- Shells **sleep** and get recycled; treat every shell as disposable.
- Disk is small: if `$HOME` is full the add `--home` override relocates data.
- No llama.cpp provisioning: `up` stages `weave` + `duckdb` only. Serve
  models on persistent nodes, or install llama.cpp on shells yourself.
- Needs `gcloud` authenticated for each account on this machine.
