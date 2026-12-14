# rublk

[![License: GPL v2](https://img.shields.io/badge/License-GPL_v2-blue.svg)](https://github.com/ublk-org/rublk/blob/main/COPYING)

Rust ublk generic target implementation, which depends on `libublk`[^1],
which talks with linux `ublk driver`[^2] for building and exposing standard
linux block device, meantime all target IO logic is moved to userspace.

Linux kernel 6.0 starts to support ublk covered by config option of
CONFIG_BLK_DEV_UBLK.

## Documentations

[ublk doc
links](https://github.com/ming1/ubdsrv/blob/master/doc/external_links.rst)

[ublk
introduction](https://github.com/ming1/ubdsrv/blob/master/doc/ublk_intro.pdf)

## Quick Start

cargo install rublk

modprobe ublk_drv

rublk help

```console
$ rublk help
Usage: rublk <COMMAND>

Commands:
  add       Adds ublk target
  del       Deletes ublk target
  list      Lists ublk targets
  recover   Recover ublk targets
  features  Get supported features from ublk driver, supported since v6.5
  vram      GPU VRAM target specific commands
  help      Print this message or the help of the given subcommand(s)

Options:
  -h, --help     Print help
  -V, --version  Print version
```

rublk add help

```console
$ rublk add help
Adds ublk target

Usage: rublk add <COMMAND>

Commands:
  loop      Add loop target
  null      Add null target
  zoned     Add zoned target, supported since linux kernel v6.6
  qcow2     Add qcow2 target
  nbd       Add nbd (network block device) client target
  compress  Add compress target
  vram      Add vram target (GPU memory block device)
  help      Print this message or the help of the given subcommand(s)

Options:
  -h, --help  Print help
```

## Targets

| target   | backing                                   | notes                                         |
|----------|-------------------------------------------|-----------------------------------------------|
| loop     | file or block device                      | `-z` zero copy, `--shmem-zc`                  |
| null     | none                                      | `-z` zero copy, `--shmem-zc`                  |
| zoned    | ram, or files under `--path`              | emulated zoned device                         |
| qcow2    | qcow2 image                               |                                               |
| nbd      | NBD server over TCP or a unix socket      | `-z` zero copy, `--send-zc`, `--shmem-zc`     |
| compress | RocksDB directory                         | needs the `compress` cargo feature            |
| vram     | GPU memory via OpenCL                     | `vram` cargo feature, on by default           |

`rublk add <target> --help` lists the options of one target.

## Cargo features

- `vram` (default): the GPU memory target, links `opencl3`.
- `smol-rt` (default): run the queue tasks on a smol executor. Without it
  rublk runs on libublk's built-in Tokio runtime:
  `cargo build --no-default-features --features vram`.
- `compress`: the RocksDB based compress target. It builds the bundled
  RocksDB, so it needs a C++ toolchain and libclang.

rublk 0.3 depends on libublk 0.5 and needs Rust 1.88 or newer.

## License

This project is licensed under GPL-2.0.

## Contributing

Any kinds of contributions are welcome!

[^1]: <https://crates.io/crates/libublk>
[^2]: <https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/drivers/block/ublk_drv.c?h=v6.0>
