---
title: "Install"
description: "Installing Cloudbraid"
---

# Install

Cloudbraid is a single program called `braid`.

1. [Download](/downloads/) the archive for your system.
2. Unpack it.
3. Put `braid` (`braid.exe` on Windows) somewhere on your `PATH`.
4. Check it with `braid version`, then set up your remotes with `braid config`.

On macOS, remove the download quarantine first:

```console
xattr -d com.apple.quarantine braid
```

## Mounting

`braid mount` needs [WinFsp](https://winfsp.dev) on Windows,
[macFUSE](https://macfuse.github.io) on macOS and FUSE 3 on Linux.

## Using it next to rclone

`braid` and `rclone` can be installed side by side. Both use the same
`rclone.conf` and `RCLONE_*` environment variables, and `braid` can write to
that file, for example when it refreshes a token. Use
`braid --config /path/to/braid.conf` to keep them apart.

## Build from source

You need [Go](https://go.dev/dl/).

```console
git clone https://github.com/J0s3f/cloudbraid
cd cloudbraid
go build -o braid .
```

Add `-tags cmount` on Windows for `braid mount`.
