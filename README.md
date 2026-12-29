<p align="center">
  <img src="docs/static/img/cloudbraid-256x256.png" width="128" alt="Cloudbraid logo">
</p>

<h1 align="center">Cloudbraid</h1>

<p align="center">
  <b>rclone with many of its open pull requests merged in.</b><br>
  <a href="https://j0s3f.github.io/cloudbraid/">Website</a> ·
  <a href="https://github.com/J0s3f/cloudbraid/releases/latest">Download</a> ·
  <a href="https://j0s3f.github.io/cloudbraid/whats-added/">What's added</a>
</p>

<p align="center">
  <a href="https://github.com/J0s3f/cloudbraid/actions/workflows/ci.yml"><img src="https://github.com/J0s3f/cloudbraid/actions/workflows/ci.yml/badge.svg" alt="CI status"></a>
</p>

Cloudbraid is an **unofficial** build of [rclone](https://rclone.org). It exists
because upstream is slow to merge pull requests: hundreds are open, and many
useful ones wait for months. Cloudbraid merges a large selection of them now,
so you can try them today. The program is called `braid`.

> [!WARNING]
> **Cloudbraid is less stable than rclone.** The added changes have not all been
> reviewed line by line, most have never been tried against a real cloud
> account, and some were combined by hand where they overlapped. Keep backups,
> use `--dry-run` before anything that deletes or overwrites, and use
> [official rclone](https://rclone.org/downloads/) if you need something you can
> rely on.

## What's added

Built on rclone `v1.77.0` development code, plus 218 pull requests. Highlights:

- **New storage backends:** Bunny.net, Cryptomator vaults, Funambol /
  OneMediaHub (O2 and Movistar Cloud), GoPro Media Library, harbor0,
  remoteStorage, SmugMug and Tarkle.
- **New server:** `braid serve smb` shares any remote over SMB 2/3.
- **Proton Drive** rebuilt on Proton's official SDK.
- **Encryption:** large files are encrypted and uploaded in parallel to
  `crypt` remotes.
- **OneDrive:** app-only sign-in with certificates, including TPM and macOS
  Keychain keys.
- **Mounts:** fixes for caching, renaming and deleting files that are still
  uploading, and support for files of unknown length.
- Many fixes and smaller features across S3, Google Drive, SFTP, SMB, union,
  sync, bisync and more.

The [full list](https://j0s3f.github.io/cloudbraid/whats-added/) links every
merged pull request.

## Install

Download the archive for your system from the
[latest release](https://github.com/J0s3f/cloudbraid/releases/latest), unpack it
and run `braid`.

```console
braid version
braid config
braid ls remote:
```

To mount a remote, Windows also needs [WinFsp](https://winfsp.dev), macOS needs
[macFUSE](https://macfuse.github.io) and Linux needs FUSE 3.

## Differences from rclone

- The command is `braid`. Documentation and help texts that say `rclone` work
  the same with `braid`.
- **It shares your rclone configuration.** `braid` reads the same `rclone.conf`
  and `RCLONE_*` environment variables, so your remotes are already there. It
  can also write to that file, for example when a token is refreshed. To keep
  it apart, use `braid --config /path/to/braid.conf`.
- There is no `selfupdate` command, since it would replace `braid` with rclone.
- Some new backends only exist here, so rclone cannot use remotes of those
  types.

## Build from source

```console
git clone https://github.com/J0s3f/cloudbraid
cd cloudbraid
go build -o braid .
```

Add `-tags cmount` on Windows for `braid mount`.

## Problems

Report them [here](https://github.com/J0s3f/cloudbraid/issues), not to rclone:
the rclone developers cannot support this build. If the same problem happens
with official rclone, report it to them.

## Credits and license

Almost all the work here is by [Nick Craig-Wood and the rclone
contributors](https://rclone.org/authors/) and by the authors of the merged pull
requests. Cloudbraid is not affiliated with or endorsed by the rclone project.

Released under the MIT license, the same as rclone. See [COPYING](COPYING).
