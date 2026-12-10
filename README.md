<p align="center">
	<img width="200px" src="tangram.svg" title="Tangram">
</p>

# Tangram

Tangram is a build system and package manager.

- **TypeScript** makes writing builds easy with autocomplete and type checking.
- **Sandboxing** ensures builds do not have unspecified dependencies.
- **Lockfiles** covering all dependencies make builds reliable and reproducible.
- **Bundles** package software with all their dependencies in isolation from the rest of your system.
- **Rootless operation** makes it easy to install and use without elevated permissions.
- **Content addressed storage** minimizes disk use and network transfer.
- **Virtual filesystems** eliminate duplication on disk and download artifacts on demand.
- **Cross compilation** makes it easy to build for any machine with no virtualization.
- **Version constraints** allow you to precisely control the version of each dependency.
- **Granular caching** delivers fast incremental builds shared between machines.
- **Distributed execution** schedules builds on as many machines as possible.

To get started, run the install script below, or download the [latest release](https://github.com/tangramdotdev/tangram/releases/latest) and add it to `$PATH`.

```sh
curl -fsSL https://tangram.dev/install.sh | sh
```

To build and install from a local checkout, run `tg run .#install`. This installs the release binary at `~/.tangram/bin/tangram` and creates a `tg` symlink alongside it. Add `~/.tangram/bin` to your `PATH` if needed. Use `tg run .#installDev` to install a dev build instead. If Tangram is not installed yet, run `nu scripts/install.nu --bootstrap`.

Create a file at the root of your project called `tangram.ts` with the following content:

```ts
export default () => tg.file("Hello, World!");
```

Run `tg build`.

```sh
$ tg build
fil_01tvcqmbbf8dkkejz6y69ywvgfsh9gyn1xjweyb9zgv0sf4752446g

$ tg cat fil_01tvcqmbbf8dkkejz6y69ywvgfsh9gyn1xjweyb9zgv0sf4752446g
Hello, World!
```

## As a build system

Use Tangram to build your existing projects faster and more reliably. This example builds a Rust project with the native libraries it depends on.

```ts
import openssl from "openssl";
import { cargo } from "rust";
import * as std from "std";

import source from "./packages/hello";

export default () => {
  return cargo.build({
    env: std.env(openssl()),
    source,
  });
};
```

Run `tg run` to build and run the program.

```sh
$ tg run
Hello, World!
```

## As a package manager

Use Tangram to build reproducible environments that start instantly. This example builds an environment that contains specific versions of `jq` and `ripgrep`.

```ts
import jq from "jq";
import sqlite from "sqlite";
import * as std from "std";

export default () => std.env(jq(), ripgrep());
```

Run `tg run -- sh` to build the environment and run a shell in it.

```sh
$ tg run -- sh

$ jq --version
jq-1.7.1

$ sqlite3 --version
3.43.2

$ exit
```

## Repository scripts

Use Tangram to run repository commands from within the checkout. All exports
run tools directly on the host, with inherited environment and terminal streams;
none create a sandbox. Cargo, Nushell, Python, Node, and Bun continue to implement
the underlying builds, tests, and OS operations.

The `run` subcommand is optional: `tg .#install` is equivalent to
`tg run .#install`. Global options go before the reference, and run options can
follow it, such as `tg .#check --watch`. Built-in commands and aliases take
precedence over references; use explicit `tg run` for a colliding tag name.

```nu
tg run .#check
tg run .#format
tg run .#build -- --release
tg run ./packages/tests#test -- --offline build
```

Arguments after `--` are forwarded unchanged to the underlying command. Checks
and formatting run Rust first, then the package tasks in parallel. The full
`test` export runs JavaScript, Rust, and integration tests in order; its arguments are
forwarded to the integration runner. Use the individual exports for runner-specific flags.

Rust checks inherit Cargo's terminal streams directly. Other checks and formatters
label each output line with its package path relative to `packages/`, such as
`[clients/javascript]` or `[python]`. Workspace Rust formatting uses `[rust]`, and
script tasks use `[scripts]`. Each labeled task prints its action and a success or
failure status with elapsed time; child output is piped to keep parallel progress
animations from colliding.
Task labels and status symbols use color when their output stream is a TTY,
unless `NO_COLOR` is set or `TERM` is `dumb`; redirected output remains plain.

`tg check` checks the selected modules and their imports, then runs the `check`
exports of only the explicitly selected packages or modules. `tg format`
formats module files recursively within selected directories, respecting ignores,
then runs only the selected packages' or modules' `format` exports. Both hooks
run directly on the host on every invocation; imported and nested modules do not
have their hooks invoked automatically.

| Root exports | Commands |
| --- | --- |
| `check`, `format` | All repository checks and formatters |
| `checkRust`, `checkPackages`, `checkScripts` | Individual check groups |
| `formatRust`, `formatPackages`, `formatScripts` | Individual formatter groups |
| `build` | Cargo workspace build with all features |
| `install`, `installDev` | Install release or dev CLI binaries and the `tg` symlink |
| `cli`, `cliRelease`, `cliSudo` | Run the local CLI in debug, release, or elevated mode |
| `run`, `runRelease` | Build and run a Tangram target with the local CLI |
| `test`, `testRust` | Full test suite or the Rust tests |
| `image`, `imagePush`, `imagePublish` | Build or publish the container image |
| `canary` | Build and publish the canary release |
| `clean` | Remove checkout state, dependencies, and build output |

Packages own their commands in local `tangram.ts` files. For example, run
`tg run ./packages/clients/javascript#build -- --profile debug` from the root,
or change into that package and run `tg run .#build -- --profile debug`.
The integration package exports `test`, `databases`, and `clean`; the macOS package
exports `build`, `check`, `doctor`, `install`, `release`, and `run`; the
JavaScript client exports `test`; and `scripts/cloud/tangram.ts` exports
`databases`, `init`, `deinit`, `server`, and `runner` for the local cloud
environment, such as `tg run ./scripts/cloud#init`. Root exports compose
package commands but do not reexport them.

Every script that builds Tangram compiles through Tangram: Cargo runs on the host
in the repository's target directory, and the rustc proxy compiles each crate
outside the workspace in a sandbox. This requires a running server and the
packages repository checked out next to this one. Pass `--bootstrap` to build
with Cargo alone instead, such as `tg run .#install -- --bootstrap`. The root
exports that forward their arguments, such as `build`, `run`, and `testRust`,
take it only as the first argument. `tg run` itself requires a server, so
without one, run the scripts directly, such as `nu scripts/install.nu --bootstrap`
or `nu packages/tests/test.nu --bootstrap`.

The release, the image, and the canary take `--bootstrap` too. For a release
without a server, run `bun packages/release/src/release.ts --bootstrap` with the
arguments of `tg run .#release`. It compiles the targets that the machine compiles
without a cross toolchain, and packages, signs, and smoke tests them with the
host's programs, which it lists if any are missing. A GNU Linux executable
requires the glibc of the machine that compiled it, so compile a release that you
publish on a distribution as old as Ubuntu 22.04.

Each task sets the working directory expected by its underlying tools and adds
its package and repository `node_modules/.bin` directories to the inherited
PATH. Bun manifests remain for dependency management and JavaScript packaging;
repository commands live in Tangram.

Install and canary builds use the HEAD commit hash when source contents are clean.
With tracked edits or non-ignored untracked files, they use a single Git tree hash
of the working-tree contents instead. Computing it leaves the staging
area unchanged. Commands warn when the connected server's version differs;
automatic local-server mode also restarts the server with the installed binary.

To update the running systemd service from the Linux package, use
`tg run .#install -- --unit tangram`. For a custom unit, its `ExecStart` must
name the absolute path to `tangram` directly. The installer uses sudo to replace
the executable, restart the unit, and verify that it runs the new binary. If
verification fails or is interrupted, it restores the previous executable and
restarts the unit. The packaged unit uses `Type=notify` to signal readiness.

To also check health, pass the unit's URL. The check runs with sudo so it can
reach the packaged service's group-restricted socket at `/var/lib/tangram/socket`.
In Nushell, read the URL from the package configuration.

```nu
tg run .#install -- --unit tangram --url (open /etc/tangram/config.json).client.url
```

### Container image

Tangram builds the container image itself. `build.tg.ts#image` builds the CLI
with every feature, collects the programs that the server runs, and assembles
them with `std.image`. The image has no base distribution, and Docker is needed
only to load, tag, and push it. Building it requires Linux, and uses the
packages repository checked out next to this one.

```nu
tg run .#image
```

This loads the image for this machine's architecture into Docker as
`ghcr.io/tangramdotdev/tangram:latest`. Pass `-- --platform linux/arm64` to
build for another architecture, which cross-compiles, `-- --tag <tag>` to
choose another tag, and `-- --fast` to compile each crate in its own cached
process with the `fast` profile, so that a small change rebuilds quickly. Push
the loaded image with `tg run .#imagePush`. Pass `-- --bootstrap` to build the
image on any machine with Docker and `packages/release/image/Dockerfile` instead.

Without a Tangram server, replace the executable of an existing image instead:

```nu
tg run .#image -- --bootstrap-and-monkey-patch
```

This builds the CLI with Cargo alone, copies it and the libraries that the
image lacks into the published image, and tags the result
`ghcr.io/tangramdotdev/tangram:cargo`. Name another image after the flag to
replace its executable instead, and pass `--push` to push the result. It builds
for x86_64 only, and the machine's glibc must not be newer than the image's.

To build both architectures, push them, and publish a multiarchitecture image
index:

```nu
tg run .#imagePublish -- --tag ghcr.io/tangramdotdev/tangram:latest
```

The release's package stage builds the image for each GNU Linux target and
saves it under `release/image/`, which requires Linux. The release tags the
image in the local Docker but does not publish it.

The image has the same layout as the Linux packages: the packaged configuration
is at `/etc/tangram/config.json`, and the server's state is in a volume at
`/var/lib/tangram`. Every argument to the image is a Tangram command, and the
default command is `serve`, which runs the server in the foreground. Any other
command starts a server if it needs one, and stops it when the command exits.
To load the image, run the server, and use it:

```nu
docker load --input release/image/tangram_<version>_amd64.tar
docker run --detach --name tangram --privileged --volume tangram:/var/lib/tangram ghcr.io/tangramdotdev/tangram:<version>-amd64
docker exec tangram tg health
```

Cross-built V8 runtimes initialize the bundled JavaScript on the target instead
of embedding a snapshot generated for the build host's architecture. Native
builds continue to use the startup snapshot.
