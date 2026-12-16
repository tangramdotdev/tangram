<p align="center">
	<img width="200px" src="tangram.svg" title="Tangram">
</p>

<h1 align="center">Tangram</h1>

Tangram is a build system and package manager that makes compiling and testing software fast and reliable.

```sh
curl -fsSL https://tangram.dev/install.sh | sh
```

## Development

Run repository scripts from the root with `tg run .#<export>`. Pass script arguments after `--`.

| Export | Purpose |
| --- | --- |
| `default`, `build` | Build a release in a sandbox and return a directory containing `bin/tangram` and `bin/tg`. |
| `env` | Enter the development and debugging environment or run a command in it. |
| `tg` | Build and run the development CLI with its state in `.tangram`. |
| `check` | Check the repository. |
| `test` | Run the test suite. |
| `format` | Format the repository. |
| `clean` | Remove local development state. |
| `install` | Install Tangram locally. |
| `image` | Build the container image. |
| `release` | Produce and publish a release. |

The development scripts share one environment and invoke tools directly. Cargo compiles workspace crates locally for incremental builds and proxies dependencies through Tangram.

- `--dev` selects the debug profile.
- `--target-dir <path>` builds in the live workspace with a persistent Cargo target directory. Relative paths start at the repository root.
- `--unwrapped` produces an executable without a Tangram wrapper. The all-features CLI still needs the FoundationDB client at runtime. On Linux a bootstrap build also uses the host’s libcap-ng and libseccomp.
- `--bootstrap` skips the development environment and uses the caller’s tools on the host. Without `--target-dir`, the build uses a private temporary target directory.

The `tg` export defaults to `--dev --target-dir target`. Place build flags before CLI arguments. Use a second `--` to forward a flag that also names a build option.

```sh
tg build .
tg run .#build -- --dev --target-dir target
tg run .#build -- --bootstrap
tg run .#env -- cargo --version
tg run --build .#env -- bash
tg run .#tg -- --bootstrap --version
```
