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
| `default`, `self` | Build a release in a sandbox and return a directory containing `bin/tangram` and `bin/tg`. |
| `shell` | Enter the development and debugging environment or run a command in it. |
| `tg` | Build and run the development CLI with its state in `.tangram`. |
| `check` | Check the repository. |
| `test` | Run the test suite. |
| `format` | Format the repository. |
| `clean` | Remove local development state. |
| `install` | Install Tangram locally. |
| `image` | Build the container image. |
| `release` | Produce and publish a release. |

The top-level shell provides the full development environment. Checks and formatters request their tools in [the package commands](scripts/context.tg.ts). Managed JavaScript commands run `bun install --frozen-lockfile` once per invocation so TypeScript can resolve the workspace dependencies on a fresh checkout. Python checks use `uv` to sync the locked dependencies into `target/python-checks` without installing the native client or changing `.venv`. Integration test checks also need Nushell. Rust formatting uses Cargo with the proxy disabled. The all-features Clippy check needs the native libraries for the workspace.

Cargo compiles workspace crates locally for incremental builds and proxies dependencies through Tangram. With `--bootstrap`, scripts use the caller's tools, including `uv` and `bun run`. Run `bun install` first when using the JavaScript tools in bootstrap mode.

Keep the [tool definitions](scripts/environment.tg.ts) independent of the CLI build so that checking in one package does not pull in the whole repository.

[The sandboxed workspace](scripts/workspace.tg.ts) follows the member paths in `Cargo.toml`. The JavaScript and Python runtimes share directories with their package hooks, so the workspace lists their build inputs explicitly. Add new runtime inputs there when needed.

Packaged builds preserve `Cargo.lock`. The sandboxed build uses vendored sources and frozen Cargo resolution. Local builds and installs can download locked dependencies. To update dependencies explicitly, run `tg run .#shell -- cargo update`.

- `--debug` selects the debug profile.
- `--target-dir <path>` builds in the live workspace with a persistent Cargo target directory. Relative paths start at the repository root.
- `--unwrapped` produces an executable without a Tangram wrapper. A CLI built with the FoundationDB feature still needs its client library at runtime. On Linux a bootstrap build also uses the host’s libcap-ng and libseccomp.
- `--bootstrap` skips the development environment and uses the caller’s tools on the host. Without `--target-dir`, the build uses a private temporary target directory.

`self`, `tg`, and `install` use Cargo’s default features for a release and all features for a debug build. Supplying any Cargo feature flag overrides that choice. Use `--features` or `-F` to add features to Cargo’s defaults, `--no-default-features` to turn off those defaults, and `--all-features` to enable everything. Repeat `-F` or separate names with commas or spaces.

The `tg` export defaults to `--debug --target-dir target`. Place build flags before CLI arguments. Use a second `--` to forward a flag that also names a build option.

```sh
tg build .
tg run .#self -- --debug --target-dir target
tg run .#self -- --bootstrap
tg run .#self -- --features postgres,foundationdb
tg run .#self -- --no-default-features -F sqlite,lmdb,tls
tg run .#tg -- --features default -- --version
tg run .#install -- --debug -F postgres
tg run .#shell -- cargo --version
tg run --build .#shell -- bash
tg run .#tg -- --bootstrap --version
```
