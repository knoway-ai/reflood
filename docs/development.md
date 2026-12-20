# Development

```sh
./scripts/check.sh
```

The script runs the format check, clippy, the tests, the docs, the dependency audit and a packaging dry run. The audit needs `cargo install cargo-deny --locked --version 0.20.2`. `git config core.hooksPath scripts/hooks` runs it before each commit.
