# Legacy query binaries

Use the Go tree at `c8e2a25bfc8c2f21c4315092273328ef51bb242e` with the suite tree at `20d647dae173161d8052e79894281caa008a7578`. From that Go root use a private directory outside both checkouts.

```sh
umask 077
out=$(mktemp -d)
make BIN_PATH="$out" all
go build -trimpath -o "$out/query_probe" ../takler-test-suite/assets/query_probe.go
go version -m "$out/takler_client"
sha256sum "$out/takler_client" "$out/query_probe"
```

Record the toolchain and hashes with the run. Use separate executable paths for the candidate. The v1 response in legacy_capabilities.json must decode unchanged. Adding monitor_v1 must fail. Old show and finite sync use only the original routes, including when rebuilding a cursor. A damaged full export must close its own lease without publishing a view.
