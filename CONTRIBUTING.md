# Contributing

This project welcomes contributions and suggestions. Most contributions require you to
agree to a Contributor License Agreement (CLA) declaring that you have the right to,
and actually do, grant us the rights to use your contribution. For details, visit
https://cla.microsoft.com.

When you submit a pull request, a CLA-bot will automatically determine whether you need
to provide a CLA and decorate the PR appropriately (e.g., label, comment). Simply follow the
instructions provided by the bot. You will only need to do this once across all repositories using our CLA.

This project has adopted the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/).
For more information see the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/)
or contact [opencode@microsoft.com](mailto:opencode@microsoft.com) with any additional questions or comments. 

## Development Toolchain

Dovetail requires Go 1.27.2 or later. The main module and isolated etcd-client
fixtures request Go 1.27.2 through Go's automatic toolchain selection. macOS
builds require macOS 13 Ventura or later.

```bash
make build
make test
make test-race
make vet
```

The Makefile and CI set `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` for tests
that link both local and upstream etcd protobuf definitions. Use the same
setting when running those packages directly with `go test`.

Release binaries are built with `CGO_ENABLED=0`. Race tests require a C compiler
and enable cgo through `make test-race`.

Use `go fix -diff ./...` to review modernization suggestions before applying
them. Keep generated protobuf sources unchanged unless regeneration is part of
the task. Public JSON APIs retain `encoding/json` semantics; migrating an
existing endpoint to `encoding/json/v2` requires wire-format compatibility tests.

See [AGENTS.md](AGENTS.md) for build, test, and code conventions, and the
[Go 1.27 release notes](https://go.dev/doc/go1.27) for toolchain details.
