# Contributing

Thanks for helping improve Spotify Lifecycle Manager!

## Development setup

```bash
uv sync --extra dev
```

## Tests and linting

```bash
make test    # no AWS account needed; tests use fake credentials
make lint
make fmt
```

For Terraform changes, also run `terraform fmt`, `terraform validate` and `make tf-validate-tags`.

## Pull requests

- Keep PRs focused and small
- Include tests for behavioral changes
- Update docs if behavior or configuration changes
