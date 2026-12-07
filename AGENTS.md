# Batuta repository guide

`TrustCodeX/batuta-oss` is the official source repository for Batuta, including the engine, console, SDKs, tests, examples, and public release workflow. Start product changes and open pull requests here. Use `main` as the base for public releases.

Before changing code, pushing, opening a pull request, or tagging a release, verify the target:

```sh
git rev-parse --show-toplevel
git remote get-url origin
```

The remote must resolve to [TrustCodeX/batuta-oss](https://github.com/TrustCodeX/batuta-oss), allowing either SSH or HTTPS. When working in a fork, verify that the upstream and pull request base are `TrustCodeX/batuta-oss`. If the checkout points to the former `TrustCodeX/batuta` repository, switch to the public checkout before making product changes. That repository holds historical code and private operational material. Never mirror its history, secrets, or internal configuration into this repository.

The release workflow publishes `trustcodex/batuta-engine` and `trustcodex/batuta-console` to Docker Hub from protected `vX.Y.Z` tags. The GitHub environment `dockerhub-oss` supplies the publishing credential and approval. Keep the public documentation portal in sync with published releases. Update English and Brazilian Portuguese together, including the node reference, API contract, and changelog when affected.
