# Releasing

A release is a tag `vX.Y.Z`. Pushing it starts
[release.yml](../.github/workflows/release.yml), which builds and publishes
everything.

## Making a release

1. Set `version` under `[workspace.package]` in `Cargo.toml` and run
   `cargo metadata --format-version 1 > /dev/null` to bring `Cargo.lock` along.
2. Add the section `## X.Y.Z` to `CHANGELOG.md`. It becomes the text of the
   release. Update the version in the install commands of the README. Bring up to
   date the sentences that say what the newest release does not have, so that they
   do not go false: the first paragraph of the README's status block, the
   paragraph below the README's command for the published image, and the
   paragraph about release 0.1.0 under "Supported versions" in
   [SECURITY.md](../SECURITY.md).
3. Merge to `main` and see that CI passes.
4. Rehearse: in the repository's Actions tab, run the `release` workflow by
   hand (`workflow_dispatch`), or `gh workflow run release.yml --ref main`. The
   button appears once the workflow file is on the default branch. A rehearsal
   builds the binaries, `SHA256SUMS` and both images, keeps them as workflow
   artifacts and publishes nothing. Download `release-files` and try a binary.
5. Add the date to the changelog heading (`## X.Y.Z - YYYY-MM-DD`), commit, and
   tag that commit: `git tag -a vX.Y.Z -m vX.Y.Z && git push origin vX.Y.Z`.
6. When the image is published, keep what this release writes, so that every later
   build is tested on it (decisions 97 to 102 in [DESIGN.md](DESIGN.md)):

   ```sh
   sh scripts/compat-fixture.sh X.Y.Z ghcr.io/<owner>/nightswatchdb:X.Y.Z
   scripts/test.sh --test compat
   ```

   The first command writes `crates/server/tests/fixtures/compat/X.Y.Z/`. Look at
   the README in it: it names the published image by its digest and the commit it
   was built from. Commit the directory to `main` when the test passes, and say in
   the commit message on which platform the image ran, which the README does not. It
   is made from the published image and not from a build of the tree, so that it
   holds what users' servers write, and it is therefore not in the tag of its own
   release. Every release does this. Such a directory is written once and never
   again.

## What the workflow does

| Job | What it does |
|---|---|
| `check` | The tag is `v` plus the workspace version, and the changelog has that section |
| `binaries` | Builds on Linux x86_64, Linux arm64 and macOS arm64, starts each binary, packs it with `LICENSE` and `README.md` |
| `checksums` | Writes `SHA256SUMS` over the archives |
| `image` | Builds the `Dockerfile` natively for `linux/amd64` and `linux/arm64` and starts each image |
| `publish-image` | Tag only. Pushes `ghcr.io/<owner>/nightswatchdb` as `X.Y.Z-amd64` and `X.Y.Z-arm64` and joins them into `X.Y.Z` and `latest` |
| `release` | Tag only, and last. Creates the GitHub release with the archives and `SHA256SUMS` |

## Checking the result

- The release page lists three archives and `SHA256SUMS`. Download one, check
  it and run `--version` as the README says.
- `docker buildx imagetools inspect ghcr.io/<owner>/nightswatchdb:X.Y.Z` lists
  both platforms, and `docker run --rm` of it with `--version` prints `X.Y.Z`.
- After the first release only: a new package in the registry is private. Make
  it public in the package's settings, then try `docker pull` without a login.

## When a job fails

The release is created last, so a failed run leaves at most image tags.

- A fault of the moment (network, runner): use "Re-run failed jobs".
- A fault in the code or the workflow before anything was published: delete the
  tag (`git push --delete origin vX.Y.Z` and `git tag -d vX.Y.Z`), fix, and tag
  again. Once a release is published, do not move its tag; release the next
  patch version.
- `release` failed and left a release or a draft behind: remove it with
  `gh release delete vX.Y.Z`, then re-run the job.
- To remove image tags: open the package `nightswatchdb`, "Manage versions",
  and delete the versions tagged `X.Y.Z`, `X.Y.Z-amd64` and `X.Y.Z-arm64`. If
  `latest` went with them, point it at the release before:
  `docker buildx imagetools create -t ghcr.io/<owner>/nightswatchdb:latest ghcr.io/<owner>/nightswatchdb:<previous>`
  (after `docker login ghcr.io` with a token that may write packages).

`latest` is whatever was pushed last: a patch release of an older minor version
takes it over, and it then has to be pointed back the same way.

## Not done

No signing, no provenance attestation, no Homebrew formula, nothing on
crates.io, no Windows build and no musl build.
