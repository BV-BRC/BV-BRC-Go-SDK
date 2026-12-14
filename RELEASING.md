# Releasing

**Pushing a `v*` tag to `BV-BRC/BV-BRC-Go-SDK` is the entire release
procedure.** `.github/workflows/release.yml` triggers on the tag push and
derives everything else from the tag name (`VERSION=${GITHUB_REF_NAME#v}`).
There is no manual artifact upload and no separate "publish" step.

## Where releases come from

Releases are cut from **`BV-BRC/BV-BRC-Go-SDK`** — this repository — as of
2026-08-18. Earlier releases (v2.0.2 through v2.0.13) were cut from the
`olsonanl/BV-BRC-Go-SDK` fork, which at the time was the only place the
`ANACONDA_API_TOKEN` secret existed; that is why this repository's tags jump
from v2.0.1 to v2.0.14.

The fork is now a development fork only, and its copy of this workflow is
**disabled** so that a stray tag there cannot republish. This matters because
both repositories publish to the same conda channel and the upload is
`--force`: two release runs for one version would silently overwrite each
other's packages.

**Never restart the version sequence and never reuse a version number.** The
sequence is a property of the product, not of the repository it was built in.

## Prerequisites (already in place; check if a run fails)

| requirement | where |
|---|---|
| `ANACONDA_API_TOKEN` with **both** `api:read` and `api:write`, held by an identity with upload rights to the `bv-brc` org | repo secret |
| Workflow permissions = **write** (`gh release create`/`upload` need it) | Settings → Actions → General |
| Actions enabled, `Release` workflow active | Settings → Actions |

A write-only anaconda token fails at the very last step, **~29 minutes in**
(measured), after everything else has succeeded: `conda-publish` builds all
four platform packages serially before it ever authenticates, so any
credential problem surfaces at the very end of the run.

**Anaconda tokens expire — the default lifetime is one year** — and an expired
one reports `Unauthorized: ('Authorization token is no longer valid', 401)`,
which is a different failure from a bad scope. Mint a replacement at
anaconda.org → profile menu → **Settings** → **Access** → *Create access
token*, ticking **"Allow read access to the API site"** and **"Allow write
access to the API site"**; sign in as an identity with upload rights to the
`bv-brc` org, since the upload runs `--user bv-brc`. Then update the repo
secret at Settings → Secrets and variables → Actions, or:

```bash
gh secret set ANACONDA_API_TOKEN --repo BV-BRC/BV-BRC-Go-SDK   # prompts, no shell history
```

`gh api repos/BV-BRC/BV-BRC-Go-SDK/actions/secrets` shows the name and an
`updated` timestamp (never the value), which is how to confirm a rotation took.
This happened for real on 2026-12-14, when anaconda.org revoked all API tokens
over a security concern and v2.0.19's `conda-publish` failed on the first try.

## 1. Verify the commit you are about to tag

CI builds but does **not** run tests, so a broken commit ships. Tag a commit on
`main` — never a feature branch, which may be rebased or deleted out from under
the tag.

```bash
git checkout main && git pull
go build -buildvcs=false ./...
go test ./...
```

Optionally rehearse one platform locally; a broken `build-*.sh` is much cheaper
to find before a tag exists than after:

```bash
VERSION=2.0.14 ./build-linux.sh
go version -m dist/bvbrc-cli-2.0.14-linux-amd64/bin/p3-ls | grep ldflags
#   -X github.com/BV-BRC/BV-BRC-Go-SDK/v2/version.Version=2.0.14
```

## 2. Tag and push

```bash
git tag v2.0.14 <commit>          # lightweight, matching the existing tags
git push origin v2.0.14
```

The tag name *is* the version: `v` + semver, or the glob does not match and
nothing runs. Do not create the GitHub Release by hand first — the workflow
creates it, and a **draft** release does not create the tag at all, so nothing
would trigger. Equally, wrapping a release around a tag that already exists
triggers nothing: the trigger is the tag push, not the release object.

The workflow file is read from the tagged commit, so tagging a commit older
than `release.yml` runs nothing.

## 3. Watch

```bash
gh run list --workflow release.yml --limit 3
gh api repos/BV-BRC/BV-BRC-Go-SDK/actions/runs/<id>/jobs \
  --jq '.jobs[] | "\(.name): \(.status) \(.conclusion // "-") steps=\(.steps|length)"'
```

Six jobs: `build-linux` ∥ `build-macos` ∥ `build-windows` → `release` →
`build-apptainer` (ubuntu-22 / ubuntu-24 / rocky-9) ∥ `conda-publish`.
A full run is **~35-50 minutes**, and the critical path is `conda-publish`,
not the Go builds — it builds four platform packages serially at ~7 min each
and only then uploads, so that job sitting `in_progress` 25 minutes in is
normal.

**A red ✗ on the run is not by itself evidence the release is broken.** Check
which jobs failed first. The two cases are completely different:

- **`release` succeeded** (so the GitHub Release, archives, `.deb`s and
  `.sif`s exist) and only `conda-publish` or `build-apptainer` failed. Fix the
  cause and rerun the failed jobs against the *same* tag — see below. This is
  what v2.0.17 (Apptainer) and v2.0.19 (conda token) looked like.
- **`release` skipped**, because one of the three build jobs failed or was
  cancelled. Then **nothing was published at all** and the tag is untouched.

On 2026-12-14 v2.0.19 hit the second case first: `build-macos` sat **15
minutes with zero steps executed** and was cancelled, so `release`,
`conda-publish` and all three Apptainer jobs skipped. Zero steps and no job
log (`BlobNotFound`) means the job never got a runner — transient GitHub
capacity for the `macos-latest` label, nothing to do with the tag or the tree.
Linux and Windows had started within 3 seconds and built the same commit
fine. A rerun picked up a runner immediately.

Rerun failed jobs — note `gh run rerun --failed` and `gh run view --json jobs`
are not supported by every `gh` build, so use the API form:

```bash
gh api -X POST repos/BV-BRC/BV-BRC-Go-SDK/actions/runs/<id>/rerun-failed-jobs
```

Successful jobs keep their results; only the failed ones re-execute, and the
run's attempt counter increments.

## 4. Verify the result

```bash
gh release view v2.0.14 --json isDraft,isPrerelease,assets \
  --jq '{isDraft, isPrerelease, assets: [.assets[].name]}'
```

Expect **16 assets**: 13 base (7 archives + 2 `.deb` + 2 `.pkg` +
`windows-amd64-setup.exe` + checksums) plus three `.sif` images. The count is
the cheap check that a whole job family silently dropped out — **13 means the
Apptainer SIFs are missing**.

### Promoting the release — two fields, not one

**Expect to do this by hand on every release.** The `release` job creates the
release as a prerelease when absent, and v2.0.17, v2.0.18 and v2.0.19 all came
out `isPrerelease: true`. (v2.0.13 came out as a full release and was the
anomaly; do not generalise from it.) A prerelease *does* serve
`releases/download/<tag>/`, so conda and the archives work either way — what
it costs is the `Latest` label.

Two separate things must be cleared, and clearing only the first looks like it
worked:

```bash
RID=$(gh api repos/BV-BRC/BV-BRC-Go-SDK/releases/tags/v2.0.14 --jq .id)
gh api -X PATCH repos/BV-BRC/BV-BRC-Go-SDK/releases/$RID -F prerelease=false
gh api -X PATCH repos/BV-BRC/BV-BRC-Go-SDK/releases/$RID -f make_latest=true
gh api repos/BV-BRC/BV-BRC-Go-SDK/releases/latest --jq .tag_name   # settles it
```

`make_latest` is tracked independently of `prerelease`: after clearing
`prerelease` alone on v2.0.19 the release object read
`isDraft=false isPrerelease=false` while `releases/latest` still returned
**v2.0.18**. Verify against `releases/latest`, not against the release object.

`gh release edit` **silently does nothing** on some workstations — it exits 0,
prints a bare `view`, and leaves the flag untouched. Use the API form above.

Confirm the version actually got stamped, which is the failure most likely to
go unnoticed:

```bash
tar xzf bvbrc-cli-2.0.14-linux-amd64.tar.gz
./bvbrc-cli-2.0.14-linux-amd64/bin/p3-ls --version   # must print 2.0.14, not "unknown"
#   p3-ls 2.0.14
#   bvbrc-cli-go/2.0.14 linux/amd64 go1.25.6
go version -m ./bvbrc-cli-2.0.14-linux-amd64/bin/p3-ls | grep ldflags   # same, without running it
```

An unstamped binary reports `p3-ls unknown` and a User-Agent of
`bvbrc-cli-go/unknown` — right product, no version. And the conda side:

```bash
curl -s https://api.anaconda.org/package/bv-brc/bvbrc-cli | jq .latest_version
```

## If a release goes wrong

**First ask whether anything was actually published** — the answer decides
between two opposite responses, and getting it wrong either burns a version
number for no reason or overwrites bytes users already have.

```bash
gh release view v2.0.14 --repo BV-BRC/BV-BRC-Go-SDK          # "release not found" = nothing published
curl -s https://api.anaconda.org/package/bv-brc/bvbrc-cli | jq -r '.latest_version, (.versions|index("2.0.14"))'
```

- **Nothing published** (the `release` job skipped or failed): the tag is
  untouched and safe to reuse. Fix the cause and rerun the failed jobs —
  `rerun-failed-jobs` above. No version number is burnt. This was v2.0.19's
  first attempt.
- **Already published**: deleting and re-pushing the tag does re-trigger the
  build, but the conda package for that version would be
  `--force`-overwritten, and anyone who fetched the old artifacts now has
  different bytes under the same version. **Burn the number** and release the
  next patch instead.

A rerun reads the workflow from the **tagged commit**, so a fix to
`release.yml` itself only takes effect for the *next* tag — v2.0.17's missing
SIFs could not be recovered by rerunning. Backfilling a past release means
building locally (`build-apptainer.sh`) and `gh release upload`.

## Note on `go install`

`go install github.com/BV-BRC/BV-BRC-Go-SDK/v2/cmd/p3-ls@v2.0.17` works, as
does `go get` of the library packages, **from v2.0.17 onward**. The module was
renamed from `github.com/BV-BRC/BV-BRC-Go-SDK` to `…/v2` to make that possible:
Go requires a module at major version 2 or above to carry the major version in
its path, and until the rename the proxy rejected every `v2.x` tag ("module
path must match major version").

Tags **v2.0.1 through v2.0.16 remain unusable** this way and cannot be fixed.
The rejection is based on the `go.mod` recorded in each tag, so it would take
re-tagging — which republishes conda packages over themselves, exactly what
"burn the number" above exists to avoid. Leave them.

A tag must therefore be cut from a commit whose `go.mod` already declares the
`/v2` path. The release archives and the conda package remain the primary
distribution channels; `go install` is for someone who wants one tool inside
their own Go toolchain.
