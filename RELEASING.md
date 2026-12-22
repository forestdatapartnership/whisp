# Releasing

`pyproject.toml` is the only place the version lives. Releases are tagged on
`main`, and each one gets a `release/v<version>` branch (see below).

**Publishing to PyPI is irreversible.** A version can never be re-uploaded, even
after deleting it. If something is wrong, go forward to the next version.

## Release

`.github/workflows/release.yml` — **Run workflow** on the Actions tab, from
`main`. It builds, publishes to PyPI, pushes the tag, creates the GitHub
release, and bumps the version on `main`.

| Input | Default | Meaning |
| --- | --- | --- |
| `next-version` | `prerelease` | Version set on `main` after the release. A poetry bump rule, or an explicit version like `3.1.0b1`. |
| `whats-new` | empty | Text placed above the generated changelog. |

Release notes are generated from merged PR titles, so write PR titles as
changelog entries.

They are grouped by PR label (`.github/release.yml`): `datasets`, `enhancement`
(Features), `bug` (Fixes), `documentation` (Docs), `repo`. Label each PR before
merging; unlabelled ones fall under "Other changes".

When a PR changes output values or needs users to act, fill in "Changes to results:"
and "Breaking changes:" in its description (the PR template has both), one `- ` line
each, in plain words. Check them before merging, also on PRs from forks. The workflow
copies them above "What's Changed" in the release notes, and adds the same text, with
the version, date and PR numbers, to `CHANGELOG.md` in the version bump commit. Anything
typed into `whats-new` goes above them, in both places.

The bump leaves `main` one version ahead of the newest tag.

## Release branch

The last step of the workflow cuts `release/v<version>` from the tag and, on that branch
only, pins the notebooks to the released version (the install line and the "Open in Colab"
badge). The tag stays the exact released code; the branch is the tag plus that one commit.
The step is allowed to fail without failing the release, so check that the branch is there.
By hand:

```bash
V=3.0.0a26   # the released version
# -b keeps the notebooks' line endings as they are when this is run on Windows
git checkout -b "release/v$V" "v$V"
sed -b -i -E "s/pip install( --pre)?( --upgrade)? openforis-whisp/pip install openforis-whisp==$V/" notebooks/*.ipynb
sed -b -i "s#/blob/main/notebooks/#/blob/release/v$V/notebooks/#g" notebooks/*.ipynb
git commit -am "Pin the notebooks to v$V"
git push origin "release/v$V"
```

These branches are kept for now, with no set limit (to reassess later); if older ones are
deleted, the tags stay. A
release branch holds the code of a release (the risk logic and the decision tree recipes),
not its data: datasets in Earth Engine keep changing, so an old release run today can
give different statistics. The notebooks on `main` install the newest release, so they
can be ahead of it.

## Release by hand

If the workflow is unavailable:

```bash
poetry version -s                  # what is about to ship
poetry build
poetry publish                     # needs: poetry config pypi-token.pypi <token>

git tag -a "v$(poetry version -s)" -m "Release v$(poetry version -s)"
git push origin "v$(poetry version -s)"
gh release create "v$(poetry version -s)" --generate-notes

poetry version prerelease
git commit -am "Bump version to $(poetry version -s)"
git push origin main
```

## Build

`.github/workflows/build.yml` runs on every push to `main`: builds the wheel and
sdist, checks them, uploads them to the run. It never publishes, and it does not
run tests — they need Earth Engine credentials.
