---
title: Documentation maintenance
description: Build, validate, and publish this repository's documentation site.
---

# Documentation maintenance

The site uses Astro, Starlight, and `starlight-pydocs`. The generated API pages
are extracted from the checked-out `pysparky` source with Griffe 2.4.1 and link
to the commit used by the build. No Spark session is started to build the API
reference.

## Local workflow

From the repository root, install the pinned tools and dependencies, then
build and validate the static output:

```sh
mise install
mise run docs:install
mise run docs:check
```

`mise run docs:serve` starts the local development server. GitHub Actions runs
the same build and output validation on pull requests and pushes to `main`. A
workflow dispatch from `main` publishes a validated Pages artifact after the
repository's Pages source is set to GitHub Actions.

## Routes

The original MkDocs page paths are retained under the repository's GitHub
Pages base URL. The generated package reference is an additional route at
`/api/pysparky/`; its symbol catalog, Sphinx inventory, `llms.txt`, and Markdown
representations are produced during the build.

The original Markdown and MkDocs configuration are retained in Git history.
The maintained documentation source is under `src/content/docs/`.
