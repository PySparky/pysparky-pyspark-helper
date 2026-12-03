# Repository instructions — legacy PySparky helper

Read [README.md](README.md) and [CONTRIBUTING.md](CONTRIBUTING.md) before
changing the legacy helper. This repository contains the original `pysparky`
implementation and its historical API surface.

## Repository purpose and boundaries

Treat this repository as the preserved legacy implementation while independent
PySparky packages are developed in their own repositories. Do not copy legacy
implementation, tests, notebooks, or examples into new MIT repositories; use
the owner-authored migration specifications for clean-room replacements.

## Project tracking and recovery

Use the single private organization-level GitHub Project for strategic work
across all PySparky repositories. Keep issues in their owning repositories and
add active strategic work when you have maintainer access. Contributors without
Project access should use issues in the owning repository; board access is not
required to contribute. Do not create another organization, repository, team,
or local Kanban board. Follow the [organization project-tracking policy](https://github.com/PySparky/.github/blob/main/CONTRIBUTING.md#project-tracking-and-recovery).
For substantial work, use a private workspace `TASK.md` checklist; do not
create remote issues for temporary steps.

## Legacy behavior and license boundaries

- Preserve the existing CC0-1.0 grant, history, and applicable notices. Do not
  change the license or package metadata to imply that prior grants were
  removed.
- Do not remove public behavior from a release path until extracted
  replacements are available and migration guidance is complete; no
  compatibility monkey-patch shim belongs in the new core release.
- Prefer explicit functions and native Spark APIs in any separately approved
  changes. Do not add new class mutation, hidden actions, or implicit sessions.
- Keep work scoped to its issue and preserve active branches and pull requests.

## Documentation site

- The maintained site source is `src/content/docs/`; do not edit generated API output under `dist/`.
- The site uses pinned Astro, Starlight, and starlight-pydocs dependencies plus Griffe 2.4.1 for source extraction.
- Preserve the published project Pages base path `/pysparky-pyspark-helper` and existing documentation routes when changing content.
- Build and validate with `mise install`, `mise run docs:install`, and `mise run docs:check`.
- Preserve the root CC0 grant and existing license metadata; refer to the licensing page when documenting the unresolved difference.
- Changes to the docs deployment must not run package publishing or change package dependencies.
