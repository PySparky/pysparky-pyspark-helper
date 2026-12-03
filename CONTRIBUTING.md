
## Contribution Guidelines

When writing docstrings for functions, please adhere to the following standard:

- Use `Example:` (singular) for the examples section. This will be rendered as an admonition in the documentation.
- Do NOT use `Examples:` (plural).

The generated Python API reference reads docstrings directly from `pysparky/`
using the Google style. Build and validate documentation changes with
`mise install`, `mise run docs:install`, and `mise run docs:check`. Keep
hand-written guides in `src/content/docs/`; GitHub Actions publishes the site
from `main` after the same build and validation pass.
