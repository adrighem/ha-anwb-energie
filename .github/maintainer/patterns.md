# Maintenance Patterns

- The ANWB API is undocumented and partly inferred. Record observations and
  label hypotheses clearly.
- Timezone, DST, and local calendar boundaries are recurring correctness risks.
- Cache fallbacks must balance availability against stale-period data.
- Incomplete usage or tariff coverage should produce an unavailable estimate,
  not a plausible but incorrect value.
- Entity migrations must preserve user-managed compatibility aliases.
- Conventional commits feed Release Please and should describe user-visible
  fixes or features accurately.
- Mobile bundle property names can confirm that an API field reaches the
  official client, but runtime observations are stronger evidence of semantics.
- Release-please PRs that only update `.release-please-manifest.json`,
  `CHANGELOG.md`, and the integration manifest version are usually low diff-risk,
  but still require local test verification before release.
- PR workflow status can be incomplete (e.g. CodeQL green while HACS/hassfest
  are `action_required`). Check recent `main` scheduled/push runs as supporting
  evidence, not as a substitute for PR checks.
- Tests mock Home Assistant by mutating `sys.modules`. Test modules that import
  integration code need deterministic mock setup and module reloads to avoid
  collection-order pollution.
- Run tests with `.venv/bin/python` for this repo. System Python may collect
  tests without project dependencies such as `aiohttp`.

