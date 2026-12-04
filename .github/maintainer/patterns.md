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
- Month and year boundaries are a recurring bug source, because ANWB delivers a
  day's usage the day after. Test any query-window change on the 1st of a
  month and on 1 January.
- Statistics tests should run against a stateful fake recorder and import
  twice. Single-call mocks hid a sum shift and a rewrite loop (PR:45).
- A second, independent review found real defects after the first review's
  fixes (PR:45). For changes to stored statistics, review again after fixing.
- Never let an optional or unverified API request share a failure path with
  the queries the sensors depend on, including token-expiry handling.
