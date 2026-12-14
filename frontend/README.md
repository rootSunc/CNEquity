# frontend

Source for the `cne serve` dashboard bundle. Build it with:

```bash
cd frontend && npm ci && npm run build
```

Outputs are `src/cnequity/serve/static/bundle.js` and `src/cnequity/serve/static/styles.css`, and both are **committed**. That is the trade this directory exists to make:

| Who | What they need |
| --- | --- |
| `pip install cnequity` users | No node. The bundle ships in the wheel. |
| Dashboard contributors | npm, only to re-run `npm run build` before committing. |
| `npm test` | Runs the operations-page regression tests on Linux, macOS and Windows without requiring a browser. |
| CI | Runs `npm run check`, which rebuilds and fails if the committed assets do not match the source, so generated JavaScript and CSS cannot drift. |

**ECharts** is imported through `echarts/core` with explicit chart and component registrations rather than the prebuilt `echarts.min.js`: tree-shaking takes it from 1.1MB to ~595KB (205KB gzipped), and the unused half is every chart type this dashboard does not draw.

> [!IMPORTANT]
> No CDN, ever. A lake often runs on an offline box or behind a proxy where an external asset is a page that does not load.
