# Website

This website is built using [Docusaurus](https://docusaurus.io/), a modern static website generator.

## Installation

Use Node.js 22.13 or newer (CI uses Node.js 22) and npm. The committed
`package-lock.json` defines the dependency tree used locally and in CI.

```bash
npm ci
```

## Local Development

```bash
npm start
```

This command starts a local development server and opens up a browser window. Most changes are reflected live without having to restart the server.

## Build

```bash
npm run build
```

This command generates static content into the `build` directory and can be served using any static contents hosting service.

## Dependency maintenance

Validate dependency updates with:

```bash
npm ci
npm audit --audit-level=low
npm run typecheck
npm run test:dependencies
npm run build
```

Scoped overrides keep Docusaurus 3.10.2's dependency tree on patched versions:

- `copy-webpack-plugin` and `css-minimizer-webpack-plugin` use
  `serialize-javascript` 7.1.7 or newer within major version 7.
- `sockjs` uses `uuid` 11.1.1 or newer within major version 11 (retaining the
  CommonJS `v4()` API) and `websocket-driver` 0.8.3 or newer.
- `css-what` (`^8.1.0`), `parse5` (`^8.1.1`),
  `parse5-htmlparser2-tree-adapter` (`^8.0.2`), and `tinypool` (`^2.2.0`) are
  pinned to patched releases compatible with Docusaurus 3.10.2.
- `domutils` is routed for `cheerio`, `cheerio-select`, `css-select`, and
  `htmlparser2` through the local compatibility bridge in `vendor/domutils`,
  which re-exports patched `domutils` 4.1.2+ alongside the `domhandler` node
  predicates expected by `domutils` 2/3 consumers.
- `html-minifier-terser` is routed through the local CommonJS compatibility
  bridge in `vendor/html-minifier-terser` to patched `html-minifier` 5.8.1+,
  which requires Node.js 22.13+ and maps legacy `sortClassName` /
  `removeScriptTypeAttributes` / `removeStyleLinkTypeAttributes` options.

The dependency tests exercise serialization through both webpack plugins,
SockJS message exchanges over XHR and WebSocket, HTML minification through both
`@docusaurus/bundler` and `html-webpack-plugin`, and `tinypool` worker metadata
used by Docusaurus SSG. Revisit these overrides when the upstream consumers
accept patched versions themselves. See
[Chronon #130](https://github.com/chronon-sim/chronon/issues/130).

## Deployment

The repository's `Deploy Docs` GitHub Actions workflow builds the site and
publishes it to Cloudflare Pages. Pull requests receive preview deployments.
