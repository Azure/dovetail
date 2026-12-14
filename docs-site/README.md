# Dovetail documentation site

Use Node.js 22 and npm, as in the [Pages workflow](../.github/workflows/docs.yml).
From `docs-site/`:

```bash
npm ci
npm start
```

Edit guides in `docs/`, the homepage in `src/pages/index.tsx`, and diagrams
in `static/img/`. To check TypeScript and build the static site locally:

```bash
npm run typecheck
npm run build
npm run serve
```

The workflow builds and deploys `build/` to GitHub Pages on changes under
`docs-site/` pushed to `main`, or when dispatched manually. Do not commit build output.
