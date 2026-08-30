# Design — Paimon Gateway Web

A locked design system for the authenticated operations console. Pages share one
technical voice; SQL remains the primary workspace and every other route supports
query operations.

## Genre

Modern-minimal, technical and utilitarian.

## Macrostructure family

- Login: split access portal with product context and a compact credential panel.
- App pages: Workbench. Functional headings, dense data surfaces and restrained chrome.
- SQL page: query context → graphite editor → result surface.

## Theme

Cobalt on cool near-white paper. Electric blue is a signal used for the active
route, primary action, focus and current status; it never becomes a decorative flood.
All source values live in `tokens.css`.

## Typography

- Display: Space Grotesk/Avenir Next/system fallback, weight 600, roman.
- Body: Inter/PingFang SC/system fallback, weight 400–600.
- Mono: JetBrains Mono/SFMono/Cascadia fallback for SQL, IDs and machine state.
- Display tracking: `-0.025em`.

## Spacing

Four-point named scale from `--space-3xs` to `--space-3xl`. Components use tokens,
not raw spacing values.

## Motion

- No page reveals, parallax or decorative motion.
- Hover/press transitions use opacity, colour and at most a 1 px transform.
- Reduced motion removes transforms and caps state transitions at 120 ms.

## Microinteractions stance

- Silent success through inline status; no celebratory toasts.
- Visible keyboard focus, minimum 44 px touch targets and no colour-only errors.
- Loading labels remain explicit: `正在…` rather than an unlabeled spinner.

## CTA voice

- Primary: cobalt fill, 6 px radius, concrete verb (`Preview`, `保存策略`).
- Secondary: white surface with ink border; destructive actions use error tokens.

## Per-page allowances

- App pages use no illustration or decorative enrichment; function carries the page.
- SQL alone may use the graphite editor surface.
- Data tables retain horizontal scrolling when card conversion would hide operational detail.

## What pages MUST share

- Wordmark, Cobalt accent, type stacks, 4 pt scale and button/input geometry.
- Page-heading rhythm, status vocabulary, error/empty/loading treatment.
- Side-rail navigation and mobile disclosure behavior.

## What pages MAY differ on

- Content density, table columns and split-panel proportions.
- A page may use a single graphite band only when it contains code or machine output.

## Exports

### tokens.css

`tokens.css` in this directory is the source of truth.

### Tailwind v4 `@theme`

```css
@theme {
  --color-paper: oklch(98.5% 0.004 250);
  --color-ink: oklch(22% 0.022 258);
  --color-accent: oklch(50% 0.2 256);
  --font-display: "Space Grotesk", "Avenir Next", ui-sans-serif, sans-serif;
  --font-body: Inter, "PingFang SC", ui-sans-serif, sans-serif;
  --font-outlier: "JetBrains Mono", "SFMono-Regular", ui-monospace, monospace;
  --spacing-md: 1.5rem;
  --radius-card: 0.625rem;
  --radius-input: 0.375rem;
  --ease-out: cubic-bezier(0.16, 1, 0.3, 1);
}
```

### DTCG `tokens.json`

```json
{
  "$schema": "https://design-tokens.github.io/community-group/format/",
  "color": {
    "paper": { "$value": "oklch(98.5% 0.004 250)", "$type": "color" },
    "ink": { "$value": "oklch(22% 0.022 258)", "$type": "color" },
    "accent": { "$value": "oklch(50% 0.2 256)", "$type": "color" }
  },
  "font": {
    "display": { "$value": "Space Grotesk, Avenir Next, sans-serif", "$type": "fontFamily" },
    "body": { "$value": "Inter, PingFang SC, sans-serif", "$type": "fontFamily" },
    "outlier": { "$value": "JetBrains Mono, SFMono-Regular, monospace", "$type": "fontFamily" }
  },
  "space": {
    "md": { "$value": "1.5rem", "$type": "dimension" }
  }
}
```

### shadcn/ui CSS variables

```css
:root {
  --background: 98.5% 0.004 250;
  --foreground: 22% 0.022 258;
  --card: 100% 0 0;
  --card-foreground: 22% 0.022 258;
  --primary: 50% 0.2 256;
  --primary-foreground: 98.5% 0.004 250;
  --secondary: 93.5% 0.011 250;
  --secondary-foreground: 32% 0.02 258;
  --muted: 89% 0.012 250;
  --muted-foreground: 50% 0.018 257;
  --destructive: 47% 0.18 25;
  --destructive-foreground: 98.5% 0.004 250;
  --border: 89% 0.012 250;
  --input: 77% 0.02 250;
  --ring: 43% 0.19 256;
  --radius: 0.625rem;
}
```
