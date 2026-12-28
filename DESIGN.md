# AegisProxy Live Telemetry Console - Design Direction

## Identity & Mood
Editorial telemetry instrument console aligned with Nicholas Benaya's portfolio and Lab M-IOT cobalt (`#1D4ED8`). Built for engineers and recruiters inspecting live proxy behavior (rate limits, circuit breaker trips, fallback routing, and SSE streaming) without terminal boilerplate.

## Dials
- `ENERGY: 2` (composed instrument density, clear cobalt primary action)
- `RHYTHM: 2` (three distinct section structures: probe workbench, 2-column operational split, full-width responsive log table)
- `MOTION: 1` (hover, active, and focus-visible transitions only; zero endless pulses or floating loops)

## Color Palette (WCAG AA Verified)
Theme follows the operating system by default (`color-scheme: light dark`) with a persistent 2-state toggle stored in `localStorage`.

### Light Mode
- `--bg: #F6F7F9` (page ground)
- `--surface: #FFFFFF` (workbench, panels, table container)
- `--surface-subtle: #ECEFF4` (table header, probe output, code surfaces)
- `--border: #D0D7E2` (structural hairline dividers)
- `--border-strong: #64748B` (interactive borders, `4.76:1` on surface)
- `--ink: #0F172A` (`16.65:1` on bg)
- `--ink-muted: #475569` (`7.58:1` on surface, `7.07:1` on bg)
- `--accent: #1D4ED8` / `--accent-ink: #FFFFFF` (`6.70:1`)
- `--accent-link: #1D4ED8`
- `--ok: #15803D` (`5.02:1` on surface)
- `--warn: #B45309` (`5.02:1` on surface)
- `--err: #B91C1C` (`6.47:1` on surface)

### Dark Mode
- `--bg: #0D1117`
- `--surface: #161B22`
- `--surface-subtle: #1F2630`
- `--border: #303846`
- `--border-strong: #8B949E` (`5.62:1` on surface)
- `--ink: #F0F3F6` (`16.99:1` on bg)
- `--ink-muted: #9BA5B4` (`6.95:1` on surface)
- `--accent: #1D4ED8` / `--accent-ink: #FFFFFF` (`6.70:1`)
- `--accent-link: #60A5FA` (`6.80:1` on surface)
- `--ok: #4ADE80` (`9.93:1` on surface)
- `--warn: #FBBF24` (`10.36:1` on surface)
- `--err: #F87171` (`6.25:1` on surface)

## Typography
- Sans (`system-ui, -apple-system, "Segoe UI", sans-serif`): headings, controls, labels, prose. Zero decorative wide-tracked uppercase headings.
- Monospace (`ui-monospace, "Cascadia Mono", Consolas, monospace` with `font-variant-numeric: tabular-nums`): strictly for numeric metrics, URIs, API keys, timestamps, and HTTP status codes.

## Layout & Purpose
1. **Header bar**: product text mark (`AegisProxy`), live polling state (solid non-pulsing dot + text label), `Pause`/`Resume`, `Refresh`, and Light/Dark theme toggle.
2. **Live Probe Workbench**: exists so anyone can test round-robin balancing, zero-copy SSE streaming, dual Token Bucket `429` limits, and circuit breaker fallback in one click.
3. **Upstream Pool & Real Telemetry Split**: 2 columns on desktop collapsing to 1 column on narrow screens; puts upstream health/circuit state beside live counters (`Total`, `2xx`, `429`, `5xx`, `Fallback`, `p50`/`p95` ms) and active API key buckets.
4. **Recent Proxied Requests Table**: semantic `<table>` inside a keyboard-scrollable container query region that stacks into labeled blocks below `640px`. Includes explicit Empty, Loading, and Error states.
