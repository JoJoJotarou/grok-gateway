# DESIGN.md — Universal UI & Interaction Specification (Mobbin Style)

## 1. Core Philosophy
- **Light Mode Only**: Enforce light theme globally (`color-scheme: light`). Ignore system dark mode media queries.
- **Frameless Editorial Utility**: Inspired by [Mobbin](https://mobbin.com/). Establish visual hierarchy through **grayscale surface luminance steps and generous whitespace**—never `1px` structural borders, heavy drop shadows, gradients, glassmorphism walls, or saturated SaaS brand buttons.
- **Monochrome-First Accent**: Near-black (`#18181B`) is the sole primary interactive accent. Color is reserved strictly for micro-dosed semantic status indicators.

## 2. Grayscale Surface & Text Tokens
| Layer / Role | Hex | Tailwind Equivalent | Usage |
| :--- | :--- | :--- | :--- |
| **L0 Canvas** | `#FFFFFF` | `bg-white` | Page background, modal surface, active segmented tab, focused input |
| **L1 Surface** | `#F7F7F8` | `bg-[#F7F7F8]` | Content cards, metric blocks, code containers, empty/skeleton states |
| **L2 Control** | `#EFEFF1` | `bg-[#EFEFF1]` | Secondary buttons, pills/tags, segmented control track, resting inputs |
| **L3 Hover / Track** | `#E4E4E7` | `bg-zinc-200/80` | Control hover state, progress bar track, active subtle highlight |
| **Text Primary** | `#18181B` | `text-zinc-900` | Headings, hero metrics, primary body copy, primary button fill |
| **Text Secondary** | `#71717A` | `text-zinc-500` | Section labels, table headers, supporting descriptions, secondary icons |
| **Text Muted** | `#A1A1AA` | `text-zinc-400` | Timestamps, placeholders, units, disabled labels |

### Border Ban & Strict Exceptions
- **Static Elements**: Cards, buttons, pills, badges, and resting inputs MUST have **zero borders and zero box-shadows**.
- **Floating Overlays Only**: Modals, dropdowns, and popovers may use a `1px` hairline ring (`1px solid rgba(0,0,0,0.06)` / `ring-1 ring-black/[0.06]`) paired with soft ambient elevation (`0 12px 36px rgba(0,0,0,0.08)`).
- **Data Tables**: No outer border or vertical gridlines; separate rows strictly with ultra-faint horizontal dividers (`1px solid #F4F4F5` / `divide-y divide-zinc-100`).

### Micro-Dosed Semantic Status
Apply semantic colors ONLY to `6px` status dots, thin progress fills (`4px–6px`), or compact status text—never as full card or button fills:
- **Neutral / Healthy**: `#18181B` (primary progress fill) or `#10B981` (`emerald-500` live/success indicator)
- **Warning**: `#F59E0B` (`amber-500`)
- **Critical / Error**: `#EF4444` (`red-500`)

## 3. Rounded Geometry Ladder
Avoid sharp or boxy corners (`2px–6px`). Maintain a consistent, restrained soft-radius hierarchy across every component:
- **Dialogs & Modals**: `24px` (`rounded-3xl`), padding `28px` (`p-7`)
- **Section & Metric Cards**: `16px` (`rounded-2xl`), padding `24px` (`p-6`)
- **Inputs, Code Blocks & Popovers**: `12px` (`rounded-xl`)
- **Buttons, Pills, Badges, Segmented Tabs & Progress Bars**: `9999px` (`rounded-full`)

## 4. Typography & Numeric Discipline
- **Sans Stack**: `'Inter', -apple-system, BlinkMacSystemFont, 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', sans-serif`
- **Mono Stack**: `'JetBrains Mono', ui-monospace, 'SFMono-Regular', Menlo, Consolas, monospace`
- **Rendering Rules**:
  - Enable `-webkit-font-smoothing: antialiased` globally.
  - Enforce `font-variant-numeric: tabular-nums` (`tabular-nums`) on all numbers, metrics, percentages, tables, timers, and timestamps to prevent horizontal layout shift.
- **Type Scale**:
  - **Display / KPI Metric**: `28px` (`1.75rem`), `line-height: 1`, `font-weight: 600`, `letter-spacing: -0.03em`
  - **Page / Dialog Title**: `18px` (`1.125rem`), `font-weight: 600`, `letter-spacing: -0.015em`
  - **Section Heading**: `15px` (`0.9375rem`), `font-weight: 600`, `letter-spacing: -0.01em`
  - **Body / Control / Table Cell**: `13px` (`0.8125rem`), `font-weight: 400–500`
  - **Caption / Label / Badge**: `12px` (`0.75rem`), `font-weight: 500`
  - **Code / Identifiers**: `12px` Mono (`0.75rem`)

## 5. Restrained Motion
Motion must feel physical, fast, and damped—**zero spring bounce, zero overshoot, zero decorative looping animations**. Always respect `@media (prefers-reduced-motion: reduce)`.
- **Micro-Interactions (`140ms cubic-bezier(0.2, 0, 0, 1)`)**:
  - Interactive buttons and clickable pills apply subtle press compression (`transform: scale(0.98)` / `active:scale-[0.98]`) alongside luminance transitions.
- **In-Place Feedback**:
  - Copy, save, or toggle actions morph label/icon state directly inside the trigger (`1200ms` reset) rather than spawning intrusive corner toast stacks.
- **Segmented Switching (`120ms ease-out`)**:
  - Track uses L2 (`#EFEFF1 p-1 rounded-full`); active item uses L0 (`#FFFFFF rounded-full`) with micro-shadow (`0 1px 2px rgba(0,0,0,0.05)`). Target content crossfades opacity without horizontal sliding.
- **Overlays (`180ms cubic-bezier(0.16, 1, 0.3, 1)`)**:
  - Modal backdrop (`rgba(0,0,0,0.2)` + `backdrop-filter: blur(2px)`) fades in `150ms`.
  - Dialogs and popovers enter from `opacity: 0; transform: translateY(4px) scale(0.98)` to `opacity: 1; transform: translateY(0) scale(1)` (exit in `100ms`).
- **Loading States**:
  - Prefer calm tonal surface blocks (`#F7F7F8 rounded-2xl`) over high-contrast spinning loaders.

## 6. Universal Component Archetypes
- **Layout Container**: Centered max-width `1040px–1120px`, horizontal padding `24px` (`px-6`), generous vertical rhythm (`32px` / `space-y-8` between major sections).
- **Primary Button**: `rounded-full bg-[#18181B] text-white hover:bg-zinc-800 px-4 py-2 text-[13px] font-medium`.
- **Secondary Button**: `rounded-full bg-[#EFEFF1] text-[#18181B] hover:bg-zinc-200/80 disabled:opacity-45 disabled:pointer-events-none px-3.5 py-2 text-[13px] font-medium`.
- **Interactive Pill / Tag**: `rounded-full bg-[#EFEFF1] hover:bg-zinc-200/80 px-3.5 py-1.5 text-[12px] font-medium text-[#18181B]` (optional muted suffix in `#71717A`).
- **Frameless Input**: `rounded-xl bg-[#EFEFF1] px-3.5 py-2.5 text-[13px] text-[#18181B] placeholder:text-[#A1A1AA] outline-none transition focus:bg-white focus:ring-2 focus:ring-zinc-900/10`.
- **Content / Metric Card**: `rounded-2xl bg-[#F7F7F8] p-6`; group internal sub-metrics with whitespace (`grid gap-4 mt-6`) instead of internal divider lines.
- **Data Table**: Full-width frameless layout; muted `12px` header row (`text-[#71717A] pb-2.5`); compact `13px` data rows (`py-2.5 hover:bg-[#F7F7F8] transition-colors duration-100`).