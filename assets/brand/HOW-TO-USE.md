# hamilton_db brand kit

Same look as the landing page (https://hamilton.funlabs.systems): Swiss grid, F1 livery.

Colours: background `#f3f2f2` · ink `#201e1d` · accent `#ec3013` · greys `#444141` `#605d5d` `#bab6b6`
Font: Archivo Black, width 125%, italic, letter-spacing -0.055em for the wordmark. Text in the SVGs is already converted to shapes, so no font install is needed.

## GitHub README
The light and dark logos have transparent backgrounds; `<picture>` picks one for GitHub's theme:

```html
<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/hamiltondb-logo-dark.svg">
    <img src="assets/brand/hamiltondb-logo-light.svg" alt="hamilton_db" width="560">
  </picture>
</p>
```

Or use the full-width banner: `![hamilton_db](assets/brand/hamiltondb-banner.svg)`

## GitHub social preview
Repo → Settings → General → Social preview → upload `png/social-preview.png` (1280×640).

## Avatars
Upload `png/hamilton-icon-512.png`.

## Website favicon
`favicon.ico` and `png/apple-touch-icon.png` are already copied into `site/public/`.

## Files
| File | Use |
|---|---|
| `hamiltondb-logo-light.svg` / `-dark.svg` | Wordmark with speed lines, for light / dark backgrounds |
| `hamiltondb-banner.svg` | README header banner on the page background |
| `social-preview.svg` | GitHub/X link preview source |
| `hamilton-mark.svg` | The red skewed block, transparent |
| `hamilton-icon.svg` | Avatar / app icon: block with speed lines on ink |
| `hamilton-icon-small.svg` | Block only, for 16–48px |
| `favicon.ico` | 16, 32 and 48px |
| `png/` | PNG exports of all of the above |

## Rules of thumb
- Zero corner radius, no shadows or glows, no gradients.
- `_DB` and the mark are always accent red; everything else is ink, or `#f3f2f2` on dark.
- Speed lines run off the right edge; they never sit to the left of the wordmark.
- Below ~48px, use `hamilton-icon-small.svg`; the speed lines blur at tiny sizes.

Archivo is licensed under the SIL Open Font License (see `FONT-LICENSE-OFL.txt`).
