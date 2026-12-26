# Scripts

## `upload-asset.sh`

Uploads an image or video to Uploadcare, Cube's media CDN, and prints its URL
(also copied to the clipboard on macOS). Use it for media referenced from
`.mdx` / `.md` files in the Mintlify docs. It needs `curl` and `openssl`.

### Setup

Uploads are signed with the Uploadcare project's secret key. Ask the docs team
for it, and export it before running the script:

```bash
export UPLOADCARE_SECRET_KEY=<secret key>
```

Never commit the key or paste it into a PR.

### Usage

Run from the `docs-mintlify/` directory:

```bash
./scripts/upload-asset.sh <local-file> [<name>]
```

`<name>` is the kebab-case filename at the end of the URL. It defaults to the
local file's name and keeps the file's extension, which is added when `<name>`
has none. The CDN serves the file by its UUID, so the name is there for people
reading the page.

```bash
./scripts/upload-asset.sh ./snowflake.svg
./scripts/upload-asset.sh ~/Desktop/Screenshot.png query-history-dark.png
```

Output:

```
✓ uploaded
  https://lgo0ecceic.ucarecd.net/<uuid>/-/format/auto/-/quality/smart/query-history-dark.png
  (copied to clipboard)
```

Paste the URL into the relevant `.mdx` file and commit. PNG, JPEG and WebP URLs
carry `-/format/auto/-/quality/smart/`, so the CDN serves each browser AVIF or
WebP at a compressed quality. SVG, GIF and video URLs are plain and served as
uploaded, so compress GIFs and video first. The script checks that the URL
serves before printing it.

Name UI screenshot pairs `<slug>-light.png` and `<slug>-dark.png` (e.g.
`query-history-light.png`), and logo variants `<slug>-light.svg` and
`<slug>-dark.svg`.

### Changing a file

Every upload gets a new URL, and a URL never changes what it serves. To change
an asset, upload the new file and update the `.mdx` reference in the same PR.

## `check_media_hosts.py`

Fails when a page references an image or video that isn't on
`https://lgo0ecceic.ucarecd.net/` (Uploadcare) or `https://static.cube.dev/`
(media uploaded before Uploadcare): a file committed to the repo (`/images/...`), or a
link to any other host. It checks `<img>`, `<video>`, `<source>` and `<audio>`
tags (`src` and `poster`), the `img` prop of components such as `<Card>`, and
Markdown images (inline and reference-style), and lets `<iframe>` embeds through only
for YouTube (on `youtube-nocookie.com`), Loom and CodeSandbox. These attributes must be string literals: an expression such as
`src={url}` can't be checked, so it fails too. The `Docs` workflow runs it on every PR that touches
`docs-mintlify/`.

```bash
python3 scripts/check_media_hosts.py
```
