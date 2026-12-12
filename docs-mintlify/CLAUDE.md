# Cube Documentation (Mintlify)

The Cube documentation site, built with [Mintlify](https://mintlify.com).
All documentation work should happen here.

## Local development

```bash
cd docs-mintlify
yarn dev    # Start the Mintlify dev server
```

## Naming conventions

Product naming conventions (product names, taxonomy, deployment types, plan
tiers, API names) are defined below — follow them in all docs content.

### Product Naming Conventions

- **Cube Core** — our open-source product
- **Cube** — our commercial product (default name in most contexts)
- **Cube cloud platform** — use only when you need to explicitly differentiate the commercial product from Cube Core
- **Cube Cloud** — legacy naming, do not use in new content

### Deployment Type Naming

- **Development** — development deployment type (legacy: "Development instance")
- **Production** — production deployment type (legacy: "Production cluster")
- **Multi-cluster** — multi-cluster production deployment type (legacy: "Production multi-cluster")

### Plan Tier Naming

Cube's commercial plan tiers, in order: **Free**, **Starter**, **Premium**,
**Enterprise**. **Enterprise is the top tier — nothing is above it.**

When describing plan availability:

- ✅ "Available on the [Enterprise plan]" (single tier, top of stack)
- ✅ "Available on [Premium and above plans]" (Premium + Enterprise)
- ✅ "Available on [Starter and above plans]" (Starter + Premium + Enterprise)
- ❌ Do **not** write "Enterprise and above plans" — there is nothing above
  Enterprise. Use "Enterprise plan" (singular) instead.
- For Enterprise-only features that require an additional purchase, use
  "Available as an add-on on the [Enterprise plan]".
- For features that depend on another add-on, name the dependency:
  "Available on the [Enterprise plan] with the [Single-tenant infrastructure]
  add-on."

#### Plan availability callouts

Use Mintlify's `<Note>` (gray) component — **not** `<Info>` (blue) — for
plan-availability messages. `<Info>` is the catch-all blue callout used
heavily throughout the docs for general "by the way" notes; using a different
color for plan gating makes it visually distinct and scannable.

```mdx
<Note>

Available on the [Enterprise plan](https://cube.dev/pricing).

</Note>
```

Place the callout immediately after the section heading it applies to.

### Infrastructure Naming

Infrastructure options are a separate, orthogonal concept from deployment types.
A deployment of any type runs on top of one of these infrastructure options:

- **Multi-tenant infrastructure** — deployments share compute and network with
  other customers. Legacy: "Shared infrastructure".
- **Single-tenant infrastructure** — deployments run in a dedicated VPC inside
  a Cube Cloud account; not shared with any other customer. Legacy: "Dedicated
  infrastructure".
- **Single-tenant infrastructure with CSPS** — same as single-tenant, but
  data at-rest is stored in a customer-supplied object store. Legacy:
  "Dedicated infrastructure with CSPS".
- **BYOC (Bring Your Own Cloud)** — Cube Cloud data plane is fully hosted in
  the customer's cloud account.

Guidance:

- Always use **single-tenant** / **multi-tenant** in customer-facing prose,
  headings, navigation labels, and card titles. These terms are an industry
  standard and remove the naming collision with the **Shared** and **Dedicated**
  deployment types.
- Do **not** rename URL anchors (`#shared-infrastructure`,
  `#dedicated-infrastructure`, `#dedicated-infrastructure-with-csps`) or
  internal link reference IDs (e.g., `[ref-dedicated-infra]`); keep these
  stable so external inbound links keep working. Use Mintlify's explicit
  anchor syntax (`## Single-tenant infrastructure {#dedicated-infrastructure}`)
  to preserve them.
- Do **not** rename product/region identifier slugs that contain `shared`,
  `dedicated`, or `byoc` (e.g., `aws-us-east-1-shared`, `aws-us-east-1-t-12345-prod`).
  These are literal strings used by the product.
- Avoid bare adjectives like "dedicated infrastructure" when you mean a
  Dedicated **deployment type** running on its own compute. Prefer phrases
  like "compute dedicated to your deployment" to avoid implying single-tenant
  infrastructure.

### Product Taxonomy

Make sure to use correct terms. On billing, pricing, and support pages, use **on-demand customers** for the on-demand payment plan (legacy billing copy: "self-serve customers") and **contract customers** for the commit payment plan (legacy: "order form customers"). Elsewhere, **self-serve** (e.g. self-serve analytics) describes end-user exploration, not the billing segment.

- **Account**
  - **Deployment**
    - **Agent** (one per deployment by default; multi-agent is also supported)
      - Rules
      - Certified queries
      - **Evals**
        - Questions (the benchmark set)
        - Eval run (one execution of the agent against the question set)
    - **Analytics Chat**
    - **Workbook**
      - Tab
      - Dashboard builder
        - **Widget**
          - Charts
          - Text
          - Controls 
            - Filter
            - Time granularity switcher
            - Field switcher
            - Parent
              - Preset
            - Dynamic controls
          - Analysis
          - Layout
            - Spacer
            - Divider
            - Stack
            - Grid
            - Tabs container
    - **Dashboard**
      - Cross-filtering
      - Drill-through
      - Presentation mode
      - Live refresh
      - Schedule (the generic term, when the kind doesn't matter)
        - Refresh (re-runs the queries and notifies nobody)
        - Dashboard delivery (sends the dashboard by email or Slack)
          - Alert (a dashboard delivery with a condition)
      - Review (revisions, reviewers, approvals)
    - **Semantic Model**
      - Semantic Model IDE (short: "IDE")
      - Semantic Model Agent
    - **Explore**
      - Explorations
    - **API**
      - Embed APIs
      - Core Data APIs
        - SQL API
        - DAX API
        - REST (JSON) API (transitional name; previously "REST API", will eventually become "JSON API")
        - GraphQL API
      - Management APIs
        - Orchestration API
  - **Embedding**
    - Iframe embedding (the integration approach where Cube content is embedded via iframes)
      - What you can embed:
        - Dashboards
        - Analytics Chat
        - Creator Mode
      - Authentication:
        - Private embedding (auth mode for internal users with Cube accounts)
        - Signed embedding (auth mode for external/customer-facing applications; required for Creator Mode)
    - SDK embedding (the integration approach using the React Embed SDK)
    - Headless embedding (the integration approach using Cube APIs directly — Embed APIs and Core Data APIs)

#### Legacy terms

Use the current term in prose. Keep a legacy term only where it is a literal
string, such as a URL parameter or an API field.

| Legacy term | Current term |
| --- | --- |
| Full screen | Presentation mode |
| Auto-refresh | Live refresh (the `autoRefresh` link parameter keeps its name) |
| Scheduled refresh (of a dashboard) | Schedule, or Refresh / Dashboard delivery / Alert by kind. A pre-aggregation's scheduled refresh keeps its name |
| Data alert | Alert |
| AI summary (the dashboard widget) | Analysis. The **Include AI summary** delivery option keeps its name |
| Filter widget | Filter |
| Time grain switcher | Time granularity switcher |

### Embedding Terminology

When categorizing embedding approaches, use these three parallel terms:

- **Iframe embedding** — drop-in via iframes; Cube ships the full UI
- **SDK embedding** — via the React Embed SDK; Cube ships components, you compose
- **Headless embedding** — via Embed APIs and Core Data APIs; you build the UI

Notes:
- Do not use `-based` suffixes (e.g., "iframe-based embedding", "API-based embedding"). Prefer the bare terms above.
- Use **Iframe** (capitalized at sentence start, lowercase mid-sentence). Do not use "iFrame".
- "API-based embedding" is ambiguous because **API** has specific product meaning (Embed APIs, Core Data APIs, Management APIs, Orchestration API). Use **Headless embedding** instead.

#### Iframe embedding axes

Iframe embedding has two independent axes:

- **What you embed** (primary axis): Dashboards, Analytics Chat, Creator Mode
- **Authentication** (secondary, cross-cutting axis): Private embedding, Signed embedding

Compatibility matrix:

|                  | Private embedding | Signed embedding |
|------------------|:-----------------:|:----------------:|
| Dashboards       | ✓                 | ✓                |
| Analytics Chat   | ✓                 | ✓                |
| Creator Mode     | —                 | ✓                |

Page naming inside the **Iframe embedding** group:

- Do not prefix page titles with "Embed" or "Embedding" — it is redundant under the group label.
  - Use **Dashboards**, **Analytics Chat**, **Creator Mode** (not "Embed a dashboard", "Embed Analytics Chat", etc.)
  - Use **Private embedding**, **Signed embedding** for the auth-mode pages (the word "embedding" is part of the product term itself).

### Core Data API Naming

The Core Data APIs are: **SQL API**, **DAX API**, **REST (JSON) API**, and **GraphQL API**.

#### REST (JSON) API

We are transitioning the name of our HTTP/JSON-based Core Data API:

- Previous name: **REST API**
- Current (transitional) name: **REST (JSON) API** — use this in all new and updated content
- Future name: **JSON API**

Guidance for the transitional period:

- In prose, link references, headings, navigation labels, and card titles, use **REST (JSON) API** in place of **REST API**.
- Do not change URL paths, route segments, file/directory names, code identifiers, env vars, or config option names (e.g., `/reference/core-data-apis/rest-api`, `rest-api/index.mdx`, the `rest` query format value, internal link slugs like `[ref-rest-api]`).
- Do not rewrite third-party UI literals where "REST API" is a verbatim label in another product (e.g., Retool's `"REST API"` resource type, Budibase's `"REST API"` data source). Quote them as the third-party tool spells them.
- Plural form ("REST APIs") is not currently used and should be avoided; refer to the API in the singular.

### Agent Terminology

Every [Deployment](#product-taxonomy) ships with **one agent** by default. The agent powers AI features (Analytics Chat, ad-hoc queries, etc.) and is configured per-deployment with rules, certified queries, and other customizations. Multi-agent (multiple agents per deployment) is documented in `admin/ai/multi-agent.mdx`; other pages describe the default single-agent setup.

#### Naming

- **the agent** — default term in single-agent contexts. No qualifier needed because every deployment has exactly one by default. Example: "configure rules for the agent", "add a certified query to the agent".
- **Cube agent** — use only when referring to the agent feature in the abstract (product-level), not a specific instance. Example: "Cube agent supports certified queries."
- **Avoid "default agent"** — it implies non-default agents exist. Reserve this term for multi-agent docs where it contrasts with custom-created agents.
- **Avoid "deployment agent"** — wordy and doesn't add useful contrast in multi-agent contexts.

#### In multi-agent contexts

- Refer to specific agents by their user-given names.
- Use **default agent** to contrast against user-created agents within a deployment.
- Continue to use **Cube agent** for product-level / abstract references.

### Evals Terminology

Benchmarking the agent's answers against a known-correct ground truth.

- **Evals** — the feature, the model IDE tab, and the runs sub-tab. Use this
  everywhere the feature or its UI is named.
- **eval run** — a single execution of the agent against the question set.
  Action label: **Run eval**; column label: **Eval run**.
- **Question** — a natural-language question plus its ground truth; lives under
  the **Questions** sub-tab.
- **Avoid "Evaluate" / "Evaluation" / "Evaluations"** — legacy UI labels,
  replaced by **Evals**. (Generic verb uses like "evaluate the expression" are
  unrelated and fine.)

## Analytics and cookie consent

`consent.js` is the only place that starts trackers (Google Tag Manager, Clay, Cube's page tracking), and it
starts them only when the visitor's consent allows it. Mintlify runs every `.js` file in this folder on every
page and loads `docs.json` integrations on its own, so do not add an analytics integration to `docs.json` or
another `.js` file that starts a tracker: it would run before the visitor has chosen. Add a new tracker to
`consent.js` instead.

Embed YouTube videos with `https://www.youtube-nocookie.com/embed/<id>`, not `youtube.com`: the plain domain
sets cookies as soon as the page loads.

## Writing

People open these docs with a job to do: connect a BI tool, make a dashboard
open on last month, find out why a query misses a pre-aggregation. Every page
and every section helps with a job. A page that describes the product
accurately but never says what to do with it has failed.

### Before you write

Write down, in the PR description, who reads the page, what they want to get
done, and what they would do without this feature. If you can say what the
feature does but not why someone would use it, ask before writing. Don't infer
the purpose from the code.

### Page types

Each page is one type. Don't mix them, with two exceptions. A guide may end
with reference tables for the options it covers (for example, a permissions
table on a roles page). Those tables don't count toward the guide's budget.
And any page may end with a *Troubleshooting* section and *Known limitations*.

| Type | Answers | Budget |
| --- | --- | --- |
| Guide | How do I get this done? | About 1,500 words of prose. Cut back to it; split only as [Structure](#structure) says. |
| Concept | How does this work, and why? | About 1,500 words, as for a guide. |
| Reference | What are all the options, values and defaults? | None. One short entry per item, such as an error code: what it means and what to do. |
| Troubleshooting | Why doesn't this work, and how do I fix it? | One problem per section. |

### Show what the reader works with

Everything customers can use is in the docs: every screen and control, every
CLI command and every API endpoint. Show each one the way the reader meets it:

- **A screen or control:** a screenshot under the text about it (see
  [Images and screenshots](#images-and-screenshots)). The text says what you
  can do there, and the screenshot shows where.
- **A CLI command:** an invocation the reader can copy, in a `bash` code block,
  with its output when the reader has to read it.
- **An API endpoint:** its entry in the API reference, with parameters, a
  request example and a response example. A guide links to the entry and
  shows a payload only when the task needs one.

When the same capability has more than one surface, such as a CLI command and
an API endpoint, show each one in its own tab, with the CLI first. Readers pick
the one they use.

Cutting text never removes a surface. When you drop narration of a screen,
keep its screenshot and one sentence on what the reader does there.

### Rules

1. **Open with the job.** In the first two sentences, say what the feature is
   and what you can use it for: "Audit Log collects, stores, and displays
   security-related events across all deployments. You can use it to keep a
   record of activity for compliance." The frontmatter `description` names the
   job too.
2. **The reader is the subject.** In instructions, write "you…" or "Cube…".
   "You" is the person doing the page's task. Name other people by their role
   ("viewers"). A sentence that defines a thing can start with it ("The base
   role decides…"). But screens, cards, dialogs and fields don't read, ask,
   say, hold, take or remember anything. ❌ "The card reads *Last check: not
   run yet*." ✅ "You can see when the alert last ran on its card."
3. **Head guide sections with tasks**, in the reader's words: "Open a filter
   on the latest value", not "Defaults resolved from the data".
4. **Tie every UI element to its outcome.** When you describe a chart, panel
   or option, say what the reader can decide or do with it: "You can use this
   chart to fine-tune auto-scaling." If there's no outcome to name, drop the
   description, not the element: the screenshot still shows it.
5. **Stop a procedure at the result.** Don't narrate dialog titles, toasts,
   tooltips, counters or disabled states: the screenshot shows them. Quote UI
   text only when the reader must find that exact text.
6. **Give the main path and the best way.** When there's more than one way to
   do something on the same surface, document the best one. Different surfaces
   for one capability aren't alternatives: show each (see
   [Show what the reader works with](#show-what-the-reader-works-with)). An edge case is behavior a reader meets only in an
   unusual combination of settings. What an option or permission covers is
   not an edge case: it belongs with the option. Document an edge case only if
   it changes what the reader does or pays, and put it in a *Troubleshooting*
   section or in *Known limitations*. Leave out every other edge case, even
   one you verified.
7. **Bugs are not behavior.** Don't write accidental behavior (a cut-off after
   N items, the Nth value instead of the last, a stale value for N seconds) as
   a rule. If readers must know about it, list it under *Known limitations*
   (below). Behavior that is intended but surprising stays on the main path,
   with its reason (rule 8). Use a `<Warning>` only where the main path risks
   losing data, access or money, and for the preview callout (see
   [Preview features](#preview-features)).
8. **Explain surprising behavior with a reason, not more branches:** "This is
   consistent with how column-level security works in SQL databases."
9. **One idea per sentence.** Allow at most one condition per sentence. Keep
   sentences under 25 words (20 in a procedure step) and paragraphs under 5
   sentences.
10. **Keep verbs as verbs.** Write "clearing the filter", not "a clear", and
    "after you reload", not "a reload".
11. **Format UI labels in bold and code in backticks**, and nothing else for
    either. Otherwise, use bold only for the takeaway of a paragraph or as the
    lead-in of a list item.
12. **Show one realistic example, and say what to conclude from it:** "So,
    increase the minimum auto-scaling limit to 6 API instances." One good
    example beats three near-identical ones.
13. **Describe the current state only.** Don't write "now", "new" or
    "previously": that belongs in the changelog.
14. **Name no internals:** class or controller names, internal libraries and
    services, feature-flag names, release dates.
15. **Say it once.** Don't repeat a point in a callout, and don't explain what
    a code sample already shows. The preview callout is the one exception (see
    [Preview features](#preview-features)).

### Known limitations

A limitation that readers must work around goes in a `## Known limitations`
section. It is the last section of the page, after any reference tables, so
readers know where to look.
Write each limitation as a list item that gives the limitation and the
workaround, if there is one. Don't invent a workaround. Link the GitHub issue
when there is one:

```mdx
## Known limitations

- With the **Database** sort order, a filter offers only the first 100 values,
  so **Last value of dimension** may not be the last one. Use the **Natural**
  sort order instead.
- In a YAML model, `<feature>` can't do `<thing>`. Use the JavaScript form
  instead ([#<issue>](https://github.com/cube-js/cube/issues/<issue>)).
```

Remove the item once the limitation is fixed.

### Changing an existing page

A docs page is the source of truth for how the product works now, not a log of
changes. Every change maintains each page it touches as a whole:

- Read the whole page before you write. Rewrite the sections the change affects
  so they read as if they were written today. Don't append a paragraph.
- Fix the rest of the page too: anything the change makes untrue, and anything
  that doesn't meet this standard. When you're done, the whole page passes
  [Reviewing docs](#reviewing-docs), not only the lines you changed.
- If the page goes over its budget, cut it back. Split it only as
  [Structure](#structure) says.

Aim for the shortest page that gets the reader's jobs done, not for the
smallest diff. The first change to a page written before this standard may
become a rewrite. Later changes stay small, because the page is already in
shape.

Don't add generic scaffolding (*Overview*, *Best practices*). Saying what a
feature is for is not scaffolding: it is rule 1.

### Structure

The structure of the docs changes only when one of these rules fires on a
change. Most changes fire none. A URL comes from the file path, and other pages
and the product link to it, so structure changes rarely and never moves files.

1. **Edit the page that owns it.** A change goes into the page of the thing it
   affects, the thing's place in the [Product Taxonomy](#product-taxonomy).
   Options, parameters and endpoints go into reference pages.
2. **Add a page** only for a new thing or entry point (a screen, an API
   resource, a CLI command group) with at least 400 words of prose or two
   tasks. Anything smaller is a section of its parent's page. A new item of a
   catalog, such as a data source, chart type, identity provider or monitoring
   integration, always gets its own page, shaped like the catalog's others.
3. **Split a page** only when it's over 3,000 words of prose, or has three or
   more sections that each cover a different thing. Split it by task into
   child pages in the same group. The original page becomes the group's first
   page and keeps every anchor that other pages or the product link to, each
   with a short section that links to the new page.
4. **Merge a thin page.** A page under 150 words of prose merges into the page
   whose job it serves, with a redirect. Catalog items, a group's first page
   and recipes are exempt.
5. **Keep sidebar groups between 3 and 15 items.** A group with fewer than 3
   items dissolves: its pages stay separate pages and move up into the parent
   group. A group with more than 15 items, catalogs aside, gets sub-groups by
   job. The sidebar is never deeper than tab, group, sub-group, page.
6. **Regroup in `docs.json`, never on disk.** Moving a page to another group or
   tab changes only `docs.json`, so its URL stays. A URL changes only when a
   page merges or is deleted, always with a redirect and with its linked
   anchors kept. Every published page is in the sidebar, or `hidden: true` and
   not in `docs.json`.
7. **A new tab or top-level group** comes only with a new reader role or a new
   product line.

Rules 1–4 and 6 are the author's to apply. Two pages that document the same
thing for the same reader, rule 5 and rule 7 need a human decision: propose
the change with the current and the proposed sidebar, and don't make it in the
same change.

### Tone and format

- Address the reader as "you". Be direct, and don't hedge: write "use X", not
  "it's recommended to use X".
- One H1 comes from the frontmatter `title`. Start body sections at `##`.
- Give every code block a language (` ```yaml`, ` ```text`). Use inline
  backticks for identifiers (`accessible_views`, `agents/rules/`).

## Reviewing docs

These checks apply to every `.mdx` page under `docs-mintlify/` that a change
touches, whoever wrote it. Check the whole page, not only the changed lines:
the page is what the reader sees, and a change leaves it meeting this standard
as a whole (see [Changing an existing page](#changing-an-existing-page)). So
raise problems anywhere on a touched page, including ones that were there
before the change.

1. **Read it as a reader.** Before reading the page, write two or three
   questions a reader would bring to it ("How do I make a dashboard open on
   last month?"). Then read only the page. If you can't answer a question from
   the first lines of a section, raise it. Prerequisites (*Before you start*)
   may come first.
2. **Check it against the rules in [Writing](#writing).** The most common
   failures are:
   - a page or section that never says what it is for (rule 1);
   - UI objects as sentence subjects, or human verbs for UI objects (rule 2);
   - narration of tooltips, toasts, counters or disabled states (rule 5);
   - edge cases on the main path (rule 6), and bugs written as rules (rule 7);
   - sentences that stack several conditions (rule 9);
   - verbs used as nouns (rule 10);
   - internal names (rule 14).
3. **Check facts against the page and the site.** Raise numbers or counts that
   disagree, a term used for two things or two terms for one thing (see
   [Naming conventions](#naming-conventions)), and headings whose anchor no
   longer matches.
4. **Check the length and the structure.** A guide or concept page over its
   budget should be cut back. Appending to a page that is already over budget
   is a finding, and so is a new, split, merged or moved page that breaks
   [Structure](#structure).
5. **Check that every surface is shown** (see
   [Show what the reader works with](#show-what-the-reader-works-with)): each
   screen and control the page's tasks use has a screenshot, each CLI command
   an invocation, each endpoint a link to its API reference entry. On a change
   that removes text, compare with the page before it. A screenshot, CLI
   example or API link that went away while its surface still exists is a
   finding.

Report each finding with its `path:line`, a short quote, the rule it breaks,
and a rewrite of one or two sentences when the fix isn't obvious. Severity:

- **high:** a factual error, a bug written as a rule, or an internal name;
- **medium:** a contradiction, a section a reader can't use (no purpose, UI
  narration, stacked conditions), or a surface that isn't shown;
- **low:** wording and formatting.

Don't raise anything that only restates a rule without pointing at text.

## File and frontmatter conventions

- Content is `.mdx`, organized by topic directory (e.g. `admin/ai/`, `docs/explore-analyze/`).
- The file path maps to the URL: `admin/ai/rules.mdx` → `/admin/ai/rules`.
- Every page starts with YAML frontmatter using `title` and `description`:

  ```mdx
  ---
  title: Rules
  description: One-sentence summary used for SEO and navigation previews.
  ---
  ```

- **Do not** add an H1 in the body — the `title` is the page heading.

## Navigation

Navigation is defined in `docs-mintlify/docs.json`. A new page only appears in the sidebar
once its path (without the `.mdx` extension) is added to the appropriate `group` in
`docs.json`. After adding a page, update `docs.json` and verify it is still valid JSON.

## Components

Mintlify provides these components (used throughout the docs):

- Callouts: `<Note>`, `<Warning>`, `<Info>`, `<Tip>`, `<Check>`
- `<Steps>` with nested `<Step title="...">` for sequential instructions
- `<CardGroup cols={2}>` with nested `<Card title="..." icon="..." href="...">`
- `<Tabs>` / `<Tab>`, `<Accordion>` / `<AccordionGroup>`, `<Frame>` for images

Content inside callouts and steps is plain MDX. Internal links are root-relative
(`/admin/ai/skills`), not file paths.

## Preview features

Every page documenting a feature that is in **preview** must open with a `<Warning>`
callout — placed right after the frontmatter, before the body — saying the feature is
in preview and that the user should reach out to the Cube support team to activate it
for their account:

```mdx
<Warning>

<Feature name> is currently in preview, and the user experience and file format may
still change. Reach out to the [Cube support team](/admin/account-billing/support)
to activate this feature for your account.

</Warning>
```

Adapt the "may still change" sentence per feature; the "in preview" + "reach out to
the Cube support team to activate it for your account" parts are required. Do not
expose internal feature-flag names in public docs.

## Images and screenshots

**Do not commit images or other binaries to the repo.** Editorial media — screenshots,
diagrams, logos, video — is uploaded to Uploadcare, Cube's media CDN, and referenced by
the URL the upload prints. For PNG, JPEG and WebP, the CDN serves each browser the
lightest format it accepts (AVIF, WebP). Media uploaded before Uploadcare stays on
`https://static.cube.dev/`.

Take each screenshot of the Cube UI twice, in the light and dark themes, and put the pair
in one `<Frame>`, light first, with the same alt text on both. The alt text names the
screen and its main controls:

```mdx
<Frame>
  <img className="block dark:hidden" src="<url>-light.png" alt="Share dialog with the Copy link button" />
  <img className="hidden dark:block" src="<url>-dark.png" alt="Share dialog with the Copy link button" />
</Frame>
```

When a screenshot is needed but not yet available, leave an MDX comment placeholder:
`{/* TODO: screenshot — ... */}`.

The `Docs` workflow runs `scripts/check_media_hosts.py`, which fails the PR when an
`<img>`, `<video>`, `<source>`, `poster`, `<Card img>` or Markdown image points anywhere other than
`https://lgo0ecceic.ucarecd.net/` or `https://static.cube.dev/`, including files committed under `/images/`. Embeds in an
`<iframe>` are allowed only from YouTube (on `youtube-nocookie.com`), Loom and CodeSandbox. Write these URLs as
string literals: `src={url}` can't be checked, so the workflow fails it too.

### Uploading

Run from `docs-mintlify/`:

```bash
./scripts/upload-asset.sh <local-file> [<name>]
```

`<name>` is the kebab-case filename at the end of the URL (`query-history-dark.png`); it
defaults to the local file's name. The script prints the URL, checks that it serves, and
copies it to the clipboard on macOS. It needs `curl`, `openssl` and the Uploadcare
secret key in `UPLOADCARE_SECRET_KEY`, which signs each upload. If it isn't set, ask for
it — don't guess it, and never commit it.

PNG, JPEG and WebP URLs carry `-/format/auto/-/quality/smart/`, which converts and
compresses them, so don't compress those by hand; retina screenshots of 3000px+ are still
worth scaling down first. SVG, GIF and video URLs are served as uploaded, so compress GIFs
and video first. Prefer PNG for UI screenshots and SVG for logos.

**Every upload gets a new URL.** To change an image, upload the new file and update the
reference in the same PR.

## AI / agent docs structure

The agent configuration (code-first, developer-facing) lives under `admin/ai/`:
`rules.mdx`, `certified-queries.mdx`, `skills.mdx`, `memory-isolation.mdx`,
`multi-agent.mdx`, `bring-your-own-model.mdx`. The end-user chat experience
(explorer/viewer-facing) lives under `docs/explore-analyze/` (e.g. `analytics-chat.mdx`,
`skills.mdx`). Keep authoring docs in `admin/ai/` and usage docs in `docs/explore-analyze/`,
and cross-link the two.
