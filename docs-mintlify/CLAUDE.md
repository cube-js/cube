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

- **Single-instance** — one API instance on compute pooled with other
  deployments; for development and testing (legacy: "Shared", earlier
  "Development instance"). API value `single`.
- **Cluster** — API instances that auto-scale on compute reserved for the
  deployment; for production (legacy: "Dedicated", earlier "Production
  cluster"). API value `simpleCluster`.
- **Multi-cluster** — several Cluster deployments, called clusters, behind one
  set of endpoints (legacy: "Production multi-cluster"). API value
  `multiCluster`.

Describe compute as pooled (Single-instance) or reserved (Cluster), never as
shared or dedicated. Keep the anchors `#shared` and `#dedicated` on the
deployment types page and the link ids that point to them.

### Size Naming

- **Deployment sizes:** **Standard** and **Large** (legacy: "Performance M"),
  set under **Deployment Size**.
- **Cube Store Worker sizes:** **Standard**, **Large**, **X-Large**,
  **2X-Large**, **3X-Large** and **4X-Large** (legacy: "Performance M" through
  "Performance XXXL"), set under **Cube Store Worker Size**.
- **Query History, Monitoring Integrations and Audit Log** keep "tier", with
  spelled-out names: X-Small, Small, Medium, Large, X-Large. Don't abbreviate
  them to XS, S, M, L or XL.
- Put the size before the type: "a Large Cluster deployment", "Standard
  Single-instance deployments".
- Keep the anchors `#deployment-tiers` and `#cube-store-worker-tiers` on the
  pricing page.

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

Use Mintlify's `<Note>` (blue) component — **not** `<Info>` (gray) — for
plan-availability messages. `<Info>` is the catch-all gray callout used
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
- **Single-tenant infrastructure** — deployments run in their own VPC inside
  a cloud account that Cube runs; not shared with any other customer. Legacy:
  "Dedicated infrastructure".
- **Single-tenant infrastructure with CSPS** — same as single-tenant, but
  data at-rest is stored in a customer-supplied object store. Legacy:
  "Dedicated infrastructure with CSPS".
- **BYOC (Bring Your Own Cloud)** — the Cube data plane is fully hosted in
  the customer's cloud account.

Guidance:

- Always use **single-tenant** / **multi-tenant** in customer-facing prose,
  headings, navigation labels, and card titles. These terms are an industry
  standard. Don't use "dedicated" for hosting or for a deployment type.
- Do **not** rename URL anchors (`#shared-infrastructure`,
  `#dedicated-infrastructure`, `#dedicated-infrastructure-with-csps`) or
  internal link reference IDs (e.g., `[ref-dedicated-infra]`); keep these
  stable so external inbound links keep working. Use Mintlify's explicit
  anchor syntax (`## Single-tenant infrastructure {#dedicated-infrastructure}`)
  to preserve them.
- Do **not** rename URLs, API values or identifiers that contain `shared`,
  `dedicated`, or `byoc`, such as `/admin/deployment/dedicated/*`. These are
  literal strings used by the product. Region identifiers look like
  `aws-us-east-1` (multi-tenant) and `aws-us-east-1-t-12345-prod`
  (single-tenant).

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
        - REST (JSON) API (see [REST (JSON) API](#rest-json-api))
        - GraphQL API
      - Management APIs
        - Orchestration API
  - **Dashboard template** (built-in, or your organization's; the agent builds it as a dashboard or an app)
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

Iframe, SDK and headless embedding are the three approaches in the
[Product Taxonomy](#product-taxonomy): with iframes Cube ships the full UI, with
the SDK Cube ships components you compose, and headless you build the UI.

- Do not use `-based` suffixes (e.g., "iframe-based embedding", "API-based embedding"). Prefer the bare terms above.
- Use **Iframe** (capitalized at sentence start, lowercase mid-sentence). Do not use "iFrame".
- "API-based embedding" is ambiguous because **API** has specific product meaning (Embed APIs, Core Data APIs, Management APIs, Orchestration API). Use **Headless embedding** instead.

#### Iframe embedding

Each thing you embed works with either authentication mode, except Creator Mode,
which needs signed embedding:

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

### What matters most

1. **Say what the reader can do, and why, before how.** Open each page and
   section with what the feature is and what you can use it for: "Audit Log
   collects, stores, and displays security-related events across all
   deployments. You can use it to keep a record of activity for compliance."
   Head guide sections with tasks in the reader's words ("Open a filter on the
   latest value"). When you mention a screen or option, say what the reader can
   decide or do with it.
2. **Write only what you verified, as it works now.** Check every claim on a
   running build or in the product, not from the code alone. Describe the
   current state; history belongs in the changelog.
3. **Maintain the page; never append.** A page is the source of truth for how
   the product works now (see
   [Changing an existing page](#changing-an-existing-page)).
4. **Show everything the reader works with** (see
   [Show what the reader works with](#show-what-the-reader-works-with)).
5. **Every sentence earns its place.** Delete a sentence: if the page tells
   the reader just as much without it, it goes. That covers padding, marketing
   words ("powerful", "seamless", "simply"), claims with no mechanism ("improves
   performance"), and saying a point twice, in prose and again in a callout or
   in a code sample.

These rules call for judgment, not counting. Good examples:
`admin/monitoring/query-history.mdx`, `docs/explore-analyze/explore.mdx` and
`embedding/iframe/auth/signed.mdx`. If following a rule here makes a page worse
for its reader, break it and say why in the PR description.

Before you write, know who reads the page and what they want to get done. If
you can say what a feature does but not why someone would use it, ask. Don't
infer the purpose from the code.

### Page types

Each page has one type:

| Type | Answers | Shape |
| --- | --- | --- |
| Guide | How do I get this done? | Tasks, each from the job to the result. |
| Concept | How does this work, and why? | The model a reader needs to reason about the feature. |
| Reference | What are all the current options, values and defaults? | One short entry per item: what it is, its values and default, a link to the guide. |
| Troubleshooting | Why doesn't this work, and how do I fix it? | One problem per section. |
| Tutorial | Where do I start? | A guided path through several tasks, in order. |
| Recipe | How do I solve this specific problem? | *Use case*, *Data modeling*, *Query*, *Result*. |
| Catalog item | How do I use this one data source, chart type or integration? | The same shape as its siblings. |
| Landing | What's in this group? | A short intro and links to the group's pages. |

A guide may end with reference tables for the options it covers. Any page may
end with *Troubleshooting* and *Limitations*. Guides and concepts read best
under about 1,500 words of prose; past about 2,000, look for what to cut or
split (see [Structure](#structure)), and say in the PR which you chose.

### Show what the reader works with

Everything customers can use is in the docs: every screen and control, every
CLI command and every API endpoint. Two kinds of alternative stay out: the
legacy ways in [Leave out legacy ways](#leave-out-legacy-ways), and other ways
to do a task on a surface where the docs show the best one (see
[Common mistakes](#common-mistakes)). Show each screen, command and endpoint
the way the reader meets it:

- **A screen or control:** a screenshot under the text about it (see
  [Images and screenshots](#images-and-screenshots)). The text says what you
  can do there, and the screenshot shows where.
- **A CLI command:** an invocation the reader can copy, in a `bash` code block,
  with its output when the reader has to read it.
- **An API endpoint:** its entry in the API reference, with parameters, a
  request example and a response example. A guide links to the entry and
  shows a payload only when the task needs one.

When a task can be done through more than one surface, show each way in its own
tab, CLI before API: readers pick the one they use. The CLI tab holds the
invocation, and the API tab the request, with a link to the endpoint's reference
entry. A screenshot stays under the text about the screen, not in a tab.
Data model code that works in YAML and JavaScript goes in a `<CodeGroup>`, YAML
first.

Cutting text never removes a surface. When you drop narration of a screen,
keep its screenshot and one sentence on what the reader does there.

### Leave out legacy ways

The product still accepts some old ways to do what the docs show a better way
for: an older spelling of a parameter, a deprecated option, an alternative the
code calls discouraged. Leave them out, so readers learn one way, with no note
that maps them to the current way.

Decide from evidence, not from how old a way looks. A way is legacy when any of
these shows it:

- the code says so: a deprecation warning, or a comment that calls it
  deprecated, legacy or discouraged;
- the code keeps it as an older name for the current one (YAML and JavaScript
  spellings of one parameter are not legacy);
- the team decided so, in the PR that added its replacement or in an issue.

When you check what the docs cover, list the ways you leave out apart from the
gaps, each with its reason: for a legacy way, its evidence; for another way on
the same surface, the way the docs show. When an old way has none of this
evidence, or the evidence disagrees, ask.

### Common mistakes

- **UI objects acting like people.** ❌ "The card reads *Last check: not run
  yet*." ✅ "You can see when the alert last ran on its card." The reader is
  "you"; name other people by role ("viewers").
- **Narrating what the screenshot shows:** dialog titles, toasts, tooltips.
  Quote UI text only when the reader must find that exact text. Explain a
  disabled control only with why it's disabled and what to do.
- **Edge cases on the main path.** Move behavior a reader meets only in an
  unusual combination of settings to the option's reference entry,
  *Troubleshooting* or *Limitations*. What an option covers belongs with the
  option. Don't delete verified behavior: only bugs and narration go.
- **Several ways on the same surface.** Document the best one. Different
  surfaces for one capability aren't alternatives: show each.
- **Bugs written as rules.** Accidental behavior (a cut-off after N items, a
  stale value for N seconds) is not a rule. If readers must work around it,
  list it under *Limitations*. Intended but surprising behavior stays on the
  main path, with its reason: "This is consistent with how column-level
  security works in SQL databases."
- **Stacked conditions.** One idea and at most one condition per sentence.
- **Verbs turned into nouns.** Write "clearing the filter", not "a clear".
- **Formatting for emphasis.** UI labels go in bold and code in backticks.
  Otherwise use bold only for a paragraph's takeaway or a list item's lead-in.
- **Three near-identical examples.** Show one realistic example and say what
  to conclude from it: "So, increase the minimum auto-scaling limit to 6 API
  instances."
- **History in the page.** "Now", "new", "previously" and release dates belong
  in the changelog. When a feature replaces one that no longer works, such as a
  moved screen, show the new way everywhere and keep one short `<Note>` that
  maps old to new. A legacy way the product still accepts gets no note (see
  [Leave out legacy ways](#leave-out-legacy-ways)).
- **Internals:** class or controller names, internal services, feature-flag
  names.
- **Warnings for everything.** Use a `<Warning>` only where the main path risks
  losing data, access or money, and for the preview callout (see
  [Preview features](#preview-features)).
- **Scaffolding:** *Overview* or *Best practices* sections around a small
  feature. Saying what a feature is for is not scaffolding.
- **Hedging.** Write "use X", not "it's recommended to use X".

Give every code block a language (` ```yaml`, ` ```text`), and put identifiers
in backticks (`accessible_views`). Put prerequisites under `## Prerequisites`.

### Limitations

A limitation that readers must work around goes in a `## Limitations` section,
the last section of the page. Write each one as a list item with the
limitation and the workaround, if there is one. Don't invent a workaround. Link
the GitHub issue when there is one:

```mdx
## Limitations

- With the **Database** sort order, a filter offers only the first 100 values,
  so **Last value** may not be the last one. Use the **Natural**
  sort order instead.
- In a YAML model, `<feature>` can't do `<thing>`. Use the JavaScript form
  instead ([#<issue>](https://github.com/cube-js/cube/issues/<issue>)).
```

Remove the item once the limitation is fixed.

### Changing an existing page

Every change maintains each page it touches as a whole:

- Read the whole page before you write. Rewrite the sections the change affects
  so they read as if they were written today. Don't append a paragraph.
- Fix the rest of the page too, so the whole page meets this standard. If the
  page fails throughout, the change becomes its rewrite.
- Every fact you keep or move in that rewrite is verified like a new one. List
  what you cut and where you moved things in the PR description.

The first change to a page written before this standard may become a rewrite.
Later changes stay small, because the page is already in shape.

### When a change needs docs

Ask of each product change: **would a reader who follows the current docs now
do something wrong, or miss something they can use?** If so, it needs docs.

- **Usually yes:** a new or changed data model parameter, config option or
  environment variable, CLI command, API endpoint, parameter or field, or SDK
  option; a changed default; a new or changed screen or control; a plan tier
  change; a new item in a list the docs enumerate; a fix that changes generated
  SQL, output or semantics enough that readers reason differently.
- **Usually no:** performance, internals, version bumps; copy or styling on an
  existing control (refresh a screenshot it makes misleading); a fix that
  restores what the docs already say; one more data source for a capability
  documented as covering all; better agent answers with no new control.
- **Ask:** stricter validation, which can break existing users; behavior for
  one driver that may apply to others; a tool the docs don't cover yet.

A `fix:` or "polish" label doesn't decide; the question does.

### Structure

The structure of the docs changes only when one of these rules fires on a
change, and most changes fire none. A URL comes from the file path, and other
pages and the product link to it, so structure changes rarely and never moves
files.

1. **Edit the page that owns it.** A change goes into the page of the thing it
   affects: its place in the [Product Taxonomy](#product-taxonomy) and in
   [Where pages live](#where-pages-live). Options, parameters and endpoints go
   into reference pages.
2. **Add a page** only for a new thing or entry point (a screen, an API
   resource, a CLI command group) that carries at least one complete task, or
   for the reference of a new resource or set of options. Anything smaller is a
   section of its parent's page. A new catalog item, such
   as a data source, chart type or identity provider, always gets its own page.
3. **Split a page** by task when it covers several jobs or has grown too long
   to scan, and each new page carries a complete task. The new pages go in a
   sub-group whose `root` is the original page. The original page keeps every
   anchor that other pages or the product link to, each with a short section
   that links to the page that now covers it.
4. **Merge a page** that can't stand alone, such as a guide with no complete
   task, into the page whose job it serves, with a redirect. Catalog items,
   landing pages and recipes are exempt.
5. **Regroup the sidebar** when a group has only one or two items, or has grown
   hard to scan. Regrouping moves sidebar entries, not content: every page stays
   a page. The sidebar is never deeper than tab, group, sub-group, page.
6. **Regroup in `docs.json`, never on disk.** Moving a page to another group or
   tab changes only `docs.json`, so its URL stays. A URL changes only when a
   page merges or is deleted, always with a redirect and its linked anchors
   kept. A page that isn't in the sidebar has `hidden: true`.
7. **A new tab or top-level group** comes only with a new reader role or a new
   product line.

Rules 1–4 and 6 are the author's to apply. A human decides on merging two pages
that document the same thing for the same reader, and on any change under rule
5 or 7: propose it with the current and the proposed sidebar, and don't make it
in the same change.

## Reviewing docs

These checks apply to every `.mdx` page under `docs-mintlify/` that a change
touches, whoever wrote it. Check the whole page: it's what the reader sees, and
a change leaves it meeting this standard as a whole. So raise problems anywhere
on a touched page, including ones from before the change.

1. **Read it as a reader.** Before reading the page, write two or three
   questions a reader would bring to it, from its title and headings ("How do
   I make a dashboard open on last month?"). Then read only the page. Raise a
   question whose answer isn't near the start of a section.
2. **Check it against [Writing](#writing):** what matters most, the page type,
   legacy ways left out, and the common mistakes.
3. **Check facts against the page and the site:** numbers or counts that
   disagree, a term used for two things or two terms for one thing (see
   [Naming conventions](#naming-conventions)), headings whose anchor no longer
   matches.
4. **Check the structure.** A page added, split, merged or moved against
   [Structure](#structure), a group or tab change made without a human
   decision, or text appended to a page that should be cut or split, is a
   finding.
5. **Check that every surface is shown.** Each screen and control the page's
   tasks use has a screenshot or a `TODO: screenshot` placeholder, within the
   exceptions in [Images and screenshots](#images-and-screenshots). Each CLI
   command has an invocation, and each endpoint a link to its API reference
   entry. A screenshot, CLI example or API link that a change removes while its
   surface still exists is a finding.

Report each finding with its `path:line`, a short quote, the rule it breaks,
and a rewrite of one or two sentences when the fix isn't obvious. Severity:

- **high:** a factual error, a bug written as a rule, or an internal name;
- **medium:** a contradiction, a section a reader can't use (no purpose, UI
  narration, stacked conditions), or a surface that isn't shown;
- **low:** wording and formatting.

Don't raise anything that only restates a rule without pointing at text. An
author's stated reason for breaking a rule settles it, unless the reason is
wrong.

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

  The `description` names the job the page helps with, like the page's opening.

- **Do not** add an H1 in the body — the `title` is the page heading.

## Where pages live

| Area | Path |
| --- | --- |
| Explore, workbooks, dashboards, charts, alerts | `docs/explore-analyze/`, `docs/organize-content/` |
| AI agent, skills, rules, MCP, models | `admin/ai/` (configuring), `docs/explore-analyze/` (using) |
| Users, permissions, SSO, billing | `admin/users-and-permissions/`, `admin/sso/`, `admin/account-billing/` |
| Deployments, monitoring, customization, time zones | `admin/deployment/`, `admin/monitoring/`, `admin/customization/`, `admin/time-zones.mdx` |
| Getting started, inbox, preferences | `docs/getting-started/`, `docs/inbox.mdx`, `docs/preferences.mdx` |
| Integrations: BI tools, spreadsheets, Slack, dbt, MCP server | `docs/integrations/` |
| Embedding | `embedding/` |
| Data modeling, pre-aggregations | `docs/data-modeling/`, `docs/pre-aggregations/` |
| Data sources | `admin/connect-to-data/` |
| Parameters, config, environment variables, APIs, SDK | `reference/`, `api-reference/` |
| Self-hosting Cube Core | `cube-core/` |

## Navigation

Navigation is defined in `docs-mintlify/docs.json`. A new page only appears in the sidebar
once its path (without the `.mdx` extension) is added to the right `group`, at a curated
position, not alphabetically (see [Structure](#structure)). Keep `docs.json` valid JSON.

## Components

Mintlify provides these components (used throughout the docs):

- Callouts: `<Note>`, `<Warning>`, `<Info>`, `<Tip>`, `<Check>`
- `<Steps>` with nested `<Step title="...">` for sequential instructions
- `<CardGroup cols={2}>` with nested `<Card title="..." icon="..." href="...">`
- `<Tabs>` / `<Tab>`, `<CodeGroup>` for the same code in several languages,
  `<Accordion>` / `<AccordionGroup>`, `<Frame>` for images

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

The preview callout comes first, then any plan callout, then the page's opening
sentences. Adapt the "may still change" sentence per feature; the "in preview" + "reach out to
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

Give a screenshot to each section that describes a screen, dialog or control
the reader works with, or what a chart or dashboard shows them. Skip it when:

- the section's only UI is one toggle, picker or menu item, and another image on
  the page already shows that screen;
- the screen belongs to another product, such as an identity provider, a cloud
  console or a BI tool: the steps name its fields (keep existing ones until they
  mislead);
- the same form repeats across pages, such as the SAML form on each identity
  provider's page: reuse one image.

When a screenshot is needed but not yet available, leave a placeholder:
`{/* TODO: screenshot — <what it shows> */}`.

A surface that doesn't follow the Cube theme, such as a dashboard with a fixed
custom theme or a spreadsheet, gets one image instead of a pair. Replace an
existing screenshot only when it misleads: a renamed label, a missing or moved
control, a visibly older design. Keep charts to about 10 categories, so labels
never touch. Never put two images back to back: each sits right under the text
it illustrates.

Draw flows, branches and lifecycles as a ```` ```mermaid ```` diagram whose nodes
use the classes in `style.css` (`:::start`, `:::ask`, `:::out`, `:::tile`,
`:::hub`), never a `classDef`, and check it in both themes.

The `Docs` workflow runs `scripts/check_media_hosts.py` on every PR that changes
the docs. It fails when an `<img>`, `<video>`, `<source>`,
`poster`, `<Card img>` or Markdown image points anywhere other than
`https://lgo0ecceic.ucarecd.net/` or `https://static.cube.dev/`, including files
committed under `/images/`. Embeds in an `<iframe>` are allowed only from YouTube
(on `youtube-nocookie.com`), Loom and CodeSandbox. Write these URLs as string
literals: `src={url}` can't be checked, so the check fails it too.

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
