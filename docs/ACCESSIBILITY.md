# Accessibility

> If you only read this: the web UI targets **WCAG 2.2 Level AA**. That covers Section 508, which asks for WCAG 2.0 AA, and EN 301 549, which asks for WCAG 2.1 AA. It is what a conformance report (VPAT, 508 edition) will be written against at release. The known gaps are listed below.

## Target and scope

- **Target: WCAG 2.2 AA.** Section 508 applies to web applications that federal staff use, including internal tools, and requires WCAG 2.0 AA. EN 301 549, the EU standard, requires WCAG 2.1 AA. 2.1 adds reflow, contrast for interface elements, and content shown on hover or focus; 2.2 adds minimum target sizes, single-pointer alternatives to dragging, and focus that is not hidden. lg meets the newest version rather than the bare minimum.
- **In scope:**
  - the pages lgd serves: the start page, the inspect view (`/inspect/`), the admin view (`/admin/`) and the audit view (`/audit/`), described in [UI.md](UI.md)
  - the demos' view pages: the network demo's ([examples/netdemo](../examples/netdemo/README.md)) and the file triage demo's, with its tree browser ([examples/fsdemo](../examples/fsdemo/README.md))
  - this documentation, which Section 508 treats as support documentation.
- **Out of scope:**
  - the HTTP API and lgd itself, which have no user interface
  - Swagger UI at `/docs/`, which is third-party, vendored unmodified ([NOTICE](../NOTICE)). The same reference is in [API.md](API.md) as text.

## Design rules

- **A text equivalent for every graphic.** The force-directed graph cannot be made accessible as a picture, and WCAG does not ask for that. It asks that the information be available another way.
  - Every node and edge, its fields and its connections are text in the inspector.
  - Values and their writers are text in the record view, and query results are text too.
  - A keyboard user reaches any node without the canvas. The nodes a text filter leaves drawn, or a query matched, are listed as buttons, and the selected node's connections are buttons too.
- **Color is never the only signal.** A group's color always comes with its name (the legend) and a way to act on it without seeing the color (the legend's checkboxes). An adapter's color always comes with the adapter's name.
- **Contrast is computed, not picked by eye.** Colors made from a hue (graph groups, adapters) take whatever lightness gives 4.5:1 against the theme's panel color, the background closest to them. That is enough for text, so it is more than enough for graph marks (3:1). A unit test checks every hue in both themes against the panel, the page and the canvas.
- **Dragging is never the only way, with one exception in the known gaps.** The side panels' dividers have arrow buttons, and the graph's view moves with the zoom buttons, Fit, and a double-click on a node (it centers there).
- **Everything works from the keyboard,** with a visible focus indicator. A shortcut works only while its control has focus. The one exception is the inspect view's `[` and `]` for stepping through history: they work page-wide, stand down in fields, and the Keys panel lists them and turns them off (2.1.4).
- **Changes are announced.** Status lines are `role="status"` live regions.
- **The UI brings no vocabulary of its own** ([UI.md](UI.md#inspect-view)). This matters here too: labels and examples come from the job, so they make sense to the person reading them.

## Testing

- **Automated:** the browser smoke test (`make check-ui-browser`) runs axe-core's WCAG 2.2 AA rules in both themes over:
  - the start page
  - the inspect view with a node selected, and its meta view
  - the admin overview and the job watcher
  - the audit view with a result's changes open.

  This catches about a third of real issues: contrast, names, roles and structure. `make browser-deps` installs the pinned axe-core with the test's other packages ([CONTRIBUTING.md](CONTRIBUTING.md#node-and-the-browser-tests-packages)), so a newer axe with new rules arrives as a commit of its own. Unit tests check the group colors' contrast. The demos' view pages are checked too, in both themes, each from a run of its demo against an `lgd` of its own; the file triage demo's with its tree browser opened three levels, after a check that the tree works from the keyboard (arrow keys move and open, Left closes).
- **Manual:**
  - a keyboard-only pass over the main tasks: open a job, find and select a node, follow its connections, run a query, step through time, read the audit trail
  - a check at 320 CSS pixels wide and at 200% text size.

## Known gaps

Found by an axe-core run and manual checks on 2026-12-08.

- **No screen-reader testing.** Names, roles and live regions are checked by axe-core, but nobody has listened to the pages with a screen reader.
- **Moving a node by hand needs a drag** (2.5.7). Nothing depends on where a node is: the layout is a force layout that places every node itself, and the graph is there to show a developer the job's structure, not to be arranged. Everything the graph shows is also text in the inspector, and the view moves without a drag (the zoom buttons, Fit, and a double-click on a node, which centers on it).
