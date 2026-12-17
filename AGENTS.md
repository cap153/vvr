# AGENTS.md

vvr — a Windows VaM `.var` package manager written in Rust + Slint.
Notes for agents working in this repo.

## Build & verify

- Everyday verification: `cargo build`. Debug builds only; leave `--release` to the user.
- Builds must have 0 errors and 0 warnings in the same round.
- **Do not add tests unless necessary, and do not run `cargo test` every round.**
  Run tests only when the user explicitly asks for a code check/test, or when changing
  pure logic already covered by tests and genuinely unsure.
- Run automated checks headlessly. Do not open, focus, or click desktop GUI windows,
  and do not leave test processes running.
- Never test against the real `%APPDATA%\vvr`. Use `VVR_DATA_DIR` with a disposable
  `.tmp_*` directory and remove it afterwards.

## Git

- The user commits. Reading `git status` / `git diff` is fine; never commit, stash, or
  checkout on your own.
- Write commit messages only when asked. First line = what the user can notice; body
  grouped by feature. No internal names, paths, or jargon. Do not describe a defect
  introduced and fixed in the same change.
- Do not edit `README` unless asked.

## Data safety

- Never delete, move, or rewrite user `.var` files. Sync only manages symlinks inside
  `AddonPackages\link-packages`.
- Treat library directories as read-only.

## Code conventions

- No filesystem work on the UI thread: scanning, thumbnails, and dependency closure
  run on worker threads where practical.
- Never do `if x.borrow() … x.borrow_mut()`. Take one `borrow_mut()` and use it; inside
  event callbacks prefer `try_borrow_mut()` plus a flag handled by the poll.
- Slint traps:
  - `Rectangle` has no `has-hover`; put hover handling in a `TouchArea`.
  - Children inside a layout cannot set `x` / `y`.
  - A fixed-width layout inside a free-position parent is centered unless `x: 0px`.
  - `HorizontalLayout { alignment: center }` is cross-axis only; use absolute
    positioning for exact placement.
  - `wrap: word-wrap` does not break CJK text.
  - `in-out property … : other.thing` in both directions creates a binding loop.
- UI getters are not geometry truth after a resize; use values passed by callbacks or
  measured with a headless test.
- One source per geometry value. Do not compute the same layout independently in Rust
  and Slint.
- UI strings live in `ui/i18n.slint`; add ZH and EN together.

## ScrollView scrollbars (hard rule)

- Keep content width. Never shrink `cols`, `cell-w`, or grid width to reserve scrollbar space.
- Overflow right instead: `width: parent.width + Gpx`, `grid-width: self.width - Gpx`;
  compute `cols` / `cell-w` from `grid-width`.
- Cover picker: `G = 29px`.
- No ancestor may clip the scrollbar. It must be fully visible, right of the content.
- Verify with a headless snapshot: scrollbar complete, content uncovered, width unchanged.

## Single-line text inputs (hard rule)

- Any single-line input you add or modify must use `SingleLineEdit`; never add a raw `TextInput` or a local reimplementation. Migrate legacy raw inputs when touching that component.
- Always bind `mouse-pressed` to the winit-backed left-button state; dialogs must forward it.
- Keep `preferred-width: 0px`, `min-width: 0px`, `height: 100%`, and the inner input width
  `max(root.width + root.scroll-x + 2px, root.content-w + 2px)`.
  Simplifying the width creates an unclickable right-side strip and breaks left drag-select.
- Keep the focus `TouchArea` below `ContextMenuArea`/`TextInput`; do not add another one above.
- Model-backed rows must write edits back through `text-changed` into the draft/model.
- Verify: long-text caret follow, drag-select from the right blank area, both-edge auto-scroll,
  neighboring controls not pushed out, vertically centered text.

## Headless UI checks

Use the Slint testing backend with the software renderer; it renders the real UI
without a desktop window.

- Dev-dependency: `i-slint-backend-testing` with `renderer-software`.
- Debug builds emit Slint debug info (see `build.rs`) for `ElementHandle`.
- Initialize before creating a window:

```rust
let options = i_slint_backend_testing::TestingBackendOptions {
    mock_time: true,
    threading: false,
    renderer_name: Some("software".into()),
};
slint::platform::set_platform(Box::new(
    i_slint_backend_testing::TestingBackend::new(options),
)).unwrap();
```

- `ui.window().take_snapshot()` gives a real rendered image.
- Prefer `ElementHandle` geometry assertions for alignment and spacing; use snapshots
  only when geometry cannot express the problem.
- Delete screenshots after inspection.

## Debugging claims

State the before/after log lines or pixel numbers, and say explicitly what was **not**
verified.
