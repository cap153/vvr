# AGENTS.md

vvr — a Windows VaM `.var` package manager written in Rust + Slint.

## Build & verify

- **Windows only**: use PowerShell and native MSVC (`x86_64-pc-windows-msvc`).
- Run only the checks needed for the change. For **UI-only changes**, check the edited
  files for syntax errors only, unless the user asks for more.
- Do not routinely chain `cargo check`, `cargo clippy --all-targets`, a full `cargo build`
  and `git diff --check`.
- When a build is needed, use `cargo build` (Skia). No extra renderer feature or target flag.
- **Debug only.** Leave `--release`, `just skia` and `just notes` to the user.
- Builds must have **0 errors and 0 warnings** in the same round.
- Add focused tests **only for hard-to-diagnose bugs or bugs likely to recur**.
  Remove temporary verification code after use.
- Do not run tests every round. Run them only on an explicit request for a code check
  or tests, or when unsure about a change to pure logic already covered by unit tests.
- Use `cargo test` for native tests.
- Run automated checks headlessly. Do not open, focus, or click desktop GUI windows,
  and do not leave test processes running.
- Never test against the real `%APPDATA%\vvr`. Use `VVR_DATA_DIR` with a disposable
  `.tmp_*` directory and remove it afterwards.

## Git

- The user commits. Reading `git status` / `git diff` is fine; never commit, stash, or
  checkout on your own.
- Write commit messages only when asked. First line = what the user can notice; body
  grouped by feature. No internal names, paths, jargon, or development history. Do not
  mention defects introduced and fixed in the same change.
- Do not edit READMEs unless asked.

## Data safety

- Never delete, move, or rewrite user `.var` files. Sync only manages symlinks inside
  `AddonPackages\link-packages`.
- Treat library directories as read-only.

## Code conventions

- No filesystem work on the UI thread. Run scans, thumbnails and dependency closure
  on workers.
- Never use `if x.borrow() … { x.borrow_mut() }`. Take one `borrow_mut()` for read/write;
  in callbacks use `try_borrow_mut()` and defer re-entrant work to the poll via a flag.
- Slint:
  - Use `TouchArea` for hover, not `Rectangle`.
  - For exact placement, use `x` / `y` outside layouts, not `HorizontalLayout` alignment.
  - Set `x: 0px` on left-aligned fixed-width layouts in free-position parents.
  - Do not rely on `word-wrap` for CJK text.
  - Avoid circular property bindings. Set one default and push values from Rust.
- One source per geometry value. Do not compute the same layout independently in Rust
  and Slint.
- After resize, use callback values or headless measurements, not UI getters.
- UI strings live in `ui/i18n.slint`; add ZH and EN together.

## ScrollView scrollbars (hard rule)

- Keep content width. Never shrink `cols`, `cell-w`, or grid width to reserve scrollbar space.
- Overflow right instead: `width: parent.width + Gpx`, `grid-width: self.width - Gpx`;
  compute `cols` / `cell-w` from `grid-width`.
- Cover picker: `G = 29px`.
- No ancestor may clip the scrollbar. It must be fully visible, right of the content.
- For visual checks, use a headless snapshot: scrollbar complete, content uncovered, width unchanged.

## Single-line text inputs (hard rule)

- Use `SingleLineEdit` for single-line inputs, never a raw `TextInput` or a local substitute.
  Migrate legacy single-line inputs in the component you touch.
- Bind `mouse-pressed` to the window's winit left-button state; dialogs must forward it.
- Bind writable text with `<=>`; write model-backed edits back via `text-changed`.
- Keep `preferred-width: 0px`, `min-width: 0px`, inner `height: 100%` and inner width
  `max(root.width + root.scroll-x + 2px, root.content-w + 2px)`.
- Keep the focus `TouchArea` below `ContextMenuArea` / `TextInput`, never above.
- When testing input behavior, verify caret tracking, drag-selection from the right margin,
  auto-scroll at both edges, vertical centering and unchanged neighbor positions.

## Headless UI checks

- Use `i-slint-backend-testing` with `renderer-software`. Register `TestingBackend` via
  `slint::platform::set_platform` before creating a window. Set `mock_time: true`,
  `threading: false` and `renderer_name: Some("software".into())`.
- Keep Slint debug info enabled in debug builds for `ElementHandle`.
- Prefer `ElementHandle` for geometry. Use `ui.window().take_snapshot()` for scrollbar
  checks and visual problems that geometry cannot express.
- Delete screenshots after inspection.

## Debugging UI problems

- Report before/after log lines or pixel measurements. State what was **not** verified.
