---
name: marimo-pair
description: >-
  Pair with live marimo notebooks in this project using `marimo pair` (code mode)
  and the local marimo MCP server (`http://127.0.0.1:2718/mcp/server`). Use whenever
  inspecting, editing, debugging, or executing cells in a marimo notebook.
---

# Marimo Notebook Pairing & MCP Workflow

This project uses **marimo** (`marimo[mcp]`) installed in `.venv`.

## 1. Starting the notebook with MCP enabled

```bash
.venv/bin/marimo edit notebooks/explore_tennis.py --mcp --no-token --port 2718
```

- Editor UI: `http://127.0.0.1:2718`
- Streamable HTTP MCP endpoint: `http://127.0.0.1:2718/mcp/server`
- `--mcp` defaults to `"tools"` (exposes `get_active_notebooks`, `get_lightweight_cell_map`, `get_cell_runtime_data`, `get_cell_outputs`, `get_tables_and_variables`, `get_notebook_errors`, `lint_notebook`, `get_cell_dependency_graph`, `get_marimo_rules`). Pass `--mcp code-mode` instead if you only want `list_sessions` + `execute_code`.

## 2. Live cell editing & execution (`marimo pair`)

Use `.venv/bin/marimo pair` (or `uvx marimo@latest pair`) to inspect, create, edit, run, and delete cells in a running notebook without editing the `.py` file behind the kernel's back:

```bash
# Discover running notebooks and their notebook IDs
.venv/bin/marimo pair list

# Execute scratchpad code in a running notebook
.venv/bin/marimo pair execute --notebook <ID> --code 'print(df.shape)'

# Inspect or modify cells via marimo._code_mode (persistent changes)
.venv/bin/marimo pair execute --notebook <ID> --file - <<'PY'
import marimo._code_mode as cm
async with cm.get_context() as ctx:
    for cell in ctx.cells.values():
        print(cell.id, cell.status, cell.errors)
PY
```

### Key rules for `marimo pair`
- Do **not** edit a running notebook `.py` file directly while paired — use `marimo._code_mode` (`ctx.create_cell`, `ctx.edit_cell`, `ctx.run_cell`, `ctx.delete_cell`).
- Cells do not run automatically on creation/edit; call `ctx.run_cell(cid)` after `create_cell` or `edit_cell`.
- Use `async with cm.get_context() as ctx:`; do **not** `await` `ctx.*` methods.
- Reuse an existing empty cell via `ctx.edit_cell` rather than creating a new one; ask before calling `ctx.delete_cell`.
- Run `.venv/bin/marimo pair docs <topic>` (`gotchas`, `notebook-improvements`, `rich-representations`) for on-demand guidance.
