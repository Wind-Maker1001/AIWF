# AIWF Desktop Product Architecture

AIWF is delivered as one installed WinUI desktop application. `runtime/` is an implementation detail of that product, not a set of independently operated services.

```mermaid
flowchart LR
  U["User"] --> W["WinUI"]
  W --> F["IDesktopRuntimeFacade"]
  F --> S["RuntimeSupervisor"]
  S --> R["Rust: workflow semantics"]
  S --> G["Glue: governance state"]
  S --> J["Java: lifecycle state"]
```

The facade is the only UI transport boundary. It owns a shared HTTP transport internally and exposes workflow validation, draft/reference execution, lifecycle queries, and governance operations. UI/view-model code must not contain port numbers, HTTP routes, sidecar names, or `HttpClient` use.

Contract policy:

- HTTP/RPC contracts are OpenAPI 3.1 and generate the C#, Python, and internal Java client surfaces.
- Persisted and import/export objects are JSON Schema: workflow definitions, version snapshots, published apps, run envelopes, and template artifacts.
- Rust is the only executable consumer of node configuration. Its operator manifest is an export; the WinUI palette is a private product projection that can only reference published Rust types.

The supported desktop workflow palette is intentionally narrow. The local text path is `ingest_files -> clean_md -> compute_rust -> manual_review -> md_output`; it reads UTF-8 `.txt`/`.md`, requires an explicit approval, and writes a hashed Markdown artifact. Tabular nodes are published only when backed by Rust and an end-to-end acceptance case. Experimental AI and other Rust operators remain internal and are not product promises.

Glue's packaged ingest surface reports only `txt`, `docx`, text-based `pdf`, and `xlsx`. PDF uses bundled `pypdf`, and XLSX uses bundled `openpyxl`. Image/scanned-PDF OCR is not a desktop product capability and cannot appear merely because the host has an OCR tool installed.

On the first WinUI launch, the migration service backs up retired Electron user data. Only records containing `workflow_definition` are imported. Templates and local run history are moved locally; version snapshots are durably queued and sent to Glue once it is ready. The migration is idempotent and never executes or restores graph-based data.
