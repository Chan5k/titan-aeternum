# Start TITAN Phase V

On this Windows PC, double-click **Run TITAN.cmd** or run `powershell -File tools/start-phase5.ps1`. The console is [MONOLITH](http://127.0.0.1:3094/) with [Aeternum](http://127.0.0.1:3094/#aeternum) built into its navigation (Alt+0). The startup checks the installed binary hash and live database quorum. Use `Stop TITAN.cmd` to stop only this release. Phase IV is separate at 3093.

The release expects Ubuntu WSL, Python 3, Node.js (24 recommended), npm, and the Linux binaries/digests in the supplied local bundle. The first launch builds the console if needed. The five SQL voters use 9591-9595. Settings and storage are private to the local PC; do not copy .env or runtime data into an archive. This is a local engineering lab, not a public deployment.

Aeternum temporal corrections persist in a separate native sandbox and are not SQL mutations. Valid time answers when a value applies; as-of revision answers what the database knew at an earlier commit. The scenario and scheduler drill use disposable stores. Reports marked archived do not run the experiment again from the browser.

For a fresh Linux build: `cargo build --release --locked --bin titan --example phase5_research --example phase5_replicated_points --example phase4_record_console`. See [results](phase5-results.md) for reproduction and proof boundaries.
