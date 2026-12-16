# MONOLITH | Independent operator-console review

**Verdict:** the same 16 browser checks passed 12 before repairs and 16 after repairs on 16 Dec 2026. Three reproducible defects accounted for four failed checks. The reviewer did not implement the console changes. This is a scoped UX result, not a database safety or production-readiness certification.

| Interaction | Before | Verified on rebuild |
| --- | --- | --- |
| Open the phone drawer at 390 px, then expand to 1280 px | Hidden drawer left both header and main inert | Both inert attributes absent |
| Ctrl+K, Escape from the launcher | Focus fell back to the document body | Command palette button focused |
| Ctrl+K, Escape from Monaco | Focus fell back to the document body | SQL editor textarea focused |
| Open all workspaces via Alt+1 through Alt+8 at 1024 px | Active Replay link began at x=1277.9, outside the visible tab area | Active link fully inside the tab area: x=845.9 to 986.0 within x=218 to 1016 |

## Operator observations

- Dashboard: five reachable nodes, leader and follower labels, explicit quorum count and per-node apply lag. Selecting a follower changed the selected node, URL and inspector. The Resources view opened. No need to infer roles from color.
- Navigator: search narrowed the palette to Consensus; Alt+5 changed workspaces; the keyboard splitter increased the rail from 206 to 218 px. The mobile drawer took focus on open and returned it to Navigation on Escape.
- SQL: choosing the first actual catalog entry opened `#sql/table/monolith_demo`. No query was submitted. At 320 px the editor and commands remain visible above the catalog. No document-wide horizontal overflow on sampled overview (320, 390, 1440 px) and SQL (320, 768, 1024 px) screens. Inactive workspace tabs can scroll outside their own strip; they are not lost. The automated width check is not a full visual or accessibility audit.
- Connectivity: health and readiness responded 200, with five of five reporting online. Isolating only the disposable browser context displayed the timestamped stale snapshot warning and disabled Run. After reconnection the footer returned to Connected. No application exception, console error, failed HTTP status or browser non-GET request recorded on the verified run. No cluster faults, edits, checkpoints, or operator SQL were issued in this review.

## Reproduce

From the repository root, against a running five-node console on `http://127.0.0.1:3092/` with at least one catalog table, installed console dependencies and Playwright's Chromium:

```powershell
node .\evidence\phase3-console\review\check.cjs local-rerun
```

Choose a new run name to avoid replacing an existing observation. The script returns a nonzero exit code on a failed check and records observations plus screenshots. It creates a new, nonpersistent browser session. Offline mode applies to that session, not to the database. Tested in Chromium 160.0.8195.19 on Windows with reduced motion, not physical phones, screen readers or other engines.

- [Before: measurements](../evidence/phase3-console/review/before/observations.json) and [tab strip](../evidence/phase3-console/review/before/many-tabs.png)
- [Verified: measurements](../evidence/phase3-console/review/verified/observations.json) and [tab strip](../evidence/phase3-console/review/verified/many-tabs.png)
- [Overview](../evidence/phase3-console/review/verified/overview.png) · [phone](../evidence/phase3-console/review/verified/phone.png) · [SQL](../evidence/phase3-console/review/verified/mobile-sql.png) · [lost connection](../evidence/phase3-console/review/verified/disconnect.png)
- The JSON files include the served index SHA-256 and UTC start time. These identify index responses, not every asset or the backend version. Script SHA-256: `6ff1b4e374e24d30d8e93de1b9332540d00abc28951a695536b5d7e60f261e30`.
- Earlier `trial` and `baseline` folders are harness development traces, not scored runs. An ambiguous selector initially matched both tab strips, and a hidden Load SELECT button returned nonzero width inside collapsed details. The final script scopes the workspace strip by accessible label and applies a visibility check. That identical corrected script produced both scored runs.
