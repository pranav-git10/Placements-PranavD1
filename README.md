# Agent-Assisted Information Extraction Pipeline — Redox-Additive Supercapacitors

A single-notebook pipeline that discovers supercapacitor papers via Elsevier APIs,
screens them with a **deterministic decision tree**, and extracts **29 electrochemical
features** per accepted paper into a CSV / Google Sheet.

| File | What it is |
|---|---|
| `supercapacitor_extraction_pipeline.ipynb` | The whole pipeline. Colab-ready. |
| `README.md` | This guide. |
| `pdfs/` | *(created on first run)* drop-box for manually downloaded PDFs. |
| `supercapacitor_extracted.csv` | *(output)* the 29-column dataset. |
| `supercapacitor_extracted_partial.csv` | *(output)* checkpoint — lets you resume a crashed run. |
| `screening_log.csv` | *(output)* per-DOI accept/reject branch — your methodology audit trail. |

---

## 1. Design principle — "Least-LLM"

Gemini is a **fallback**, not the engine. Everything that can be done deterministically is.

| Stage | Engine | LLM? |
|---|---|---|
| Discovery (Scopus / ScienceDirect) | REST API | No |
| Screening decision tree | Regex + curated lexicons | No |
| PDF -> Markdown / tables | `pymupdf4llm` + `pdfplumber` | No |
| Feature extraction (primary) | Regex + plausibility bands | No |
| Fields regex left empty | `client.models.generate_content()` | **Yes** |
| CV oxidation/reduction peaks still missing | Gemini **vision** on the CV figure page | **Yes** |
| Unit conversion & derived columns | Plain Python math | No (by rule) |

`llm_usage_summary()` prints exactly how many calls and tokens were spent — quote it
in your report to substantiate the claim.

---

## 2. Open the notebook

### Option A — Google Colab (recommended)

1. Go to <https://colab.research.google.com> -> **File -> Upload notebook**.
2. Upload `supercapacitor_extraction_pipeline.ipynb`.
3. *(Optional but useful)* **Runtime -> Change runtime type -> CPU** — no GPU needed.

Alternatively, put the file in your Google Drive and double-click it -> *Open with
Google Colaboratory*.

### Option B — Local Jupyter

```bash
cd ~/Desktop/BTP1
python3 -m venv .venv && source .venv/bin/activate
pip install jupyterlab
jupyter lab                      # then open the .ipynb
```

Cell 1 installs the pipeline's own dependencies either way.

---

## 3. Where to put your API keys

Open **Cell 2 — Authentication & Configuration**. The first three lines are the
*only* place keys live:

```python
SCOPUS_API_KEY      = "YOUR_SCOPUS_API_KEY_HERE"
ELSEVIER_INST_TOKEN = "YOUR_ELSEVIER_INST_TOKEN_HERE"
GEMINI_API_KEY      = "YOUR_GEMINI_API_KEY_HERE"
```

| Key | Where to get it | Required? |
|---|---|---|
| `SCOPUS_API_KEY` | <https://dev.elsevier.com/apikey/manage> — free, instant, 20k requests/week | Yes, for discovery + metadata |
| `ELSEVIER_INST_TOKEN` | Emailed by Elsevier support once your institution enables full-text API access. Ask your library. | Only for ScienceDirect full text |
| `GEMINI_API_KEY` | <https://aistudio.google.com/apikey> — free and instant; the free tier usually covers a few hundred papers | Only for the two fallbacks |

### Safer: use Colab Secrets instead of typing keys into the cell

1. Click the 🔑 **key icon** in the Colab left sidebar.
2. Add three secrets named exactly `SCOPUS_API_KEY`, `ELSEVIER_INST_TOKEN`,
   `GEMINI_API_KEY`, and toggle *Notebook access* on for each.
3. Leave the placeholders in Cell 2 untouched — the cell detects the `YOUR_...`
   prefix and pulls the real values from Secrets automatically.

This keeps keys out of the saved `.ipynb`, which matters if you share the file or
push it to GitHub.

> **Never commit real keys.** The notebook ships with placeholders only.

### A note on the model ID

One constant in Cell 2 drives both fallbacks:

```python
GEMINI_MODEL = "gemini-3.6-flash"       # Cell 2 — drives text AND vision fallbacks
```

`gemini-3.6-flash` is cheap, fast, and perfectly able to read axis ticks off a CV
panel. Step up to `gemini-3.5-flash` if vision misreads busy multi-panel figures, or
down to `gemini-3.5-flash-lite` for the cheapest text-only gap-filling.
`gemini-2.5-flash` is still generally available if your key predates the 3.x line.

Model IDs move quickly — check <https://ai.google.dev/gemini-api/docs/models> for the
current list. A retired ID returns `404`, which fails fast and prints a pointer to
that page, so a stale default can never *silently* disable the fallback. It is one
constant; nothing else changes.

### Thinking

Gemini models reason before answering, and those thinking tokens come out of the same
`max_output_tokens` budget as the reply — starve it and the call returns nothing at
all. Two things guard against that:

```python
GEMINI_THINKING   = "minimal"   # Cell 2
LLM_MAX_TOKENS    = 4000        # deliberately generous; you pay only for what is produced
VISION_MAX_TOKENS = 3000
```

The **type** of `GEMINI_THINKING` selects the right field for your model family — the
two families spell this differently:

| Value | Sent as | Family |
|---|---|---|
| `"minimal"` / `"low"` / `"medium"` / `"high"` | `thinking_level` | Gemini 3.x |
| `0` (disables) or any positive `int` | `thinking_budget` | Gemini 2.5 |
| `None` | *nothing* — model default | either |

Gemini 3.x flash cannot switch thinking off entirely, so `"minimal"` is as low as it
goes. If a model rejects the setting, the call is retried once without it rather than
failing, and if the budget is exhausted anyway the notebook says so explicitly instead
of returning a silently empty result.

---

## 4. Run it — step by step

| Step | Cell | What happens | Time |
|---|---|---|---|
| 1 | **Cell 1** | `pip install google-genai pymupdf4llm pdfplumber requests pandas` (+ pillow, pymupdf, lxml, gspread) | ~40 s |
| 2 | **Cell 2** | Keys + tunables. **Edit here.** | instant |
| 3 | **Cells 3.1 – 3.9** | Define all functions. Nothing hits the network yet. Run them in order. | ~2 s |
| 4 | **Cell 3.10** | **Offline self-test** — no keys, no network. Verifies the decision tree (4/4 cases) and the regex extractors on a synthetic paper. **Run this before spending any quota.** | instant |
| 5 | **Cell 3.11** | Google Sheets sink. Prints the **service-account address you must share the Sheet with**. | instant |
| 6 | **Cell 4** | The execution loop. Put your DOIs in `DOI_LIST`, or uncomment the Scopus query block. Rows appear in the Sheet live. | ~15–60 s/paper |
| 7 | **Cell 5** | Writes `supercapacitor_extracted.csv` + `screening_log.csv`, offers a browser download. | instant |
| 8 | **Cell 5b** | *(rarely needed)* bulk rewrite of the Sheet from `df`. Leave `PUSH_TO_SHEETS = False` when the live push is on — this **clears** the tab. | ~5 s |

In Colab, **Runtime -> Run all** works once Cell 2 is filled in. For a first run,
prefer stepping through so you can read the self-test output.

### Choosing the papers (Cell 4)

**Option A — paste DOIs** (default):

```python
DOI_LIST = [
    "10.1016/j.electacta.2016.01.081",
    "10.1016/j.jpowsour.2015.09.007",
]
```

**Option B — let Scopus find them.** Uncomment the block and edit the query:

```python
SCOPUS_QUERY = (
    'TITLE-ABS-KEY(("redox additive" OR "redox electrolyte" OR "redox mediator") '
    'AND (supercapacitor OR "electrochemical capacitor")) '
    'AND PUBYEAR > 2014 AND DOCTYPE(ar)'
)
hits = search_scopus(SCOPUS_QUERY, max_results=50)
DOI_LIST = [h["doi"] for h in hits]
```

Start with `max_results=5` to sanity-check cost and output, then scale up.

### Testing on a local batch of benchmark PDFs

This is the recommended way to validate the pipeline, and the **only** way that works
reliably from Colab: Elsevier's APIs are IP-authorised, so a Colab VM is "off-campus"
and ScienceDirect full text usually returns `401/403`. Feeding the notebook PDFs you
already have bypasses that entirely and costs zero Elsevier quota.

**Step 1 — pick 3–5 papers you know the answers to.** Ideally a mix that exercises
the decision tree: one EDLC + redox additive (should INCLUDE), one pseudocapacitor
with clean reversible peaks (INCLUDE), one plain supercapacitor with no additive
(should REJECT), and one battery paper (should REJECT).

**Step 2 — name each PDF after its DOI**, with every `/` replaced by `_`:

| DOI | Filename |
|---|---|
| `10.1016/j.electacta.2016.01.081` | `pdfs/10.1016_j.electacta.2016.01.081.pdf` |
| `10.1039/C5TA01890A` | `pdfs/10.1039_C5TA01890A.pdf` |

`fetch_fulltext()` checks `LOCAL_PDF_DIR` **first** and only falls back to the network
if the file is absent, so a correctly named PDF short-circuits the API entirely.

**Step 3 — upload them.** In Colab, click the 📁 folder icon in the left sidebar,
open the `pdfs` folder (Cell 2 creates it), and drag your files in. Or mount Drive:

```python
from google.colab import drive
drive.mount('/content/drive')
LOCAL_PDF_DIR = '/content/drive/MyDrive/btp_pdfs'   # re-run Cell 2's os.makedirs after this
```

Uploads to the Colab VM are wiped when the runtime recycles; Drive persists.

**Step 4 — list exactly those DOIs in Cell 4 and run it:**

```python
DOI_LIST = [
    "10.1016/j.electacta.2016.01.081",
    "10.1039/C5TA01890A",
]
```

Scopus is still called for title/authors/abstract. With no `SCOPUS_API_KEY` those
three columns come back empty and everything else still extracts from the PDF — fine
for a parser test.

**Step 5 — check the results.** Compare `supercapacitor_extracted.csv` against the
values you read yourself, and read `screening_log.csv` to confirm each paper took the
branch you expected. Then run:

```python
llm_usage_summary()     # how many Gemini calls the batch actually needed
```

Mostly-empty columns mean the regexes don't match your journals' formatting — widen
them in Cell 3.6 rather than leaning on the LLM. A high call count means the same
thing and is the signal to tune Cell 3.2's lexicons.

> **Run Cell 3.10 (the offline self-test) before any of this.** It needs no keys and
> no network, and it catches a broken decision tree in a second rather than after a
> 50-paper run.

### The loop is restartable

After every accepted paper the DataFrame is written to
`supercapacitor_extracted_partial.csv`. Re-running Cell 4 reloads that checkpoint and
skips DOIs already processed — a rate-limit crash or a closed browser tab costs you
nothing. Delete the checkpoint file to force a clean run.

### Live Google Sheets output (row-by-row)

Colab wipes `/content` when the runtime disconnects, so the CSV is not a safe home for
a long run. With `PUSH_ROWS_LIVE = True` (Cell 2) each accepted paper is appended to
your Sheet **the moment it is extracted**, and Cell 4 reads the Sheet back on startup
so a restarted run skips what is already there. The Sheet, not the CSV, is the
authoritative record.

```python
PUSH_ROWS_LIVE  = True
GSHEET_URL      = "https://docs.google.com/spreadsheets/d/<your-sheet-id>/edit"
GSHEET_WORKSHEET = ""                  # "" = first tab
GSHEET_CREDENTIALS_JSON = "your-project-1234-abcdef.json"   # any service-account key
```

**Auth, two ways.** Upload a service-account key JSON (silent, never re-prompts
mid-run) and **share the Sheet with its `client_email` as an Editor**. Running Cell
3.11 prints that exact address for you. Skipping the share is the single most common
failure: every write comes back `403` and the Sheet stays empty. The filename does
not have to match `GSHEET_CREDENTIALS_JSON` — if that exact name is missing, any
service-account `.json` in the working directory is picked up automatically. With no
key file at all, the notebook falls back to interactive Colab sign-in as you, which
needs no sharing.

A failed append is retried with the usual backoff and then *given up on* — the row
stays in the CSV and the run continues. A Sheets problem never costs you an extracted
paper.

---

## 5. The screening decision tree

Implemented exactly as specified, in regex — **no LLM in the screening path**:

```
Redox electrolyte / redox additive present?
├── NO  -> REJECT                                  "must have redox additives"
└── YES
     ├── Pure battery                        -> REJECT
     ├── Single-peak / irreversible CV        -> REJECT
     ├── EDLC            + redox electrolyte  -> INCLUDE
     ├── Pseudocapacitor + redox electrolyte  -> INCLUDE  (needs reversible ox AND red peaks)
     └── Hybrid SC       + redox electrolyte  -> INCLUDE
```

**Why screening runs twice.** Abstracts almost never quote peak potentials, so
rejecting on CV reversibility at the abstract stage would discard good papers:

- **`stage="abstract"`** — cheap pre-filter run on title + abstract. Only the *redox
  additive* and *pure battery* branches may reject. Saves a PDF download on obvious
  misses.
- **`stage="fulltext"`** — authoritative, run on Markdown + tables. All branches
  active, including single-peak / irreversible.

**Pure battery is judged carefully.** Hybrid supercapacitor papers legitimately say
"battery-type electrode", so a paper is only *pure battery* when battery language is
present **and** all supercapacitor language is absent — or when capacity is reported
solely in `mAh g⁻¹` with no `F g⁻¹` anywhere.

**Reversibility** uses three signals: an explicit "irreversible" claim, whether both
anodic and cathodic peak language appear, and the peak count. A pseudocapacitor is
re-checked *after* extraction: if neither text nor vision produced both peaks, it is
rejected per the tree.

Every decision, accepted or not, lands in `screening_log.csv` with the branch that
produced it.

---

## 6. Output schema (29 columns, in order)

`Title`, `Authors`, `Source (URL/DOI link)`, `Upper Potential Window (V)`,
`Lower Potential Window (V)`, `Voltage Window Difference (V)`, `Composite (Yes/No)`,
`Material 1`, `Material 2`, `Material 3`, `Material 4`, `Polymer Present (Yes/No)`,
`Carbon Present (Yes/No)`, `Lower Current Density (A cm-2)`,
`Higher Current Density (A cm-2)`, `Lower Scan Rate (mV s-1)`,
`Higher Scan Rate (mV s-1)`, `Lower Specific Capacitance (F g-1)`,
`Higher Specific Capacitance (F g-1)`, `Oxidation Peak Potential (V)`,
`Reduction Peak Potential (V)`, `Redox Peak Potential (V)`,
`Nature (Acidic/Basic/Neutral)`, `Electrolyte Concentration (M)`, `Electrolyte`,
`Redox Additive Concentration (M)`, `Redox Additive`, `SuperCapacitor Type`,
`Morphology`

An empty cell means *the paper never stated it* — not a parsing failure. Regex,
Gemini and vision all return `""` rather than guessing.

### Columns computed in Python, never by the LLM

```
Voltage Window Difference (V) = Upper − Lower
Redox Peak Potential (V)      = (E_ox + E_red) / 2          (formal potential E½)
Current density (A cm⁻²)      = j [A g⁻¹] × m [mg cm⁻²] × 1e-3
```

With the default `MASS_LOADING_MG_CM2 = 1.0`, **1 A g⁻¹ -> 1e-3 A cm⁻²**. Areal
values printed in the paper always win over converted gravimetric ones. If you know
the real loading for a paper, change the constant in Cell 2 — it is an assumption,
and it is the single largest source of systematic error in those two columns.

---

## 7. When Gemini is called (and how to make it never be)

**Fallback 1 — text.** After regex, `process_doi()` collects the still-empty fields
and makes **one** `client.models.generate_content()` call asking for *only those
fields*. To keep the payload small the prompt carries ±700-character excerpts around
each missing field's trigger keywords, not the whole paper. The reply is constrained
by `response_mime_type="application/json"` plus a `response_schema`, so you get
validated JSON instead of parsed prose. Schema keys are slugged
(`"Material 1"` → `material_1`) because the schema dialect dislikes spaces and
parentheses in property names, then mapped straight back onto the 29-column schema.
`Material 3`/`Material 4` are dropped from the request when the preceding slot is
empty — the paper simply has fewer components.

**Fallback 2 — vision.** Only if an oxidation or reduction peak is *still* empty. The
notebook scores pages by CV-caption density, renders the best one to JPEG, and sends
it as inline image data with the text prompt *after* the image (the documented
ordering for single-image prompts):

```python
contents = [
    types.Part.from_bytes(data=jpeg_bytes, mime_type="image/jpeg"),
    "Extract peaks...",
]
```

`render_page_jpeg()` enforces two size guards before that call: the long edge is
capped at 1568 px (Gemini tokenises images in 768 px tiles, so this keeps a CV panel
legible at roughly 2×2 tiles), and the encoded JPEG is held under **5 MB** — quality
steps down 80 → 70 → 60 → 50 first, and only if that is not enough are the dimensions
halved. Normal figure pages land around 0.5–1 MB and are never touched.

Model string for both: `"gemini-3.6-flash"` (`GEMINI_MODEL` in Cell 2 — see §3).

**Zero-cost mode.** Set both switches in Cell 2 and the pipeline never calls Gemini
at all:

```python
USE_LLM_FALLBACK    = False
USE_VISION_FALLBACK = False
```

---

## 8. Rate limits and retries

Everything network-facing goes through exponential backoff with jitter
(`2, 4, 8, 16, 32 s`, `MAX_RETRIES = 5`):

- **HTTP** (`http_get_with_backoff`) retries `429` and `5xx`; fails fast on
  `401 / 403 / 404` — retrying an auth failure only burns quota.
- **Gemini** (`gemini_call_with_backoff`) retries `408 / 429 / 5xx` and connection
  errors; surfaces `400 / 401 / 403 / 404` immediately — retrying a bad key or an
  unknown model ID only wastes time.
- `REQUEST_DELAY_S = 1.0` adds a politeness pause between papers.

Per-DOI exceptions are caught and logged, so one bad paper never kills the run.

---

## 9. Troubleshooting

| Symptom | Cause & fix |
|---|---|
| `no full text: not entitled / off-campus` | Elsevier APIs are **IP-authorised**. A Colab VM is off-campus. Run on campus/VPN, **or** download the PDF manually and save it as `pdfs/<doi with / replaced by _>.pdf` — e.g. `pdfs/10.1016_j.electacta.2016.01.081.pdf`. `fetch_fulltext()` checks that folder first. |
| `401` / `403` from Scopus | Key not activated yet (can take a few minutes), or the request came from an unregistered IP. |
| `Scopus returned no metadata` | DOI not indexed in Scopus, or the key is wrong. |
| Too many `REJECT: no redox electrolyte` | Your species isn't in the lexicon. Add it to `REDOX_ADDITIVES` in Cell 3.2 — that dictionary is the intended tuning knob and costs zero tokens. |
| `Material 1..4` look wrong | Ranking is by mention frequency. Add surface forms to `MATERIALS` (Cell 3.2). |
| Gemini gets called for almost every field | Regex isn't matching your journal's formatting. Print `normalize_text(text)[:3000]` for one paper and widen the unit regexes in Cell 3.1. |
| Current densities off by ~1000× | `MASS_LOADING_MG_CM2` is an assumption. Set it to the paper's real areal loading. |
| `ModuleNotFoundError: fitz` | Re-run Cell 1; if local, `pip install pymupdf` (not `fitz`). |
| Google Sheets auth fails locally | Colab auth only works on Colab. Locally, create a service account, enable the Sheets + Drive APIs, save the key as `service_account.json`, and share the sheet with the service account's `client_email`. |

---

## 10. What was verified before hand-off

- The `.ipynb` is valid `nbformat` 4 JSON — 32 cells, 15 code cells, all parse.
- Every code cell compiles under Python 3 (`!pip` magics excluded, as Jupyter handles those).
- The Gemini fallback module was exercised offline against a stubbed SDK: schema-key
  slugging is collision-free across all 22 fallback columns, the JSON parser handles
  plain / fenced / empty / non-JSON replies, the vision call sends image-then-text
  with `mime_type="image/jpeg"`, out-of-range peak potentials are rejected, a `429`
  is retried and a `400` fails fast.
- The thinking control was verified across both model families: a string `GEMINI_THINKING`
  produces `thinking_level`, an integer produces `thinking_budget`, `None` sends
  neither. When a model rejects the setting the call is retried without it and the
  fallback still returns its answer; an unknown `GEMINI_MODEL` raises a `404` that
  names the model and links the model list; an exhausted token budget prints what to
  raise instead of returning a silently empty result.
- A static cross-reference of every code cell found **no undefined names** and nothing
  used at module level before the cell that defines it — so *Runtime -> Run all* is safe.
- No API keys are hardcoded; the `YOUR_..._HERE` placeholders are intact.
- The 5 MB image guard was replayed against a stub image: a typical 1568 px figure page
  is left untouched, a dense scan is fixed by the quality step-down alone, and a
  pathological 150 MB page converges in 3 halvings. The loop provably terminates.
- The offline self-test runs clean: **4/4 decision-tree cases** correct (EDLC+KI ->
  INCLUDE, no-additive -> REJECT, pure battery -> REJECT, irreversible CV -> REJECT)
  and **20/20 extracted fields** match expected values on a synthetic paper,
  including the unit conversion `0.5–10 A g⁻¹ -> 5e-4–1e-2 A cm⁻²` and
  `E½ = (0.42 + 0.31)/2 = 0.365 V`.

Not verified, because it needs your credentials: live Scopus / ScienceDirect calls,
the two Gemini fallbacks against the real API, and the Google Sheets push. Run Cell 3.10 first, then a
2–3 DOI batch, before launching a large corpus.

---

## 11. Extending it

- **New redox species / electrolyte / material / morphology** -> add a line to the
  matching dictionary in Cell 3.2. No other change needed; the patterns recompile
  from the dictionaries.
- **New output column** -> append to `SCHEMA_COLUMNS` (Cell 3.1), write its regex
  extractor in Cell 3.6, and add trigger keywords to `FIELD_KEYWORDS` (Cell 3.8) so
  the fallback can target it.
- **Different mass loading per paper** -> `apply_unit_math()` accepts an override;
  pass a per-DOI loading dict from the Cell 4 loop.
