# Local RAG System with Hybrid Search & Retrieval Evaluation

Question answering over a local document collection (PDF / TXT / CSV), where every design
choice is picked by a **benchmark** rather than by preference.

Runs entirely on your own GPU — **no per-query API cost.**

**Tech stack:** Python · LangChain · ChromaDB · BM25 · Hugging Face Transformers · PyTorch · BGE-M3 · Gemma 3 4B

---

## What it does

1. Loads whatever PDF / TXT / CSV files are in `data/`
2. Benchmarks **3 chunking strategies** — fixed-size, recursive, semantic — on **Recall@5**
3. Compares **dense** vs. **hybrid (BM25 + dense)** vs. **hybrid + cross-encoder reranking**
4. Answers with a locally served **4-bit quantized Gemma 3 4B**
5. Scores **accuracy**, **faithfulness**, **abstention rate** and **p50/p95 latency**
6. Prints resume bullets built from the measured numbers

| Component | Choice | Why |
|---|---|---|
| Embeddings | `BAAI/bge-m3` | 8k context, multilingual, strong retrieval benchmarks |
| Vector store | ChromaDB | cosine similarity over dense vectors |
| Sparse retrieval | BM25 | catches exact IDs and part numbers dense vectors blur |
| Fusion | Reciprocal Rank Fusion | combines ranks, not incomparable raw scores |
| Reranker | `BAAI/bge-reranker-base` | cross-attention precision pass over 20 candidates |
| Generator | `google/gemma-3-4b-it`, 4-bit NF4 | fits a free T4, costs nothing per query |

---

## Results

**No metric in this project is hardcoded.** Run the notebook — the last cell computes every
number, prints your resume bullets, and writes `metrics.json`.

Paste the printed bullets here after your run, and commit `metrics.json` alongside them. A
generated metrics file is far more convincing to an interviewer than numbers typed into a
README.

---

## Setup

**Requirements:** NVIDIA GPU with ~10 GB VRAM (Colab's free T4 works), and a Hugging Face
account.

**1. Get access to Gemma.** `google/gemma-3-4b-it` is a gated repo. Accept the license on its
[model page](https://huggingface.co/google/gemma-3-4b-it), then create a **read** token at
[hf.co/settings/tokens](https://huggingface.co/settings/tokens).

**2. Install.**

```bash
python -m venv .venv && source .venv/bin/activate

pip install -U langchain langchain-community langchain-huggingface langchain-chroma \
  langchain-experimental chromadb sentence-transformers rank-bm25 \
  transformers accelerate bitsandbytes pypdf pandas numpy jupyter

export HF_TOKEN=hf_your_token_here
```

On Colab, skip this — the first cell installs everything. Put the token in **🔑 Secrets** as
`HF_TOKEN` and set **Runtime → Change runtime type → T4 GPU**.

**3. Add your documents.**

```
data/                 # any number of .pdf / .txt / .csv files
eval_set.json         # your hand-labeled questions
```

**4. Run all cells.** Roughly 20–30 minutes, mostly model downloads and the evaluation loop.

---

## The evaluation set

This is the part that makes the project real, and the part you cannot fake. `eval_set.json`
is a list of questions you label by hand:

```json
[
  {
    "question": "What is the support SLA in hours for the Orion Gripper?",
    "gold_answer": "8 hours",
    "evidence": "The support SLA for the Orion Gripper is 8 hours.",
    "source_file": "orion_gripper.pdf"
  }
]
```

| Field | Used for |
|---|---|
| `evidence` | **Recall@5** — the exact sentence that must be retrieved |
| `gold_answer` | **Accuracy** — objective substring check, no judge required |
| `source_file` | grouping failures during error analysis |

Aim for 30–50 questions; it takes a couple of hours. Scoring on the *evidence sentence* rather
than on "did we get the right file" is deliberate: it is a stricter bar, and it is what
punishes a chunking strategy that cuts answer sentences in half.

Before computing anything the notebook validates the labels — the evidence must still be
findable in its source document after loading (catching PDF-extraction damage), and the gold
answer must appear inside the evidence (catching questions that could never score correct).

---

## Pipeline

```
data/  (any number of PDF / TXT / CSV)
   │
   ├─ chunking benchmark ──► fixed │ recursive │ semantic  → Recall@5 picks the winner
   │
   ▼
winning chunks
   │
   ├─► ChromaDB + BGE-M3 ──┐
   │                       ├─► RRF fusion ─► top-20 ─► cross-encoder rerank ─► top-5
   └─► BM25 ───────────────┘
                                                    │
                                                    ▼
                            Gemma 3 4B (4-bit) + grounded prompt ─► answer
                                                    │
                                                    ▼
        accuracy · faithfulness · abstention · p50/p95 latency · error analysis
```

---

## Design decisions

**Why benchmark chunking?** Fixed-size splitting cuts wherever the character counter runs
out — often mid-sentence — so an answer can be split across two chunks and neither one
answers the question. Semantic chunking splits where consecutive sentence embeddings diverge,
i.e. at topic changes. The notebook shows the mechanism, not just the score: it counts how
many gold evidence sentences survive each strategy intact.

**Why hybrid retrieval?** Dense and sparse fail on different queries. Dense embeddings handle
paraphrase — "how long is the guarantee" matches "warranty of 24 months" with no shared words.
BM25 handles rare exact tokens like part numbers, which dense models embed almost identically
to one another. Fusing the two takes the union of two independent failure modes.

**Why a cross-encoder reranker?** A bi-encoder embeds query and document separately and never
compares them directly: fast, because document vectors are precomputed, but approximate. A
cross-encoder runs `[query, document]` through one transformer with full cross-attention —
much more accurate, far too slow to run over the whole corpus. So the pipeline fetches 20
candidates cheaply and reranks to 5 expensively.

**Why does reranking not improve recall?** It cannot — it reorders a fixed candidate set. It
improves precision, pushing the right chunk into the top-5 window the LLM actually reads,
which is why its effect appears in faithfulness instead.

**Why 4-bit quantization?** Gemma 3 4B needs ~8.6 GB in bf16, which does not fit on a free T4
alongside the embedding model and the reranker. NF4 stores the weights in 4 bits (~2.5 GB) and
dequantizes per layer at compute time. Quality loss is small here because the model copies
facts out of the retrieved context rather than recalling them from its own parameters.

**Why run locally?** The evaluation loop is hundreds of generations per run. On a hosted API
every re-run costs money, which quietly discourages the experimentation the project is about.

---

## Known limitations

Stated deliberately — an interviewer will find them, and naming them first is the stronger
position.

- **The faithfulness judge is not independent.** It is the same local model that wrote the
  answer, so it is biased toward approving itself and the absolute value is optimistic. It is
  still valid for *comparing* configurations, since both are scored by the same biased judge.
  Fix: an independent judge model, or an NLI entailment model.
- **Abstention is tracked separately**, because a model that always replies `NOT_FOUND` would
  score perfectly faithful and be useless. Read faithfulness next to the abstention rate.
- **Small eval sets make small differences meaningless.** The notebook prints how many
  questions each strategy fixed and broke; if the net is under about 5, report the strategies
  as comparable rather than claiming a winner.
- **Accuracy is substring matching**, so it undercounts correct answers phrased differently.
- **No multi-hop questions** — every gold answer lives in a single chunk. Handling those needs
  query decomposition or iterative retrieval.

## Roadmap

1. Independent judge model — the weakest measurement in the project.
2. A larger evaluation set to tighten confidence intervals.
3. Tune the hybrid retrieval weights on a dev split instead of leaving them at 0.5/0.5.
4. Query rewriting for multi-hop questions.
5. Table-aware PDF parsing for documents where the answer lives in a table.
