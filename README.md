# Multimodal RCA Engine

Code and results for the paper *Auditing Multimodal Root Cause Analysis for Cloud and Microservice Systems: Label Leakage, Negative Controls and Evaluation Protocols*.

The engine detects anomalous telemetry windows from metrics, logs and dashboard images, classifies the fault, explains the detector with SHAP and drafts a remediation with a language model. The paper audits this engine: it removes label leakage, adds negative controls for the image modality and compares evaluation protocols on synthetic and public data (LogHub BGL, HDFS, OpenStack; RCAEval RE2).

Archived release: [doi.org/10.5281/zenodo.23837822](https://doi.org/10.5281/zenodo.23837822)

## Repository layout

| Path                   | Content                                                                           |
| ---------------------- | --------------------------------------------------------------------------------- |
| `configs/`           | Layer and fault scenario catalogue (11 layers, 22 scenarios)                      |
| `dataset_generator/` | Synthetic generator: metric series, log sessions, dashboards, labels              |
| `models/`            | Feature extraction, detectors and classifiers, Gemini and vision-model interfaces |
| `experiments/`       | One script per experiment of the paper; `common.py` holds shared helpers        |
| `results/revision/`  | Result files (CSV) behind every table and figure                                  |
| `examples/`          | Small demos of the language and vision layers                                     |

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows; use `source .venv/bin/activate` elsewhere
pip install -r requirements.txt
cp .env.example .env            # only needed for the Gemini demos
```

The language-model benchmark uses [Ollama](https://ollama.com) with `llama3.2:1b`, `mistral:7b` and `nomic-embed-text`; the vision experiment uses `llava:7b`.

## Data

* **Synthetic corpus** (10,000 samples): `python -m dataset_generator.generate --total 10000 --anomaly-ratio 0.5`, written to `data/multimodal_dataset/`.
* **LogHub** (BGL, HDFS, OpenStack): download from [github.com/logpai/loghub](https://github.com/logpai/loghub) into `data/raw/`.
* **RCAEval RE2-OB**: download from [github.com/phamquiluan/RCAEval](https://github.com/phamquiluan/RCAEval) into `data/rcaeval/RE2-OB_raw/RE2-OB/`.

## Reproducing the paper

Run the scripts from `experiments/`. Each writes its CSV files to `results/revision/`.

| Paper section                                                       | Script                                                                                         |
| ------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| Leakage audit, detectors, fault classification, unseen faults, SHAP | `run_tabular.py`, `run_detector_details.py`                                                |
| Image modality and fusion                                           | `run_visual.py`                                                                              |
| Negative controls (raw series, clean statistics)                    | `run_series_control.py`, `run_noise_sensitivity.py`, `run_cmc_revision.py`               |
| Vision-language models on sanitized dashboards                      | `run_llava_sanitized.py`                                                                     |
| Language-model benchmark                                            | `run_llm_benchmark_v2.py llama3.2:1b,mistral:7b 5`                                           |
| LogHub within-dataset detection and BGL protocols                   | `run_real_logs.py`, `run_bgl_protocols.py`, `run_bgl_rolling.py`, `run_bgl_novelty.py` |
| RCAEval external check                                              | `run_rcaeval.py`, `run_rcaeval_controls.py`                                                |
| Training time and latency                                           | `run_cmc_timing.py`                                                                          |
| Figures and numbers                                                 | `make_cmc_figures.py`, `make_cmc_numbers.py`                                               |

Experiments use five seeds and run on CPU. The image network and the language-model benchmark take the longest (tens of minutes to a few hours).

## License

Released for research and educational use.
