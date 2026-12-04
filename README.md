# SmartBFT Fault Telemetry

A controlled fault-injection framework and associated telemetry datasets for the empirical study of SmartBFT, the Byzantine fault-tolerant ordering service of Hyperledger Fabric.

**Author:** Massyl Benarab  
**Period:** October–November 2026

## Abstract

This repository releases the experimental artefacts of an independent research effort aimed at producing high-quality, leakage-controlled telemetry of SmartBFT under a systematic taxonomy of crash and Byzantine faults. The work comprises three complementary components: an end-to-end orchestration pipeline that injects faults, recovers the system and records high-resolution metrics; two densified multi-view datasets covering 164 carefully validated episodes; and a suite of evaluation scripts that support leakage-aware statistical classification. The primary objective is to enable rigorous analysis of consensus behaviour while mitigating common sources of experimental bias, including role confounding, scrape failures and temporal leakage across episodes.

## Fault Taxonomy

Faults are organised into eight mutually exclusive classes. Each class is realised by one or more concrete injection mechanisms and may target either the proposer or a validator role.

| Class                     | Description                                      | Injection mechanism                |
|---------------------------|--------------------------------------------------|------------------------------------|
| Normal                    | Absence of injected fault                        | —                                  |
| Failure-stop              | Permanent process termination                    | container stop                     |
| Crash                     | Temporary process suspension                     | container pause                    |
| Omission                  | Message loss or selective dropping               | netem loss / iptables              |
| Timing                    | Artificial increase in message delay             | netem delay / gate                 |
| Incorrect computation     | Corruption of proposal content                   | witness gate                       |
| Authenticated Byzantine   | Equivocation through conflicting signed messages | witness gate                       |
| Byzantine                 | Resource exhaustion via connection flooding      | connection flood                   |

Experiments were conducted on network sizes of four, seven and ten orderers.

## Datasets

Two complementary views of the same experimental campaigns are provided in the `datasets/` directory.

- **replica_local_telemetry.csv.gz**  
  Per-replica records. Each row describes the state of a single orderer during a given phase of an episode.  
  Dimensions: 38 440 rows × 26 columns; 164 episodes; zero duplicate rows; approximately 99.1 % unique feature vectors.

- **network_shared_telemetry.csv.gz**  
  Network-wide aggregation that includes global, dispersion and representative features.  
  Dimensions: 3 844 rows × 87 columns; 164 episodes; zero duplicate rows; 100 % unique feature vectors.

Ground-truth labels are assigned exclusively by the experimental controller and are never inferred from the collected metrics. Explicit period markers (pre, active, post) allow temporal stratification.

### Design principles

Labels originate solely from the controller. Feature construction is performed only after recovery and hygiene verification. Cross-validation is grouped by episode identity in order to prevent temporal leakage. Indicators of scrape success and replica role are retained so that subsequent analyses may condition on them.

## Code

| Script                | Purpose                                                                 |
|-----------------------|-------------------------------------------------------------------------|
| `scripts/campaign.py` | Orchestration of discovery, pre-flight checks, calibration, episode execution and campaign audit |
| `scripts/validity.py` | Dataset validity assessment, feature ablations, per-class metrics and permutation baselines |
| `scripts/evaluate.py` | Leakage-aware evaluation using linear and quadratic discriminant analysis under GroupKFold |

Every source file begins with the single attribution line:

```python
# Massyl Benarab
```

## Reproduction

```bash
# Validity and ablation analysis (replica-local view)
export DL_GZ=datasets/replica_local_telemetry.csv.gz
python scripts/validity.py

# Classification evaluation (network-shared view)
python scripts/evaluate.py
```

Outputs are written to the `results/` directory.

## Repository layout

```
smartbft-telemetry/
├── LICENSE
├── README.md
├── datasets/
│   ├── replica_local_telemetry.csv.gz
│   └── network_shared_telemetry.csv.gz
├── scripts/
│   ├── campaign.py
│   ├── validity.py
│   └── evaluate.py
├── results/
└── docs/
    └── methodology.md
```

## Citation

If these artefacts prove useful, please cite them as follows:

```bibtex
@misc{benarab2026smartbft,
  author       = {Massyl Benarab},
  title        = {SmartBFT Fault Telemetry: Controlled Injection Campaigns and Leakage-Aware Datasets},
  year         = {2026},
  howpublished = {Independent research},
  note         = {Available at https://github.com/massylll/smartbft-telemetry}
}
```

## Licence

This work is released under the MIT Licence. See the file `LICENSE` for the full text.
