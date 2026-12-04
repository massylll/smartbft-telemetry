# Methodology Notes

## Experimental structure

Every episode follows a fixed temporal pattern. The system is first restored to a clean state and subjected to a warm-up load. A single fault drawn from the taxonomy is then injected for a controlled active period. Finally the injected impairment is removed and the system is observed during a post period. Telemetry is collected continuously from all orderers throughout these phases. Labels are assigned by the experimental controller according to the injected behaviour; they are never derived from the metric streams themselves.

## Control of leakage and confounding

Cross-validation is performed with grouping by episode identifier, thereby preventing information from one experimental run from influencing the evaluation of another. Feature vectors are assembled only after recovery and hygiene checks have completed. Indicators of replica role (leader versus validator) and of scrape success are retained, enabling subsequent analyses to stratify or condition on these factors. Temporal windows are explicitly annotated as pre, active or post.

## Dataset construction

At the conclusion of each campaign the raw metric streams undergo an automated audit that verifies successful injection, successful recovery, adequate scrape coverage and the absence of residual network impairments. Only those episodes that satisfy all hygiene criteria are retained. The released feature matrices are densified; the versions published here exhibit between 99 % and 100 % unique vectors.

## Classification setting

The accompanying evaluation scripts support binary detection of any fault against the normal class, multi-class identification of the eight fault types, systematic ablation of role and resource-level features, and the computation of permutation baselines. All reported performance figures are obtained under GroupKFold partitioning on episode identity.
