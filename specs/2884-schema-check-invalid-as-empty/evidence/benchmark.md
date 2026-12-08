# Benchmark comparison (T049, SC-006)

SC-006 requires ingest throughput on conformant input, and query time on the benchmark, to be within the
benchmark's noise of the build before this feature.

## Builds and runs

| Label | Build                                                                                                                                                                      | Build run   |
| ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- |
| base  | `release/11.0.0` at `d710dbf080`. Its library code is that of `e1d4f1b998`, the release commit merged into `issue/2884`; later release commits touch only the site and CI. | 47993267257 |
| feat  | `issue/2884` library code at `fd4a767453`, the head of slice 3                                                                                                             | 48016412704 |

The Benchmark workflow ran twice for each build, each pair at the same time on separate GitHub runners:

| Pair | base run    | feat run    |
| ---- | ----------- | ----------- |
| 1    | 48023359374 | 48023379952 |
| 2    | 48030216844 | 48030238224 |

Scores are JMH sample-mode means in ms/op, lower is better. Δ is feat against base within a pair. The
workflow writes two result files, and each has a table below.

## Results

### `benchmark-<commit>.json`

| Benchmark                     | Pair 1 base | Pair 1 feat | Pair 1 Δ | Pair 2 base | Pair 2 feat | Pair 2 Δ |
| ----------------------------- | ----------: | ----------: | -------: | ----------: | ----------: | -------: |
| `encodeCondition`             |       241.0 |       189.4 |   -21.4% |       361.6 |       269.9 |   -25.3% |
| `encodeEncounter`             |       491.3 |       392.7 |   -20.1% |       832.8 |       586.3 |   -29.6% |
| `encodeObservation`           |      2024.8 |      1605.3 |   -20.7% |      3226.8 |      2310.1 |   -28.4% |
| `encodePatient`               |       115.6 |        88.0 |   -23.9% |       166.8 |       134.8 |   -19.2% |
| `encodeQuestionnaireResponse` |       386.3 |       300.8 |   -22.1% |       631.7 |       417.6 |   -33.9% |

### `benchmark-<commit>-reference.json`

| Benchmark                              | Pair 1 base | Pair 1 feat | Pair 1 Δ | Pair 2 base | Pair 2 feat | Pair 2 Δ |
| -------------------------------------- | ----------: | ----------: | -------: | ----------: | ----------: | -------: |
| `decodeCondition`                      |       654.2 |       505.3 |   -22.8% |      1169.5 |       773.4 |   -33.9% |
| `decodeEncounter`                      |      1173.7 |      1105.8 |    -5.8% |      2109.5 |      1737.8 |   -17.6% |
| `decodeObservation`                    |      3876.2 |      3436.2 |   -11.4% |      6236.9 |      4773.6 |   -23.5% |
| `decodePatient`                        |       393.8 |       307.3 |   -22.0% |       720.9 |       463.7 |   -35.7% |
| `decodeQuestionnaireResponse`          |      2510.4 |      1933.7 |   -23.0% |      3215.6 |      2704.2 |   -15.9% |
| `encodeCondition`                      |       342.3 |       279.7 |   -18.3% |       624.6 |       433.7 |   -30.6% |
| `encodeEncounter`                      |       696.7 |       570.5 |   -18.1% |      1298.8 |       922.6 |   -29.0% |
| `encodeObservation`                    |      2501.1 |      2185.6 |   -12.6% |      4736.8 |      3272.3 |   -30.9% |
| `encodePatient`                        |       162.5 |       140.2 |   -13.7% |       250.7 |       194.9 |   -22.2% |
| `encodeQuestionnaireResponse`          |       753.8 |       692.7 |    -8.1% |      1206.8 |       939.7 |   -22.1% |
| `executeConditionFlat`                 |        93.9 |       113.8 |   +21.2% |       164.7 |       133.4 |   -19.0% |
| `executeEncounterFlat`                 |       152.1 |       148.2 |    -2.6% |       269.4 |       203.8 |   -24.3% |
| `executePatientAddresses`              |        34.0 |        28.9 |   -15.2% |        60.1 |        39.6 |   -34.1% |
| `executePatientAndContactAddressUnion` |        45.6 |        46.9 |    +2.8% |        76.8 |        63.7 |   -17.1% |
| `executePatientDemographics`           |        35.8 |        38.2 |    +6.5% |        64.3 |        40.1 |   -37.7% |
| `executeQuestionnaireResponseFlat`     |      1275.6 |       934.3 |   -26.8% |      1651.8 |      1376.2 |   -16.7% |
| `executeUsCoreBloodPressures`          |       734.9 |       567.3 |   -22.8% |      1077.5 |       825.4 |   -23.4% |
| `planConditionFlat`                    |       171.4 |       122.5 |   -28.6% |       263.3 |       216.3 |   -17.8% |
| `planEncounterFlat`                    |       183.5 |       136.3 |   -25.7% |       271.4 |       226.8 |   -16.4% |
| `planPatientAddresses`                 |       159.1 |       113.6 |   -28.6% |       223.8 |       195.0 |   -12.9% |
| `planPatientAndContactAddressUnion`    |       178.5 |       125.1 |   -29.9% |       244.0 |       224.9 |    -7.8% |
| `planPatientDemographics`              |       190.6 |       135.3 |   -29.0% |       246.5 |       222.8 |    -9.6% |
| `planQuestionnaireResponseFlat`        |       285.2 |       211.7 |   -25.8% |       440.2 |       303.1 |   -31.1% |
| `planUsCoreBloodPressures`             |       345.0 |       287.9 |   -16.6% |       525.8 |       366.6 |   -30.3% |

## Findings

- **Run-to-run noise is large.** The same base build was slower in pair 2 than in pair 1 by +28% to +89%,
  depending on the benchmark.
- **Within each pair, feat was faster on almost every benchmark**, by a median of −20.7% in pair 1 and
  −23.5% in pair 2, over all 29 benchmarks.
- **Three results were slower in pair 1**: `executeConditionFlat` (+21.2%),
  `executePatientDemographics` (+6.5%) and `executePatientAndContactAddressUnion` (+2.8%). Each was
  faster in pair 2 (−19.0%, −37.7% and −17.1%), so none is a consistent slowdown.

## Conclusion

No regression is seen, so SC-006 is met. The consistent speed-up of feat is not explained, and the
allocation of runners may account for part of it, so it is not claimed as an improvement.
