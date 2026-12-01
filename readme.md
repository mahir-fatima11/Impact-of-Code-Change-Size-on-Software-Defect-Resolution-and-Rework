# Impact of Code Change Size on Software Defect Resolution and Rework

## Topic

This project studies whether the size of a code change affects how quickly a software defect is resolved and whether the fix later needs rework. The analysis uses the open-source [pandas-dev/pandas](https://github.com/pandas-dev/pandas) repository as a real-world case study.

## Problem Statement

Large code changes may be more difficult to understand, review, test, and repair. However, the relationship between change size, defect-resolution time, and rework is not always clear. This project addresses two questions:

1. Does a larger bug-inducing change increase the time required to resolve a defect?
2. Are larger changes more likely to require additional fixes after the original defect fix?

## How the Problem Is Solved

The pipeline collects closed GitHub issues labeled **Bug**, their related pull requests, and the commits that closed them. It then:

- Clones and indexes the repository’s Git history.
- Applies the SZZ algorithm through PyDriller to identify likely bug-inducing commits.
- Filters out trivial, excessively large, and tangled changes.
- Measures lines added, lines deleted, code churn, files changed, and diff hunks.
- Calculates defect-resolution time from both commit and issue timestamps.
- Detects file-level, line-level, and bug-fix rework within 14- and 50-day windows.
- Uses statistical analysis, regression, logistic models, and cross-validation to examine the research questions.

The main outputs are cleaned CSV datasets, filter statistics, statistical results, and figures in `pandas_out/`.

## Limitations

The results are based mainly on one project, so they may not generalize to other languages, teams, or development processes. SZZ can incorrectly identify the cause of a defect, while GitHub labels and issue links may be incomplete or inconsistent. Rework is observed only within fixed time windows and may miss changes made outside the repository or after the observation period. The study also identifies associations, not definite causal relationships.

## Future Improvements

Future work could validate the method across multiple repositories and programming languages, combine SZZ with newer defect-localization techniques, and use code complexity, review effort, test coverage, and developer experience as additional variables. Longer observation windows, stronger causal methods, and a real-time risk-prediction tool could further improve the study.
