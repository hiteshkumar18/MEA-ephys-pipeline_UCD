# Importing an outside result in place of one stage (draft, opt-in)

A draft for review: nothing changes for existing invocations. It lets a run
take a cleaned recording, a Kilosort4 sorting, tidied units or reports made
outside this pipeline (for example by MEA-Analysis on the lab's MEA Bench) in
place of one of its stages, and continue with this pipeline's own stages and
checks.

## Why

The MEA Bench lets people combine steps of both pipelines per run. Going from
this pipeline to MEA-Analysis needs nothing here: SpikeInterface reads a
bundle's recording, sorting and analyzer directly. The other direction does:
each stage takes only a sealed predecessor bundle, and the boundary requires
the stage's own completion records and history. An import stage gives that
direction an honest, verified entry.

## What it adds

| Stage | Stands in for | Takes | Writes (as that stage) |
|---|---|---|---|
| `import_prepared` | `preprocessing` | raw input as `preprocessing` does + `--import_path` (a SpikeInterface recording folder or JSON) | `preprocessed_<rec>/`, `binary_<rec>.json`, `preprocessed_<rec>.json`, `preprocessedviz_<rec>.json`, `data_process_preprocessing_<rec>.json` |
| `import_sorted` | `sorting` | a prepared bundle (`--input_bundle`) + `--import_path` (a Kilosort4 SpikeInterface sorting folder with its `spikeinterface_log.json`) | `spikesorted_<rec>/` (with the sorter log), `data_process_spikesorting_<rec>.json` |
| `import_analyzed` | postprocessing and curation (`analysis`) | a sorted bundle + `--import_path` (a folder with `analyzer/`, a SpikeInterface SortingAnalyzer with quality metrics, template metrics, templates and unit locations, and `curation.json`, `{"kept": [unit ids], "rule": "..."}`) | `postprocessed_<rec>.zarr` (the analyzer on the bundle's prepared recording), `data_process_postprocessing_<rec>.json`; `qc_<rec>.npy` (the outside curation's decision), `unit_classifier_<rec>.csv` (every unit `sua`, probability 1.0, as `capsules/curation` labels its own units while its UnitRefine classifiers are switched off), `data_process_curation_<rec>.json`. Then this pipeline's visualization and results collector, unchanged |
| `import_reported` | `reporting` | an analyzed bundle + `--import_path` (the outside report folder: `spike_times.npy`, `network_results.json`, its other files) | `reports/<rec>/` (the outside report files, its `spike_times.npy`, a `report_summary.json`), `bursts/<rec>/` (its burst files; `network_results.json` gains `burstlets`, the name this pipeline uses for MEA-Analysis's `burst_fragments`, and `status`) |

The existing boundaries (`PACK_PREPARED`, `PACK_SORTED`, `PACK_ANALYZED`,
`PACK_REPORTED`, their verifiers) pack and check the result unchanged, under
their own aliases so an import can run in one launch with the stages after it.
Then the next stage continues as usual: `--stage sorting` after
`import_prepared`, `analysis` after `import_sorted`, `reporting` after
`import_analyzed`, `export` after `import_reported`.

Starting from a recording read outside this pipeline needs no import stage:
the dispatcher's own SpikeInterface loader reads it (`--params_file` with a
`job_dispatch` section: `"input": "spikeinterface"`, `"spikeinterface_info"`: how to read it, inline or as a JSON file, given the
saved recording as the unit's input).
The MEA Bench uses this when MEA-Analysis reads the Maxwell file, saved as
a raw binary file with its probe (`"reader_type": "binary"`, `"probe_paths"`):
the dispatch boundary refuses SpikeInterface folder files (`binary.json`,
`si_folder.json`) in its source. For such a recording the results collector
now also re-points `file_paths` (a binary recording's list of files) as it
does `file_path` and `folder_path`; recordings read from NWB are unchanged.

Files: `capsules/import_outside/code/run_capsule.py` (the capsule),
`pipeline/modules/import_outside.nf` (processes `import_prepared`,
`import_sorted`), `pipeline/stages.nf` (`MEA_IMPORT_PREPARED`,
`MEA_IMPORT_SORTED`), `pipeline/main_stages.nf` (stage names, `--import_path`,
`--import_producer`, per-row `"import"` in a units file),
`pipeline/settings.nf` (the processes' options; each records its producer
location under the role it stands in for). `MEA_IMPORT_ANALYZED` and
`MEA_IMPORT_REPORTED` (`pipeline/stages.nf`) reuse the visualization, results
collector, packers and verifiers under their own aliases.

## What is checked

- The capsule: the outside recording has the dispatched recording's frames and
  sampling frequency; the outside sorting was made by Kilosort4 (the sorted
  boundary accepts no other sorter), its spikes lie inside the prepared
  recording, its sampling frequency matches; the outside analyzer has the
  extensions the analyzed boundary and the reports read, and matches the
  prepared recording (channels by name and order, frames, rate, sample type,
  positions: the NWB export finds each unit's channels by those names); the curation
  keeps only units the analyzer has; the reported spike times are the bundle
  analyzer's own trains, unit for unit and spike for spike, and the burst
  result counts the same units.
- The boundary, unchanged: completion records, frame counts, rates, sorter log,
  spike bounds, scientific fingerprints and the whole stage history.
- The outside result is copied into the stage's results, never referenced, so
  bundles stay self-contained and portable.

## Provenance

Each completion record names the import: `name` "Imported ephys preprocessing",
"Imported spike sorting", "Imported ephys postprocessing" or "Imported
curation", `code.parameters.imported_from` (the outside path),
`code.parameters.imported_producer` (`--import_producer`), and notes that begin
with "Imported". An imported report's `report_summary.json` carries
`imported_from`, `imported_producer` and such a note. `stage_provenance` names
the process (`import_prepared`, `import_sorted`, `import_analyzed` and
`import_curated`, `import_reported`). A bundle never hides that a stage ran
elsewhere.

## Tested on real data (2026-12-16)

On the MEA Bench's test bench, one real organoid well (Maxwell MaxTwo, 183
channels, 300 s) on labtower1, with this branch as the bench's Nextflow root
and the stages unchanged otherwise:

| Run | What was imported | Then | Checks passed |
|---|---|---|---|
| I1 | MEA-Analysis's cleaned recording (`import_prepared`) | `sorting`, `analysis` | import_prepared, prepared, sorting, analysis |
| I2 | MEA-Analysis's cleaned recording and its Kilosort4 sorting (`import_prepared`, `import_sorted`) | `analysis`, `reporting` | import_prepared, import_sorted, analysis, reporting |
| I3 | MEA-Analysis's Kilosort4 sorting of this pipeline's cleaned recording (`import_sorted`) | `analysis` | preprocessing, import_sorted, analysis |

Each bundle's records name the import ("Imported ephys preprocessing",
"Imported spike sorting", producer "MEA Orchestration (MEA-Analysis)"); the
de-duplication, curation and later stages ran as for this pipeline's own
results.

## Not covered

- A unit classifier: none runs on imported units, as none runs on this
  pipeline's own (its UnitRefine classifiers are commented out in
  `capsules/curation`); both are labelled `sua`, 1.0.
- Several recordings per unit: the outside folder holds one subfolder per
  recording, named after it (handled, not yet run on real data; the runs above
  had one recording per unit).
- Only checked with Nextflow 26.04.6 (not the NERSC 23.08.0-edge path).

## Example

```bash
nextflow -C "$MEA_STAGE_CONFIG" run pipeline/main_stages.nf --stage import_prepared \
  --unit_id u1 --ecephys_path /data/nwb-session --import_path /data/outside/recording \
  --import_producer "MEA-Analysis 41c05b9" --results_path /data/results ...
nextflow -C "$MEA_STAGE_CONFIG" run pipeline/main_stages.nf --stage sorting \
  --unit_id u1 --input_bundle /data/results/preprocessing/bundles/u1.prepared ...
```
