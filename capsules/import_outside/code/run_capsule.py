"""Import a cleaned recording or a Kilosort4 sorting made outside this pipeline.

Opt-in (stages `import_prepared` and `import_sorted`); nothing else in the
pipeline changes. The capsule writes exactly the files the stage it stands in
for writes, so the unchanged stage boundary packs and verifies them:

  prepared  (stands in for preprocessing): for each dispatched recording,
            preprocessed_<rec>/ (the outside recording saved as binary),
            binary_<rec>.json and preprocessed_<rec>.json (both that binary),
            preprocessedviz_<rec>.json and data_process_preprocessing_<rec>.json.
  sorted    (stands in for Kilosort4): spikesorted_<rec>/ (the outside sorting
            saved as a NumpyFolder sorting, with its sorter log) and
            data_process_spikesorting_<rec>.json.
  analyzed  (stands in for postprocessing): postprocessed_<rec>.zarr (the outside
            SortingAnalyzer, on the bundle's prepared recording) and
            data_process_postprocessing_<rec>.json.
  curated   (stands in for curation): qc_<rec>.npy (the outside curation's
            decision per unit), unit_classifier_<rec>.csv (every unit "sua",
            probability 1.0, as the curation capsule writes while its UnitRefine
            classifiers are switched off) and data_process_curation_<rec>.json.
            Visualization and the results collector then run as in the
            analysis stage.
  reported  (stands in for reporting): reports/<rec>/ (the outside reports, its
            spike_times.npy and a report_summary.json) and bursts/<rec>/ (its
            network bursts, with fragments also under "burstlets", the name
            the reported boundary reads).

The outside result is copied into the results, never referenced, so every
bundle stays self-contained. It must match what the pipeline dispatched: the
same number of frames and the same sampling frequency (checked here and again
at the boundary). A sorting must come from Kilosort4: the boundary accepts no
other sorter. Each completion record says where the result came from
(`code.parameters.imported_from`, `imported_producer`) and its notes start with
"Imported", so a bundle never hides that a step ran elsewhere.

An analyzed import takes a folder with analyzer/ (a SortingAnalyzer with
quality metrics, template metrics, templates and unit locations) and
curation.json ({"kept": [unit ids], "rule": text}); a reported import takes
the outside report folder (spike_times.npy, network_results.json, ...).

    python run_capsule.py prepared|sorted|analyzed|curated|reported --outside ../data/outside_input [--producer TEXT]
"""
import argparse
import json
import logging
import re
import shutil
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import spikeinterface as si
from spikeinterface.core.core_tools import check_json

data_folder = Path("../data/")
results_folder = Path("../results/")
URL = "https://github.com/Varda006/MEA-ephys-pipeline_UCD"
VERSION = "import-outside-1"


def dispatched(data):
    """Each recording the pipeline dispatched: (name, its raw recording)."""
    jobs = sorted(p for p in data.glob("job_*") if p.suffix in (".json", ".pkl", ".pickle"))
    if not jobs:
        raise SystemExit("No dispatched recording (job_*.json) among the inputs")
    out = []
    for path in jobs:
        job = json.loads(path.read_text()) if path.suffix == ".json" else __import__("pickle").loads(path.read_bytes())
        out.append((job["recording_name"], si.load(job["recording_dict"], base_folder=data)))
    return out


def prepared_names(data):
    """The recordings a prepared bundle holds, by their binary descriptors."""
    names = sorted(p.name[len("binary_"):].rsplit(".", 1)[0] for p in data.glob("binary_*")
                   if p.suffix in (".json", ".pkl", ".pickle"))
    if not names:
        raise SystemExit("No prepared recording (binary_*.json) among the inputs")
    return names


def outside_for(outside, name, count):
    """The outside result for one recording: the folder itself when there is
    one recording, else its subfolder named after the recording."""
    if (outside / name).exists():
        return outside / name
    if count == 1:
        return outside
    raise SystemExit(f"No outside result for {name} in {outside}")


def record(process_type, name, parameters, outputs, start, seconds, notes):
    """The completion record the boundary reads (same fields as the capsules')."""
    try:
        from aind_data_schema.core.processing import DataProcess, ProcessStage
        from aind_data_schema.components.identifiers import Code
        from aind_data_schema_models.process_names import ProcessName
        kind = {"Ephys preprocessing": ProcessName.EPHYS_PREPROCESSING,
                "Spike sorting": ProcessName.SPIKE_SORTING,
                "Ephys postprocessing": ProcessName.EPHYS_POSTPROCESSING,
                "Ephys curation": ProcessName.EPHYS_CURATION}[process_type]
        return DataProcess(process_type=kind, stage=ProcessStage.PROCESSING, name=name,
                           experimenters=["MEA Bench import"],
                           code=Code(url=URL, version=VERSION, parameters=parameters),
                           start_date_time=start, end_date_time=start + timedelta(seconds=seconds),
                           output_path=str(results_folder), output_parameters=outputs,
                           notes=notes).model_dump_json(indent=3)
    except ImportError:
        return json.dumps({"object_type": "Data process", "process_type": process_type,
                           "stage": "Processing", "name": name, "experimenters": ["MEA Bench import"],
                           "code": {"url": URL, "version": VERSION, "parameters": parameters},
                           "start_date_time": start.isoformat(),
                           "end_date_time": (start + timedelta(seconds=seconds)).isoformat(),
                           "output_path": str(results_folder), "output_parameters": outputs,
                           "notes": notes}, indent=3)


def import_prepared(outside, producer):
    jobs = dispatched(data_folder)
    for name, raw in jobs:
        start, t0 = datetime.now(), time.perf_counter()
        source = outside_for(outside, name, len(jobs))
        rec = si.load(source)
        frames = [raw.get_num_samples(i) for i in range(raw.get_num_segments())]
        if [rec.get_num_samples(i) for i in range(rec.get_num_segments())] != frames:
            raise SystemExit(f"{name}: the outside recording has other frames than the dispatched one")
        if rec.get_sampling_frequency() != raw.get_sampling_frequency():
            raise SystemExit(f"{name}: the outside recording has another sampling frequency")
        logging.info("%s: importing %d channels from %s", name, rec.get_num_channels(), source)
        binary = rec.save(folder=results_folder / f"preprocessed_{name}")
        for base in (f"binary_{name}", f"preprocessed_{name}"):
            binary.dump_to_json(results_folder / f"{base}.json", relative_to=results_folder)
        viz = {name: {"timeseries": {"full": {"raw": raw.to_dict(relative_to=data_folder, recursive=True)},
                                     "proc": None},
                      "drift": {"recording": binary.to_dict(relative_to=results_folder, recursive=True)}}}
        (results_folder / f"preprocessedviz_{name}.json").write_text(json.dumps(check_json(viz), indent=4))
        parameters = {"recording_name": name, "imported_from": str(source), "imported_producer": producer}
        (results_folder / f"data_process_preprocessing_{name}.json").write_text(record(
            "Ephys preprocessing", "Imported ephys preprocessing", parameters,
            {"channels": int(rec.get_num_channels())}, start, np.floor(time.perf_counter() - t0),
            f"Imported: cleaned outside this pipeline by {producer} ({source})."))


def import_sorted(outside, producer):
    names = prepared_names(data_folder)
    for name in names:
        start, t0 = datetime.now(), time.perf_counter()
        source = outside_for(outside, name, len(names))
        log = next((p for p in (source / "spikeinterface_log.json", source.parent / "spikeinterface_log.json")
                    if p.is_file()), None)
        sorter = json.loads(log.read_text()).get("sorter_name") if log else None
        if sorter != "kilosort4":
            raise SystemExit(f"{name}: only Kilosort4 sortings can be imported (found {sorter or 'no sorter log'})")
        sorting = si.load(source)
        rec = si.load(data_folder / f"binary_{name}.json", base_folder=data_folder)
        frames = [rec.get_num_samples(i) for i in range(rec.get_num_segments())]
        spikes = sorting.to_spike_vector()
        for segment, n in enumerate(frames):
            samples = spikes["sample_index"][spikes["segment_index"] == segment]
            if len(samples) and (samples.min() < 0 or samples.max() >= n):
                raise SystemExit(f"{name}: the outside sorting has spikes outside the recording")
        if sorting.get_sampling_frequency() != rec.get_sampling_frequency():
            raise SystemExit(f"{name}: the outside sorting has another sampling frequency")
        logging.info("%s: importing %d units from %s", name, sorting.get_num_units(), source)
        folder = results_folder / f"spikesorted_{name}"
        sorting.save(folder=folder)
        outside_log = json.loads(log.read_text())
        (folder / "spikeinterface_log.json").write_text(json.dumps({
            **outside_log, "sorter_name": "kilosort4", "error": False,
            "run_time": float(outside_log.get("run_time") or 0.0)}, indent=4))
        parameters = {"sorter_name": "kilosort4", "recording_name": name, "imported_from": str(source),
                      "imported_producer": producer}
        (results_folder / f"data_process_spikesorting_{name}.json").write_text(record(
            "Spike sorting", "Imported spike sorting", parameters,
            {"num_units": int(sorting.get_num_units())}, start, np.floor(time.perf_counter() - t0),
            f"Imported: sorted outside this pipeline by {producer} ({source})."))


# What the analyzed boundary and Nextflow's reports read from an analyzer.
ANALYZER_EXTENSIONS = ("quality_metrics", "template_metrics", "templates", "unit_locations")


def bundle_recording(name, channel_ids):
    """The prepared bundle's recording of `name`, under the outside analyzer's
    channel names when that analyzer named the same channels as the Maxwell
    file does ("<N>" where Nextflow's NWB says "ch<N> elec<M>")."""
    rec = si.load(data_folder / f"binary_{name}.json", base_folder=data_folder)
    ids = [str(c) for c in channel_ids]
    if [str(c) for c in rec.get_channel_ids()] == ids:
        return rec
    maxwell = [m.group(1) if (m := re.fullmatch(r"ch(\d+) elec\d+", str(c))) else str(c) for c in rec.get_channel_ids()]
    if maxwell != ids:
        raise SystemExit(f"{name}: the outside analyzer's channels differ from the prepared recording's")
    return rec.rename_channels(new_channel_ids=list(channel_ids))


def analyzed_names(data):
    names = sorted(p.name[len("postprocessed_"):-len(".zarr")] for p in data.glob("postprocessed_*.zarr"))
    if not names:
        raise SystemExit("No analyzer (postprocessed_*.zarr) among the inputs")
    return names


def import_analyzed(outside, producer):
    names = prepared_names(data_folder)
    for name in names:
        start, t0 = datetime.now(), time.perf_counter()
        source = outside_for(outside, name, len(names))
        analyzer = si.load_sorting_analyzer(source / "analyzer", load_extensions=True)
        missing = [e for e in ANALYZER_EXTENSIONS if not analyzer.has_extension(e)]
        if missing:
            raise SystemExit(f"{name}: the outside analyzer lacks {', '.join(missing)}")
        # The analyzer was made on this recording (imported, or the pipeline's
        # own): same channels, frames, rate, type and positions, checked here.
        analyzer.set_temporary_recording(bundle_recording(name, analyzer.channel_ids))
        logging.info("%s: importing an analyzer of %d units from %s", name, analyzer.get_num_units(), source)
        analyzer.save_as(format="zarr", folder=results_folder / f"postprocessed_{name}.zarr")
        extensions = sorted(analyzer.get_loaded_extension_names())
        parameters = {"recording_name": name, "imported_from": str(source / "analyzer"),
                      "imported_producer": producer, "extensions": extensions}
        (results_folder / f"data_process_postprocessing_{name}.json").write_text(record(
            "Ephys postprocessing", "Imported ephys postprocessing", parameters,
            {"units": int(analyzer.get_num_units())}, start, np.floor(time.perf_counter() - t0),
            f"Imported: units tidied outside this pipeline by {producer} ({source / 'analyzer'})."))


def import_curated(outside, producer):
    names = analyzed_names(data_folder)
    for name in names:
        start, t0 = datetime.now(), time.perf_counter()
        source = outside_for(outside, name, len(names))
        curation = json.loads((source / "curation.json").read_text())
        analyzer = si.load_sorting_analyzer(data_folder / f"postprocessed_{name}.zarr", load_extensions=False)
        units = [str(u) for u in analyzer.unit_ids]
        kept = {str(u) for u in curation["kept"]}
        if kept - set(units):
            raise SystemExit(f"{name}: the outside curation keeps units the analyzer does not have")
        qc = np.array([u in kept for u in units], dtype=bool)
        np.save(results_folder / f"qc_{name}.npy", qc)
        # As capsules/curation labels its own units while its UnitRefine
        # classifiers are switched off: every unit "sua", probability 1.0.
        (results_folder / f"unit_classifier_{name}.csv").write_text(
            "decoder_label,decoder_probability\n" + "sua,1.0\n" * len(units))
        parameters = {"recording_name": name, "imported_from": str(source / "curation.json"),
                      "imported_producer": producer, "rule": curation.get("rule", "")}
        (results_folder / f"data_process_curation_{name}.json").write_text(record(
            "Ephys curation", "Imported curation", parameters,
            {"total_units": len(units), "passing_qc": int(qc.sum()), "failing_qc": int((~qc).sum())},
            start, np.floor(time.perf_counter() - t0),
            f"Imported: curated outside this pipeline by {producer} ({curation.get('rule', '')}). "
            f"SUA: {len(units)} / {len(units)}, as this pipeline's curation labels units while its "
            "classifiers are switched off."))


BURST_FILES = re.compile(r"network_results\.json|network_plot_data\.npz|unit_stats\.csv|raster_.*")


def import_reported(outside, producer, bundle):
    names = json.loads((bundle / "bundle.json").read_text())["recording_ids"]
    data = bundle / "data"
    for name in names:
        source = outside_for(outside, name, len(names))
        analyzer = si.load_sorting_analyzer(data / f"postprocessed_{name}.zarr", load_extensions=False)
        fs = analyzer.sampling_frequency
        units = {str(u): u for u in analyzer.unit_ids}
        times_file = source / "spike_times.npy"
        times = np.load(times_file, allow_pickle=True).item() if times_file.is_file() else {}
        # The outside trains must be this analyzer's, unit for unit and spike for spike.
        for key, values in times.items():
            if str(key) not in units:
                raise SystemExit(f"{name}: the outside report has unit {key!r}, which the analyzer does not")
            expected = analyzer.sorting.get_unit_spike_train(units[str(key)], segment_index=0) / fs
            if not (isinstance(values, np.ndarray) and values.dtype == expected.dtype
                    and values.tobytes() == expected.tobytes()):
                raise SystemExit(f"{name}: the outside report's spike times of unit {key!r} differ from the analyzer's")
        count = sum(bool(len(v)) for v in times.values())
        reports, bursts = results_folder / "reports" / name, results_folder / "bursts" / name
        reports.mkdir(parents=True)
        bursts.mkdir(parents=True)
        for f in sorted(source.iterdir()):
            if f.is_file() and f.name not in ("spike_times.npy", "network_results.json"):
                shutil.copy2(f, (bursts if BURST_FILES.fullmatch(f.name) else reports) / f.name)
        if times_file.is_file():
            shutil.copy2(times_file, reports / "spike_times.npy")
        else:
            np.save(reports / "spike_times.npy", {})
        burst_file = source / "network_results.json"
        if burst_file.is_file():
            result = json.loads(burst_file.read_text())
            if result.get("n_units") != count:
                raise SystemExit(f"{name}: the outside bursts count {result.get('n_units')} units, its spike times {count}")
            if "burstlets" not in result:
                result["burstlets"] = result.get("burst_fragments")
        elif count:
            raise SystemExit(f"{name}: the outside report has spike times but no network_results.json")
        else:
            result = {family: {"events": [], "metrics": {}} for family in ("burstlets", "network_bursts", "superbursts")}
            result["n_units"] = 0
        result["status"] = "ok" if count else "no_spikes"
        (bursts / "network_results.json").write_text(json.dumps(result, indent=2))
        total = int(analyzer.get_num_units())
        summary = {"timestamp": str(datetime.now()), "n_units_total": total, "n_units_curated": len(times),
                   "curation_applied": (source / "rejection_log.xlsx").is_file(),
                   "status": "no_detected_units" if not total else "ok" if times else "no_curated_units",
                   "imported_from": str(source), "imported_producer": producer,
                   "notes": f"Imported: reported outside this pipeline by {producer} ({source})."}
        (reports / "report_summary.json").write_text(json.dumps(summary, indent=2))
        logging.info("%s: imported reports of %d of %d units from %s", name, len(times), total, source)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", stream=sys.stdout)
    p = argparse.ArgumentParser()
    p.add_argument("kind", choices=["prepared", "sorted", "analyzed", "curated", "reported"])
    p.add_argument("--outside", default="../data/outside_input")
    p.add_argument("--producer", default="an outside pipeline")
    p.add_argument("--bundle", default="../data/bundle", help="reported: the analyzed bundle")
    a = p.parse_args()
    results_folder.mkdir(parents=True, exist_ok=True)
    outside = Path(a.outside).resolve()
    if not outside.exists():
        raise SystemExit(f"No outside result at {outside}")
    if a.kind == "reported":
        import_reported(outside, a.producer, Path(a.bundle).resolve())
    else:
        {"prepared": import_prepared, "sorted": import_sorted, "analyzed": import_analyzed,
         "curated": import_curated}[a.kind](outside, a.producer)
    logging.info("IMPORT %s done", a.kind)
