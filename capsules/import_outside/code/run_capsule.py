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

The outside result is copied into the results, never referenced, so every
bundle stays self-contained. It must match what the pipeline dispatched: the
same number of frames and the same sampling frequency (checked here and again
at the boundary). A sorting must come from Kilosort4: the boundary accepts no
other sorter. Each completion record says where the result came from
(`code.parameters.imported_from`, `imported_producer`) and its notes start with
"Imported", so a bundle never hides that a step ran elsewhere.

    python run_capsule.py prepared|sorted --outside ../data/outside_input [--producer TEXT]
"""
import argparse
import json
import logging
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
                "Spike sorting": ProcessName.SPIKE_SORTING}[process_type]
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


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", stream=sys.stdout)
    p = argparse.ArgumentParser()
    p.add_argument("kind", choices=["prepared", "sorted"])
    p.add_argument("--outside", default="../data/outside_input")
    p.add_argument("--producer", default="an outside pipeline")
    a = p.parse_args()
    results_folder.mkdir(parents=True, exist_ok=True)
    outside = Path(a.outside).resolve()
    if not outside.exists():
        raise SystemExit(f"No outside result at {outside}")
    (import_prepared if a.kind == "prepared" else import_sorted)(outside, a.producer)
    logging.info("IMPORT %s done", a.kind)
