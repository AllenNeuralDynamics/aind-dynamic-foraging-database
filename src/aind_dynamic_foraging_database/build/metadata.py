"""
Build a dated **metadata release**: mouse biology, procedures and docDB session metadata.

The behaviour tables (session / trial / event) say what each mouse did. This module adds who the
mouse is and what was done to it, read from docDB and the AIND metadata service, as three tables
written under ``<prefix>/metadata/<YYYYMMDD>/``::

    subject_table.parquet     one row per (institute, subject_id)
    procedure_table.parquet   one row per procedure step (surgery steps, water restriction, ...)
    session_metadata.parquet  one row per _session_id (project, modalities, normalized trainer)
    metadata_manifest.json    provenance and counts

A release is built on demand and never touches ``session_table.parquet`` or any snapshot. Mouse
metadata does not change over time, so a release joins cleanly onto an older behaviour snapshot.

Source rules:

- Only ``institute == "AIND"`` mice are looked up. Janelia and Allen subject ids share one number
  space, so a Janelia id can name a different Allen mouse.
- Subject comes from the latest docDB record (by ``created``); procedures from the docDB record
  with the most named targets and materials (see :func:`_best_by_subject`). Else both come from
  the AIND metadata service; a service birth date after the first session is rejected.
- A session is linked to docDB by ``co_asset_id`` -> ``external_links["Code Ocean"]`` (exact), else
  by start time within :data:`START_TIME_TOLERANCE`. Never by date alone: some days hold two
  sessions.

Run it with ``python -m aind_dynamic_foraging_database.build.metadata --help``.
"""

import argparse
import json
import logging
import os
import re
from collections import defaultdict
from datetime import datetime, timezone

import duckdb
import pandas as pd

from aind_dynamic_foraging_database.build.parquet_builder import (
    _map_co_stage,
    _parse_co_curriculum,
    _write_dataframe_as_parquet,
    _write_json,
)
from aind_dynamic_foraging_database.query import PROD_S3_PREFIX, SESSION_DB

logger = logging.getLogger(__name__)

METADATA_DIRNAME = "metadata"
DOCDB_HOST = "api.allenneuraldynamics.org"
METADATA_SERVICE_URL = "http://aind-metadata-service"
START_TIME_TOLERANCE = pd.Timedelta("2min")
LOCAL_TZ = "America/Los_Angeles"  # session_table.session_start_time is local wall-clock time

# Metadata columns copied from the session table (Han's pipeline) into session_metadata, so one
# table holds all per-session metadata. Old sessions have no docDB record and rely on these.
PIPELINE_COLUMNS = [
    "hardware", "rig_type", "room", "rig", "trainer", "PI", "task", "curriculum_name",
    "curriculum_version", "current_stage_actual", "session_run_time_in_min", "base_weight",
    "target_weight", "weight_after", "water_in_session_foraging", "water_in_session_manual",
    "water_in_session_total", "water_after_session", "water_day_total",
    "laser_1_target_areas", "laser_2_target_areas", "laser_1_calibration_power",
    "laser_2_calibration_power", "experiment_description", "notes", "commit_ID",
]
# 'None' in these means "off curriculum", not missing, so it is kept.
_OFF_CURRICULUM_COLUMNS = ("curriculum_name", "curriculum_version", "current_stage_actual")
_SENTINELS = ("None", "none", "NA", "nan", "NaN", "null", "")
_SESSION_COLUMNS = ["_session_id", "subject_id", "session_date", "institute", "co_asset_id",
                    "session", "session_start_time", "session_end_time"] + PIPELINE_COLUMNS
_DOCDB_PROJECTION = {
    "name": 1, "created": 1, "external_links": 1, "subject": 1, "procedures": 1,
    "data_description.project_name": 1, "data_description.investigators": 1,
    "data_description.modality": 1, "session.session_start_time": 1,
    "session.session_end_time": 1, "acquisition.acquisition_start_time": 1,
    "acquisition.acquisition_end_time": 1, "session.experimenter_full_name": 1,
    "session.animal_weight_post": 1, "session.session_type": 1, "session.rig_id": 1,
    "session.stimulus_epochs.output_parameters.water": 1,
    "session.stimulus_epochs.output_parameters.weight": 1,
    "session.stimulus_epochs.output_parameters.meta": 1,
    "session.stimulus_epochs.output_parameters.task_parameters.stage_in_use": 1,
    "session.stimulus_epochs.output_parameters.task_parameters.curriculum_in_use": 1,
}


# ---------------------------------------------------------------------------
# Fetching (network) — injectable so tests run offline
# ---------------------------------------------------------------------------


def fetch_docdb_records(subject_ids, batch_size=100):
    """Return every docDB record for ``subject_ids`` (projected to the fields used here)."""
    from aind_data_access_api.document_db import MetadataDbClient

    client = MetadataDbClient(host=DOCDB_HOST, database="metadata_index",
                              collection="data_assets")
    ids = [str(s) for s in subject_ids]
    records = []
    for i in range(0, len(ids), batch_size):
        records += client.retrieve_docdb_records(
            filter_query={"subject.subject_id": {"$in": ids[i:i + batch_size]}},
            projection=_DOCDB_PROJECTION, paginate_batch_size=200)
        logger.info("docDB: %d/%d subjects, %d records", min(i + batch_size, len(ids)),
                    len(ids), len(records))
    return records


def fetch_metadata_service(subject_id, kind):
    """Return the AIND metadata service ``kind`` ('subject' | 'procedures') record, or None.

    The service answers with HTTP 406 when the record has validation warnings but still returns
    the data, so the body is read whatever the status. Any network error returns None.
    """
    import requests

    try:
        resp = requests.get(f"{METADATA_SERVICE_URL}/{kind}/{subject_id}", timeout=60)
        return (resp.json() or {}).get("data") or None
    except Exception as exc:  # unreachable service (e.g. outside the Allen network)
        logger.warning("metadata service %s/%s failed: %s", kind, subject_id, exc)
        return None


# ---------------------------------------------------------------------------
# Parsing (pure) — handles aind-data-schema 1.x and 2.x layouts
# ---------------------------------------------------------------------------


def _date(value):
    """Return the ``YYYY-MM-DD`` part of a date/datetime value, or None."""
    return str(value)[:10] if value not in (None, "") else None


def _num(value):
    """Return ``value`` as float, or None if it is missing or not numeric."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _text(value):
    """Return a stripped string, or None for empty / None values."""
    if value is None:
        return None
    value = str(value).strip()
    return value or None


def driver_line(genotype):
    """Return the first allele of a genotype string ('wt' for wild type), or None.

    ``"Dbh-Cre-KI/wt;Ai14(RCL-tdT)/wt"`` -> ``"Dbh-Cre-KI"``; ``"wt/wt"`` -> ``"wt"``.
    """
    genotype = _text(genotype)
    if genotype is None:
        return None
    return genotype.split(";")[0].split("/")[0].strip() or None


def normalize_trainer(name):
    """Merge login and full-name spellings: ``"bowen.tan"`` -> ``"Bowen Tan"``."""
    name = _text(name)
    if name is None or name in ("None", "nan"):
        return None
    return " ".join(name.replace(".", " ").split()).title()


def parse_subject(subject):
    """Flatten a docDB / metadata-service ``subject`` record (schema 1.x or 2.x) to a dict.

    Returns None when the record has no sex (nothing usable).
    """
    if not subject:
        return None
    details = subject.get("subject_details") or subject  # 2.x nests the mouse fields
    if not details.get("sex"):
        return None
    breeding = details.get("breeding_info") or {}
    housing = details.get("housing") or {}
    source = details.get("source")
    genotype = _text(details.get("genotype"))
    return {
        "sex": details.get("sex"),
        "date_of_birth": _date(details.get("date_of_birth")),
        "genotype": genotype,
        "driver_line": driver_line(genotype),
        "breeding_group": breeding.get("breeding_group"),
        "maternal_id": breeding.get("maternal_id"),
        "paternal_id": breeding.get("paternal_id"),
        "cage_id": housing.get("cage_id"),
        "source_organization": source.get("name") if isinstance(source, dict) else source,
        "subject_schema_version": subject.get("schema_version"),
    }


def _find_all(obj, key):
    """Yield every value stored under ``key`` anywhere inside nested dicts / lists."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == key:
                yield v
            yield from _find_all(v, key)
    elif isinstance(obj, list):
        for item in obj:
            yield from _find_all(item, key)


# 1.x steps and probes use ``targeted_structure``; 2.x probe configs use the primary / other keys.
_TARGET_KEYS = ("targeted_structure", "primary_targeted_structure", "other_targeted_structure")


def _structures(step):
    """Return the targeted-structure acronyms (or names) named anywhere in a procedure step."""
    out = []
    values = [v for key in _TARGET_KEYS for v in _find_all(step, key)]
    for value in values:
        for item in value if isinstance(value, list) else [value]:
            if isinstance(item, dict):
                item = item.get("acronym") or item.get("name")
            if item and item not in out:
                out.append(str(item))
    return out


def _first_coordinate(step, *keys):
    """Return the first numeric value of any of ``keys`` in the step or its probes (1.x fields)."""
    for holder in [step] + list(step.get("probes") or []):
        for key in keys:
            value = holder.get(key)
            if isinstance(value, list):
                value = value[0] if value else None
            if _num(value) is not None:
                return _num(value)
    return None


def procedure_rows(procedures):
    """Flatten a ``procedures`` record to one dict per step (one per procedure if it has none).

    Common fields are pulled out as columns; ``raw_step_json`` keeps the full step, since 2.x
    coordinates and device configs vary too much to flatten reliably.
    """
    rows = []
    for i, proc in enumerate((procedures or {}).get("subject_procedures") or []):
        base = {
            "procedure_index": i,
            "procedure_type": proc.get("procedure_type") or proc.get("object_type"),
            "start_date": _date(proc.get("start_date")),
            "end_date": _date(proc.get("end_date")),
            "baseline_weight": _num(proc.get("baseline_weight")),
            "target_fraction_weight": _num(proc.get("target_fraction_weight")),
        }
        steps = proc.get("procedures") or []
        if not steps:
            rows.append({**base, "step_index": None, "step_type": None, "materials": None,
                         "targets": None, "hemisphere": None, "ap": None, "ml": None,
                         "depth": None, "raw_step_json": None})
            continue
        for j, step in enumerate(steps):
            names = [m.get("name") for m in step.get("injection_materials") or []
                     if isinstance(m, dict) and m.get("name")]
            hemisphere = step.get("injection_hemisphere") or "|".join(
                step.get("relative_position") or []) or None
            rows.append({
                **base,
                "step_index": j,
                "step_type": step.get("procedure_type") or step.get("object_type"),
                "materials": "|".join(names) or None,
                "targets": "|".join(_structures(step)) or None,
                "hemisphere": hemisphere,
                "ap": _first_coordinate(step, "injection_coordinate_ap",
                                        "stereotactic_coordinate_ap"),
                "ml": _first_coordinate(step, "injection_coordinate_ml",
                                        "stereotactic_coordinate_ml"),
                "depth": _first_coordinate(step, "injection_coordinate_depth",
                                           "stereotactic_coordinate_dv"),
                "raw_step_json": json.dumps(step, default=str),
            })
    return rows


def _code_ocean_ids(record):
    """Return the Code Ocean asset ids a docDB record links to (dict or list layout)."""
    links = record.get("external_links") or {}
    if isinstance(links, dict):
        ids = links.get("Code Ocean") or []
        return [ids] if isinstance(ids, str) else list(ids)
    return [link.get("url") or link.get("id") for link in links
            if isinstance(link, dict) and link.get("system") == "Code Ocean"]


def _local_time(value):
    """Return a timestamp as local, tz-naive time, or None."""
    if not value:
        return None
    ts = pd.Timestamp(value)
    if ts.tzinfo is not None:
        ts = ts.tz_convert(LOCAL_TZ).tz_localize(None)
    return ts


def _wall_clock(value):
    """Return the local wall-clock time of a session-table timestamp string, or None.

    The first 19 characters are the clock time as recorded: bonsai strings carry a correct
    offset; AIND bpod strings are labelled ``+00:00`` but are Pacific local time (Janelia's time
    zone is unconfirmed); bpod end times have a Unix timestamp glued onto the seconds.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    ts = pd.to_datetime(str(value)[:19], errors="coerce")
    return None if pd.isna(ts) else ts


def _name_time(record):
    """Return the date-time encoded in a docDB asset name (``..._YYYY-MM-DD_HH-MM-SS``), or None."""
    m = re.search(r"_(\d{4}-\d{2}-\d{2})_(\d{2})-(\d{2})-(\d{2})", str(record.get("name")))
    return pd.Timestamp(f"{m.group(1)} {m.group(2)}:{m.group(3)}:{m.group(4)}") if m else None


def _id_time(session):
    """Return the date-time in a ``_session_id`` (``<subject>_<date>_<HHMMSS>``), or None."""
    suffix = str(session["_session_id"]).rsplit("_", 1)[-1]
    if not suffix.isdigit() or len(suffix) > 6:
        return None
    return pd.to_datetime(f"{session['session_date']} {suffix.zfill(6)}", format="%Y-%m-%d %H%M%S",
                          errors="coerce")


def _record_interval(record):
    """Return a record's (start, end) as local, tz-naive times; either may be None."""
    session = record.get("session") or {}
    acq = record.get("acquisition") or {}
    return (_local_time(session.get("session_start_time") or acq.get("acquisition_start_time")),
            _local_time(session.get("session_end_time") or acq.get("acquisition_end_time")))


# ---------------------------------------------------------------------------
# Table builders
# ---------------------------------------------------------------------------


def _best_by_subject(records, field):
    """Map subject_id -> the ``field`` value of its best record.

    Subjects: the latest record (by ``created``) with a usable subject. Procedures: the record
    with the most steps naming a target, then naming a material, then the most steps, then the
    latest. Records are
    copies made when each asset was registered, and ``created`` does not track content: a
    re-registered old asset can carry an older, thinner procedures record (seen for 55 of 690
    cohort mice).
    """
    best = {}
    for rec in records:
        value = rec.get(field)
        sid = str((rec.get("subject") or {}).get("subject_id") or "")
        if not value or not sid:
            continue
        created = str(rec.get("created") or "")
        if field == "procedures":
            rows = procedure_rows(value)
            if not rows:
                continue
            rank = (sum(1 for r in rows if r["targets"]), sum(1 for r in rows if r["materials"]),
                    len(rows), created)
        elif parse_subject(value) is not None:  # skip stubs that carry only an id
            rank = (created,)
        else:
            continue
        if sid not in best or rank > best[sid][0]:
            best[sid] = (rank, value)
    return {sid: value for sid, (_, value) in best.items()}


def build_subject_tables(sessions, records, fetch_service=fetch_metadata_service):
    """Return ``(subject_table, procedure_table)`` for every (institute, subject_id) in sessions.

    ``fetch_service`` is called only for AIND mice that docDB lacks; pass None to skip it.
    The whole subject / procedures records are not kept: they name surgeons and staff ids, and
    releases go to a public bucket. Procedure steps keep ``raw_step_json`` (no such fields).
    """
    first_session = sessions.groupby(["institute", "subject_id"])["session_date"].min()
    subjects = _best_by_subject(records, "subject")
    procedures = _best_by_subject(records, "procedures")

    subject_rows, proc_rows = [], []
    for (institute, sid), first_date in first_session.items():
        row = {"institute": institute, "subject_id": sid, "first_session_date": first_date,
               "metadata_source": "missing", "procedures_source": "missing"}
        if institute == "AIND":
            subject, source = subjects.get(sid), "docdb"
            if parse_subject(subject) is None and fetch_service is not None:
                subject, source = fetch_service(sid, "subject"), "metadata_service"
                parsed = parse_subject(subject)
                if parsed and parsed["date_of_birth"] and parsed["date_of_birth"] > first_date:
                    logger.warning("%s: service birth date %s after first session %s; rejected",
                                   sid, parsed["date_of_birth"], first_date)
                    subject = None
            parsed = parse_subject(subject)
            if parsed:
                row.update(parsed, metadata_source=source)

            procs, psource = procedures.get(sid), "docdb"
            if not procs and fetch_service is not None and row["metadata_source"] != "missing":
                procs, psource = fetch_service(sid, "procedures"), "metadata_service"
            if procs and procs.get("subject_procedures"):
                row.update(procedures_source=psource)
                for prow in procedure_rows(procs):
                    proc_rows.append({"institute": institute, "subject_id": sid,
                                      "procedures_source": psource, **prow})
        subject_rows.append(row)

    subject_cols = ["institute", "subject_id", "metadata_source", "sex", "date_of_birth",
                    "genotype", "driver_line", "breeding_group", "maternal_id", "paternal_id",
                    "cage_id", "source_organization", "first_session_date",
                    "subject_schema_version", "procedures_source"]
    subject_table = pd.DataFrame(subject_rows).reindex(columns=subject_cols)
    proc_cols = ["institute", "subject_id", "procedures_source", "procedure_index",
                 "procedure_type", "start_date", "end_date", "baseline_weight",
                 "target_fraction_weight", "step_index", "step_type", "materials", "targets",
                 "hemisphere", "ap", "ml", "depth", "raw_step_json"]
    procedure_table = pd.DataFrame(proc_rows).reindex(columns=proc_cols)
    return subject_table, procedure_table


def _modalities(record):
    """Return the set of modality abbreviations in a record's data_description."""
    desc = (record or {}).get("data_description") or {}
    return {m.get("abbreviation") for m in desc.get("modality") or [] if isinstance(m, dict)}


def _session_candidates(session, candidates):
    """Return (near, overlap) docDB records for one session row.

    ``near``: ``(time offset, record)`` for records starting within :data:`START_TIME_TOLERANCE`,
    by recorded start time or by the times encoded in the session id and the asset name (the
    session table's start can run minutes after the acquisition's).
    ``overlap``: records whose [start, end] overlaps the session's [start, end].
    """
    start = _wall_clock(session["session_start_time"])
    end = _wall_clock(session["session_end_time"])
    id_time = _id_time(session)
    near, overlap = [], []
    for a, b, name_time, rec in candidates:
        gaps = [abs(a - start)] if start is not None else []
        if id_time is not None and name_time is not None:
            gaps.append(abs(name_time - id_time))
        if gaps and min(gaps) <= START_TIME_TOLERANCE:
            near.append((min(gaps), rec))
        if b is not None and start is not None and end is not None and a <= end and b >= start:
            overlap.append(rec)
    return near, overlap


def _docdb_session_values(record):
    """Return session-table-style metadata from a docDB 1.x ``session`` record (empty if none).

    Used only to fill sessions that have no session-table (pipeline) value.
    """
    session = (record or {}).get("session") or {}
    if not session:
        return {}
    epoch = (session.get("stimulus_epochs") or [{}])[0] or {}
    out = epoch.get("output_parameters") or {}
    water, weight = out.get("water") or {}, out.get("weight") or {}
    task = out.get("task_parameters") or {}
    values = {
        "trainer": ", ".join(session.get("experimenter_full_name") or []) or None,
        "rig": (out.get("meta") or {}).get("box") or session.get("rig_id"),
        "task": session.get("session_type"),
        "weight_after": _num(session.get("animal_weight_post")) or _num(weight.get("weight_after")),
        "base_weight": _num(weight.get("base_weight")),
        "target_weight": _num(weight.get("target_weight")),
        "session_run_time_in_min": _num((out.get("meta") or {}).get("session_run_time_in_min")),
    }
    for key in ("water_in_session_foraging", "water_in_session_manual", "water_in_session_total",
                "water_after_session", "water_day_total"):
        values[key] = _num(water.get(key))
    if task.get("stage_in_use") is not None:
        values["current_stage_actual"] = _map_co_stage(task.get("stage_in_use"))
    if task.get("curriculum_in_use") is not None:
        name, version = _parse_co_curriculum(task.get("curriculum_in_use"))
        values["curriculum_name"], values["curriculum_version"] = name, version
    return {k: (None if v is pd.NA else v) for k, v in values.items()}


def _clean(column, value):
    """Return a session-table value with placeholder strings ('None', 'NA', '') as None.

    'None' is kept in the curriculum columns, where it means "off curriculum".
    """
    if value is None or value is pd.NA or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, str):
        value = value.strip()
        if value in _SENTINELS and not (value == "None" and column in _OFF_CURRICULUM_COLUMNS):
            return None
    return value


def build_session_metadata(sessions, records):
    """Return one row per session: all per-session metadata, from the session table and docDB.

    The :data:`PIPELINE_COLUMNS` are copied from the session table (placeholder strings become
    None; ``trainer`` spellings are merged; a leading ``v`` is dropped from
    ``curriculum_version``). Where the session table has no value, the linked docDB record fills
    it, and ``filled_from_docdb`` lists those columns; ``pipeline_row`` is False for sessions the
    pipeline never processed. ``start_time_local`` / ``end_time_local`` are the rig's wall-clock
    times.

    Project and investigators come from the linked record. The modality flags are the union over
    every asset of that session: the linked record, its raw counterpart (processed records can
    drop the video modality) and any record of the mouse whose recording overlaps the session
    (e.g. an ``ecephys_...`` asset, which usually starts ~10 min before the behaviour). A record
    without an end time counts if it starts within :data:`START_TIME_TOLERANCE`.
    """
    by_co, by_name, by_subject = {}, {}, defaultdict(list)
    for rec in records:
        for co_id in _code_ocean_ids(rec):
            by_co[co_id] = rec
        by_name[rec.get("name")] = rec
        start, end = _record_interval(rec)
        sid = str((rec.get("subject") or {}).get("subject_id") or "")
        if start is not None and sid:
            by_subject[sid].append((start, end, _name_time(rec), rec))

    rows = []
    for s in sessions.to_dict("records"):
        rec, method, near, overlap = None, None, [], []
        if s["institute"] == "AIND":
            near, overlap = _session_candidates(s, by_subject.get(s["subject_id"], []))
            if isinstance(s["co_asset_id"], str) and s["co_asset_id"] in by_co:
                rec, method = by_co[s["co_asset_id"]], "co_asset_id"
            elif near:  # prefer the behavior asset over e.g. an ecephys one, then the closest
                rec = min(near, key=lambda x: (not str(x[1].get("name")).startswith("behavior"),
                                               x[0]))[1]
                method = "start_time"
        modalities = set()
        if rec is not None:
            raw = by_name.get(str(rec.get("name")).split("_processed_")[0])
            for r in [rec, raw] + [r for _, r in near] + overlap:
                modalities |= _modalities(r)
        desc = (rec or {}).get("data_description") or {}
        investigators = [i.get("name") if isinstance(i, dict) else str(i)
                         for i in desc.get("investigators") or []]
        row = {
            "_session_id": s["_session_id"],
            "institute": s["institute"],
            "subject_id": s["subject_id"],
            "docdb_name": (rec or {}).get("name"),
            "docdb_link": method,
            "project_name": desc.get("project_name"),
            "investigators": "; ".join(i for i in investigators if i) or None,
            "has_fib": "fib" in modalities if rec else None,
            "has_behavior_videos": "behavior-videos" in modalities if rec else None,
            "has_ecephys": "ecephys" in modalities if rec else None,
        }
        row.update(_pipeline_values(s, rec))
        rows.append(row)
    return pd.DataFrame(rows)


def _pipeline_values(session, record):
    """Return the session-table metadata of one session, gaps filled from its docDB record."""
    pipeline_row = _clean("session", session.get("session")) is not None
    docdb = _docdb_session_values(record)
    start, end = _record_interval(record) if record else (None, None)
    values = {
        "pipeline_row": pipeline_row,
        "start_time_local": _wall_clock(session.get("session_start_time")) or start,
        "end_time_local": _wall_clock(session.get("session_end_time")) or end,
    }
    filled = []
    for column in PIPELINE_COLUMNS:
        value = _clean(column, session.get(column))
        if value is None and docdb.get(column) is not None:
            value = docdb[column]
            filled.append(column)
        values[column] = value
    if not pipeline_row and docdb.get("rig"):  # docDB box name ("446-6-D"), as the pipeline uses
        values["rig"] = docdb["rig"]
        filled.append("rig")
    values["filled_from_docdb"] = ",".join(sorted(set(filled))) or None
    values["trainer"] = normalize_trainer(values["trainer"])
    version = values["curriculum_version"]
    if isinstance(version, str) and re.match(r"^v\d", version):
        values["curriculum_version"] = version[1:]
    return values


# ---------------------------------------------------------------------------
# Release
# ---------------------------------------------------------------------------


def _exists(path):
    """Return True if a local path or s3:// URI exists."""
    if path.startswith("s3://"):
        import s3fs

        return s3fs.S3FileSystem(anon=False).exists(path[len("s3://"):])
    return os.path.exists(path)


def build_metadata_release(release=None, prefix=PROD_S3_PREFIX, session_table=SESSION_DB,
                           out_dir=None, overwrite=False, use_metadata_service=True,
                           fetch_records=fetch_docdb_records,
                           fetch_service=fetch_metadata_service):
    """Build and write a metadata release; return the directory written.

    Parameters
    ----------
    release : str, optional
        Release id ``YYYYMMDD`` (default: today, UTC).
    prefix : str, optional
        Database prefix; the release goes to ``<prefix>/metadata/<release>/``.
    session_table : str, optional
        Session table defining the sessions and mice to cover (default: the live table).
    out_dir : str, optional
        Write here instead of ``<prefix>/metadata/<release>/`` (e.g. a local dir to inspect
        before uploading).
    overwrite : bool, optional
        Replace an existing release (default: refuse).
    use_metadata_service : bool, optional
        Fall back to the AIND metadata service for AIND mice docDB lacks (default: True).
    fetch_records, fetch_service : callable, optional
        Data sources; replaced in tests.
    """
    release = release or datetime.now(timezone.utc).strftime("%Y%m%d")
    datetime.strptime(release, "%Y%m%d")  # raises ValueError on a malformed id
    dest = (out_dir or f"{prefix.rstrip('/')}/{METADATA_DIRNAME}/{release}").rstrip("/")
    if not overwrite and _exists(f"{dest}/subject_table.parquet"):
        raise FileExistsError(f"metadata release already exists: {dest}")

    present = set(duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{session_table}')")
                  .df()["column_name"])
    cols = ", ".join(f'"{c}"' for c in _SESSION_COLUMNS if c in present)
    sessions = duckdb.sql(f"SELECT {cols} FROM read_parquet('{session_table}')").df()
    sessions = sessions.reindex(columns=_SESSION_COLUMNS)
    sessions["subject_id"] = sessions["subject_id"].astype(str)
    aind_ids = sorted(sessions.loc[sessions.institute == "AIND", "subject_id"].unique())
    records = fetch_records(aind_ids)

    service = fetch_service if use_metadata_service else None
    subject_table, procedure_table = build_subject_tables(sessions, records, service)
    session_metadata = build_session_metadata(sessions, records)

    _write_dataframe_as_parquet(subject_table, f"{dest}/subject_table.parquet")
    _write_dataframe_as_parquet(procedure_table, f"{dest}/procedure_table.parquet")
    _write_dataframe_as_parquet(session_metadata, f"{dest}/session_metadata.parquet")
    from aind_dynamic_foraging_database import __version__

    manifest = {
        "release": release,
        "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "package_version": __version__,
        "session_table": session_table,
        "n_sessions": int(len(sessions)),
        "n_subjects": int(len(subject_table)),
        "n_docdb_records": int(len(records)),
        "metadata_source": subject_table["metadata_source"].value_counts().to_dict(),
        "docdb_link": session_metadata["docdb_link"].fillna("none").value_counts().to_dict(),
    }
    _write_json(manifest, f"{dest}/metadata_manifest.json")
    logger.info("wrote metadata release %s: %s", dest, manifest)
    return dest


def _cli():
    """Command-line entry point."""
    p = argparse.ArgumentParser(description="Build a dated metadata release.")
    p.add_argument("--release", default=None, help="release id YYYYMMDD (default: today UTC)")
    p.add_argument("--out-dir", default=None,
                   help="write here instead of <prefix>/metadata/<release>/")
    p.add_argument("--prefix", default=PROD_S3_PREFIX, help="database prefix")
    p.add_argument("--session-table", default=SESSION_DB, help="session table to cover")
    p.add_argument("--no-metadata-service", action="store_true",
                   help="do not fall back to the AIND metadata service")
    p.add_argument("--overwrite", action="store_true", help="replace an existing release")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    build_metadata_release(release=args.release, prefix=args.prefix,
                           session_table=args.session_table, out_dir=args.out_dir,
                           overwrite=args.overwrite,
                           use_metadata_service=not args.no_metadata_service)


if __name__ == "__main__":
    _cli()
