"""
Tests for the metadata release (build.metadata) and its query helpers.

All data are small hand-written docDB / metadata-service records in the 1.x and 2.x schema
layouts; the network fetchers are replaced, so no docDB, service or S3 access is needed.
"""

import os
import tempfile
import unittest

import pandas as pd

from aind_dynamic_foraging_database import query
from aind_dynamic_foraging_database.build import metadata as md
from aind_dynamic_foraging_database.build.snapshot import create_snapshot

SUBJECT_V1 = {"schema_version": "1.0.3", "subject_id": "100", "sex": "Male",
              "date_of_birth": "2024-01-01", "genotype": "Dbh-Cre-KI/wt;Ai14(RCL-tdT)/wt ",
              "breeding_info": {"breeding_group": "G1", "maternal_id": "1",
                                "paternal_id": "2"},
              "housing": {"cage_id": "C9"}, "source": {"name": "Allen Institute"}}
SUBJECT_V2 = {"schema_version": "2.3.1", "subject_id": "200",
              "subject_details": {"sex": "Female", "date_of_birth": "2024-02-02",
                                  "genotype": "wt/wt", "source": {"name": "Other"}}}
PROCEDURES_V1 = {"schema_version": "1.2.1", "subject_procedures": [
    {"procedure_type": "Surgery", "start_date": "2024-03-01", "procedures": [
        {"procedure_type": "Nanoject injection", "injection_hemisphere": "Left",
         "injection_coordinate_ap": "1.10", "injection_coordinate_ml": "-1.2",
         "injection_coordinate_depth": ["4.0"],
         "injection_materials": [{"name": "AAV1-hSyn-FLEX-GCaMP8s"}],
         "targeted_structure": {"acronym": "ACB", "name": "Nucleus accumbens"}},
        {"procedure_type": "Fiber implant", "probes": [
            {"stereotactic_coordinate_ap": "1.1", "targeted_structure": {"acronym": "ACB"}}]}]},
    {"procedure_type": "Water restriction", "start_date": "2024-03-10",
     "baseline_weight": "28.5", "target_fraction_weight": 85}]}
PROCEDURES_V2 = {"schema_version": "2.2.1", "subject_procedures": [
    {"object_type": "Surgery", "start_date": "2024-04-01", "procedures": [
        {"object_type": "Brain injection", "relative_position": ["Right"],
         "injection_materials": [{"name": "pAAV-Ef1a-DIO ChRmine-eYFP-WPRE"}],
         "targeted_structure": None},
        {"object_type": "Probe implant", "device_config": {
            "primary_targeted_structure": {"acronym": "PL", "name": "Prelimbic area"},
            "other_targeted_structure": None}}]}]}

RECORDS = [
    # mouse 100: 1.x records; an older record with stale genotype must lose to the newer one
    {"name": "behavior_100_2024-05-01_10-00-00", "created": "2024-05-01",
     "subject": {**SUBJECT_V1, "genotype": "old"}, "procedures": PROCEDURES_V1,
     # the raw record lists videos; its processed copy below does not
     "data_description": {"modality": [{"abbreviation": "behavior-videos"}]}},
    {"name": "behavior_100_2024-05-01_10-00-00_processed_2024-05-02", "created": "2024-05-02",
     "subject": SUBJECT_V1, "procedures": PROCEDURES_V1,
     "external_links": {"Code Ocean": ["co-abc"]},
     "data_description": {"project_name": "Proj A", "investigators": [{"name": "PI One"}],
                          "modality": [{"abbreviation": "behavior"},
                                       {"abbreviation": "fib"}]},
     "session": {"session_start_time": "2024-05-01T10:00:00-07:00",
                 "experimenter_full_name": ["Someone Else"],
                 "stimulus_epochs": [{"output_parameters": {"water": {"water_day_total": 9.9}}}]}},
    # mouse 200: 2.x records, linked by start time (no co_asset_id in the session table)
    {"name": "behavior_200_2024-05-03_09-00-00", "created": "2024-05-03",
     "subject": SUBJECT_V2, "procedures": PROCEDURES_V2,
     "data_description": {"project_name": "Proj B",
                          "modality": [{"abbreviation": "behavior-videos"}]},
     "session": {"session_start_time": "2024-05-03T09:00:30-07:00",
                 "session_end_time": "2024-05-03T10:15:00-07:00",
                 "experimenter_full_name": ["bowen.tan"], "animal_weight_post": "21.5",
                 "session_type": "Uncoupled Baiting", "rig_id": "446_6D_20250107",
                 "stimulus_epochs": [{"output_parameters": {
                     "water": {"water_day_total": 1.1}, "meta": {"box": "446-6-D"},
                     "task_parameters": {"stage_in_use": "final",
                                         "curriculum_in_use": "Uncoupled Baiting (v2.3@1.0)"}}}]}},
    {"name": "behavior_500_2024-06-01_12-57-50", "created": "2024-06-02",
     "subject": {"subject_id": "500"}, "data_description": {"project_name": "Proj C"},
     "session": {"session_start_time": "2024-06-01T12:57:50-07:00"}},
    # a separate ephys asset of the same session (same start), and one from later that day
    # an ephys recording that starts 10 min early and spans the session
    {"name": "ecephys_200_2024-05-03_08-50-00", "created": "2024-05-04",
     "subject": {"subject_id": "200"}, "data_description": {"modality": [
         {"abbreviation": "ecephys"}]},
     "session": {"session_start_time": "2024-05-03T08:50:00-07:00",
                 "session_end_time": "2024-05-03T10:30:00-07:00"}},
    # a later session that day (must not count) and a stub with no end time, 10 s off
    {"name": "behavior_200_2024-05-03_16-00-00", "created": "2024-05-04",
     "subject": {"subject_id": "200"}, "data_description": {"modality": [
         {"abbreviation": "fib"}]},
     "session": {"session_start_time": "2024-05-03T16:00:00-07:00",
                 "session_end_time": "2024-05-03T17:00:00-07:00"}},
]

SESSIONS = pd.DataFrame([
    # pipeline row; co-linked; values copied (cleaned) and preferred over docDB's
    {"_session_id": "100_2024-05-01_100000", "subject_id": "100", "session_date": "2024-05-01",
     "institute": "AIND", "co_asset_id": "co-abc", "session": 5.0,
     "session_start_time": "2024-05-01 10:00:00.5-07:00",
     "session_end_time": "2024-05-01 11:15:00.123456", "trainer": "bowen.tan", "room": "446",
     "curriculum_version": "v2.3", "current_stage_actual": "STAGE_FINAL",
     "water_day_total": 1.2, "notes": " \n"},
    # never processed by the pipeline: filled from its docDB record
    {"_session_id": "200_2024-05-03_090000", "subject_id": "200", "session_date": "2024-05-03",
     "institute": "AIND", "co_asset_id": None, "session": None,
     "session_start_time": "2024-05-03 09:00:00", "session_end_time": "2024-05-03 10:15:00"},
    # placeholders become None, except off-curriculum 'None'
    {"_session_id": "300_2023-01-05_080000", "subject_id": "300", "session_date": "2023-01-05",
     "institute": "AIND", "co_asset_id": None, "session": 1.0,
     "session_start_time": "2023-01-05 08:00:00", "trainer": "None", "room": "NA",
     "current_stage_actual": "None", "PI": ""},
    {"_session_id": "400_2023-06-01_080000", "subject_id": "400", "session_date": "2023-06-01",
     "institute": "AIND", "co_asset_id": None, "session": 1.0,
     "session_start_time": "2023-06-01 08:00:00"},
    # Janelia bpod: start labelled UTC but local; end has a Unix timestamp glued on
    {"_session_id": "300_2019-09-11_135646", "subject_id": "300", "session_date": "2019-09-11",
     "institute": "Janelia", "co_asset_id": None, "session": 3.0,
     "session_start_time": "2019-09-11 13:56:46+00:00",
     "session_end_time": "2019-09-11 15:03:18.1568214198", "trainer": "Han Hou", "room": "NA"},
    # table start runs 6 min after the acquisition; the session-id time still matches
    {"_session_id": "500_2024-06-01_125753", "subject_id": "500", "session_date": "2024-06-01",
     "institute": "AIND", "co_asset_id": None, "session": 2.0,
     "session_start_time": "2024-06-01 13:04:02-07:00", "trainer": "Ella Hilton"},
])

SERVICE = {
    ("300", "subject"): {"subject_id": "300", "sex": "Male", "date_of_birth": "2022-10-01",
                         "genotype": "VGAT-ChR2-YFP/wt"},
    ("300", "procedures"): {"subject_procedures": [
        {"procedure_type": "Surgery", "start_date": "2022-12-01", "procedures": []}]},
    # birth date after the first session: must be rejected
    ("400", "subject"): {"subject_id": "400", "sex": "Female", "date_of_birth": "2024-01-01",
                         "genotype": "wt/wt"},
}


class FakeService:
    """Records every call so tests can check who was looked up."""

    def __init__(self):
        """Start with no calls."""
        self.calls = []

    def __call__(self, subject_id, kind):
        """Return the canned record (or None) and log the call."""
        self.calls.append((subject_id, kind))
        return SERVICE.get((subject_id, kind))


class TestParsing(unittest.TestCase):
    """Pure parsing helpers."""

    def test_parse_subject_v1_and_v2(self):
        """Both schema layouts give the same flat fields."""
        v1 = md.parse_subject(SUBJECT_V1)
        self.assertEqual((v1["sex"], v1["date_of_birth"], v1["driver_line"], v1["cage_id"]),
                         ("Male", "2024-01-01", "Dbh-Cre-KI", "C9"))
        self.assertEqual(v1["genotype"], "Dbh-Cre-KI/wt;Ai14(RCL-tdT)/wt")  # stripped
        v2 = md.parse_subject(SUBJECT_V2)
        self.assertEqual((v2["sex"], v2["driver_line"], v2["source_organization"]),
                         ("Female", "wt", "Other"))
        self.assertIsNone(md.parse_subject({"subject_id": "1"}))
        self.assertIsNone(md.parse_subject(None))

    def test_driver_line_and_trainer(self):
        """Genotype and trainer normalisation."""
        self.assertEqual(md.driver_line("wt/wt "), "wt")
        self.assertIsNone(md.driver_line(None))
        self.assertEqual(md.normalize_trainer("bowen.tan"), "Bowen Tan")
        self.assertEqual(md.normalize_trainer("Bowen  Tan"), "Bowen Tan")
        self.assertIsNone(md.normalize_trainer("None"))

    def test_procedure_rows(self):
        """Steps flatten with materials, targets, side and coordinates; 2.x works too."""
        rows = md.procedure_rows(PROCEDURES_V1)
        self.assertEqual(len(rows), 3)
        inj, fiber, water = rows
        self.assertEqual((inj["step_type"], inj["materials"], inj["targets"], inj["hemisphere"]),
                         ("Nanoject injection", "AAV1-hSyn-FLEX-GCaMP8s", "ACB", "Left"))
        self.assertEqual((inj["ap"], inj["ml"], inj["depth"]), (1.1, -1.2, 4.0))
        self.assertEqual((fiber["targets"], fiber["ap"]), ("ACB", 1.1))
        self.assertEqual((water["procedure_type"], water["baseline_weight"],
                          water["target_fraction_weight"], water["step_index"]),
                         ("Water restriction", 28.5, 85.0, None))
        (row, implant) = md.procedure_rows(PROCEDURES_V2)
        self.assertEqual((implant["step_type"], implant["targets"]), ("Probe implant", "PL"))
        self.assertEqual((row["procedure_type"], row["step_type"], row["hemisphere"],
                          row["targets"]), ("Surgery", "Brain injection", "Right", None))

    def test_best_procedures_record(self):
        """A newer but thinner procedures record loses to an older, richer one."""
        # thinner = more rows but nothing named (a re-registered old asset)
        thin = {"subject_procedures": [{"procedure_type": "Surgery", "procedures": [
            {"procedure_type": "Headframe"}] * 5}]}
        records = [
            {"created": "2024-01-01", "subject": {"subject_id": "1"}, "procedures": PROCEDURES_V1},
            {"created": "2025-01-01", "subject": {"subject_id": "1"}, "procedures": thin},
            {"created": "2025-01-01", "subject": {"subject_id": "1"},
             "procedures": {"subject_procedures": []}},
        ]
        self.assertIs(md._best_by_subject(records, "procedures")["1"], PROCEDURES_V1)
        newer = {**SUBJECT_V1, "genotype": "new"}
        records = [{"created": "2024", "subject": SUBJECT_V1},
                   {"created": "2025", "subject": newer}]
        self.assertIs(md._best_by_subject(records, "subject")["100"], newer)

    def test_code_ocean_ids_layouts(self):
        """external_links as a dict of lists, a dict of str, or a list of dicts."""
        self.assertEqual(md._code_ocean_ids({"external_links": {"Code Ocean": ["a"]}}), ["a"])
        self.assertEqual(md._code_ocean_ids({"external_links": {"Code Ocean": "a"}}), ["a"])
        self.assertEqual(md._code_ocean_ids(
            {"external_links": [{"system": "Code Ocean", "url": "a"}]}), ["a"])


class TestRelease(unittest.TestCase):
    """End-to-end build into a local prefix, then read back through the query helpers."""

    def setUp(self):
        """Write the session table into a temporary database prefix."""
        self.tmp = tempfile.TemporaryDirectory()
        self.prefix = self.tmp.name
        self.session_path = os.path.join(self.prefix, "session_table.parquet")
        SESSIONS.to_parquet(self.session_path, index=False)
        self.service = FakeService()

    def tearDown(self):
        """Remove the temporary prefix."""
        self.tmp.cleanup()

    def _build(self, **kwargs):
        """Build release 20261212 under the temporary prefix."""
        return md.build_metadata_release(
            release="20261212", prefix=self.prefix, session_table=self.session_path,
            fetch_records=lambda ids: RECORDS, fetch_service=self.service, **kwargs)

    def test_build_and_read(self):
        """Source precedence, institute scoping, date check, session links and read-back."""
        dest = self._build()
        self.assertEqual(dest, f"{self.prefix}/metadata/20261212")
        self.assertEqual(query.list_metadata_releases(self.prefix), ["20261212"])

        subj = query.read_metadata("subject_table", prefix=self.prefix).set_index(
            ["institute", "subject_id"])
        self.assertEqual(subj.loc[("AIND", "100"), "genotype"],
                         "Dbh-Cre-KI/wt;Ai14(RCL-tdT)/wt")  # newest record wins
        self.assertEqual(subj.loc[("AIND", "100"), "metadata_source"], "docdb")
        self.assertFalse({"raw_subject_json", "raw_procedures_json"} & set(subj.columns))
        self.assertEqual(subj.loc[("AIND", "200"), "sex"], "Female")
        self.assertEqual(subj.loc[("AIND", "300"), "metadata_source"], "metadata_service")
        self.assertEqual(subj.loc[("AIND", "300"), "procedures_source"], "metadata_service")
        self.assertEqual(subj.loc[("AIND", "400"), "metadata_source"], "missing")  # rejected
        self.assertEqual(subj.loc[("Janelia", "300"), "metadata_source"], "missing")
        # Janelia id 300 shares a number with AIND 300: the service was asked once, as AIND
        self.assertEqual(self.service.calls.count(("300", "subject")), 1)
        self.assertNotIn(("100", "subject"), self.service.calls)

        proc = query.read_metadata("procedure_table", release="20261212", prefix=self.prefix)
        self.assertEqual(sorted(proc.subject_id.unique()), ["100", "200", "300"])
        self.assertEqual(proc.loc[proc.subject_id == "100", "procedures_source"].iloc[0],
                         "docdb")

        sess = query.read_metadata("session_metadata", prefix=self.prefix).set_index(
            "_session_id")
        self.assertEqual(len(sess), len(SESSIONS))
        a = sess.loc["100_2024-05-01_100000"]
        self.assertEqual((a.docdb_link, a.project_name, a.investigators, a.has_fib,
                          a.has_behavior_videos, a.trainer),
                         ("co_asset_id", "Proj A", "PI One", True, True, "Bowen Tan"))
        # pipeline values win over docDB's; light cleaning only
        self.assertEqual((a.pipeline_row, a.water_day_total, a.room, a.curriculum_version,
                          a.current_stage_actual), (True, 1.2, "446", "2.3", "STAGE_FINAL"))
        self.assertTrue(pd.isna(a.filled_from_docdb))
        self.assertTrue(pd.isna(a.notes))
        self.assertEqual(str(a.start_time_local), "2024-05-01 10:00:00")
        b = sess.loc["200_2024-05-03_090000"]
        self.assertEqual((b.docdb_link, b.docdb_name, b.project_name, b.has_behavior_videos,
                          b.has_ecephys, b.has_fib, b.trainer),
                         ("start_time", "behavior_200_2024-05-03_09-00-00", "Proj B", True,
                          True, False, "Bowen Tan"))
        # no pipeline row: filled from docDB (box name for rig, pipeline-style stage/version)
        self.assertEqual((b.pipeline_row, b.rig, b.task, b.weight_after, b.water_day_total,
                          b.current_stage_actual, b.curriculum_name, b.curriculum_version),
                         (False, "446-6-D", "Uncoupled Baiting", 21.5, 1.1, "STAGE_FINAL",
                          "Uncoupled Baiting", "2.3"))
        self.assertEqual(b.filled_from_docdb, "current_stage_actual,curriculum_name,"
                         "curriculum_version,rig,task,trainer,water_day_total,weight_after")
        c = sess.loc["300_2023-01-05_080000"]
        self.assertTrue(pd.isna(c.trainer) and pd.isna(c.room) and pd.isna(c.PI))
        self.assertEqual(c.current_stage_actual, "None")  # off curriculum, kept
        j = sess.loc["300_2019-09-11_135646"]
        self.assertEqual((str(j.start_time_local), str(j.end_time_local), j.trainer),
                         ("2019-09-11 13:56:46", "2019-09-11 15:03:18", "Han Hou"))
        e = sess.loc["500_2024-06-01_125753"]  # linked by the session-id time
        self.assertEqual((e.docdb_link, e.project_name, e.trainer),
                         ("start_time", "Proj C", "Ella Hilton"))
        self.assertTrue(pd.isna(sess.loc["300_2023-01-05_080000", "docdb_link"]))
        self.assertTrue(pd.isna(sess.loc["300_2019-09-11_135646", "has_fib"]))

    def test_refuse_overwrite_and_bad_release(self):
        """An existing release is kept unless overwrite=True; bad ids raise."""
        self._build()
        with self.assertRaises(FileExistsError):
            self._build()
        self._build(overwrite=True)
        with self.assertRaises(ValueError):
            md.build_metadata_release(release="2026-12-12", prefix=self.prefix,
                                      session_table=self.session_path,
                                      fetch_records=lambda ids: [])

    def test_no_metadata_service(self):
        """With the service off, docDB-less AIND mice stay missing and it is never called."""
        self._build(use_metadata_service=False)
        subj = query.read_metadata("subject_table", prefix=self.prefix)
        self.assertEqual(self.service.calls, [])
        # AIND 300, 400, 500 and Janelia 300
        self.assertEqual((subj.metadata_source == "missing").sum(), 4)

    def test_read_errors_and_snapshot_excludes_metadata(self):
        """Unknown table / no release raise; snapshots do not copy metadata/."""
        with self.assertRaises(FileNotFoundError):
            query.read_metadata(prefix=self.prefix)
        with self.assertRaises(ValueError):
            query.read_metadata("nope", prefix=self.prefix)
        self._build()
        snap = create_snapshot("20261213", prefix=self.prefix)
        self.assertTrue(os.path.exists(os.path.join(snap, "session_table.parquet")))
        self.assertFalse(os.path.exists(os.path.join(snap, "metadata")))


if __name__ == "__main__":
    unittest.main()
