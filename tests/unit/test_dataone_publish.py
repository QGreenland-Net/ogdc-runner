"""Offline tests for ogdc_runner.dataone.publish against in-memory fake member nodes."""

from __future__ import annotations

import base64
import io
import json
import pathlib
import types
from collections.abc import Iterable
from typing import Any

import d1_common.resource_map
import d1_common.system_metadata
import pytest
from lxml import etree

from ogdc_runner.dataone import publish

CN = "https://cn-stage.test.dataone.org/cn"
OWNER = "http://orcid.org/0000-0000-0000-0001"
ROBYN = "http://orcid.org/0000-0003-3160-132X"

EML = b"""<?xml version="1.0" encoding="UTF-8"?>
<eml:eml xmlns:eml="https://eml.ecoinformatics.org/eml-2.2.0" packageId="urn:uuid:eml-1" system="https://arcticdata.io">
  <dataset>
    <title>Seal tags</title>
    <creator><individualName><surName>Seal</surName></individualName></creator>
    <contact><individualName><surName>Seal</surName></individualName></contact>
    <!-- comments are allowed anywhere in EML; inserts must skip them -->
    <project><title>P</title><personnel><individualName><surName>X</surName></individualName><role>pi</role></personnel></project>
    <otherEntity id="urn-uuid-csv-1"><entityName>tags.csv</entityName><entityType>text/csv</entityType></otherEntity>
  </dataset>
</eml:eml>"""


class FakeMN:
    """The slice of the DataONE member node API that publish.py uses."""

    def __init__(
        self,
        node_id: str = "urn:node:mnTestARCTIC",
        writers: Iterable[str] = (OWNER, ROBYN),
    ) -> None:
        self.node_id = node_id
        self.writers = set(writers)
        self.objects: dict[str, bytes] = {}
        self.sysmeta: dict[str, Any] = {}
        self.calls: list[tuple[str, ...]] = []
        self.caller = ROBYN

    def _store(self, pid: str, obj: io.BytesIO, sm: Any) -> None:
        self.objects[pid] = obj.read()
        self.sysmeta[pid] = sm

    def seed(self, pid: str, content: bytes, fmt: str, sid: str | None = None) -> None:
        access = [(OWNER, "changePermission"), ("public", "read")]
        access += [(w, "write") for w in self.writers if w != OWNER]
        sm = d1_common.system_metadata.generate_system_metadata_pyxb(
            pid=pid,
            format_id=fmt,
            sciobj_stream=io.BytesIO(content),
            submitter_str=OWNER,
            rights_holder_str=OWNER,
            authoritative_mn_urn=self.node_id,
            sid=sid,
            access_list=access,
        )
        self._store(pid, io.BytesIO(content), sm)

    def seed_package(self) -> FakeMN:
        self.seed("urn:uuid:csv-1", b"a,b\n1,2\n", "text/csv")
        self.seed("urn:uuid:eml-1", EML, publish.EML_FORMAT_ID, sid="eml-sid")
        ore = d1_common.resource_map.ResourceMap(
            "resource_map_urn:uuid:eml-1",
            "urn:uuid:eml-1",
            ["urn:uuid:csv-1"],
            base_url=CN,
        )
        self.seed(
            "resource_map_urn:uuid:eml-1",
            ore.serialize_to_transport(),
            publish.ORE_FORMAT_ID,
        )
        return self

    # --- MN API surface used by publish.py ---
    def getCapabilities(self) -> types.SimpleNamespace:
        return types.SimpleNamespace(
            identifier=types.SimpleNamespace(value=lambda: self.node_id)
        )

    def get(self, pid: str) -> types.SimpleNamespace:
        return types.SimpleNamespace(content=self.objects[pid])

    def getSystemMetadata(self, pid: str) -> Any:
        return self.sysmeta[pid]

    def isAuthorized(self, _pid: str, _action: str) -> bool:
        if self.caller not in self.writers:
            msg = "NotAuthorized"
            raise RuntimeError(msg)
        return True

    def create(self, pid: str, obj: io.BytesIO, sm: Any) -> None:
        assert pid not in self.objects
        assert sm.identifier.value() == pid
        self.calls.append(("create", pid))
        self._store(pid, obj, sm)

    def update(self, pid: str, obj: io.BytesIO, new_pid: str, sm: Any) -> None:
        assert pid in self.objects
        assert new_pid not in self.objects
        assert sm.identifier.value() == new_pid
        assert sm.obsoletes.value() == pid, "new version must obsolete the old one"
        self.calls.append(("update", pid, new_pid))
        self._store(new_pid, obj, sm)


def _ore(mn: FakeMN, pid: str) -> Any:
    ore = d1_common.resource_map.ResourceMap(base_url=CN)
    ore.deserialize(data=mn.objects[pid], format="xml")
    return ore


def _derived_from(ore: Any, pid: str) -> set[str]:
    return {
        str(o).rsplit("/", 1)[-1]
        for _, _, o in ore.triples(
            (ore.getObjectByPid(pid), publish.PROV.wasDerivedFrom, None)
        )
    }


def _children(el: publish._Element | None) -> list[str]:
    assert el is not None
    return [etree.QName(c).localname for c in el.iterchildren(etree.Element)]


def _dataset(eml: bytes) -> publish._Element:
    ds = etree.fromstring(eml).find("dataset")
    assert ds is not None
    return ds


# --------------------------------------------------------------------------- #
# Mode: new derived dataset (seal tags case)
# --------------------------------------------------------------------------- #


def test_new_derived_dataset(tmp_path: pathlib.Path) -> None:
    prod = FakeMN(node_id="urn:node:ARCTIC").seed_package()  # source, read-only
    test = FakeMN()  # empty target node
    out = tmp_path / "seal_tags_greenland.gpkg"
    out.write_bytes(b"fake geopackage")

    r = publish.publish_new_dataset(
        test,
        [out],
        rights_holder=ROBYN,
        cn_base_url=CN,
        title="Seal tags, Greenland subset",
        abstract="Subset and reprojected.",
        creators=[
            publish.Person("Robyn", "Marowitz", "https://orcid.org/0000-0003-3160-132X")
        ],
        methods_text="Clipped to Greenland and reprojected to EPSG:3413 with ogdc-runner.",
        source_client=prod,
        source_resource_map_pid="resource_map_urn:uuid:eml-1",
        source_url="https://arcticdata.io/view/resource_map_urn:uuid:eml-1",
        bbox=publish.BoundingBox(-73, -11, 84, 59, description="Greenland"),
    )

    # Nothing written to the source node; everything created (no updates) on target
    assert prod.calls == []
    assert [c[0] for c in test.calls] == ["create"] * 3
    assert r.resource_map_pid == f"resource_map_{r.eml_pid}"

    # Robyn owns everything, private by default, on the target node
    # I think this is okay for testing, but open to suggestions
    for pid in [*r.new_data_pids.values(), r.eml_pid, r.resource_map_pid]:
        sm = test.sysmeta[pid]
        assert sm.rightsHolder.value() == ROBYN
        assert sm.accessPolicy is None
        assert sm.authoritativeMemberNode.value() == "urn:node:mnTestARCTIC"

    # EML in schema order, with the source dataset cited in methods/dataSource
    ds = _dataset(test.objects[r.eml_pid])
    assert _children(ds) == [
        "title",
        "creator",
        "abstract",
        "intellectualRights",
        "coverage",
        "contact",
        "methods",
        "otherEntity",
    ]
    src = ds.find("methods/methodStep/dataSource")
    assert _children(src) == ["title", "creator", "distribution", "contact"]
    assert ds.findtext("methods/methodStep/dataSource/title") == "Seal tags"
    assert ds.findtext("creator/userId") == "https://orcid.org/0000-0003-3160-132X"
    assert ds.findtext("coverage/geographicCoverage/geographicDescription") == (
        "Greenland"
    )

    # Provenance points across packages to the source CSV
    data_pid = r.new_data_pids["seal_tags_greenland.gpkg"]
    assert _derived_from(_ore(test, r.resource_map_pid), data_pid) == {"urn:uuid:csv-1"}


def test_new_dataset_public_and_no_source(tmp_path: pathlib.Path) -> None:
    test = FakeMN()
    out = tmp_path / "x.csv"
    out.write_text("a\n1\n")
    r = publish.publish_new_dataset(
        test,
        [out],
        rights_holder=ROBYN,
        cn_base_url=CN,
        title="T",
        abstract="A",
        creators=[publish.Person("R", "M")],
        methods_text="m",
        public=True,
    )
    sm = test.sysmeta[r.eml_pid]
    assert {(a.subject[0].value(), a.permission[0]) for a in sm.accessPolicy.allow} == {
        ("public", "read")
    }
    assert (
        _dataset(test.objects[r.eml_pid]).find("methods/methodStep/dataSource") is None
    )


def test_new_dataset_without_creators_credits_qgreenland_net(
    tmp_path: pathlib.Path,
) -> None:
    # NOTE: do I want to be the owner for this test or should I do something else
    test = FakeMN()
    out = tmp_path / "x.csv"
    out.write_text("a\n1\n")
    r = publish.publish_new_dataset(
        test,
        [out],
        rights_holder=ROBYN,
        cn_base_url=CN,
        title="T",
        abstract="A",
        methods_text="m",
    )
    ds = _dataset(test.objects[r.eml_pid])
    assert ds.findtext("creator/organizationName") == "QGreenland-Net"
    assert ds.findtext("contact/organizationName") == "QGreenland-Net"


# --------------------------------------------------------------------------- #
# commented out for now
# Mode: new version of a dataset you own
# --------------------------------------------------------------------------- #


# def test_new_version(tmp_path: pathlib.Path) -> None:
#     mn = FakeMN().seed_package()
#     out = tmp_path / "tags_epsg3413.gpkg"
#     out.write_bytes(b"fake geopackage")
#
#     r = publish.publish_new_version(
#         mn,
#         "resource_map_urn:uuid:eml-1",
#         [out],
#         cn_base_url=CN,
#         methods_text="Reprojected tags.csv to EPSG:3413 with ogdc-runner.",
#     )
#
#     assert [c[0] for c in mn.calls] == ["create", "update", "update"]
#     assert mn.calls[1][1] == "urn:uuid:eml-1"
#     assert mn.calls[2][1] == "resource_map_urn:uuid:eml-1"
#
#     data_pid = r.new_data_pids["tags_epsg3413.gpkg"]
#     sm = mn.sysmeta[data_pid]
#     assert sm.formatId == "application/geopackage+sqlite3"
#     assert sm.rightsHolder.value() == OWNER
#     assert {OWNER, ROBYN, "public"} <= {
#         a.subject[0].value() for a in sm.accessPolicy.allow
#     }
#
#     root = etree.fromstring(mn.objects[r.eml_pid])
#     assert root.get("packageId") == r.eml_pid
#     assert _children(root.find("dataset")) == [
#         "title",
#         "creator",
#         "contact",
#         "methods",
#         "project",
#         "otherEntity",
#         "otherEntity",
#     ]
#     assert mn.sysmeta[r.eml_pid].seriesId.value() == "eml-sid"
#
#     ore = _ore(mn, r.resource_map_pid)
#     assert ore.getAggregatedScienceMetadataPids() == [r.eml_pid]
#     assert set(ore.getAggregatedScienceDataPids()) == {"urn:uuid:csv-1", data_pid}
#     assert _derived_from(ore, data_pid) == {"urn:uuid:csv-1"}
#
#
# def test_new_version_without_write_access_writes_nothing(
#     tmp_path: pathlib.Path,
# ) -> None:
#     mn = FakeMN(writers=(OWNER,)).seed_package()  # Robyn not a writer
#     out = tmp_path / "x.csv"
#     out.write_text("a\n")
#     with pytest.raises(publish.NotAuthorizedError):
#         publish.publish_new_version(
#             mn, "resource_map_urn:uuid:eml-1", [out], cn_base_url=CN
#         )
#     assert mn.calls == []


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def test_subject_from_token() -> None:
    claims = (
        base64.urlsafe_b64encode(json.dumps({"userId": ROBYN}).encode())
        .decode()
        .rstrip("=")
    )
    assert publish.subject_from_token(f"hdr.{claims}.sig") == ROBYN


def test_eml_without_dataset_fails() -> None:
    with pytest.raises(ValueError, match="no <dataset> element"):
        publish._update_eml(b"<eml/>", "urn:uuid:x", [])


def test_group_access_stays_private(tmp_path: pathlib.Path) -> None:
    g = "CN=qgreenland-net,DC=dataone,DC=org"
    test = FakeMN()
    out = tmp_path / "x.csv"
    out.write_text("a\n1\n")
    r = publish.publish_new_dataset(
        test,
        [out],
        rights_holder=ROBYN,
        cn_base_url=CN,
        title="T",
        abstract="A",
        creators=[publish.Person("R", "M")],
        methods_text="m",
        extra_access=[(g, "write"), (g, "changePermission")],
    )
    for pid in [*r.new_data_pids.values(), r.eml_pid, r.resource_map_pid]:
        rules = {
            a.subject[0].value(): set(a.permission)
            for a in test.sysmeta[pid].accessPolicy.allow
        }
        assert rules == {g: {"write", "changePermission"}}  # no public read
