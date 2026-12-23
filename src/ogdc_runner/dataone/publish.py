"""Publish ogdc-runner workflow outputs to DataONE.

Two modes:

new     -- Create a NEW dataset derived from a source dataset (e.g. the seal
           tags recipe: grab the Greenland subset of someone else's ADC data,
           transform it, publish the result as its own package). The new EML
           records the source via <methods><methodStep><dataSource>, and the
           resource map links outputs to source objects with prov:wasDerivedFrom.
           The token's owner becomes rightsHolder of everything.

update  -- Add outputs to a dataset you already have write access to, as a new
           version (new data objects -> new EML version -> new resource map
           version, in that order so the resource map never points at objects
           that don't exist yet).

Auth: a DataONE token (MetacatUI > My profile > Settings > Authentication
Token). It is a JWT; the ORCID it belongs to is read from it.
"""

from __future__ import annotations

import argparse
import base64
import copy
import dataclasses
import hashlib
import io
import json
import logging
import mimetypes
import os
import pathlib
import uuid
from collections.abc import Callable, Iterable, Sequence
from typing import Any

import d1_client.mnclient_2_0
import d1_common.resource_map
import d1_common.system_metadata
import d1_common.types.dataoneTypes_v2_0 as v2
import rdflib
from lxml import etree

log = logging.getLogger(__name__)

# d1_python ships no type information: its clients and pyxb SystemMetadata
# objects are `Any` to mypy. These aliases just document what's expected.
D1Client = Any  # d1_client.mnclient_2_0.MemberNodeClient_2_0, or a test fake
SysMeta = Any  # d1_common.types.dataoneTypes_v2_0.SystemMetadata
_Element = etree._Element
MakeSysMeta = Callable[[str, str, bytes, str | None], SysMeta]

PROV = rdflib.Namespace("http://www.w3.org/ns/prov#")
EML_NS = "https://eml.ecoinformatics.org/eml-2.2.0"
EML_FORMAT_ID = EML_NS
ORE_FORMAT_ID = "http://www.openarchives.org/ore/terms"
CC_BY = (
    "This work is dedicated to the public domain under the Creative Commons "
    "Attribution 4.0 International (CC BY 4.0) license."
)
DEFAULT_CREATOR_ORG = "QGreenland-Net"

# DataONE formatIds (https://cn.dataone.org/cn/v2/formats) for common outputs.
FORMAT_IDS = {
    ".csv": "text/csv",
    ".tif": "image/geotiff",
    ".tiff": "image/geotiff",
    ".nc": "netCDF-4",
    ".gpkg": "application/geopackage+sqlite3",
    ".geojson": "application/geo+json",
    ".json": "application/json",
    ".parquet": "application/vnd.apache.parquet",
    ".zip": "application/zip",
    ".txt": "text/plain",
}

# EML 2.2 <dataset> child ordering we need to respect when inserting.
_AFTER_ENTITIES = (
    "referencePublication",
    "usageCitation",
    "literatureCited",
    "annotations",
)
_AFTER_METHODS = (
    "project",
    "dataTable",
    "spatialRaster",
    "spatialVector",
    "storedProcedure",
    "view",
    "otherEntity",
    *_AFTER_ENTITIES,
)


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #


@dataclasses.dataclass
class PublishResult:
    new_data_pids: dict[str, str]  # filename -> pid
    eml_pid: str
    resource_map_pid: str


@dataclasses.dataclass
class Person:
    given_name: str
    sur_name: str
    orcid: str | None = None  # "https://orcid.org/0000-..."
    email: str | None = None


@dataclasses.dataclass
class BoundingBox:
    west: float
    east: float
    north: float
    south: float
    description: str = "Study area"


def new_pid() -> str:
    return f"urn:uuid:{uuid.uuid4()}"


def resource_map_pid_for(eml_pid: str) -> str:
    return f"resource_map_{eml_pid}"  # MetacatUI convention


def format_id_for(path: pathlib.Path) -> str:
    if path.suffix.lower() in FORMAT_IDS:
        return FORMAT_IDS[path.suffix.lower()]
    guessed, _ = mimetypes.guess_type(path.name)
    return guessed or "application/octet-stream"


def subject_from_token(token: str) -> str:
    """The DataONE subject (ORCID URI) a token belongs to. No signature check."""
    payload = token.split(".")[1]
    payload += "=" * (-len(payload) % 4)
    claims: dict[str, Any] = json.loads(base64.urlsafe_b64decode(payload))
    return str(claims.get("userId") or claims["sub"])


def make_client(base_url: str, token: str | None = None) -> D1Client:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return d1_client.mnclient_2_0.MemberNodeClient_2_0(base_url, headers=headers)


def _sub(parent: _Element, tag: str, text: object = None, **attrib: str) -> _Element:
    el = etree.SubElement(parent, tag, attrib)
    if text is not None:
        el.text = str(text)
    return el


def _insert_before(
    parent: _Element, new_el: _Element, before_tags: Sequence[str]
) -> None:
    # iterchildren(etree.Element) skips comments and processing instructions,
    # whose .tag isn't a string (lxml's stubs claim it always is).
    for child in parent.iterchildren(etree.Element):
        if etree.QName(child).localname in before_tags:
            child.addprevious(new_el)
            return
    parent.append(new_el)


def _to_bytes(root: _Element, *, pretty_print: bool = False) -> bytes:
    return etree.tostring(
        root, xml_declaration=True, encoding="UTF-8", pretty_print=pretty_print
    )


@dataclasses.dataclass
class _Package:
    resource_map_pid: str
    eml_pid: str
    data_pids: list[str]
    eml_bytes: bytes


def _read_package(
    client: D1Client, resource_map_pid: str, cn_base_url: str
) -> _Package:
    ore = d1_common.resource_map.ResourceMap(base_url=cn_base_url)
    ore.deserialize(data=client.get(resource_map_pid).content, format="xml")
    eml_pids: list[str] = ore.getAggregatedScienceMetadataPids()
    if len(eml_pids) != 1:
        msg = f"Expected one metadata doc in {resource_map_pid}, found {eml_pids}"
        raise ValueError(msg)
    return _Package(
        resource_map_pid=resource_map_pid,
        eml_pid=eml_pids[0],
        data_pids=list(ore.getAggregatedScienceDataPids()),
        eml_bytes=client.get(eml_pids[0]).content,
    )


# --------------------------------------------------------------------------- #
# SystemMetadata
# --------------------------------------------------------------------------- #


def _sysmeta(
    pid: str,
    format_id: str,
    content: bytes,
    *,
    rights_holder: str,
    node_id: str,
    access_policy: Any = None,
    replication_policy: Any = None,
    file_name: str | None = None,
    obsoletes: str | None = None,
    sid: str | None = None,
) -> SysMeta:
    sm = d1_common.system_metadata.generate_system_metadata_pyxb(
        pid=pid,
        format_id=format_id,
        sciobj_stream=io.BytesIO(content),
        submitter_str=rights_holder,  # the MN overwrites this with the token subject
        rights_holder_str=rights_holder,
        authoritative_mn_urn=node_id,
        file_name=file_name,
        obsoletes_pid=obsoletes,
        sid=sid,
    )
    # Always overwrite: generate_system_metadata_pyxb defaults to public read.
    sm.accessPolicy = (
        copy.deepcopy(access_policy) if access_policy is not None else None
    )
    if replication_policy is not None:
        sm.replicationPolicy = copy.deepcopy(replication_policy)
    return sm


def _sysmeta_like(
    template: SysMeta,
    pid: str,
    format_id: str,
    content: bytes,
    *,
    file_name: str | None = None,
    obsoletes: str | None = None,
) -> SysMeta:
    """SystemMetadata inheriting owner, access, replication and node from `template`."""
    return _sysmeta(
        pid,
        format_id,
        content,
        rights_holder=template.rightsHolder.value(),
        node_id=template.authoritativeMemberNode.value(),
        access_policy=template.accessPolicy,
        replication_policy=template.replicationPolicy,
        file_name=file_name,
        obsoletes=obsoletes,
    )


def _access_policy(
    public: bool, extra: Iterable[tuple[str, str]] | None
) -> Any:  # v2.AccessPolicy | None
    """Access rules beyond the rightsHolder (who implicitly has full rights)."""
    # Built by hand: the d1_common helpers silently add public read.
    rules: dict[str, list[str]] = {}
    for subj, perm in extra or []:
        rules.setdefault(subj, []).append(perm)
    if public:
        rules.setdefault("public", []).append("read")
    if not rules:
        return None
    policy = v2.AccessPolicy()
    for subj, perms in rules.items():
        rule = v2.AccessRule()
        rule.subject.append(subj)
        for perm in perms:
            rule.permission.append(perm)
        policy.allow.append(rule)
    return policy


# --------------------------------------------------------------------------- #
# EML pieces
# --------------------------------------------------------------------------- #


def _other_entity(
    pid: str,
    path: pathlib.Path,
    content: bytes,
    format_id: str,
    cn_base_url: str,
    description: str | None = None,
) -> _Element:
    ent = etree.Element(
        "otherEntity", {"id": pid.replace(":", "-"), "scope": "document"}
    )
    _sub(ent, "entityName", path.name)
    if description:
        _sub(ent, "entityDescription", description)
    phys = _sub(ent, "physical", scope="document")
    _sub(phys, "objectName", path.name)
    _sub(phys, "size", len(content), unit="bytes")
    _sub(phys, "authentication", hashlib.md5(content).hexdigest(), method="MD5")
    _sub(
        _sub(_sub(phys, "dataFormat"), "externallyDefinedFormat"),
        "formatName",
        format_id,
    )
    online = _sub(_sub(phys, "distribution"), "online")
    _sub(
        online,
        "url",
        f"{cn_base_url.rstrip('/')}/v2/resolve/{pid}",
        function="download",
    )
    _sub(ent, "entityType", format_id)
    return ent


def _party(tag: str, p: Person | None) -> _Element:
    """A creator/contact element: a person, or the QGreenland-Net org if None."""
    el = etree.Element(tag)
    if p is None:
        _sub(el, "organizationName", DEFAULT_CREATOR_ORG)
        return el
    name = _sub(el, "individualName")
    _sub(name, "givenName", p.given_name)
    _sub(name, "surName", p.sur_name)
    if p.email:
        _sub(el, "electronicMailAddress", p.email)
    if p.orcid:
        _sub(el, "userId", p.orcid, directory="https://orcid.org")
    return el


def _method_step(
    text: str, source_eml: bytes | None = None, source_url: str | None = None
) -> _Element:
    """A <methodStep>; with source_eml, adds a <dataSource> citing that dataset."""
    step = etree.Element("methodStep")
    _sub(_sub(step, "description"), "para", text)
    if source_eml is not None:
        src_ds = etree.fromstring(source_eml).find("dataset")
        if src_ds is None:
            msg = "Source EML has no <dataset> element"
            raise ValueError(msg)
        ds = _sub(step, "dataSource")
        # dataSource is a dataset-type: title, creator(s), contact are required.
        for tag in ("title", "creator", "contact"):
            for el in src_ds.findall(tag):
                ds.append(copy.deepcopy(el))
        if source_url:
            # In EML's schema order, distribution sits after creator, before contact.
            dist = etree.Element("distribution")
            _sub(_sub(dist, "online"), "url", source_url, function="information")
            _insert_before(ds, dist, ("coverage", "contact"))
    return step


def _add_methods_step(dataset: _Element, step: _Element) -> None:
    methods = dataset.find("methods")
    if methods is None:
        methods = etree.Element("methods")
        _insert_before(dataset, methods, _AFTER_METHODS)
    _insert_before(methods, step, ("sampling", "qualityControl"))


def _bbox_coverage(bbox: BoundingBox) -> _Element:
    cov = etree.Element("coverage")
    geo = _sub(cov, "geographicCoverage")
    _sub(geo, "geographicDescription", bbox.description)
    bc = _sub(geo, "boundingCoordinates")
    _sub(bc, "westBoundingCoordinate", bbox.west)
    _sub(bc, "eastBoundingCoordinate", bbox.east)
    _sub(bc, "northBoundingCoordinate", bbox.north)
    _sub(bc, "southBoundingCoordinate", bbox.south)
    return cov


def _build_new_eml(
    pid: str,
    *,
    title: str,
    abstract: str,
    creators: Sequence[Person],
    contact: Person | None,
    entities: Iterable[_Element],
    method_step: _Element,
    license_text: str = CC_BY,
    bbox: BoundingBox | None = None,
    keywords: Sequence[str] | None = None,
) -> bytes:
    """EML for a new dataset. With no creators, credits QGreenland-Net."""
    root = etree.Element(
        f"{{{EML_NS}}}eml",
        {"packageId": pid, "system": "https://arcticdata.io"},
        nsmap={"eml": EML_NS},
    )
    ds = _sub(root, "dataset")
    _sub(ds, "title", title)
    parties: Sequence[Person | None] = creators or [None]
    for c in parties:
        ds.append(_party("creator", c))
    _sub(_sub(ds, "abstract"), "para", abstract)
    if keywords:
        ks = _sub(ds, "keywordSet")
        for k in keywords:
            _sub(ks, "keyword", k)
    _sub(_sub(ds, "intellectualRights"), "para", license_text)
    if bbox:
        ds.append(_bbox_coverage(bbox))
    ds.append(_party("contact", contact))
    methods = _sub(ds, "methods")
    methods.append(method_step)
    for e in entities:
        ds.append(e)
    return _to_bytes(root, pretty_print=True)


def _update_eml(
    eml_bytes: bytes,
    new_eml_pid: str,
    entities: Iterable[_Element],
    method_step: _Element | None = None,
) -> bytes:
    root = etree.fromstring(eml_bytes)
    root.set("packageId", new_eml_pid)  # ADC keeps packageId == EML pid
    dataset = root.find("dataset")
    if dataset is None:
        msg = "EML has no <dataset> element"
        raise ValueError(msg)
    if method_step is not None:
        _add_methods_step(dataset, method_step)
    for ent in entities:
        _insert_before(dataset, ent, _AFTER_ENTITIES)
    return _to_bytes(root)


# --------------------------------------------------------------------------- #
# Resource map
# --------------------------------------------------------------------------- #


def build_resource_map(
    ore_pid: str,
    eml_pid: str,
    data_pids: Iterable[str],
    derived_from: dict[str, list[str]],
    cn_base_url: str,
) -> bytes:
    """derived_from: {output_pid: [input_pid, ...]} -> prov:wasDerivedFrom triples.

    Input pids may live in another package (or on another node); DataONE
    resolves them through the CN.
    """
    data_pids = list(data_pids)
    ore = d1_common.resource_map.ResourceMap(
        ore_pid=ore_pid,
        scimeta_pid=eml_pid,
        scidata_pid_list=data_pids,
        base_url=cn_base_url,
    )
    in_package = set(data_pids)
    for out_pid, in_pids in derived_from.items():
        for in_pid in in_pids:
            if in_pid in in_package:
                in_ref = ore.getObjectByPid(in_pid)
            else:  # lives in another package: same CN resolve URI the library uses
                in_ref = rdflib.URIRef(ore._pid_to_id(in_pid))
            ore.add((ore.getObjectByPid(out_pid), PROV.wasDerivedFrom, in_ref))
    result: bytes = ore.serialize_to_transport()
    return result


# --------------------------------------------------------------------------- #
# Shared: upload data objects
# --------------------------------------------------------------------------- #


def _upload(
    client: D1Client,
    paths: Iterable[pathlib.Path | str],
    make_sysmeta: MakeSysMeta,
    cn_base_url: str,
    description: str | None,
) -> tuple[dict[str, str], list[_Element]]:
    pids: dict[str, str] = {}
    entities: list[_Element] = []
    for path in map(pathlib.Path, paths):
        content, pid, fmt = path.read_bytes(), new_pid(), format_id_for(path)
        log.info("create %s (%s, %d bytes) -> %s", path.name, fmt, len(content), pid)
        client.create(
            pid, io.BytesIO(content), make_sysmeta(pid, fmt, content, path.name)
        )
        pids[path.name] = pid
        entities.append(
            _other_entity(pid, path, content, fmt, cn_base_url, description)
        )
    return pids, entities


# --------------------------------------------------------------------------- #
# Mode 1: new derived dataset
# --------------------------------------------------------------------------- #


def publish_new_dataset(
    client: D1Client,
    output_paths: Iterable[pathlib.Path | str],
    *,
    rights_holder: str,
    cn_base_url: str,
    title: str,
    abstract: str,
    methods_text: str,
    creators: Sequence[Person] = (),
    source_client: D1Client | None = None,
    source_resource_map_pid: str | None = None,
    source_input_pids: list[str] | None = None,
    source_url: str | None = None,
    contact: Person | None = None,
    public: bool = False,
    extra_access: Iterable[tuple[str, str]] | None = None,
    bbox: BoundingBox | None = None,
    keywords: Sequence[str] | None = None,
    entity_description: str | None = None,
) -> PublishResult:
    """Create a new package from `output_paths`, optionally derived from a source.

    Args:
        client: Member node client to publish to.
        output_paths: Files to upload as the dataset's data objects.
        rights_holder: DataONE subject (ORCID URI) that will own everything.
        cn_base_url: Coordinating node base URL, used for resolve links.
        title: Dataset title.
        abstract: Dataset abstract.
        methods_text: Description of how the outputs were produced.
        creators: People credited as creators. If empty, the dataset is
            credited to QGreenland-Net.
        source_client: Client for the node holding the source dataset, if
            different from `client` (e.g. reading production, writing test).
        source_resource_map_pid: Resource map PID of the source dataset, cited
            in the new EML's methods.
        source_input_pids: The specific source objects the recipe used.
            Defaults to every data object in the source package.
        source_url: Landing page for the source dataset, linked in the citation.
        contact: Dataset contact. Defaults to the first creator, or
            QGreenland-Net.
        public: Add public read access. Defaults to private; the ADC
            moderation flow handles making real datasets public.
        extra_access: Additional (subject, permission) access rules, e.g. for
            a group.
        bbox: Geographic coverage for the dataset.
        keywords: Keywords for the dataset.
        entity_description: Description attached to each uploaded file.

    Returns:
        The PIDs of the new data objects, EML, and resource map.
    """
    node_id: str = client.getCapabilities().identifier.value()
    access = _access_policy(public, extra_access)

    source_eml = None
    if source_resource_map_pid:
        src = _read_package(
            source_client or client, source_resource_map_pid, cn_base_url
        )
        source_eml = src.eml_bytes
        if source_input_pids is None:
            source_input_pids = src.data_pids

    def make_sm(
        pid: str, fmt: str, content: bytes, file_name: str | None = None
    ) -> SysMeta:
        return _sysmeta(
            pid,
            fmt,
            content,
            rights_holder=rights_holder,
            node_id=node_id,
            access_policy=access,
            file_name=file_name,
        )

    data_pids, entities = _upload(
        client, output_paths, make_sm, cn_base_url, entity_description
    )

    eml_pid = new_pid()
    eml = _build_new_eml(
        eml_pid,
        title=title,
        abstract=abstract,
        creators=creators,
        contact=contact or (creators[0] if creators else None),
        entities=entities,
        method_step=_method_step(methods_text, source_eml, source_url),
        bbox=bbox,
        keywords=keywords,
    )
    log.info("create EML %s", eml_pid)
    client.create(eml_pid, io.BytesIO(eml), make_sm(eml_pid, EML_FORMAT_ID, eml))

    ore_pid = resource_map_pid_for(eml_pid)
    derived = (
        dict.fromkeys(data_pids.values(), source_input_pids)
        if source_input_pids
        else {}
    )
    ore = build_resource_map(ore_pid, eml_pid, data_pids.values(), derived, cn_base_url)
    log.info("create resource map %s", ore_pid)
    client.create(ore_pid, io.BytesIO(ore), make_sm(ore_pid, ORE_FORMAT_ID, ore))

    return PublishResult(data_pids, eml_pid, ore_pid)


# --------------------------------------------------------------------------- #
# Mode 2: new version of an existing dataset
# --------------------------------------------------------------------------- #


class NotAuthorizedError(Exception):
    pass


def publish_new_version(
    client: D1Client,
    resource_map_pid: str,
    output_paths: Iterable[pathlib.Path | str],
    *,
    cn_base_url: str,
    input_pids: list[str] | None = None,
    methods_text: str | None = None,
    entity_description: str | None = None,
) -> PublishResult:
    """Add `output_paths` to the dataset at `resource_map_pid` as a new version.

    Args:
        client: Member node client for the node holding the dataset.
        resource_map_pid: Resource map PID of the dataset to update.
        output_paths: Files to add to the dataset.
        cn_base_url: Coordinating node base URL, used for resolve links.
        input_pids: Objects in the package the outputs were derived from, for
            provenance. Defaults to all existing data objects in the package.
        methods_text: If given, added to the EML as a new methods step.
        entity_description: Description attached to each uploaded file.

    Returns:
        The PIDs of the new data objects, EML version, and resource map version.

    Raises:
        NotAuthorizedError: If the token can't write to the dataset. Raised
            before anything is uploaded.
    """
    pkg = _read_package(client, resource_map_pid, cn_base_url)
    ore_sm = client.getSystemMetadata(resource_map_pid)
    eml_sm = client.getSystemMetadata(pkg.eml_pid)

    # Fail before writing anything if the token can't update both docs.
    for pid in (pkg.eml_pid, resource_map_pid):
        try:
            client.isAuthorized(pid, "write")
        except Exception as e:  # d1 raises NotAuthorized/InvalidToken
            msg = f"Token has no write access to {pid}: {e}"
            raise NotAuthorizedError(msg) from e

    if input_pids is None:
        input_pids = pkg.data_pids

    def make_sm(
        pid: str, fmt: str, content: bytes, file_name: str | None = None
    ) -> SysMeta:
        return _sysmeta_like(eml_sm, pid, fmt, content, file_name=file_name)

    data_pids, entities = _upload(
        client, output_paths, make_sm, cn_base_url, entity_description
    )

    new_eml_pid = new_pid()
    step = _method_step(methods_text) if methods_text else None
    new_eml = _update_eml(pkg.eml_bytes, new_eml_pid, entities, step)
    sm = _sysmeta_like(
        eml_sm,
        new_eml_pid,
        eml_sm.formatId,
        new_eml,
        file_name=eml_sm.fileName,
        obsoletes=pkg.eml_pid,
    )
    sm.seriesId = eml_sm.seriesId
    log.info("update EML %s -> %s", pkg.eml_pid, new_eml_pid)
    client.update(pkg.eml_pid, io.BytesIO(new_eml), new_eml_pid, sm)

    new_ore_pid = resource_map_pid_for(new_eml_pid)
    derived = dict.fromkeys(data_pids.values(), input_pids)
    new_ore = build_resource_map(
        new_ore_pid,
        new_eml_pid,
        [*pkg.data_pids, *data_pids.values()],
        derived,
        cn_base_url,
    )
    sm = _sysmeta_like(
        ore_sm, new_ore_pid, ore_sm.formatId, new_ore, obsoletes=resource_map_pid
    )
    sm.seriesId = ore_sm.seriesId
    log.info("update resource map %s -> %s", resource_map_pid, new_ore_pid)
    client.update(resource_map_pid, io.BytesIO(new_ore), new_ore_pid, sm)

    return PublishResult(data_pids, new_eml_pid, new_ore_pid)


# --------------------------------------------------------------------------- #
# CLI (for poking at test ADC by hand; to be replaced by a Click subcommand)
# --------------------------------------------------------------------------- #


def _main() -> None:
    p = argparse.ArgumentParser(description="Publish files to DataONE.")
    p.add_argument("--base-url", default="https://test.arcticdata.io/metacat/d1/mn")
    p.add_argument("--cn-base-url", default="https://cn-stage.test.dataone.org/cn")
    sub = p.add_subparsers(dest="mode", required=True)

    n = sub.add_parser("new", help="create a new (derived) dataset")
    n.add_argument("files", nargs="+", type=pathlib.Path)
    n.add_argument("--title", required=True)
    n.add_argument("--abstract", required=True)
    n.add_argument("--methods", required=True)
    n.add_argument(
        "--creator",
        help='"Given,Surname,https://orcid.org/..." (default: QGreenland-Net)',
    )
    n.add_argument("--source-resource-map")
    n.add_argument("--source-base-url", default="https://arcticdata.io/metacat/d1/mn")
    n.add_argument("--public", action="store_true")
    n.add_argument("--bbox", nargs=4, type=float, metavar=("W", "E", "N", "S"))
    n.add_argument(
        "--keyword",
        action="append",
        default=None,
        help="repeatable; defaults to QGreenland-Net so the portal can find it",
    )
    n.add_argument(
        "--group",
        help="DataONE group subject to grant write + changePermission, "
        'e.g. "CN=qgreenland-net,DC=dataone,DC=org"',
    )

    u = sub.add_parser(
        "update", help="add files to an existing dataset as a new version"
    )
    u.add_argument("resource_map_pid")
    u.add_argument("files", nargs="+", type=pathlib.Path)
    u.add_argument("--methods")

    args = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    token = os.environ["DATAONE_AUTH_TOKEN"]
    client = make_client(args.base_url, token)

    if args.mode == "new":
        creators = []
        if args.creator:
            given, sur, orcid = args.creator.split(",")
            creators.append(Person(given, sur, orcid))
        src = args.source_resource_map
        result = publish_new_dataset(
            client,
            args.files,
            rights_holder=subject_from_token(token),
            cn_base_url=args.cn_base_url,
            title=args.title,
            abstract=args.abstract,
            methods_text=args.methods,
            creators=creators,
            source_client=make_client(args.source_base_url) if src else None,
            source_resource_map_pid=src,
            source_url=f"https://arcticdata.io/view/{src}" if src else None,
            public=args.public,
            bbox=(
                BoundingBox(
                    west=args.bbox[0],
                    east=args.bbox[1],
                    north=args.bbox[2],
                    south=args.bbox[3],
                    description="Greenland",
                )
                if args.bbox
                else None
            ),
            keywords=args.keyword or ["QGreenland-Net"],
            extra_access=(
                [(args.group, "write"), (args.group, "changePermission")]
                if args.group
                else None
            ),
        )
    else:
        result = publish_new_version(
            client,
            args.resource_map_pid,
            args.files,
            cn_base_url=args.cn_base_url,
            methods_text=args.methods,
        )
    print(result)


if __name__ == "__main__":
    _main()
