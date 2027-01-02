# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "3134df55-e526-462d-8204-07d9a136e051",
# META       "default_lakehouse_name": "dlh_gailur_bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "3134df55-e526-462d-8204-07d9a136e051",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "f7d09371-1655-bb6b-4b91-50c20bd2614c",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_gailur_bronze_inventory
# - **Warning: interactive Run all reads file bytes and writes Bronze inventory and SQL tracking.** Use only an authorized, direct NonProd session.
# - **One case:** Set `CaseID` to the quoted numeric text below. Keep leading zeros. Select **Run all**. No other commands are needed.
# - **Every eligible case:** Set `CaseID = "ALL"` exactly. This writes one case at a time in the active `AllowedCaseIDs` order. Never use a wildcard.
# - **Readiness:** `CaseID = ""` checks definitions only. Blank never selects cases. Restore the empty value after use; Fabric may retain edits and run history.
# - **Pipeline:** A single text ID lists metadata only, with SQL tracking. Blank or `ALL` is rejected. No pipeline writes to Delta.
# - **Limits:** This is a provisional inventory. It does not verify source transfer, extract report text, perform OCR, seal evidence or authorize reporting.

# PARAMETERS CELL ********************

# WARNING: Run all writes inventory for a quoted case or "ALL" in interactive mode.
CaseID = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_gailur_shared

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Scope and tracking
# - **Source:** Use the same-workspace default `dlh_gailur_bronze` and only the selected case's `Original_Documents`. Keep originals frozen and enforce access at storage.
# - **Identity:** The current Fabric identity must match the SQL identity. Require the operations database, shared checks, NotebookUtils, SemPy, requests, pyodbc and ODBC Driver 18.
# - **Interactive:** Verify the current list, identity and scope before one SQL inventory start per case. No separate discovery attempt. Never list the parent cases folder.
# - **Preflight:** Before tracking starts, allow one extra read per case across the SQL access and procedure checks, only for an isolated ODBC timeout (HYT00 or HYT01). Wait one second and recheck the original activity, selection and token. Do not repeat sign-in, metadata lookup, procedures, file reads or writes.
# - **Pipeline:** The discovery summary is `Unverified`. `Files`, `Subfolders`, `Bytes` and `PdfNames` are integer totals. Checksums, attachments and completeness are not verified.
# - **Stop:** Never follow a shortcut or switch identities. An unreadable or unexamined document is not empty evidence.


# CELL ********************

import json
from py4j.protocol import Py4JError
from pyspark.errors import PySparkException


# Distinguish direct interactive and pipeline runs before choosing a result channel.
def inventory_mode(context):
    """Reject nested, unattended and ambiguous invocations."""
    if context["isReferenceRun"] is not False or context.get("rootRunId") or context.get("parentRunId"):
        raise PermissionError("Direct run required.")
    if context["isForInteractive"] is True and context["isForPipeline"] is False:
        return "interactive"
    if context["isForPipeline"] is True and context["isForInteractive"] is False:
        return "pipeline"
    raise PermissionError("Unknown run mode.")


# Require a bound lakehouse, workspace, activity and principal before discovery.
def require_bronze(context):
    """Verify the destination before resolving a case or listing any folder."""
    inventory_mode(context)
    if (context["defaultLakehouseName"] != "dlh_gailur_bronze"
            or context["defaultLakehouseWorkspaceId"] != context["currentWorkspaceId"]):
        raise PermissionError("Approved Bronze lakehouse required.")
    _ids(context["currentWorkspaceId"], context["defaultLakehouseId"], context["activityId"], context["userId"])


# A directory listing alone cannot establish whether a shortcut redirects a path.
def check_shortcuts(context, root, utils, active, *, destinations=()):
    """Check all shortcut metadata on the attached item, including ancestors of the selected tree."""
    from concurrent.futures import ThreadPoolExecutor
    import requests

    workspace = UUID(context["currentWorkspaceId"])
    lake = UUID(context["defaultLakehouseId"])
    if not workspace.int or not lake.int:
        raise ValueError("Invalid lakehouse binding.")
    endpoint = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace}/items/{lake}/shortcuts"
    selected = [tuple(path.casefold().split('/')) for path in (root, *destinations)]

    # The same lakehouse must remain attached through the last page.
    def check_binding():
        """Stop if the activity or the attached item changed while waiting."""
        active()
        current = utils.runtime.context
        require_bronze(current)
        if UUID(current["defaultLakehouseId"]) != lake:
            raise PermissionError("Lakehouse binding changed.")

    # Request only the Fabric audience. A timed-out worker cannot send a metadata request.
    worker = ThreadPoolExecutor(max_workers=1)
    try:
        request = worker.submit(utils.credentials.getToken, "pbi")
        if request.exception(timeout=15) is not None:
            raise PermissionError("Shortcut authentication unavailable.")
        token = request.result()
    finally:
        worker.shutdown(wait=False, cancel_futures=True)
    if type(token) is not str or not token or not token.isascii() or not token.isprintable() or " " in token:
        raise PermissionError("Invalid shortcut credential.")
    headers = {"Authorization": "Bearer " + token, "x-ms-fabric-skill": "spark-cli"}
    params, seen = {}, set()
    for _ in range(100):
        check_binding()
        with requests.get(endpoint, headers=headers, params=params, timeout=10, allow_redirects=False) as response:
            if response.status_code in (401, 403):
                raise PermissionError("Shortcut inventory denied.")
            if response.status_code != 200:
                raise RuntimeError("Incomplete shortcut inventory.")
            page = response.json()
        if type(page) is not dict or type(page.get("value")) is not list or "errorCode" in page:
            raise ValueError("Invalid shortcut inventory.")
        for item in page["value"]:
            if type(item) is not dict or len(_parts(item["name"])) != 1:
                raise ValueError("Invalid shortcut metadata.")
            path = tuple(p.casefold() for p in _parts(item["path"] + "/" + item["name"]))
            if any(path[:len(tree)] == tree or tree[:len(path)] == path for tree in selected):
                raise PermissionError("Shortcut intersects the selected folder.")
        # Never follow a service-provided URL or send the Fabric token to another host.
        more = page.get("continuationToken")
        if more is None and page.get("continuationUri") is None:
            check_binding()
            return
        _text(more)
        if more in seen:
            raise ValueError("Incomplete shortcut pagination.")
        seen.add(more)
        params = {"continuationToken": more}
    raise RuntimeError("Shortcut metadata page limit reached.")


# A returned URI must identify the attached workspace, lakehouse and exact child.
def check_entry_path(utils, actual, expected):
    """Accept a literal relative path or the current lakehouse's canonical OneLake URI."""
    if actual == expected:
        return
    context = utils.runtime.context
    endpoint = utils.conf.get("trident.onelake.endpoint").removeprefix("https://").rstrip("/")
    uri = urlsplit(actual)
    if (uri.scheme != "abfss" or uri.query or uri.fragment
            or uri.netloc != context["currentWorkspaceId"] + "@" + endpoint
            or unquote(uri.path, errors="strict") != "/" + context["defaultLakehouseId"] + "/" + expected):
        raise PermissionError("Unexpected OneLake location.")


# Construct child locations from literal entry names, never follow a returned path.
def list_originals(utils, root, attempt, *, active=None):
    """Collect only metadata and reject ambiguous paths or missing byte counts."""
    check = attempt.require_active if active is None else active
    pending = [root]
    folders = {root}
    files = {}
    while pending:
        folder = pending.pop()
        check()
        for item in utils.fs.ls(folder):
            if len(_parts(item.name)) != 1 or "#" in item.name or getattr(item, "isShortcut", False) is not False:
                raise PermissionError("Unsafe directory entry.")
            path = folder + "/" + item.name
            check_entry_path(utils, item.path, path)
            if path in files or path in folders:
                raise ValueError("Duplicate inventory path.")
            if item.isDir is True and item.isFile is False:
                folders.add(path)
                pending.append(path)
            elif item.isFile is True and item.isDir is False and type(item.size) is int and item.size >= 0:
                files[path] = (item.size, getattr(item, "modifyTime", None))
            else:
                raise ValueError("Unknown entry type or size.")
    check()
    return files, folders


# Track one run without sending its case number, filenames or folder path to the writer.
def discover_originals(case_id, context, utils, tracker):
    """Use the active pilot list and the executing identity's native read permissions."""
    require_bronze(context)
    attempt = tracker.confirm_attempt(context)
    if (type(attempt) is not DiscoveryAttempt or attempt.workspace_id != context["currentWorkspaceId"]
            or attempt.activity_id != context["activityId"] or attempt.principal_id != context["userId"]):
        raise PermissionError("Missing tracked attempt.")
    start = ExecutionRun(execution_id=attempt.execution_id, stage="discovery", mode=inventory_mode(context),
                         principal_ref=attempt.principal_id, activity_ref=attempt.activity_id,
                         authorization_ref=attempt.approval_reference, started_at=datetime.now(timezone.utc))
    track_execution(tracker, attempt, start)
    try:
        if (type(case_id) is not str or not case_id.isascii() or not case_id.isdigit()
                or RUNTIME_LIBRARY != "vl_gailur_runtime_settings"
                or not eligible(case_id, utils.variableLibrary.getLibrary(RUNTIME_LIBRARY).AllowedCaseIDs)):
            raise PermissionError("Listing unavailable.")
        root = f"Files/Cases/{case_id}/Original_Documents"
        attempt.require_active()
        check_shortcuts(context, root, utils, attempt.require_active)
        files, folders = list_originals(utils, root, attempt)
    except PermissionError:
        outcome = "DENIED"
    except (KeyboardInterrupt, EOFError):
        outcome = "CANCELLED"
    except (AttributeError, ImportError, LookupError, TypeError, ValueError, RuntimeError, OSError, Py4JError, PySparkException):
        outcome = "TECHNICAL_FAILURE"
    else:
        outcome = "VALIDATED"
    track_execution(tracker, attempt, start, outcome=outcome)
    if outcome != "VALIDATED":
        raise RuntimeError("Discovery stopped. No inventory verified.")
    return json.dumps({"Status": "Unverified", "Files": len(files), "Subfolders": len(folders) - 1,
                       "Bytes": sum(size for size, _ in files.values()),
                       "PdfNames": sum(path.casefold().endswith(".pdf") for path in files),
                       "ChecksumsVerified": False, "AttachmentsVerified": False, "CompletenessVerified": False})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Read version history and capture membership
# - **Storage:** Require the existing managed Delta tables `dbo.DocumentInventory`, `dbo.AttachmentHierarchy` and `dbo.InventoryCaptureMembership`. No table creation or automatic repair.
# - **Schema:** Require nullable `ContentHash` (text) and `SizeBytes` (long) together in DocumentInventory. Stop on physical schema differences. This notebook does not migrate a table.
# - **Versions:** Store only new or changed filings and immediate links. Distinct paths remain separate even with identical bytes. Keep old versions and reuse earlier versions on reversal.
# - **Membership:** Each changed snapshot links to its predecessor and identifies every observed member, including its exact version and link. A header preserves an empty snapshot. Missing paths leave history intact.
# - **Readback:** Independently read all three tables, check the membership and reconstruct the exact typed document and attachment sets. Follow the same membership for downstream reads; never filter physical version rows by the latest capture alone.


# CELL ********************

from dataclasses import fields
from datetime import date, datetime, timezone
from typing import get_args


# Derive the ordered Delta fields from the same typed projections used for verification.
def inventory_schema(row_type):
    """Map text, instants, calendar dates, byte counts and depth without type inference."""
    from pyspark.sql.types import DateType, IntegerType, LongType, StringType, StructField, StructType, TimestampType
    types = {str: StringType, datetime: TimestampType, date: DateType}
    columns = []
    for field in fields(row_type):
        nullable = type(None) in get_args(field.type)
        value_type = get_args(field.type)[0] if nullable else field.type
        if value_type is int:
            kind = {"SizeBytes": LongType, "Depth": IntegerType}[field.name]
        else:
            kind = types[value_type]
        columns.append(StructField(field.name, kind(), nullable))
    return StructType(columns)


# Refresh before each inspection so a prior DataFrame cannot stand in for stored rows.
def inventory_table(session, delta, name, schema):
    """Require an existing Delta table with the exact ordered schema, including nullability."""
    session.catalog.refreshTable(name)
    frame = delta.forName(session, name).toDF()
    if frame.schema != schema:
        raise ValueError("Unexpected Bronze schema.")
    return frame


# Read only the requested capture. One extra row is enough to reject excess data.
def inventory_rows(session, delta, name, schema, row_type, capture, expected_count):
    """Rebuild typed records from independent Delta reads, not the submitted write frames."""
    frame = inventory_table(session, delta, name, schema)
    case_id, capture_id = capture
    predicate = frame["CaseID"] == case_id
    if capture_id is not None:
        predicate = predicate & (frame["EvidenceCaptureID"] == capture_id)
    selected = frame.where(predicate)
    rows = []
    for stored in selected.limit(expected_count + 1).collect():
        values = stored.asDict()
        # Spark returns timestamps in driver-local time. Compare the original UTC instants.
        for key, value in values.items():
            if type(value) is datetime:
                values[key] = value.astimezone(timezone.utc)
        rows.append(row_type(**values))
    return tuple(rows)


# Bind approved catalog names to the current workspace, not to a caller-supplied path.
def inventory_targets(context, schema_name):
    """Reject unbound or cross-workspace destinations for either direct run mode."""
    require_bronze(context)
    names = (context["currentWorkspaceName"], context["defaultLakehouseName"], schema_name)
    if any(type(name) is not str or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", name) for name in names):
        raise ValueError("Invalid catalog binding.")
    return tuple(".".join(f"`{part}`" for part in (*names, table))
                 for table in ("DocumentInventory", "AttachmentHierarchy"))


# The header links to the previous snapshot, even when the current selection has no files.
@dataclass(frozen=True, kw_only=True, repr=False)
class InventoryCaptureMembership:
    """One header or one scoped pointer per filing. No original payloads or file paths."""
    CaseID: str
    EvidenceCaptureID: str
    OccurrenceID: str
    PreviousCaptureID: str | None
    DocumentCaptureID: str | None
    EdgeCaptureID: str | None
    CoverageGaps: str | None


_TABLES = (DocumentInventory, AttachmentHierarchy, InventoryCaptureMembership)
_LOCATIONS = ("Tables/dbo/documentinventory", "Tables/dbo/attachmenthierarchy",
              "Tables/dbo/inventorycapturemembership")
_HISTORY_LIMIT = 100000


# Never change the legacy two-table binding used by the separate private reconciliation adapter.
def history_targets(context):
    """Resolve the existing logical pair and the separately provisioned membership table."""
    names = inventory_targets(context, "dbo")
    return (*names, names[0].rsplit(".", 1)[0] + ".`InventoryCaptureMembership`")


# The actual OneLake location must be exact even when Spark catalog names ignore case.
def checked_table(session, name, kind, location, check):
    """Check each managed table independently; missing or drifted tables are never created."""
    from delta.tables import DeltaTable
    check("readback")
    if (session.conf.get("spark.databricks.delta.schema.autoMerge.enabled", "false") != "false"
            or session.catalog.tableExists(name) is not True):
        raise ValueError("Missing or unsafe inventory installation.")
    session.catalog.refreshTable(name)
    detail, = DeltaTable.forName(session, name).detail().select("location").limit(2).collect()
    check_entry_path(notebookutils, detail["location"], location)
    schema = inventory_schema(kind)
    inventory_table(session, DeltaTable, name, schema)
    return schema


# Materialize a bounded case history, never use a partial collect or an unfiltered table scan.
def read_history(session, targets, case_id, check):
    """Read independently from each Delta table and reject over-budget or duplicate keys."""
    from delta.tables import DeltaTable
    result = []
    for name, kind, location in zip(targets, _TABLES, _LOCATIONS, strict=True):
        schema = checked_table(session, name, kind, location, check)
        rows = inventory_rows(session, DeltaTable, name, schema, kind, (case_id, None), _HISTORY_LIMIT)
        if len(rows) > _HISTORY_LIMIT:
            raise ValueError("Case history exceeds the safe readback limit.")
        indexed = {}
        for row in rows:
            key = (row.EvidenceCaptureID, row.ChildOccurrenceID if kind is AttachmentHierarchy else row.OccurrenceID)
            if kind is DocumentInventory:
                validate_inventory_document(row)
            if (row.CaseID != case_id or key in indexed or not all(key)
                    or (kind is AttachmentHierarchy and type(row.Depth) is not int)):
                raise ValueError("Invalid inventory key or type.")
            indexed[key] = row
        result.append(indexed)
    return tuple(result)


# Use the contract's field order for both measured values and independently read versions.
def version_value(kind, row):
    """Compare all fields except origin capture and receipt metadata."""
    values = row if type(row) is dict else vars(row)
    return tuple(values[field.name] for field in fields(kind)
                 if field.name not in ("EvidenceCaptureID", "CapturedAt", "CutoffAt", "IntakeReference"))


# A storage version is independent of the scan that first recorded it.
def document_value(row):
    """Return immutable document fields in schema order."""
    return version_value(DocumentInventory, row)


# An unchanged relationship can be reused even when the bytes of a child or parent change.
def edge_value(row):
    """Return immutable link fields in schema order."""
    return version_value(AttachmentHierarchy, row)


# Link the ordered history, not the attempt ID, so reversal is a new event and replay is stable.
def snapshot_id(context, case_id, previous, documents, edges, gaps):
    """Fingerprint an ordered typed observation, including unresolved coverage and empty snapshots."""
    members = [(key, document_value(documents[key]), edge_value(edges[key]) if key in edges else None,
                gaps.get(key)) for key in sorted(documents)]
    return bronze_reference("bronze", "membership-v1", context["currentWorkspaceId"], context["defaultLakehouseId"],
                            case_id, previous or "", json.dumps(members, default=str, separators=(",", ":")))


# Resolve both projections under one capture without copying the physical version rows.
def materialize_capture(history, case_id, capture, stamp, receipt):
    """Validate exact root and parent relationships, then project capture-local versions and edges."""
    docs, links, members = history
    documents, edges, gaps = {}, {}, {}
    for (cid, key), member in members.items():
        if cid != capture or key == "header":
            continue
        if member.PreviousCaptureID is not None:
            raise ValueError("Invalid membership pointer.")
        row = docs[member.DocumentCaptureID, key]
        documents[key] = replace(row, EvidenceCaptureID=cid, CapturedAt=stamp, CutoffAt=stamp, IntakeReference=receipt)
        if member.EdgeCaptureID is not None:
            edges[key] = replace(links[member.EdgeCaptureID, key], EvidenceCaptureID=cid)
        if member.CoverageGaps is not None:
            gaps[key] = member.CoverageGaps
    locations = set()
    for key, row in documents.items():
        edge = edges.get(key)
        if edge is None:
            if (row.ArtifactType != "file" or key != bronze_reference("filing", case_id, row.OriginalRelativePath)
                    or row.OriginalFileName != row.OriginalRelativePath.rsplit("/", 1)[-1]):
                raise ValueError("Missing root or child link.")
            continue
        parent = documents[edge.ParentOccurrenceID]
        outer = edges.get(edge.ParentOccurrenceID)
        location = (edge.ParentOccurrenceID, edge.AttachmentID)
        if (location in locations or not edge.AttachmentID or row.ArtifactType not in ("attachment", "embedded_message")
                or row.OriginalRelativePath != parent.OriginalRelativePath
                or key != bronze_reference("part", *location)
                or edge.Depth != (outer.Depth + 1 if outer else 1)
                or edge.RootOccurrenceID != (outer.RootOccurrenceID if outer else parent.OccurrenceID)):
            raise ValueError("Invalid attachment lineage.")
        locations.add(location)
    verify_storage_links(documents, edges)
    return documents, edges, gaps


# Only a complete single chain backed by committed SQL receipts can drive incremental comparison.
def current_capture(history, context, case_id, tracker):
    """Fail closed on orphan versions, missing membership, forks or mismatched historical content."""
    docs, edges, members = history
    if (len({document_value(d) for d in docs.values()}) != len(docs)
            or len({edge_value(e) for e in edges.values()}) != len(edges)):
        raise ValueError("Duplicate physical version.")
    successors = {}
    for (cid, key), row in members.items():
        if key == "header":
            if (row.PreviousCaptureID in successors or row.DocumentCaptureID is not None
                    or row.EdgeCaptureID is not None or row.CoverageGaps is not None):
                raise ValueError("Ambiguous inventory chain.")
            successors[row.PreviousCaptureID] = cid
    seen, used_docs, used_edges = set(), set(), set()
    current, view, last_stamp = None, ({}, {}, {}), None
    while current in successors:
        previous, current = current, successors[current]
        if current in seen:
            raise ValueError("Cyclic inventory history.")
        seen.add(current)
        stamp, receipt = tracker.baseline_state(current)
        if (receipt != bronze_reference("readback", current, stamp.isoformat())
                or (last_stamp is not None and stamp <= last_stamp)):
            raise ValueError("Missing committed inventory receipt.")
        last_stamp = stamp
        for (cid, key), member in members.items():
            if cid != current or key == "header":
                continue
            if member.DocumentCaptureID not in seen or (member.EdgeCaptureID and member.EdgeCaptureID not in seen):
                raise ValueError("Forward inventory pointer.")
            doc_key = (member.DocumentCaptureID, key)
            if doc_key not in used_docs:
                row = docs[doc_key]
                if doc_key[0] != current or (row.CapturedAt, row.CutoffAt, row.IntakeReference) != (stamp, stamp, receipt):
                    raise ValueError("Wrong version origin.")
                used_docs.add(doc_key)
            if member.EdgeCaptureID is not None:
                edge_key = (member.EdgeCaptureID, key)
                if edge_key not in used_edges and edge_key[0] != current:
                    raise ValueError("Wrong edge origin.")
                used_edges.add(edge_key)
        view = materialize_capture(history, case_id, current, stamp, receipt)
        if snapshot_id(context, case_id, previous, *view) != current:
            raise ValueError("Stored capture differs from its measured identity.")
    if set(docs) != used_docs or set(edges) != used_edges or {cid for cid, _ in members} != seen or len(seen) != len(successors):
        raise ValueError("Unlinked or incomplete inventory history.")
    return current, view


# Store a version once. Membership, not the physical origin capture, defines each new snapshot.
def additions(history, case_id, capture, previous, documents, edges, gaps):
    """Select only unseen typed versions and edges; always record the complete new membership last."""
    docs, links, _ = history
    old_docs = {document_value(row): cid for (cid, _), row in docs.items()}
    old_links = {edge_value(row): cid for (cid, _), row in links.items()}
    new_docs, new_links = {}, {}
    common = dict(CaseID=case_id, EvidenceCaptureID=capture)
    members = {(capture, "header"): InventoryCaptureMembership(
        **common, OccurrenceID="header", PreviousCaptureID=previous, DocumentCaptureID=None,
        EdgeCaptureID=None, CoverageGaps=None)}
    for key, doc in documents.items():
        doc_origin = old_docs.get(document_value(doc))
        if doc_origin is None:
            doc_origin = capture
            new_docs[capture, key] = doc
        edge_origin = None
        if key in edges:
            edge_origin = old_links.get(edge_value(edges[key]))
            if edge_origin is None:
                edge_origin = capture
                new_links[capture, key] = edges[key]
        members[capture, key] = InventoryCaptureMembership(
            **common, OccurrenceID=key, PreviousCaptureID=None, DocumentCaptureID=doc_origin,
            EdgeCaptureID=edge_origin, CoverageGaps=gaps.get(key))
    return new_docs, new_links, members


# Re-read the full bounded physical history, then compare both reconstructed typed sets by key.
def persist_capture(session, targets, history, changes, key, stamp, receipt, view, check):
    """Append versions then edges then membership, or perform only independent readback on replay."""
    case_id, capture = key
    for name, kind, location, delta in zip(targets, _TABLES, _LOCATIONS, changes, strict=True):
        if not delta:
            continue
        schema = checked_table(session, name, kind, location, check)
        rows = [tuple(getattr(row, column) for column in schema.names) for row in delta.values()]
        frame = session.createDataFrame(rows, schema, verifySchema=True)
        check("append")
        frame.write.mode("append").insertInto(name, overwrite=False)
    stored = read_history(session, targets, case_id, check)
    for actual, old, added in zip(stored, history, changes, strict=True):
        if actual != old | added:
            raise ValueError("Independent history readback mismatch.")
    documents, edges, gaps = materialize_capture(stored, case_id, capture, stamp, receipt)
    verify_inventory_pair(tuple(view[0].values()), tuple(view[1].values()),
                          tuple(documents.values()), tuple(edges.values()))
    if gaps != view[2]:
        raise ValueError("Coverage readback mismatch.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Inspect embedded and nested parts
# - **Scope:** Attachment inventory only. No installation, message body extraction, external lookups or active content. Verify the approved runtime with synthetic files before use.
# - **Email:** Inspect MIME attachments and nested messages using their original decoded bytes. Retain native part IDs, immediate parents, outer root, depth and each part's own name when known.
# - **Outlook:** Inspect Unicode IPM.Note messages. A standalone attached MSG is a file. An embedded message is a non-file parent with its own native slot and immediate children. Never export it or assign its children to the outer message.
# - **Attachment encoding:** Accept absent encoding or a zero-length declaration with a matching empty stream. Nonempty, missing or conflicting encoding metadata requires review. Never infer or decode an unknown encoding.
# - **Measurements:** Only `embedded_message` rows with format `msg` and contract version `2` have both hash and size null. Their versions follow the outer file version. Version `1` files and attachments still require both values.
# - **Gaps:** Missing, ambiguous or unsupported storage stays unresolved. Retain valid siblings. Storage is not an empty file, an extraction result or proof of complete correspondence.
# - **PDF:** Inspect reachable file specifications, not page text. Classic references and raw or single Flate streams only. Encrypted, malformed or unexamined items require review.
# - **Word and Excel:** Follow internal package and object relationships in DOCX and XLSX. Keep each referenced member separately, even when two references point to the same bytes. Never follow external links or run macros.
# - **Office objects:** Inspect only direct Package and embedded Ole10Native streams in Office objects. Unlinked binary parts, other streams and linked objects require review.
# - **Limits:** Stream SHA-256 for every original. Inspect at most 8 MiB per original, 4 MiB per part and 16 MiB of parts per root, up to four levels and 128 parts. Keep only metadata and controlled gaps.
# - **Office limits:** At most 1,024 ZIP members, 2,048 relationships and 16 MiB inflated per package. Unmatched embedded members are partial observations. Invalid or missing relationships are gaps.
# - **Optional readers:** Use Python 3.11 or newer with child processes, `pypdf==7.4.2` for PDF and `olefile==0.47` for compound files. Readers share a ten-second deadline per original. Missing readers and timeouts leave gaps.
# - **PDF checks:** Verify the isolated reader as well as the notebook session. `UNEXAMINED_PDF` can mean a missing or mismatched reader. `UNEXAMINED_PDF_XREF` means an unsupported cross-reference structure.
# - **Reruns:** Newly discovered parts or changed coverage can create a capture without changing originals. If a previously measured child disappears or changes under identical parent bytes, no new capture is saved for that case. Check the readers before retrying.
# - **Review:** Keep system, temporary, empty, oversized and unknown files for restricted review. Resolve linked records separately through the custodian. Do not infer missing content, delete originals or mark evidence complete.


# CELL ********************

# Only this fixed program runs in the separate reader process.
_CONTAINER_SOURCE = r'''"""Inspect one bounded PDF, MSG or Office object for original attachment bytes.

The parent supplies the format and input, part, count and total limits as arguments,
the container on stdin and a process deadline. Return JSON via stdout: a list of
(native ID, optional name, base64 bytes) records and a list of coverage gaps.
For embedded Outlook storage only, the payload is a tree of parts and local gaps,
not bytes. The parent supplies the remaining attachment depth for this message.
No document path, URI or action is followed. This authorizes no writes or processing.
The parent treats failure or timeout as incomplete; retry only with the same input
and bounded settings. A successful read does not prove complete coverage.
"""

import base64
import json
import logging
import re
import struct
import sys
import zlib
from hashlib import sha256
from io import BytesIO


class _UnsupportedXref(Exception):
    """Compressed cross references require a separate decompression budget."""


class _HeldMessage(Exception):
    """An unsupported message cannot be a verified storage node."""


# Only inspect MS-OXMSG attachment metadata and original by-value binary streams.
def inspect_msg(raw, part_limit, count_limit, total_limit, *, depth_limit=4):
    """Observe a strict Unicode IPM.Note subset, never synthesize bytes for an embedded storage."""
    import olefile

    if olefile.__version__ != "0.47" or not raw.startswith(olefile.MAGIC):
        return [], ["UNSUPPORTED_MSG"]
    if not 0 <= depth_limit <= 4 or not 0 <= count_limit <= 128:
        raise ValueError("Invalid message budget.")
    with olefile.OleFileIO(BytesIO(raw), raise_defects=olefile.DEFECT_UNSURE) as storage:
        if len(storage.direntries) > 1024:
            return [], ["OLE_DIRECTORY_LIMIT"]
        streams = {tuple(p) for p in storage.listdir()}
        folders = {tuple(p) for p in storage.listdir(streams=False, storages=True)}
        metadata_left = 512 * 1024
        slots = count_limit

        # Olefile materializes a stream at open time, so validate size before opening.
        def read(path, limit, *, metadata=True):
            """Read one exact internal stream, never a link or a filesystem path."""
            nonlocal metadata_left
            if path not in streams:
                raise ValueError("Missing message property.")
            size = storage.get_size(list(path))
            if size > min(limit, len(raw)) or (metadata and size > metadata_left):
                raise OverflowError
            if metadata:
                metadata_left -= size
            with storage.openstream(list(path)) as stream:
                data = stream.read(size + 1)
            if len(data) != size:
                raise ValueError("Truncated message property.")
            return data

        # A root header has two counters and two counts; attachment headers are reserved bytes.
        def properties(folder, header):
            """Reject ambiguous tags and malformed fixed-width property records."""
            data = read(folder + ("__properties_version1.0",), 65536)
            if len(data) < header or (len(data) - header) % 16:
                raise ValueError("Invalid message property table.")
            values = {}
            for tag, _, value in struct.iter_unpack("<II8s", data[header:]):
                if tag in values:
                    raise ValueError("Duplicate message property.")
                # PtypBoolean occupies two bytes. Other fields used here are 32-bit values or lengths.
                width = 2 if tag & 0xFFFF == 0x000B else 4
                values[tag] = int.from_bytes(value[:width], "little")
            return data[:header], values

        # A string property counts the terminating Unicode null, omitted from the native stream.
        def text(folder, values, tag):
            """Decode only validated Unicode metadata, not ANSI text with guessed encoding."""
            data = read(folder + (f"__substg1.0_{tag:08X}",), 2048)
            if len(data) + 2 != values.get(tag) or b"\0\0" == data[-2:]:
                raise ValueError("Invalid Unicode message property.")
            return data.decode("utf-16-le")

        # Each storage has its own native slot namespace, but every level spends the same budgets.
        def walk(base, depth):
            """Read immediate attachments, validating the shorter embedded header before accepting a node."""
            nonlocal slots
            parts, gaps = [], set()
            level = len(base)
            local = {p[level] for p in streams | folders if len(p) > level and p[:level] == base}
            if any(n.casefold() in ("encryptedpackage", "encryptioninfo") for n in local):
                raise _HeldMessage("ENCRYPTED")
            header, values = properties(base, 24 if base else 32)
            message_class = text(base, values, 0x001A001F)
            if message_class != "IPM.Note":
                raise _HeldMessage("ENCRYPTED" if "SMIME" in message_class.upper() else "UNSUPPORTED_MSG")
            if ((not base and not all(("__nameid_version1.0", "__substg1.0_" + tag) in streams
                                     for tag in ("00020102", "00030102", "00040102")))
                    or not values.get(0x340D0003, 0) & 0x40000 or 0x0E070003 not in values):
                gaps.add("MSG_METADATA_INCOMPLETE")
            children = sorted(base + (n,) for n in local if re.fullmatch(r"__attach_version1\.0_#[0-9A-F]{8}", n)
                              and base + (n,) in folders)
            # Attachment Count follows Recipient Count, not the Next Attachment ID at offset 12.
            count = struct.unpack_from("<I", header, 20)[0]
            if (count != len(children) or values.get(0x0E1B000B, bool(count)) != bool(count)
                    or (0x0E070003 in values and bool(values[0x0E070003] & 0x10) != bool(count))
                    or any(n.lower().startswith("__attach") and base + (n,) not in children for n in local)):
                gaps.add("MSG_ATTACHMENT_MISMATCH")
            if children and depth == depth_limit:
                gaps.add("DEPTH_LIMIT")
                return [], sorted(gaps)
            for folder in children:
                if not slots:
                    gaps.add("PART_COUNT_LIMIT")
                    break
                slots -= 1
                slot(folder, depth, parts, gaps)
            return parts, sorted(gaps)

        # Only method one has file bytes. A method-five storage is never exported or flattened.
        def slot(folder, depth, parts, gaps):
            """Retain valid siblings on malformed data, and attribute failures to their owning message."""
            nonlocal total_limit
            method = None
            try:
                _, props = properties(folder, 8)
                method = props.get(0x37050003)
                number = folder[-1][-8:]
                key = "msg:" + number
                mismatch = props.get(0x0E210003) != int(number, 16)
                if mismatch:
                    gaps.add("MSG_ATTACHMENT_MISMATCH")
                binary = folder + ("__substg1.0_37010102",)
                obj = folder + ("__substg1.0_3701000D",)
                if ((binary in streams or 0x37010102 in props) and method != 1
                        or obj in folders and method not in (5, 6)):
                    gaps.add("MSG_ATTACHMENT_MISMATCH")
                if method in (2, 3, 4, 7):
                    gaps.add("EXTERNAL_REFERENCE")
                    return
                if method == 5:
                    if (mismatch or obj not in folders or obj in streams or binary in streams or 0x37010102 in props
                            or props.get(0x3701000D) != 0xFFFFFFFF):
                        gaps.update(("NESTED_MSG_STORAGE", "MSG_ATTACHMENT_MISMATCH"))
                        if any(p[:-1] == obj and p[-1].startswith("__attach") for p in folders):
                            gaps.add("NESTED_MSG_CONTENT_UNRESOLVED")
                        return
                elif method != 1:
                    gaps.add("UNEXAMINED_OLE" if method == 6 else "UNSUPPORTED_MSG_METHOD")
                    return
                elif (binary not in streams or obj in folders or obj in streams or 0x3701000D in props
                        or storage.get_size(list(binary)) != props.get(0x37010102)):
                    gaps.add("MSG_ATTACHMENT_MISMATCH")
                    return
                # PidTagAttachEncoding is binary metadata, not the payload. Accept an explicit
                # empty value only if both the declaration and the native stream prove it.
                encoding = folder + ("__substg1.0_37020102",)
                if 0x37020102 in props or encoding in streams or encoding in folders:
                    if (props.get(0x37020102) != 0 or encoding not in streams or encoding in folders
                            or storage.get_size(list(encoding)) != 0):
                        gaps.add("UNSUPPORTED_MSG_ENCODING")
                        return
                name = None
                for tag in (0x3707001F, 0x3704001F):
                    if folder + (f"__substg1.0_{tag:08X}",) in streams and tag not in props:
                        gaps.add("INVALID_PART_NAME")
                    if tag in props:
                        try:
                            name = text(folder, props, tag) or None
                        except (ValueError, OverflowError):
                            gaps.add("INVALID_PART_NAME")
                        break
                else:
                    if any(t in props for t in (0x3707001E, 0x3704001E)):
                        gaps.add("INVALID_PART_NAME")
                if method == 5:
                    children, unresolved = walk(obj, depth + 1)
                    parts.append((key, name, {"parts": children, "gaps": unresolved}))
                else:
                    data = read(binary, min(part_limit, total_limit), metadata=False)
                    total_limit -= len(data)
                    parts.append((key, name, base64.b64encode(data).decode("ascii")))
            except _HeldMessage as held:
                gaps.update(("NESTED_MSG_STORAGE", str(held)))
            except OverflowError:
                gaps.add("MSG_SIZE_LIMIT")
                # A rejected stream spent no payload budget. Later slots still share all limits.
            except (ValueError, OSError, struct.error):
                gaps.add("MSG_ATTACHMENT_MISMATCH")
                if method == 5:
                    gaps.add("NESTED_MSG_STORAGE")

        try:
            return walk((), 0)
        except _HeldMessage as held:
            return [], [str(held)]
        except (ValueError, OverflowError):
            return [], ["UNSUPPORTED_MSG"]


# An Ole10Native label can be a filename; the following source and temporary paths never are.
def _native_package(data):
    """Accept only the bounded, embedded form of the classic Packager record, never links."""
    length, flags = struct.unpack_from("<IH", data)
    if length != len(data) - 4 or flags != 2:
        raise ValueError("Unknown native package layout.")
    end = data.index(b"\0", 6, 1031)
    label = data[6:end].decode("ascii") or None
    source_end = data.index(b"\0", end + 1, end + 4098)
    temp_length = struct.unpack_from("<I", data, source_end + 5)[0]
    temp_end = data.index(b"\0", source_end + 9, source_end + 4106)
    if temp_length != temp_end - source_end - 8:
        raise ValueError("Invalid package path length.")
    size = struct.unpack_from("<I", data, temp_end + 1)[0]
    if size != len(data) - temp_end - 5:
        raise ValueError("Invalid package payload length.")
    return label, data[temp_end + 5:]


# Office package streams and Outlook message storages require different readers.
def inspect_office_object(raw, part_limit, count_limit, total_limit):
    """Observe original Package/Ole10Native payloads, not arbitrary storage or presentation streams."""
    import olefile

    if olefile.__version__ != "0.47":
        return [], ["OLE_READER_UNAVAILABLE"]
    if not raw.startswith(olefile.MAGIC):
        return [], ["UNEXAMINED_OLE"]
    parts, gaps = [], []
    with olefile.OleFileIO(BytesIO(raw), raise_defects=olefile.DEFECT_UNSURE) as storage:
        if len(storage.direntries) > 256:
            return [], ["OLE_DIRECTORY_LIMIT"]
        streams = storage.listdir()
        if any(p[-1].casefold() in ("encryptedpackage", "encryptioninfo") for p in streams):
            return [], ["ENCRYPTED"]
        if any(p[0].startswith(("__properties_version1.0", "__attach_version1.0_")) for p in streams):
            return [], ["UNSUPPORTED_MSG"]
        for path in streams:
            if path not in (["Package"], ["\x01Ole10Native"]):
                gaps.append("UNEXAMINED_OLE_STREAM")
                continue
            if len(parts) >= count_limit:
                return parts, gaps + ["PART_COUNT_LIMIT"]
            size = storage.get_size(path)
            if size > min(part_limit, total_limit, len(raw)):
                return parts, gaps + ["OLE_SIZE_LIMIT"]
            with storage.openstream(path) as stream:
                data = stream.read(size + 1)
            if len(data) != size:
                raise ValueError("Truncated compound stream.")
            if path == ["Package"]:
                key, name = "ole:Package", None
            else:
                key = "ole:Ole10Native"
                name, data = _native_package(data)
            total_limit -= size
            parts.append((key, name, base64.b64encode(data).decode("ascii")))
    if not parts:
        gaps.append("UNEXAMINED_OLE")
    return parts, gaps


# Only accept streams whose exact decoded length can be bounded before allocation.
def _payload(stream, limit):
    """Read raw or single Flate streams; reject predictors, external streams and truncation."""
    from pypdf.generic import StreamObject

    if (not isinstance(stream, StreamObject) or stream.get("/Type") not in (None, "/EmbeddedFile")
            or "/F" in stream or "/DecodeParms" in stream):
        raise ValueError("Unsupported embedded stream.")
    if "/Filter" not in stream:
        data = stream.get_data()
    elif stream["/Filter"] == "/FlateDecode":
        # pypdf's get_data() decompresses the entire stream before returning.
        decoder = zlib.decompressobj()
        data = decoder.decompress(stream._data, limit + 1)
        if len(data) <= limit and (not decoder.eof or decoder.unused_data):
            raise ValueError("Incomplete embedded stream.")
    else:
        raise ValueError("Unsupported filter.")
    if len(data) > limit:
        raise OverflowError
    if "/Params" in stream:
        params = stream["/Params"]
        if not isinstance(params, dict) or params.get("/Size", len(data)) != len(data):
            raise ValueError("Embedded size mismatch.")
    return data


# Only /EmbeddedFiles name trees require file specifications; named destinations are unrelated.
def _file_tree(tree):
    """Reject dangling file references, cyclic kids or ambiguous name pairs."""
    from pypdf.generic import ByteStringObject, TextStringObject

    pending, seen = [tree], set()
    remaining = 4096
    while pending:
        node = pending.pop().get_object()
        if not isinstance(node, dict) or id(node) in seen or ("/Names" in node) == ("/Kids" in node):
            return False
        seen.add(id(node))
        values = node["/Kids"] if "/Kids" in node else node["/Names"]
        if not isinstance(values, list) or len(values) > remaining:
            return False
        remaining -= len(values)
        if "/Kids" in node:
            pending.extend(values)
        elif (len(values) % 2 or any(not isinstance(k.get_object(), (TextStringObject, ByteStringObject))
                                    for k in values[::2])
              or any(not isinstance(v.get_object(), dict) or "/EF" not in v.get_object() for v in values[1::2])):
            return False
    return True


# Visit the object graph, not just the shallow catalog name list; annotations and AF also link files.
def inspect_pdf(raw, part_limit, count_limit, total_limit):
    """Return byte-exact embedded streams and controlled gaps; never inspect page contents as files."""
    from pypdf import PdfReader, __version__
    from pypdf.errors import PdfReadError
    from pypdf.generic import IndirectObject, StreamObject, TextStringObject

    parts, gaps = [], []
    if __version__ != "7.4.2":
        return [], ["UNEXAMINED_PDF"]
    if not raw.startswith(b"%PDF-") or not raw.rstrip().endswith(b"%%EOF"):
        return [], ["PARSE_FAILED"]

    class ClassicReader(PdfReader):
        # The default hybrid reader logs a warning and continues with an incomplete table.
        def _try_read_xref_stm(self, stream, xref_stm):
            """Reject hybrid tables instead of reporting partial results as complete."""
            raise _UnsupportedXref

        # pypdf otherwise inflates compressed metadata before the adapter can bound it.
        def _read_pdf15_xref_stream(self, stream):
            """Reject compressed references before any stream decode."""
            raise _UnsupportedXref

    try:
        reader = ClassicReader(BytesIO(raw), strict=True, root_object_recovery_limit=0)
    except _UnsupportedXref:
        return [], ["UNEXAMINED_PDF_XREF"]
    except PdfReadError as error:
        # The primary cross-reference stream path wraps the rejection in PdfReadError.
        if isinstance(error.__cause__, _UnsupportedXref):
            return [], ["UNEXAMINED_PDF_XREF"]
        raise
    if reader.is_encrypted:
        return [], ["ENCRYPTED"]
    if sum(map(len, reader.xref.values())) + len(reader.xref_objStm) > 4096:
        return [], ["PDF_OBJECT_LIMIT"]
    root = reader.root_object
    if ("/Pages" not in root or root["/Pages"].get("/Type") != "/Pages"
            or not isinstance(root["/Pages"].get("/Kids"), list)):
        return [], ["PARSE_FAILED"]
    pending = [(root, 0, ("root",))]
    visited, streams, claimed = set(), set(), set()
    budget = 32768
    while pending:
        raw_obj, depth, location = pending.pop()
        budget -= 1
        if budget < 0 or depth > 48:
            gaps.append("PDF_OBJECT_LIMIT")
            break
        obj = raw_obj.get_object() if isinstance(raw_obj, IndirectObject) else raw_obj
        if not isinstance(obj, (dict, list)):
            continue
        # One filespec may be reachable through a name tree, associated files and annotations.
        # Visit it once, not once per link. Never deduplicate distinct specs by stream or filename.
        ref = getattr(obj, "indirect_reference", None)
        if ref is not None:
            location = (ref.idnum, ref.generation)
        identity = location if ref is not None else id(obj)
        if identity in visited:
            continue
        visited.add(identity)
        if isinstance(obj, dict) and "/EF" in obj:
            ef = obj["/EF"]
            if (obj.get("/Type") not in (None, "/Filespec") or isinstance(obj, StreamObject)
                    or not isinstance(ef, dict) or isinstance(ef, StreamObject) or not 1 <= len(ef) <= 5):
                gaps.append("UNRESOLVED_PDF_FILE")
                continue
            # Direct specs have no object number. Bind them to their structural location
            # within the nearest indirect parent, without exposing document-defined keys.
            key = (f"{ref.idnum}:{ref.generation}" if ref is not None else
                   "direct:" + sha256(json.dumps(location).encode("ascii")).hexdigest())
            aliases = set()
            for field in sorted(ef):
                if field not in ("/F", "/UF", "/DOS", "/Mac", "/Unix"):
                    gaps.append("UNRESOLVED_PDF_FILE")
                    continue
                stream = ef[field]
                if id(stream) in aliases:
                    continue
                if aliases:
                    gaps.append("UNRESOLVED_PDF_FILE")
                aliases.add(id(stream))
                if len(parts) >= count_limit:
                    return parts, gaps + ["PART_COUNT_LIMIT"]
                try:
                    data = _payload(stream, min(part_limit, total_limit))
                except OverflowError:
                    return parts, gaps + ["PART_SIZE_LIMIT" if part_limit <= total_limit else "TOTAL_SIZE_LIMIT"]
                except (ValueError, zlib.error):
                    gaps.append("UNRESOLVED_PDF_STREAM")
                    continue
                claimed.add(id(stream))
                total_limit -= len(data)
                name = next((obj[k] for k in ("/UF", field, "/F") if k in obj), None)
                if name is not None and (not isinstance(name, TextStringObject) or len(name) > 1024):
                    gaps.append("INVALID_PART_NAME")
                    name = None
                parts.append((f"pdf:{key}:{field[1:]}", name or None, base64.b64encode(data).decode("ascii")))
            continue
        if len(obj) + len(pending) > budget:
            gaps.append("PDF_OBJECT_LIMIT")
            break
        if isinstance(obj, list):
            pending.extend((obj[i], depth + 1, location + (i,)) for i in reversed(range(len(obj))))
            continue
        if obj.get("/Type") == "/EmbeddedFile":
            streams.add(id(obj))
        if obj.get("/S") in ("/URI", "/GoToR", "/Launch", "/SubmitForm", "/ImportData"):
            gaps.append("EXTERNAL_REFERENCE")
        if obj.get("/S") == "/JavaScript" or "/JS" in obj:
            gaps.append("UNEXAMINED_ACTIVE_OR_EMBEDDED_PART")
        if obj.get("/Type") == "/Filespec" or (obj.get("/Subtype") == "/FileAttachment"
                and ("/FS" not in obj or not isinstance(obj["/FS"], dict) or "/EF" not in obj["/FS"])):
            gaps.append("UNRESOLVED_PDF_FILE")
        if "/AF" in obj:
            associated = obj["/AF"]
            if (not isinstance(associated, list) or len(associated) > budget
                    or any(not isinstance(v.get_object(), dict) or "/EF" not in v.get_object() for v in associated)):
                gaps.append("UNRESOLVED_PDF_FILE")
        if "/EmbeddedFiles" in obj and not _file_tree(obj["/EmbeddedFiles"]):
            gaps.append("UNRESOLVED_PDF_TREE")
        for key in sorted(obj, reverse=True):
            pending.append((obj.raw_get(key), depth + 1, location + (key,)))
    if streams - claimed:
        gaps.append("UNRESOLVED_PDF_STREAM")
    return parts, gaps


# The adapter owns the deadline, argument values and private pipes, never a document.
if __name__ == "__main__":
    # A parser recovery warning is incomplete coverage, but its contents are private.
    logging.basicConfig(format="%(levelname)s", force=True)
    try:
        reader = {"pdf": inspect_pdf, "ole": inspect_office_object, "msg": inspect_msg}[sys.argv[1]]
        limit, part, count, total, depth = map(int, sys.argv[2:])
        data = sys.stdin.buffer.read(limit + 1)
        if len(data) > limit:
            raise ValueError("Oversize input.")
        result = reader(data, part, count, total, depth_limit=depth) if reader is inspect_msg else reader(data, part, count, total)
    except ImportError:
        result = [], ["READER_UNAVAILABLE"]
    sys.stdout.buffer.write(json.dumps(result, separators=(",", ":")).encode("ascii"))
'''

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import posixpath
import subprocess
import sys
from importlib.util import find_spec
from time import monotonic
from xml.etree import ElementTree as ET
import re
from base64 import b64decode
from binascii import Error as Base64Error
from dataclasses import dataclass
from email import policy
from email.errors import MessageError
from email.message import EmailMessage
from email.parser import BytesParser
from hashlib import sha256
from io import BytesIO
from zipfile import BadZipFile, ZIP_DEFLATED, ZIP_STORED, ZipFile
from zlib import error as ZlibError

MAX_ROOT = 8 * 1024 * 1024
MAX_PART = 4 * 1024 * 1024
MAX_TOTAL = 16 * 1024 * 1024
MAX_DEPTH = 4
MAX_PARTS = 128
MAX_ENTITIES = 256
MAX_MEMBERS = 1024
MAX_XML = 512 * 1024
MAX_RELATIONS = 2048
PARSER_SECONDS = 10
OLE = bytes.fromhex("D0CF11E0A1B11AE1")
REL_NS = "http://schemas.openxmlformats.org/package/2006/relationships"
OFFICE_NS = ("http://schemas.openxmlformats.org/officeDocument/2006/relationships/",
             "http://purl.oclc.org/ooxml/officeDocument/relationships/")


class _Limit(Exception):
    """Stop before allocating more decoded content or parser objects."""


# The worker receives only bounded bytes on stdin. Never place evidence or a name on the command line.
def _isolated_parts(fmt, data, hold, deadline, count, remaining, depth):
    """Use only the built-in reader source and local optional libraries; hold on timeout or absence."""
    unavailable = {"pdf": "UNEXAMINED_PDF", "msg": "UNSUPPORTED_MSG", "ole": "UNEXAMINED_OLE"}[fmt]
    if find_spec("pypdf" if fmt == "pdf" else "olefile") is None:
        hold(unavailable)
        return
    if fmt == "msg" and not data.startswith(OLE):
        hold("UNSUPPORTED_MSG")
        return
    if fmt == "pdf" and (not data.startswith(b"%PDF-") or not data.rstrip().endswith(b"%%EOF")):
        hold("PARSE_FAILED")
        return
    timeout = deadline - monotonic()
    if timeout <= 0:
        raise _Limit("PARSER_TIMEOUT")
    try:
        run = subprocess.run([sys.executable, "-B", "-P", "-c", _CONTAINER_SOURCE, fmt, str(MAX_ROOT),
                              str(MAX_PART), str(count), str(remaining), str(MAX_DEPTH - depth)], input=data, capture_output=True,
                             timeout=timeout)
    except subprocess.TimeoutExpired:
        raise _Limit("PARSER_TIMEOUT") from None
    except OSError:
        hold(unavailable)
        return
    if run.returncode or run.stderr:
        hold("PARSE_FAILED")
        return
    parts, gaps = json.loads(run.stdout)
    for code in gaps:
        hold(unavailable if code == "READER_UNAVAILABLE" else code)
    yield from _worker_parts(fmt, parts)


# A storage keeps its own children and findings. It must never enter the base64 file decoder.
def _worker_parts(fmt, parts):
    """Decode original streams and retain the native hierarchy of embedded Outlook messages."""
    for part, name, encoded in parts:
        if type(encoded) is dict:
            if (fmt != "msg" or not re.fullmatch(r"msg:[0-9A-F]{8}", part)
                    or encoded.keys() != {"parts", "gaps"} or type(encoded["parts"]) is not list
                    or type(encoded["gaps"]) is not list):
                raise ValueError("Invalid message storage.")
            yield part, name, "embedded_message", encoded
            continue
        payload = b64decode(encoded, validate=True)
        kind = "application/octet-stream"
        if part == "ole:Package" and payload.startswith(b"PK\x03\x04"):
            if payload.count(b"PK\x01\x02") > MAX_MEMBERS:
                raise _Limit("MEMBER_LIMIT")
            with ZipFile(BytesIO(payload)) as archive:
                members = archive.namelist()
                if ("word/document.xml" in members) != ("xl/workbook.xml" in members):
                    kind = "docx" if "word/document.xml" in members else "xlsx"
        yield part, name, kind, payload


# Bound structured header parsing separately from the encoded message size.
class _BoundedPolicy(policy.EmailPolicy):
    # The parser calls this before interpreting parameters such as the multipart boundary.
    def header_source_parse(self, sourcelines):
        """Reject an oversized folded header without reporting its value."""
        if sum(map(len, sourcelines)) > 16_384:
            raise _Limit("HEADER_LIMIT")
        return super().header_source_parse(sourcelines)


# Preserve native folding and line endings; reserializing a parsed child can change its digest.
def _mime_body(raw):
    """Split the original entity at the first empty line, without normalizing its body."""
    separator = re.search(rb"\r\n\r\n|\n\n", raw)
    if separator is None:
        raise ValueError("Missing MIME header boundary.")
    return raw[separator.end():]


# Match only complete delimiter lines and remove the newline that belongs to the next delimiter.
def _mime_children(item, raw):
    """Pair parsed children with source slices or reject an ambiguous multipart envelope."""
    boundary = item.get_boundary()
    if not boundary or "\r" in boundary or "\n" in boundary:
        raise ValueError("Missing MIME boundary.")
    body = _mime_body(raw)
    delimiter = rb"(?m)^--" + re.escape(boundary.encode("ascii")) + rb"(--)?[ \t]*(?:\r?\n|\Z)"
    marks = list(re.finditer(delimiter, body))
    children = list(item.iter_parts())
    if len(marks) != len(children) + 1 or not marks[-1][1] or any(m[1] for m in marks[:-1]):
        raise ValueError("Inconsistent MIME boundaries.")
    for index, child in enumerate(children):
        part = body[marks[index].end():marks[index + 1].start()]
        yield index + 1, child, part.removesuffix(b"\n").removesuffix(b"\r")


# Inspect headers and native boundaries only. The text reader's _mail also decodes message bodies.
def _mime_parts(data, hold):
    """Yield native section ID, nullable name, declared type and exact decoded attachment bytes."""
    remaining = MAX_ENTITIES

    # The standard parser eagerly descends into message/rfc822, even before the first yield.
    def entity(*, policy):
        """Bound the parser tree, including bodies and anonymous multipart wrappers."""
        nonlocal remaining
        if remaining == 0:
            raise _Limit("ENTITY_LIMIT")
        remaining -= 1
        return EmailMessage(policy=policy)

    if data.count(b"\n") + data.count(b"\r") > 300_000:
        raise _Limit("LINE_LIMIT")
    _mime_body(data)
    message = BytesParser(policy=_BoundedPolicy(message_factory=entity)).parsebytes(data)
    if not message.keys():
        raise ValueError("Missing message headers.")
    pending = [(message, "", data, True)]
    while pending:
        item, path, raw, body_candidate = pending.pop()
        item.policy = policy.strict
        for field in ("Content-Type", "Content-Disposition", "Content-Transfer-Encoding"):
            values = item.get_all(field, ())
            if len(values) > 1 or any(header.defects for header in values):
                raise ValueError("Ambiguous MIME header.")
        if item.defects:
            raise MessageError("Malformed MIME entity.")
        kind = item.get_content_type()
        name = item.get_filename() or None
        encoding = item.get("Content-Transfer-Encoding", "7bit").lower()
        if kind in ("multipart/encrypted", "application/pkcs7-mime", "application/x-pkcs7-mime",
                    "application/pgp-encrypted"):
            hold("ENCRYPTED")
            if not path or item.is_multipart():
                continue
        if item.get_content_maintype() == "multipart":
            if item.is_attachment() or name or encoding not in ("7bit", "8bit", "binary"):
                hold("UNRESOLVED_MULTIPART")
                continue
            if path and path.count(".") >= 15:
                raise _Limit("MULTIPART_LIMIT")
            children = list(_mime_children(item, raw))
            for number, child, source in reversed(children):
                may_be_body = body_candidate and (number == 1 or kind == "multipart/alternative")
                pending.append((child, f"{path}.{number}" if path else str(number), source, may_be_body))
            continue
        if encoding not in ("7bit", "8bit", "binary", "base64", "quoted-printable"):
            hold("UNRESOLVED_ENCODING")
            continue
        is_body = not item.is_attachment() and name is None and kind in ("text/plain", "text/html")
        if is_body and (not body_candidate or item.get_content_disposition() not in (None, "inline")):
            hold("UNRESOLVED_PART")
            continue
        if not is_body and (not path or (item.is_multipart() and kind != "message/rfc822")):
            hold("UNRESOLVED_PART")
            continue
        # A parsed message payload is a list, not the original octets. Never serialize it.
        if is_body and encoding not in ("base64", "quoted-printable"):
            continue
        body = _mime_body(raw)
        if encoding == "base64":
            encoded = body.translate(None, b" \t\r\n")
            if is_body:
                if len(encoded) % 4 or not re.fullmatch(rb"[a-zA-Z0-9+/]*={0,2}", encoded):
                    hold("PARSE_FAILED")
                continue
            try:
                payload = b64decode(encoded, validate=True)
            except Base64Error:
                hold("PARSE_FAILED")
                continue
        elif encoding == "quoted-printable":
            if kind == "message/rfc822" or re.search(rb"=(?![a-fA-F0-9]{2}|\r?\n)", body):
                hold("UNRESOLVED_ENCODING")
                continue
            if is_body:
                continue
            payload = item.get_payload(decode=True)
        else:
            payload = body
        yield path, name, kind, payload


# Only accept ordinary UTF-8 metadata, with no DTD, entity declaration or external resolution.
def _xml(data):
    """Parse bounded package metadata, never the embedded document body."""
    if data.count(b"<") > 100_000:
        raise _Limit("XML_NODE_LIMIT")
    if b"\0" in data or b"<!" in data:
        raise ValueError("Unsupported package metadata.")
    return ET.fromstring(data.decode("utf-8-sig"))


# Resolve only within the in-memory ZIP namespace; relative worksheet targets legitimately use '..'.
def _target(source, target):
    """Reject external, encoded, ambiguous or escaping references before any member lookup."""
    if (not target or not target.isprintable() or target != target.strip()
            or any(c in target for c in "\\:%?#") or "//" in target or target.endswith("/")):
        raise ValueError("Unsupported package target.")
    base = "" if target.startswith("/") else posixpath.dirname(source)
    path = posixpath.normpath(posixpath.join(base, target.lstrip("/")))
    if path in ("", ".", "..") or path.startswith("../"):
        raise ValueError("Escaping package target.")
    return path


# Walk the package graph from its root, not just the conventional embeddings folder.
def _relationships(entries, read, main, hold):
    """Yield one record per distinct internal package or OLE relationship."""
    if "_rels/.rels" not in entries:
        hold("PACKAGE_COVERAGE_PARTIAL")
        return
    pending, seen, examined = [""], set(), set()
    main_targets = []
    left = MAX_RELATIONS
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        folder, name = posixpath.split(source)
        rels = posixpath.join(folder, "_rels", name + ".rels")
        referenced = set()
        if source == main or (source.startswith("xl/worksheets/") and source.endswith(".xml")):
            document = _xml(read(entries[source][1], MAX_PART))
            if document.tag.rpartition("}")[2] != (main.split("/")[1][:-4] if source == main else "worksheet"):
                hold("PACKAGE_COVERAGE_PARTIAL")
            for node in document.iter():
                if node.tag.rpartition("}")[2].lower() == "oleobject":
                    ids = [v for k, v in node.attrib.items() if k.endswith("}id")]
                    if len(ids) != 1:
                        hold("INVALID_RELATIONSHIP")
                    referenced.update(ids)
        if rels not in entries:
            if referenced:
                hold("MISSING_PACKAGE_RELATIONSHIP")
            continue
        examined.add(rels)
        ordinal, entry = entries[rels]
        tree = _xml(read(entry, MAX_XML))
        if tree.tag != f"{{{REL_NS}}}Relationships":
            raise ValueError("Invalid relationship root.")
        ids = set()
        for link in tree:
            left -= 1
            if left < 0:
                raise _Limit("RELATIONSHIP_LIMIT")
            key, kind = link.get("Id", ""), link.get("Type", "")
            if (link.tag != f"{{{REL_NS}}}Relationship" or not re.fullmatch(r"[\w.-]{1,128}", key)
                    or key in ids or not kind):
                hold("INVALID_RELATIONSHIP")
                continue
            ids.add(key)
            if link.get("TargetMode", "Internal") != "Internal":
                hold("EXTERNAL_REFERENCE")
                continue
            try:
                target = _target(source, link.get("Target", ""))
            except ValueError:
                hold("INVALID_RELATIONSHIP")
                continue
            if target not in entries:
                hold("MISSING_PACKAGE_PART")
                continue
            role = kind.rpartition("/")[2]
            if not source and kind in (OFFICE_NS[0] + "officeDocument", OFFICE_NS[1] + "officeDocument"):
                main_targets.append(target)
            if role in ("package", "oleObject"):
                if kind not in (OFFICE_NS[0] + role, OFFICE_NS[1] + role):
                    hold("UNKNOWN_RELATIONSHIP")
                    continue
                referenced.discard(key)
                yield f"rel:{ordinal}:{key}", target, role
            else:
                if role in ("control", "activeXControlBinary", "vbaProject", "aFChunk", "embeddedObject"):
                    hold("UNEXAMINED_ACTIVE_OR_EMBEDDED_PART")
                if "/embeddings/" in target.lower():
                    hold("UNKNOWN_RELATIONSHIP")
                pending.append(target)
        if referenced:
            hold("MISSING_PACKAGE_RELATIONSHIP")
    if main_targets != [main] or any(name.endswith(".rels") and name not in examined for name in entries):
        hold("PACKAGE_COVERAGE_PARTIAL")


# A package member name is not an original filename. Use it only as a type hint.
def _member_type(path, payload, role):
    """Identify the next bounded reader without opening a filesystem path."""
    suffix = path.rpartition(".")[2].lower()
    if suffix == "msg":
        return "msg"
    if role == "oleObject" or payload.startswith(OLE):
        return "ole"
    if suffix in ("docx", "xlsx", "eml", "msg", "pdf", "txt"):
        return suffix
    return "bin"


# Only inspect package members in memory; never execute macros or open external targets.
def _office_parts(data, fmt, hold):
    """Read internal relationships and retain unmatched physical embeddings with a coverage gap."""
    if data.startswith(OLE):
        hold("ENCRYPTED_OR_LEGACY")
        return
    if data.count(b"PK\x01\x02") > MAX_MEMBERS:
        raise _Limit("MEMBER_LIMIT")
    prefix, main = ("word", "document.xml") if fmt == "docx" else ("xl", "workbook.xml")
    with ZipFile(BytesIO(data)) as archive:
        entries = archive.infolist()
        if len(entries) > MAX_MEMBERS:
            raise _Limit("MEMBER_LIMIT")
        if any(entry.flag_bits & 1 for entry in entries):
            hold("ENCRYPTED")
            return
        main = f"{prefix}/{main}"
        index = {entry.filename: (n, entry) for n, entry in enumerate(entries, 1)}
        if (len({name.casefold() for name in index}) != len(entries)
                or any(entry.orig_filename != entry.filename or entry.filename.startswith("/")
                       or "\\" in entry.filename or any(p in ("", ".", "..") for p in entry.filename.rstrip("/").split("/"))
                       for entry in entries)):
            hold("AMBIGUOUS_PACKAGE_MEMBERS")
            return
        if not {"[Content_Types].xml", main}.issubset(index):
            raise BadZipFile("Missing package structure.")
        remaining = MAX_TOTAL

        # Include relationship XML and repeated reads of the same member in the inflation budget.
        def read(entry, limit):
            """Check the central directory before reading and the actual length afterwards."""
            nonlocal remaining
            if entry.file_size > limit or entry.file_size > remaining:
                raise _Limit("PART_SIZE_LIMIT" if entry.file_size > limit else "TOTAL_SIZE_LIMIT")
            if entry.compress_type not in (ZIP_STORED, ZIP_DEFLATED):
                raise _Limit("UNSUPPORTED_COMPRESSION")
            with archive.open(entry) as member:
                payload = member.read(limit + 1)
            if len(payload) != entry.file_size:
                raise BadZipFile("Inconsistent package member.")
            remaining -= len(payload)
            return payload

        types = _xml(read(index["[Content_Types].xml"][1], MAX_XML))
        if types.tag != "{http://schemas.openxmlformats.org/package/2006/content-types}Types":
            hold("PACKAGE_COVERAGE_PARTIAL")
        else:
            expected = "wordprocessingml.document" if fmt == "docx" else "spreadsheetml.sheet"
            content_type = f"application/vnd.openxmlformats-officedocument.{expected}.main+xml"
            if [t.get("ContentType") for t in types if t.get("PartName") == "/" + main] != [content_type]:
                hold("PACKAGE_COVERAGE_PARTIAL")
            if any("macroenabled" in t.get("ContentType", "").lower() for t in types):
                hold("UNEXAMINED_ACTIVE_OR_EMBEDDED_PART")
        claimed = set()
        for part, target, role in _relationships(index, read, main, hold):
            number, entry = index[target]
            payload = read(entry, MAX_PART)
            claimed.add(number)
            yield part, None, _member_type(target, payload, role), payload
        for number, entry in enumerate(entries, 1):
            if number in claimed or entry.is_dir():
                continue
            if "/embeddings/" in entry.filename.lower():
                hold("PACKAGE_COVERAGE_PARTIAL")
                payload = read(entry, MAX_PART)
                yield f"zip:{number}", None, _member_type(entry.filename, payload, None), payload
            elif entry.filename.lower().endswith(".bin"):
                hold("UNEXAMINED_BINARY_PART")
                # A signature is a candidate only. Without a relationship, never infer a filing.
                if entry.file_size <= MAX_PART and read(entry, MAX_PART).startswith(OLE):
                    hold("UNLINKED_OLE_CONTAINER")


# Format hints select a bounded inspection, never a positive native text-reading result.
def _format(name, kind, payload):
    """Prefer explicit message types and recognizable container signatures over a suffix."""
    suffix = name.rpartition(".")[2].lower() if name and "." in name else ""
    if kind == "message/rfc822":
        return "eml"
    if kind in ("application/vnd.ms-outlook", "msg") or suffix == "msg":
        return "msg"
    if payload.startswith(b"%PDF-"):
        return "pdf"
    if payload.startswith(OLE):
        return "ole"
    if kind == "application/vnd.openxmlformats-officedocument.wordprocessingml.document":
        return "docx"
    if kind == "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":
        return "xlsx"
    if suffix in ("pdf", "eml", "docx", "xlsx") or (suffix == "txt" and kind == "application/octet-stream"):
        return suffix
    if kind == "text/plain" and suffix not in ("", "txt"):
        return "unknown"
    return {"text/plain": "txt", "application/pdf": "pdf"}.get(kind, kind)


# Retain only measured metadata while the complete case capture is being identified.
@dataclass(frozen=True, repr=False)
class _Observation:
    occurrence_id: str
    relative: str
    name: str | None
    fmt: str
    size: int | None
    modified: datetime | None
    digest: str | None
    parent: str | None = None
    part: str | None = None
    root: str | None = None
    depth: int = 0
    storage: bool = False


# A stable parent and native part ID identify the occurrence independently of the case snapshot.
def _child(parent, part, name, fmt, payload):
    """Retain the exact outer path and the part's own nullable name, bytes and immediate parent."""
    return _Observation(bronze_reference("part", parent.occurrence_id, part), parent.relative, name, fmt,
                        len(payload), None, sha256(payload).hexdigest(), parent.occurrence_id, part,
                        parent.root or parent.occurrence_id, parent.depth + 1)


# Keep review candidates as separate measured filings, including those inside another attachment.
def _review_flags(name, fmt, size):
    """Classify known exceptions without following links or treating them as exclusions."""
    flags = set()
    literal = (name or "").casefold()
    if (literal in ("thumbs.db", ".ds_store", "desktop.ini") or literal.startswith("~$")
            or literal.endswith(".tmp") or fmt == "tmp"):
        flags.add("SYSTEM_OR_TEMPORARY")
    if literal.endswith((".lnk", ".url", ".website", ".webloc")) or fmt in ("lnk", "url", "website", "webloc"):
        flags.add("EXTERNAL_REFERENCE")
    if size == 0:
        flags.add("EMPTY_FILE")
    return flags


# Project observations before the final capture exists; never invent an intake or review date.
def discover_attachments(root, data):
    """Return measured filings and controlled gaps, not a completeness or processing decision."""
    filings = [root]
    gaps = {}
    remaining = MAX_TOTAL
    deadline = monotonic() + PARSER_SECONDS

    # Each descent resets native MIME numbering but shares the root's entire output budget.
    def visit(parent, fmt, raw, depth, *, office_object=False):
        """Keep successful siblings on gaps; a hard resource stop ends the whole walk."""
        nonlocal remaining

        # Expose only controlled codes, never parser details, file names or message headers.
        def hold(code):
            """Bind an inspection gap to its restricted occurrence."""
            gaps.setdefault(parent.occurrence_id, set()).add(code)

        flags = _review_flags(parent.name, fmt, parent.size)
        if flags and not parent.storage:
            gaps[parent.occurrence_id] = flags
            return
        if parent.storage:
            for code in flags.union(raw["gaps"]):
                hold(code)
            parts = _worker_parts("msg", raw["parts"])
        elif fmt == "eml":
            parts = _mime_parts(raw, hold)
        elif fmt in ("docx", "xlsx"):
            parts = _office_parts(raw, fmt, hold)
        elif fmt in ("msg", "pdf") or (fmt == "ole" and office_object):
            parts = _isolated_parts(fmt, raw, hold, deadline, MAX_PARTS + 1 - len(filings), remaining, depth)
        elif fmt == "txt":
            if (b"\0" in raw or raw.startswith((b"%PDF-", b"PK\x03\x04", OLE))
                    or re.search(rb"(?im)^(mime-version|content-type|content-disposition):", raw)):
                hold("AMBIGUOUS_TEXT")
            return
        else:
            hold("UNEXAMINED_OLE" if fmt == "ole" else "UNEXAMINED_FORMAT")
            return
        try:
            for part, name, kind, payload in parts:
                if depth >= MAX_DEPTH:
                    raise _Limit("DEPTH_LIMIT")
                if len(filings) > MAX_PARTS:
                    raise _Limit("PART_COUNT_LIMIT")
                if name is not None:
                    try:
                        if len(_parts(name)) != 1:
                            raise ValueError("Not a literal filename.")
                    except ValueError:
                        hold("INVALID_PART_NAME")
                        name = None
                if type(payload) is dict and kind == "embedded_message" and fmt == "msg":
                    child = _Observation(bronze_reference("part", parent.occurrence_id, part), parent.relative,
                                         name, "msg", None, None, None, parent.occurrence_id, part,
                                         parent.root or parent.occurrence_id, depth + 1, storage=True)
                else:
                    if len(payload) > MAX_PART or len(payload) > remaining:
                        raise _Limit("PART_SIZE_LIMIT" if len(payload) > MAX_PART else "TOTAL_SIZE_LIMIT")
                    remaining -= len(payload)
                    child = _child(parent, part, name, _format(name, kind, payload), payload)
                filings.append(child)
                visit(child, child.fmt, payload, depth + 1, office_object=fmt in ("docx", "xlsx"))
        except (BadZipFile, ZlibError, MessageError, ET.ParseError, ValueError, LookupError, EOFError, OverflowError,
                RecursionError, NotImplementedError):
            hold("PARSE_FAILED")

    if root.size > MAX_ROOT:
        gaps[root.occurrence_id] = {"ROOT_SIZE_LIMIT"} | _review_flags(root.name, root.fmt, root.size)
    else:
        if type(data) is not bytes or len(data) != root.size:
            raise ValueError("Inconsistent measured root.")
        verify_sha256(data, root.digest)
        try:
            visit(root, root.fmt, data, 0)
        except _Limit as stop:
            gaps.setdefault(root.occurrence_id, set()).add(str(stop))
    return filings, gaps

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Measure, compare and save
# - **Checks:** Compare two scoped listings against an independent mount walk. Recheck file identity, size and modification time at the cutoff. Stop on incomplete enumeration, access changes or uncertain state.
# - **File time:** `SourceModifiedAt` is the UTC listing time (positive Unix milliseconds, or seconds matching the mounted second). If omitted, use the required mount time to microseconds.
# - **Precision:** Require matching milliseconds unless one time is exactly on a whole second. Then require the same second. Neither time may exceed the run start. Both listings and the mounted nanoseconds must stay unchanged.
# - **Time conflict:** A cached mount may be stale. Keep originals frozen and confirm the listing and mount agree before retrying a confirmed no-write failure.
# - **Writes:** Confirm the measured capture in SQL before appending any rows. Append versions, links and then membership. Verify independently before marking the technical attempt successful. Exact replay adds no rows.
# - **Recovery:** Only a confirmed local no-write failure allows the next case. Stop for interrupted tracking or uncertain writes. Never repeat an attempt automatically or erase history.


# CELL ********************

import os
from stat import S_ISREG


class _LocalFileChange(ValueError):
    """A known pre-write observation, never an access, tracking or storage exception."""


class _ConfirmedNoWrite(RuntimeError):
    """Only raised after exact committed terminal and error readback."""


class _InventoryStop(RuntimeError):
    """A controlled stop reason without service diagnostics or case details."""


# Prefer the service timestamp for replay; use the mount only when no time was listed.
def _source_time_ns(listed, mounted_ns):
    """Normalize a validated positive Unix time without guessing units from its digit count."""
    if listed is None:
        return mounted_ns
    # A positive integer cannot match the same mounted second as both seconds and milliseconds.
    if listed == mounted_ns // 1_000_000_000:
        return listed * 1_000_000_000
    return listed * 1_000_000


# Reconcile precision across sources, never between successive reads of the same source.
def mounted_version(info, size, listed, cutoff_ns):
    """Require a regular file, exact length and a usable pre-cutoff UTC modification time."""
    if not S_ISREG(info.st_mode):
        raise ValueError('Unexpected Bronze file.')
    if info.st_size != size:
        raise _LocalFileChange('File size changed before reading')
    ns = getattr(info, 'st_mtime_ns', None)
    if type(ns) is not int or ns <= 0:
        raise _LocalFileChange('File modification time unavailable')
    source_ns = _source_time_ns(listed, ns)
    if ns > cutoff_ns or source_ns > cutoff_ns:
        raise _LocalFileChange('File newer than the cutoff')
    # Only an exact whole-second value permits truncating the other clock to seconds.
    precision = 1_000_000_000 if ns % 1_000_000_000 == 0 or source_ns % 1_000_000_000 == 0 else 1_000_000
    if ns // precision != source_ns // precision:
        raise _LocalFileChange('Listing and mount times differ')
    return ns


# Hash the actual mounted file, not a listing, preview, re-encoded string or Spark binary column.
def bronze_digest(path, size, listed, cutoff_ns, active):
    """Stream every hash. Buffer only one bounded inspection input, never a whole case."""
    location = '/lakehouse/default/' + path
    active()
    if os.path.realpath(location) != location:
        raise PermissionError('Redirected file.')
    digest = sha256()
    inspection = bytearray() if size <= MAX_ROOT else None
    remaining = size
    with open(location, 'rb') as stream:
        before = os.fstat(stream.fileno())
        ns = mounted_version(before, size, listed, cutoff_ns)
        while True:
            active()
            limit = min(1024 * 1024, remaining + 1)
            chunk = stream.read(limit)
            if type(chunk) is not bytes or len(chunk) > min(limit, remaining):
                raise ValueError('Invalid Bronze stream.')
            if not chunk:
                break
            digest.update(chunk)
            if inspection is not None:
                inspection.extend(chunk)
            remaining -= len(chunk)
        after = os.stat(location)
        if not os.path.samestat(before, after) or mounted_version(after, size, listed, cutoff_ns) != ns:
            raise _LocalFileChange('File changed while reading')
        if remaining:
            raise ValueError('Incomplete Bronze stream.')
    return digest.hexdigest(), before, bytes(inspection) if inspection is not None else None


# A second traversal must independently agree with both NotebookUtils enumerations.
def verify_mounted_tree(root, files, folders, check):
    """Never infer a removal from an incomplete or redirected listing."""
    pending, seen, found = [root], {root}, {}
    while pending:
        folder = pending.pop()
        location = "/lakehouse/default/" + folder
        check("list")
        if os.path.realpath(location) != location:
            raise PermissionError("Unexpected mount.")
        with os.scandir(location) as entries:
            for item in entries:
                path = folder + "/" + item.name
                if item.is_symlink() or path in seen or path in found or len(_parts(item.name)) != 1:
                    raise PermissionError("Ambiguous mount entry.")
                if item.is_dir(follow_symlinks=False) and path in folders:
                    seen.add(path)
                    pending.append(path)
                elif item.is_file(follow_symlinks=False) and path in files:
                    found[path] = item.stat(follow_symlinks=False).st_size
                else:
                    raise _LocalFileChange("Originals changed during the scan")
    if seen != folders or found != {path: size for path, (size, _) in files.items()}:
        raise _LocalFileChange("Originals changed during the scan")


# Missing list entries alone are not deletions. Require explicit absence of each former root.
def confirm_removals(root, previous, current, check):
    """Block removal if the literal file is present, redirected or cannot be checked."""
    for key in previous.keys() - current.keys():
        row = previous[key]
        if row.ArtifactType != "file":
            continue
        relative = row.OriginalRelativePath
        if not _parts(relative) or "#" in relative:
            raise ValueError("Unexpected historical path.")
        location = "/lakehouse/default/" + root + "/" + relative
        check("list")
        if os.path.realpath(location) != location:
            raise PermissionError("Redirected former original.")
        try:
            os.stat(location)
        except FileNotFoundError:
            continue
        raise _LocalFileChange("Originals changed during the scan")


# Storage identity comes from the outer version and the ordered native slots, never invented bytes.
def observed_view(case_id, measured, gaps):
    """Build unbound comparison values. Capture and receipt fields are assigned only after measurement."""
    documents, edges = {}, {}
    for item in measured:
        key = item.occurrence_id
        if key in documents:
            raise ValueError("Duplicate occurrence.")
        document = bronze_reference("document", case_id, item.relative) if not item.parent else bronze_reference("document", key)
        if item.storage:
            artifact = "embedded_message"
            version = bronze_reference("storage-version", document, documents[item.root]["DocumentVersionID"])
        else:
            artifact = "attachment" if item.parent else "file"
            version = bronze_reference("version", document, item.digest)
        documents[key] = dict(
            CaseID=case_id, OccurrenceID=key, DocumentID=document,
            DocumentVersionID=version,
            OriginalRelativePath=item.relative, OriginalFileName=item.name, SourceRole="original",
            DocumentStatus="uncertain", ContentHash=item.digest, SizeBytes=item.size, FileFormat=item.fmt,
            ExpectedReader=item.fmt if item.fmt in ("eml", "docx", "xlsx", "pdf") else "unassessed",
            RecordCategory="unassessed", ArtifactType=artifact,
            Classification="unassessed", Sensitivity="restricted", AccessScope="case-restricted",
            Provenance="BronzeOnly-TransferUnverified",
            SourceModifiedAt=item.modified, DocumentDate=None, EffectiveDate=None,
            ContractVersion="2" if item.storage else CONTRACT_VERSION)
        if item.parent:
            edges[key] = dict(CaseID=case_id, ChildOccurrenceID=key,
                ParentOccurrenceID=item.parent, AttachmentID=item.part, RootOccurrenceID=item.root, Depth=item.depth)
    return documents, edges, {key: ";".join(sorted(codes)) for key, codes in gaps.items()}


# A reversal is a new capture in the chain, not a replay of an older non-current snapshot.
def prepare_capture(context, case_id, history, tracker, observation, root, check):
    """Compare all members with the last committed view and resolve exact historical version pointers."""
    previous, (old, old_edges, _) = current_capture(history, context, case_id, tracker)
    docs, edges, gaps = observation
    confirm_removals(root, old, docs, check)
    # A reader outage must not turn a known child of unchanged bytes into a deletion.
    for key, edge in old_edges.items():
        parent = edge.ParentOccurrenceID
        # Two null hashes never establish equality. For storage, the outer version pins its content.
        outer = edge.RootOccurrenceID
        same_root = outer in docs and docs[outer]["DocumentVersionID"] == old[outer].DocumentVersionID
        same_parent = (parent in docs and old[parent].ContentHash is not None
                       and docs[parent]["ContentHash"] == old[parent].ContentHash)
        if same_root or same_parent:
            if (key not in edges or edge_value(edges[key]) != edge_value(edge)
                    or docs[key]["ArtifactType"] != old[key].ArtifactType
                    or docs[key]["ContentHash"] != old[key].ContentHash
                    or docs[key]["SizeBytes"] != old[key].SizeBytes):
                raise _LocalFileChange('Attachment changed under an unchanged parent')
    predecessor = history[2][previous, "header"].PreviousCaptureID if previous else None
    replay = previous is not None and snapshot_id(context, case_id, predecessor, *observation) == previous
    capture = previous if replay else snapshot_id(context, case_id, previous, *observation)
    stamp, prior = tracker.baseline_state(capture)
    receipt = bronze_reference("readback", capture, stamp.isoformat())
    if prior != (receipt if replay else None):
        raise ValueError("Conflicting or missing inventory history.")
    docs = {key: DocumentInventory(**row, EvidenceCaptureID=capture, IntakeReference=receipt,
                                   CapturedAt=stamp, CutoffAt=stamp) for key, row in docs.items()}
    edges = {key: AttachmentHierarchy(**row, EvidenceCaptureID=capture) for key, row in edges.items()}
    for row in docs.values():
        validate_inventory_document(row)
    verify_storage_links(docs, edges)
    view = docs, edges, gaps
    changes = ({}, {}, {}) if replay else additions(history, case_id, capture, previous, *view)
    if any(len(rows) + len(delta) > _HISTORY_LIMIT for rows, delta in zip(history, changes, strict=True)):
        raise ValueError("Insufficient history readback budget.")
    roots, prior_roots = docs.keys() - edges.keys(), old.keys() - old_edges.keys()
    same = sum(document_value(docs[k]) == document_value(old[k]) for k in roots & prior_roots)
    counts = dict(Discovered=len(roots), New=len(roots - prior_roots), Changed=len(roots & prior_roots) - same,
                  Unchanged=same, Removed=len(prior_roots - roots),
                  Duplicates=len(roots) - len({docs[k].ContentHash for k in roots}),
                  Attachments=len(edges), AttachmentGaps=len(gaps),
                  DocumentRows=len(changes[0]), EdgeRows=len(changes[1]), MembershipRows=len(changes[2]))
    return capture, stamp, receipt, replay, view, changes, counts


# Keep the supervised actions independent of the normal discovery entry point.
def supervised_context():
    """Require one direct NonProd session with its existing same-workspace Bronze binding."""
    shared_readiness()
    context = dict(notebookutils.runtime.context)
    require_bronze(context)
    if (inventory_mode(context) != 'interactive' or not context['currentWorkspaceName'].endswith('_NonProd')
            or RUNTIME_LIBRARY != 'vl_gailur_runtime_settings' or 'bronze_host' in globals()
            or 'execution_tracker' in globals()):
        raise PermissionError('Direct supervised session required.')
    for key in ('currentWorkspaceId', 'defaultLakehouseId', 'userId'):
        if not UUID(context[key]).int:
            raise PermissionError('Invalid inventory binding.')
    _execution_reference(context['activityId'], limit=256)
    return context


# Read one validated selection, never discover cases by scanning the parent directory.
def inventory_selection():
    """Keep the configured order, literal text and leading zeros. A malformed list selects nothing."""
    raw = notebookutils.variableLibrary.getLibrary(RUNTIME_LIBRARY).AllowedCaseIDs
    if not allowed_cases(raw):
        raise PermissionError('No valid pilot selection.')
    return tuple(item.strip() for item in raw.split(';'))


# Each selected case has a fresh tracked attempt. Discovery is never used as a receipt.
def persist_originals(case_id, context, selection):
    """Measure one approved Bronze tree and return aggregates only after committed SQL readback."""
    utils, session = notebookutils, spark
    mode = inventory_mode(context)
    if (mode != 'interactive' or type(case_id) is not str or case_id not in selection
            or selection != inventory_selection()):
        raise PermissionError('Not eligible for inventory.')
    targets = history_targets(context)
    identity = _inventory_identity(context)
    retried = False

    # Share one retry across both read-only checks, never across an attempt or a whole case.
    def before_retry(database):
        """Keep the original frozen SQL target and token. Recheck selection and scope around the delay."""
        from time import sleep
        nonlocal retried
        if retried:
            return False
        retried = True
        phase = _inventory_failures.phase
        _inventory_failures.phase = "PreflightRecheck"

        # The same direct activity must still own both the attached lakehouse and the SQL caller.
        def check_preflight():
            """Deny expiry, rebinding or a changed ordered selection before another SQL read."""
            database.require_token()
            if selection != inventory_selection() or database._principal() != context["userId"]:
                raise PermissionError("Preflight scope changed.")
            for live in (supervised_context(), database.runtime.context):
                if inventory_mode(live) != mode or _inventory_identity(live) != identity or history_targets(live) != targets:
                    raise PermissionError("Preflight binding changed.")

        check_preflight()
        sleep(1)
        check_preflight()
        _inventory_failures.phase = "SqlAccessRetry" if phase == "SqlSetup" else "SqlProcedureRetry"
        _inventory_failures.preflight_retries += 1
        return True

    _inventory_failures.phase = "SqlSetup"
    store = notebook_execution_store(utils, mode=mode, inventory_retry=before_retry)
    _inventory_failures.phase = "SqlProcedureCheck"
    store.verify_baseline_support(before_retry=before_retry)

    # Freeze runtime identity while checking configuration before any originals are touched.
    def bound():
        """Fail closed if the user, activity, workspace or default lakehouse changes."""
        store.require_token()
        current = utils.runtime.context
        if (inventory_mode(current) != mode or history_targets(current) != targets
                or any(context[k] != current[k] for k in ('userId', 'activityId', 'currentWorkspaceId', 'defaultLakehouseId'))):
            raise PermissionError('Inventory context changed.')

    _inventory_failures.phase = "ScopeCheck"
    if retried and selection != inventory_selection():
        raise PermissionError("Pilot selection changed.")
    bound()
    attempt = InventoryAttempt(store=store, mode=mode, principal_id=store._principal(),
                               workspace_id=context['currentWorkspaceId'], activity_id=context['activityId'])
    tracker = SqlExecutionTracker(store=store, attempt=attempt, stage='inventory', mode=mode, receipt_ref=None)
    tracker.confirm_attempt(context)
    start = ExecutionRun(execution_id=attempt.execution_id, stage='inventory', mode=mode,
        principal_ref=attempt.principal_id, activity_ref=attempt.activity_id, authorization_ref=None,
        started_at=datetime.now(timezone.utc))
    _inventory_failures.phase = "SqlStart"
    track_execution(tracker, attempt, start)
    _inventory_failures.phase = "Inventory"

    # Check the activity and credential locally between chunks.
    def active():
        """Stop on expiry or a changed direct activity, caller, workspace or lakehouse."""
        bound()
        attempt.require_active()

    # SQL tracks the operation. The underlying services enforce access with this identity.
    def check(action):
        """Stop on a lost reservation or changed selection before persisting or finishing."""
        active()
        if tracker.read_execution(attempt.execution_id) != start:
            raise PermissionError('Inventory reservation changed.')
        if selection != inventory_selection():
            raise PermissionError('Pilot selection changed.')
        active()

    # Validate both raw listings before comparing them: Python equates some floats and ints.
    def listing():
        """Keep the exact service values and distinguish omitted times from invalid ones."""
        files, folders = list_originals(utils, root, attempt, active=lambda: check('list'))
        if any(stamp is not None and (type(stamp) is not int or stamp <= 0) for _, stamp in files.values()):
            raise ValueError('Invalid modification time.')
        return files, folders

    local_reason = None
    stop_reason = 'Originals or table checks failed'
    try:
        root = f'Files/Cases/{case_id}/Original_Documents'
        check_shortcuts(context, root, utils, active, destinations=_LOCATIONS)
        history = read_history(session, targets, case_id, check)
        stop_reason = 'Originals could not be measured safely'
        files, folders = listing()
        measured, mounted, gaps = [], {}, {}
        elapsed = start.started_at - datetime(1970, 1, 1, tzinfo=timezone.utc)
        cutoff_ns = (elapsed.days * 86400 + elapsed.seconds) * 1_000_000_000 + elapsed.microseconds * 1000
        for path, (size, listed) in sorted(files.items()):
            check('open')
            digest, mounted[path], payload = bronze_digest(path, size, listed, cutoff_ns, active)
            ns = _source_time_ns(listed, mounted[path].st_mtime_ns)
            modified = datetime.fromtimestamp(ns // 1_000_000_000, timezone.utc).replace(microsecond=ns // 1000 % 1_000_000)
            relative = path[len(root)+1:]
            name = relative.rsplit("/", 1)[-1]
            fmt = name.rpartition(".")[2].lower() if "." in name else ""
            original = _Observation(bronze_reference("filing", case_id, relative), relative, name,
                                    fmt or "unknown", size, modified, digest)
            filings, issues = discover_attachments(original, payload)
            del payload
            measured.extend(filings)
            gaps.update(issues)
        check_shortcuts(context, root, utils, active, destinations=_LOCATIONS)
        if listing() != (files, folders):
            raise _LocalFileChange('Originals changed during the scan')
        verify_mounted_tree(root, files, folders, check)
        for path, before in mounted.items():
            active()
            after = os.stat('/lakehouse/default/' + path)
            if (not os.path.samestat(before, after)
                    or mounted_version(after, *files[path], cutoff_ns) != before.st_mtime_ns):
                raise _LocalFileChange('Originals changed during the scan')
        check('readback')
        stop_reason = 'Inventory history or pending capture not confirmed'
        observation = observed_view(case_id, measured, gaps)
        capture_id, stamp, receipt, replay, view, changes, counts = prepare_capture(
            context, case_id, history, tracker, observation, root, check)
        key = (case_id, capture_id)
        if not replay:
            check('append')
            if read_history(session, targets, case_id, check) != history:
                raise ValueError('Concurrent change to case history.')
            check('append')
            _inventory_failures.phase = "PendingBind"
            start = tracker.bind_baseline(capture_id, receipt)
            _inventory_failures.phase = "WriteReadback"
            stop_reason = 'Pending capture: write or readback uncertain'
        else:
            _inventory_failures.phase = "ReplayReadback"
            stop_reason = 'Read-only replay could not verify membership and both tables'
        persist_capture(session, targets, history, changes, key, stamp, receipt, view, check)
        check('finish')
    except _LocalFileChange as error:
        if error.args in (('File size changed before reading',), ('File changed while reading',),
                          ('File modification time unavailable',), ('Listing and mount times differ',),
                          ('File newer than the cutoff',), ('Originals changed during the scan',),
                          ('Attachment changed under an unchanged parent',)):
            local_reason = error.args[0]
        outcome = 'TECHNICAL_FAILURE'
    except PermissionError:
        outcome = 'DENIED'
        stop_reason = 'Access, scope or selection changed'
    except (KeyboardInterrupt, EOFError):
        outcome = 'CANCELLED'
        stop_reason = 'Inventory interrupted'
    except (AttributeError, ImportError, LookupError, TypeError, ValueError, RuntimeError, OSError,
            OverflowError, Py4JError, PySparkException):
        outcome = 'TECHNICAL_FAILURE'
    else:
        outcome = 'VALIDATED'
    if outcome != 'VALIDATED':
        # Preserve a lost bind indication: a pending tracker can reject the failure transition itself.
        prior_phase = _inventory_failures.phase
        _inventory_failures.phase = {"PendingBind": "PendingBind", "WriteReadback": "WriteFailureFinish",
                                     "ReplayReadback": "ReplayFailureFinish"}.get(prior_phase, "FailureFinish")
        terminal = track_execution(tracker, attempt, start, outcome=outcome)
        _inventory_failures.phase = prior_phase
        if (local_reason is not None and terminal.status == 'Failed' and terminal.capture_id is None
                and terminal.receipt_ref is None and terminal.failure_code == 'TECHNICAL_FAILURE'
                and selection == inventory_selection()):
            active()
            raise _ConfirmedNoWrite(local_reason)
        raise _InventoryStop(stop_reason)
    _inventory_failures.phase = "ReplayFinish" if replay else "SuccessFinish"
    tracker.finish_baseline(capture_id, receipt)
    _inventory_failures.phase = "Summary"
    return replay, counts, view[2]


# Keep only failed positions in this interactive session. Never serialize the lookup or return IDs.
class _InventoryFailures:
    # Scope in-memory positions to the original direct activity and caller.
    def __init__(self):
        """Keep only controlled phase labels and the existing private position lookup."""
        self.phase = "ScopeCheck"
        self.preflight_retries = 0
        self.identity = None
        self.items = {}
        self.stopped = False

    # Reject stale positions after identity changes or removal from the active list.
    def resolve(self, position):
        """Locate the frozen text ID privately, not by indexing the new selection."""
        context = supervised_context()
        if type(position) is not int or position not in self.items or self.identity != _inventory_identity(context):
            raise PermissionError('Failure position unavailable.')
        selection = inventory_selection()
        case_id = self.items[position]
        if case_id not in selection:
            raise PermissionError('Case requires review.')
        return selection.index(case_id) + 1


_inventory_failures = _InventoryFailures()


# Do not retain a runtime object or credential in the failed-case index.
def _inventory_identity(context):
    """Capture only the identity fields required to reject a changed session."""
    return tuple(context[k] for k in ('userId', 'activityId', 'currentWorkspaceId', 'defaultLakehouseId'))


# Only the current position is safe to show in a saved output.
def locate_inventory_failure(position):
    """Return a one-based position in the active authorized view, never the underlying ID."""
    try:
        return _inventory_failures.resolve(position)
    except (AttributeError, ImportError, LookupError, NameError, TypeError, ValueError, RuntimeError, OSError,
            OverflowError, PySparkException, Py4JError, EOFError, KeyboardInterrupt):
        failure = RuntimeError('Position unavailable. Check the original session and current selection.')
    raise failure from None



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Run and review the result
# - **Cases:** One final summary reports `Total`, `Saved`, `Replayed`, `Failed`, `NeedsReconciliation` and `NotAttempted` as integer counts. Incomplete runs raise a controlled error after the summary.
# - **Originals:** `Discovered`, `New`, `Changed`, `Unchanged`, `Removed` and `Duplicates` count roots in confirmed cases. Duplicate counts are extra equal-content paths within each case.
# - **Attachments:** `Attachments` counts observed parts including embedded message parents. `AttachmentGaps` counts affected filings. `AttachmentGapReasons` groups unresolved checks by code; a filing may have several. `AttachmentReview` groups affected filings by action, not missing documents. `DocumentRows`, `EdgeRows` and `MembershipRows` count new physical rows. Inventory success is not completeness.
# - **History:** Review gaps only for the confirmed capture membership. Its document and edge pointers can refer to older physical rows. Do not combine historical reasons or interpret zero new rows as zero attachments.
# - **Stopped case:** `Phase` is a text checkpoint, not a cause or proof of a commit. `SqlSetup` includes driver, metadata, identity, connection and access checks. `SqlStart`, `PendingBind` and finish phases include acknowledgement and verification. A failure finish can follow partial writes. Zero confirmed totals do not mean zero writes.
# - **Retry count:** `PreflightRetries` is an integer across the selection, omitted when zero. `PreflightRecheck`, `SqlAccessRetry` and `SqlProcedureRetry` are before start. From `SqlStart` onward an attempt may have been recorded. A stop still requires reconciliation, never an automatic rerun.
# - **Failures:** Positions start at one in the requested order. Review only the latest run privately. After correcting a confirmed no-write failure, enter the exact case text and run again. Never retry by position or retry an uncertain write.


# CELL ********************

# Keep the raw reason in membership. Never use a review suggestion as an exclusion or grant.
def _review_action(code):
    """Group controlled gap codes by the next review, not by inferred evidence."""
    if code in ("EXTERNAL_REFERENCE", "SYSTEM_OR_TEMPORARY", "EMPTY_FILE"):
        return {"EXTERNAL_REFERENCE": "CustodianLinkReview", "SYSTEM_OR_TEMPORARY": "ClassifyFiling",
                "EMPTY_FILE": "ConfirmOriginal"}[code]
    if code.endswith(("_LIMIT", "_TIMEOUT")):
        return "ReviewResourceLimit"
    if code in ("PARSE_FAILED", "ENCRYPTED", "ENCRYPTED_OR_LEGACY", "MSG_ATTACHMENT_MISMATCH"):
        return "VerifyReadableOriginal"
    if "MSG" in code:
        return "ReviewOutlookStorage"
    if "PDF" in code:
        return "ReviewPdfContainer"
    if "OLE" in code or code == "UNEXAMINED_BINARY_PART":
        return "ReviewOfficeObject"
    return "ReviewFormatOrStructure"


# Both interactive selections use exactly the same SQL, byte measurement and storage path.
def interactive_inventory(value):
    """Print one sanitized summary. A committed inventory with coverage gaps is not a reader success."""
    global _inventory_failures
    _inventory_failures = _InventoryFailures()
    result = dict(Total=0, Saved=0, Replayed=0, Failed=0, NeedsReconciliation=0, NotAttempted=0,
                  Discovered=0, New=0, Changed=0, Unchanged=0, Removed=0, Duplicates=0, Attachments=0,
                  AttachmentGaps=0, DocumentRows=0, EdgeRows=0, MembershipRows=0,
                  SourceTransfer="Unverified", Sealed=False)
    failures = []
    gap_counts = {}
    actions = {}
    position = None
    try:
        context = supervised_context()
        selection = inventory_selection()
        if type(value) is not str or (value != "ALL" and value not in selection):
            raise PermissionError("Not eligible.")
        requested = selection if value == "ALL" else (value,)
        _inventory_failures.identity = _inventory_identity(context)
        result["Total"] = result["NotAttempted"] = len(requested)
        for position, case_id in enumerate(requested, 1):
            result["NotAttempted"] -= 1
            _inventory_failures.phase = "ScopeCheck"
            try:
                replay, changes, gaps = persist_originals(case_id, context, selection)
            except _ConfirmedNoWrite as error:
                result["Failed"] += 1
                action = ("Verify attachment readers before rerunning by CaseID"
                          if error.args[0] == "Attachment changed under an unchanged parent"
                          else "Check files and rerun by CaseID")
                failures.append({"Position": position, "Reason": error.args[0], "Action": action})
                _inventory_failures.items[position] = case_id
                continue
            for name, count in changes.items():
                result[name] += count
            for reasons in gaps.values():
                for code in reasons.split(";"):
                    gap_counts[code] = gap_counts.get(code, 0) + 1
                for action in {_review_action(code) for code in reasons.split(";")}:
                    actions[action] = actions.get(action, 0) + 1
            result["Replayed" if replay else "Saved"] += 1
    except (AttributeError, ImportError, LookupError, NameError, TypeError, ValueError, RuntimeError, OSError,
            OverflowError, PySparkException, Py4JError, EOFError, KeyboardInterrupt) as error:
        _inventory_failures.stopped = True
        if position is None:
            failures.append({"Reason": "Session or selection unavailable", "Action": "Check scope before starting"})
        else:
            result["NeedsReconciliation"] += 1
            _inventory_failures.items[position] = case_id
            reason = error.args[0] if type(error) is _InventoryStop else "Scope or SQL tracking not confirmed"
            failures.append({"Position": position, "Phase": _inventory_failures.phase, "Reason": reason,
                             "Action": "Stop and reconcile before continuing"})
    result["Status"] = "Stopped" if _inventory_failures.stopped else ("Incomplete" if failures else "InventorySaved")
    if _inventory_failures.preflight_retries:
        result["PreflightRetries"] = _inventory_failures.preflight_retries
    result["AttachmentCoverage"] = ("Incomplete" if result["AttachmentGaps"] or failures
                                    else "Examined" if result["Discovered"] else "NoOriginals")
    if gap_counts:
        result["AttachmentGapReasons"] = dict(sorted(gap_counts.items()))
        result["AttachmentReview"] = dict(sorted(actions.items()))
    if failures:
        result["Failures"] = failures
    print(json.dumps(result))
    if failures:
        raise RuntimeError("Inventory incomplete. Review the final summary before taking action.")


# Normal Run all is the only router. No temporary cells and no interactive discovery fall-through.
def run_inventory():
    """Keep blank readiness inert and pipeline discovery separate from interactive persistence."""
    try:
        shared_readiness()
        context = notebookutils.runtime.context if "notebookutils" in globals() else None
        mode = inventory_mode(context) if "notebookutils" in globals() else "offline"
        if "bronze_host" in globals() or "execution_tracker" in globals():
            raise PermissionError("Unexpected tracking or writer binding.")
        if type(CaseID) is str and CaseID == "" and mode != "pipeline":
            return mode, None
        if mode == "interactive":
            return mode, None
        if mode == "pipeline" and type(CaseID) is str and CaseID.isascii() and CaseID.isdigit():
            require_bronze(context)
            _execution_reference(context["activityId"], limit=256)
            tracker = notebook_discovery_tracker(notebookutils, mode=mode)
            return mode, discover_originals(CaseID, context, notebookutils, tracker)
        failure = RuntimeError("Inventory stopped. Pipeline discovery requires a single numeric text case.")
    except (AttributeError, ImportError, LookupError, NameError, TypeError, ValueError, RuntimeError, OSError,
            OverflowError, PySparkException, Py4JError, KeyboardInterrupt):
        failure = RuntimeError("Inventory stopped. Reconcile the original attempt before retrying.")
    raise failure from None


_inventory_mode, _inventory_status = run_inventory()
if _inventory_mode == "pipeline":
    notebookutils.notebook.exit(_inventory_status)
elif type(CaseID) is str and CaseID == "":
    print("Inventory definitions loaded. No storage or case checked.")
else:
    interactive_inventory(CaseID)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
