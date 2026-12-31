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
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_gailur_bronze_inventory
# List one case's Bronze originals by default. Only a separately authorized inventory run reads bytes and saves a baseline.
# - **Manual:** Enter a publicly cleared pilot ID in `CaseID` below, in quotes. Keep leading zeros. Fabric may retain edits and run history. Restore `""` after use.
# - **Pipeline:** Supply the same text `CaseID` for discovery only. Blank IDs and pipeline inventory writes are rejected.
# - **Readiness:** Leave `CaseID` blank in an unbound interactive session to check the shared definitions without contacting storage.
# - **Discovery:** Check `AllowedCaseIDs` and use the executing identity's Fabric permissions. Record the technical attempt in SQL without another prompt or parameter.
# - **Inventory:** Only an explicit supervised interactive call reads file bytes and writes a Bronze baseline. Run all never invokes either inventory action. Blank `CaseID` never selects all cases.
# - **Limits:** No source transfer proof, attachment parsing, text extraction, OCR or processing approval. A failed inventory run never falls back to discovery.

# PARAMETERS CELL ********************

# nb_gailur_bronze_inventory | Enter a cleared pilot ID here or let the pipeline supply it.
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

# ## Read Bronze metadata and track the attempt in SQL
# - **Scope:** List only `Original_Documents` and its subfolders for the approved case in the attached Bronze lakehouse. Templates and shared policies are outside this scan.
# - **Project setup:** Attach `dlh_gailur_bronze` in this workspace. Keep pilot IDs in the active Variable Library. NotebookUtils supplies a short-lived SQL token for the executing identity. Never enter a credential or endpoint as a parameter.
# - **SQL target:** Read the current workspace's SQL database metadata with SemPy. Require one exact `sqldb_gailur_operations` item and validate its transactional host and catalog before requesting the SQL token. Stop on missing access, ambiguity or incomplete results.
# - **Automatic tracking:** Confirm a fresh `ExecutionRuns` start before checking eligibility or listing. Recheck the committed result. A failed or rejected finish also records one controlled error in `ExecutionLog`. Success confirms technical completion only.
# - **Recovery:** If authentication times out or an acknowledgement is uncertain, stop and reconcile the attempt. Discard the session; never replay a write or switch identity.
# - **Shortcut check:** After eligibility, use the current identity's NotebookUtils Fabric token to read every page of shortcut metadata for the attached lakehouse. Stop before listing if a page is unavailable or a shortcut intersects the case folder. OneLake still enforces access.
# - **Stop** if tracking is unavailable, access is denied or a shortcut could redirect the selected tree. Do not request wider permissions or switch identities.
# - **PDFs:** Keep the reported path, size and available modification time in memory. A `.pdf` name does not prove readable text, scanned pages or a valid document.
# - **Result:** Display JSON text for manual runs or return it to the pipeline. `Status` is `Unverified`. `Files`, `Subfolders`, `Bytes` and `PdfNames` are integer totals. No file is sent to Document Intelligence.
# - **Not verified:** A listing cannot establish checksums, embedded attachments or source completeness. It cannot be used as a verified write receipt.
# - **Later review:** Check text page by page during extraction. If a material page is unreadable or scanned, hold it for approved OCR and review. Never treat it as empty evidence.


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

# ## Separate inventory operation: confirm the two table definitions
# - **DocumentInventory:** One retained original or part per case, capture and occurrence. Preserve exact paths, versions, checksums and reader metadata.
# - **AttachmentHierarchy:** One link per child in the same capture. Keep the immediate parent, original root, native attachment ID and depth.
# - **Storage:** Require the existing managed Delta pair in the attached `dlh_gailur_bronze`. Spark resolves the logical names to `Tables/dbo/documentinventory` and `Tables/dbo/attachmenthierarchy` exactly.
# - **Types:** Keep identifiers as text and timestamps as UTC instants. Only the original filename, source modification time and two document dates can be null.
# - **Stop** if either table is absent, a definition differs or a location is uncertain. This pilot never creates, replaces or repairs a table.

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
    selected = frame.where((frame["CaseID"] == case_id) & (frame["EvidenceCaptureID"] == capture_id))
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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Save a Bronze-only baseline
# - **One case:** Load the definitions through this section in an authorized NonProd interactive session. Call `run_supervised_inventory()` in a temporary cell. It uses the top text `CaseID` and rejects a blank value.
# - **All eligible cases:** Explicitly call `run_all_eligible_inventory()` instead. It takes no inputs, ignores `CaseID` and processes only the validated active `AllowedCaseIDs` in order. Never save either call in the notebook.
# - **Before starting:** Confirm the intended workspace, current direct identity, stable originals and existing OneLake and Delta permissions. Eligibility limits the selection; it does not grant access.
# - **Tracking:** Confirm SQL start before listing originals. Commit a new capture as pending before append. An unchanged replay verifies both projections and the prior receipt without reserving a write.
# - **Scope:** Recheck eligibility before listing, opening and writing. Read only frozen originals under `Files/Cases/<CaseID>/Original_Documents`. Require a stable mount modification time at or before cutoff and agreement with any listing time. Store SHA-256 and metadata, never file bodies.
# - **Save:** Append a new snapshot to `DocumentInventory` for changed paths, versions or removals. Keep older captures. A fully empty snapshot has a SQL receipt and no file rows.
# - **Attachments:** No parts are examined. Check `AttachmentHierarchy` for the same capture but never infer links, copy prior edges or interpret an empty set as proof of no attachments.
# - **Failure:** Continue only for a known local file change before writing, after SQL confirms the failed attempt, no pending capture and one error. Stop on any uncertainty. A failed pending capture holds further writes for reconciliation.
# - **Result:** One case returns JSON text with `Status` (Saved or Unchanged), integer `Files`, `Bytes`, `DuplicateFiles` and explicit transfer and attachment limits. `Sealed` is always false.
# - **Summary:** The batch prints one final `Total`, `Saved`, `Unchanged`, `Failed`, `NeedsReconciliation` and `NotAttempted` count set. An incomplete batch raises an error after reporting. Failure positions start at one in the original selection.
# - **Identify:** For the latest batch only, `locate_inventory_failure(position)` returns the current one-based position in the authorized settings view. Confirm the exact case privately before another batch replaces the index. Never use an old position or display the ID in output.
# - **Rerun:** After correcting a confirmed no-write failure, enter the checked text `CaseID`, run the parameter cell and explicitly call `run_supervised_inventory()`. Never retry an uncertain write. Clear edits and discard the session afterwards.

# CELL ********************

import os
from stat import S_ISREG


class _LocalFileChange(ValueError):
    """A known pre-write observation, never an access, tracking or storage exception."""


class _ConfirmedNoWrite(RuntimeError):
    """Only raised after exact committed terminal and error readback."""


class _InventoryStop(RuntimeError):
    """A controlled stop reason without service diagnostics or case details."""


# Compare the mounted version even if the directory service omitted its modification time.
def mounted_version(info, size, millis, cutoff_ns):
    """Require a regular file, exact length and a usable pre-cutoff UTC modification time."""
    if not S_ISREG(info.st_mode):
        raise ValueError('Unexpected Bronze file.')
    if info.st_size != size:
        raise _LocalFileChange('File size changed before reading')
    ns = getattr(info, 'st_mtime_ns', None)
    if type(ns) is not int or ns <= 0:
        raise _LocalFileChange('File modification time unavailable')
    if ns > cutoff_ns or (millis is not None and millis * 1000000 > cutoff_ns):
        raise _LocalFileChange('File newer than the cutoff')
    if millis is not None and ns // 1000000 != millis:
        raise _LocalFileChange('Listing and mount times differ')
    return ns


# Hash the actual mounted file, not a listing, preview, re-encoded string or Spark binary column.
def bronze_digest(path, size, millis, cutoff_ns, active):
    """Return the digest and measured version after checking the pinned length and EOF."""
    location = '/lakehouse/default/' + path
    active()
    if os.path.realpath(location) != location:
        raise PermissionError('Redirected file.')
    digest = sha256()
    remaining = size
    with open(location, 'rb') as stream:
        before = os.fstat(stream.fileno())
        ns = mounted_version(before, size, millis, cutoff_ns)
        while True:
            active()
            limit = min(1024 * 1024, remaining + 1)
            chunk = stream.read(limit)
            if type(chunk) is not bytes or len(chunk) > min(limit, remaining):
                raise ValueError('Invalid Bronze stream.')
            if not chunk:
                break
            digest.update(chunk)
            remaining -= len(chunk)
        after = os.stat(location)
        if not os.path.samestat(before, after) or mounted_version(after, size, millis, cutoff_ns) != ns:
            raise _LocalFileChange('File changed while reading')
        if remaining:
            raise ValueError('Incomplete Bronze stream.')
    return digest.hexdigest(), before


# Build one restricted root filing per path without inventing source facts or reader results.
def baseline_document(key, stamp, receipt, relative, size, modified, digest):
    """Project a measured Bronze file. The format is a filename hint, not a parsing result."""
    case_id, capture_id = key
    name = relative.rsplit('/', 1)[-1]
    document = bronze_reference('document', case_id, relative)
    suffix = name.rpartition('.')[2].lower() if '.' in name else ''
    return DocumentInventory(
        CaseID=case_id, EvidenceCaptureID=capture_id, OccurrenceID=bronze_reference('filing', case_id, relative),
        DocumentID=document, DocumentVersionID=bronze_reference('version', document, digest),
        OriginalRelativePath=relative, OriginalFileName=name, SourceRole='original', DocumentStatus='uncertain',
        ContentHash=digest, SizeBytes=size, FileFormat=suffix or 'unknown', ExpectedReader='unassessed',
        RecordCategory='unassessed', ArtifactType='file', Classification='unassessed', Sensitivity='restricted',
        AccessScope='case-restricted', Provenance='BronzeOnly-TransferUnverified-AttachmentsUnexamined',
        IntakeReference=receipt, CapturedAt=stamp, CutoffAt=stamp, SourceModifiedAt=modified,
        DocumentDate=None, EffectiveDate=None, ContractVersion=CONTRACT_VERSION)


# Spark catalog resolution is case-insensitive here; the physical OneLake paths are not.
def check_inventory_pair(session, targets, destinations, check, *, key=None, count=0):
    """Check both physical locations and schemas, reading keyed rows only after hashing."""
    from delta.tables import DeltaTable
    check('readback')
    if session.conf.get('spark.databricks.delta.schema.autoMerge.enabled', 'false') != 'false':
        raise ValueError('Disable schema merging.')
    if not all(session.catalog.tableExists(name) is True for name in targets):
        raise ValueError('Incomplete inventory installation.')
    pair = []
    kinds = (DocumentInventory, AttachmentHierarchy)
    for name, destination, kind, limit in zip(targets, destinations, kinds, (count, 0), strict=True):
        check('readback')
        session.catalog.refreshTable(name)
        location, = DeltaTable.forName(session, name).detail().select('location').limit(2).collect()
        check_entry_path(notebookutils, location['location'], destination)
        schema = inventory_schema(kind)
        if key is None:
            inventory_table(session, DeltaTable, name, schema)
        else:
            pair.append(inventory_rows(session, DeltaTable, name, schema, kind, key, limit))
    return tuple(pair)


# Keep the case and capture predicates on both independent Delta reads, including empty snapshots.
def save_baseline(session, targets, destinations, key, documents, replay, check):
    """Write only new root rows. Refuse a partial installation, orphan rows or missing replay data."""
    from delta.tables import DeltaTable
    # Independent catalog refreshes protect against stale DataFrames and positional schema drift.
    def verify(expected):
        """Reject extra edges, duplicate roots and any difference in a persisted field."""
        pair = check_inventory_pair(session, targets, destinations, check, key=key, count=len(expected))
        verify_inventory_pair(expected, (), *pair)

    if not replay:
        verify(())
        if documents:
            schema = inventory_schema(DocumentInventory)
            rows = [tuple(getattr(d, column) for column in schema.names) for d in documents]
            frame = session.createDataFrame(rows, schema, verifySchema=True)
            inventory_table(session, DeltaTable, targets[0], schema)
            check('append')
            frame.write.mode('append').insertInto(targets[0], overwrite=False)
    verify(documents)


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
    schema_name = 'dbo'
    targets = inventory_targets(context, schema_name)
    destinations = ('Tables/dbo/documentinventory', 'Tables/dbo/attachmenthierarchy')
    store = notebook_execution_store(utils, mode=mode)
    store.verify_baseline_support()

    # Freeze runtime identity while checking configuration before any originals are touched.
    def bound():
        """Fail closed if the user, activity, workspace or default lakehouse changes."""
        store.require_token()
        current = utils.runtime.context
        if (inventory_mode(current) != mode or inventory_targets(current, schema_name) != targets
                or any(context[k] != current[k] for k in ('userId', 'activityId', 'currentWorkspaceId', 'defaultLakehouseId'))):
            raise PermissionError('Inventory context changed.')

    bound()
    attempt = InventoryAttempt(store=store, mode=mode, principal_id=store._principal(),
                               workspace_id=context['currentWorkspaceId'], activity_id=context['activityId'])
    tracker = SqlExecutionTracker(store=store, attempt=attempt, stage='inventory', mode=mode, receipt_ref=None)
    tracker.confirm_attempt(context)
    start = ExecutionRun(execution_id=attempt.execution_id, stage='inventory', mode=mode,
        principal_ref=attempt.principal_id, activity_ref=attempt.activity_id, authorization_ref=None,
        started_at=datetime.now(timezone.utc))
    lake = context['defaultLakehouseId']
    track_execution(tracker, attempt, start)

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

    local_reason = None
    stop_reason = 'Originals or table checks failed'
    try:
        root = f'Files/Cases/{case_id}/Original_Documents'
        check_shortcuts(context, root, utils, active, destinations=destinations)
        check_inventory_pair(session, targets, destinations, check)
        stop_reason = 'Originals could not be measured safely'
        files, folders = list_originals(utils, root, attempt, active=lambda: check('list'))
        measured, mounted = [], {}
        cutoff_ns = int(start.started_at.timestamp()) * 1000000000 + start.started_at.microsecond * 1000
        for path, (size, millis) in sorted(files.items()):
            if millis is not None and (type(millis) is not int or millis < 0):
                raise ValueError('Invalid modification time.')
            check('open')
            digest, mounted[path] = bronze_digest(path, size, millis, cutoff_ns, active)
            ns = mounted[path].st_mtime_ns if millis is None else millis * 1000000
            modified = datetime.fromtimestamp(ns // 1000000000, timezone.utc).replace(microsecond=ns // 1000 % 1000000)
            measured.append((path[len(root)+1:], size, modified, digest))
        check_shortcuts(context, root, utils, active, destinations=destinations)
        if list_originals(utils, root, attempt, active=lambda: check('list')) != (files, folders):
            raise _LocalFileChange('Originals changed during the scan')
        for path, before in mounted.items():
            active()
            after = os.stat('/lakehouse/default/' + path)
            if (not os.path.samestat(before, after)
                    or mounted_version(after, *files[path], cutoff_ns) != before.st_mtime_ns):
                raise _LocalFileChange('Originals changed during the scan')
        check('readback')
        versions = [bronze_reference('file', path, str(size), str(modified), digest)
                    for path, size, modified, digest in measured]
        capture_id = bronze_reference('bronze', attempt.workspace_id, lake, case_id, *versions)
        stop_reason = 'Inventory history or pending capture not confirmed'
        stamp, prior = tracker.baseline_state(capture_id)
        receipt = bronze_reference('readback', capture_id, stamp.isoformat())
        if prior is not None and prior != receipt:
            raise ValueError('Conflicting inventory receipt.')
        key = (case_id, capture_id)
        documents = tuple(baseline_document(key, stamp, receipt, *item) for item in measured)
        if prior is None:
            check('append')
            start = tracker.bind_baseline(capture_id, receipt)
            stop_reason = 'Pending capture: write or readback uncertain'
        else:
            stop_reason = 'Read-only replay could not verify both tables'
        save_baseline(session, targets, destinations, key, documents, prior is not None, check)
        check('finish')
    except _LocalFileChange as error:
        if error.args in (('File size changed before reading',), ('File changed while reading',),
                          ('File modification time unavailable',), ('Listing and mount times differ',),
                          ('File newer than the cutoff',), ('Originals changed during the scan',)):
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
        terminal = track_execution(tracker, attempt, start, outcome=outcome)
        if (local_reason is not None and terminal.status == 'Failed' and terminal.capture_id is None
                and terminal.receipt_ref is None and terminal.failure_code == 'TECHNICAL_FAILURE'
                and selection == inventory_selection()):
            active()
            raise _ConfirmedNoWrite(local_reason)
        raise _InventoryStop(stop_reason)
    tracker.finish_baseline(capture_id, receipt)
    return {'Status': 'Unchanged' if prior else 'Saved', 'Files': len(documents),
            'Bytes': sum(d.SizeBytes for d in documents),
            'DuplicateFiles': len(documents) - len({d.ContentHash for d in documents}),
            'SourceTransfer': 'Unverified', 'Attachments': 'Unexamined', 'Sealed': False}


# This explicit interactive operation is never invoked by Run all or by discovery.
def run_supervised_inventory():
    """Use the current text CaseID and return only a confirmed aggregate, never a grant or raw error."""
    try:
        context = supervised_context()
        return json.dumps(persist_originals(CaseID, context, inventory_selection()))
    except _ConfirmedNoWrite:
        failure = RuntimeError('Inventory stopped before writing. Check that the originals are stable before rerunning.')
    except (AttributeError, ImportError, LookupError, NameError, TypeError, ValueError, RuntimeError, OSError,
            OverflowError, PySparkException, Py4JError, EOFError, KeyboardInterrupt):
        failure = RuntimeError('Inventory stopped. Check the scope and reconcile any attempt before retrying.')
    raise failure from None


# Keep only failed positions in this interactive session. Never serialize the lookup or return IDs.
class _InventoryFailures:
    # Scope in-memory positions to the original direct activity and caller.
    def __init__(self):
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


# Explicit interactive action only. Never interpret a blank parameter as a batch request.
def run_all_eligible_inventory():
    """Print one balanced summary. Only independently confirmed case-local failures may continue."""
    global _inventory_failures
    _inventory_failures = _InventoryFailures()
    counts = {'Total': 0, 'Saved': 0, 'Unchanged': 0, 'Failed': 0, 'NeedsReconciliation': 0,
              'NotAttempted': 0, 'SourceTransfer': 'Unverified', 'Attachments': 'Unexamined', 'Sealed': False}
    failures = []
    position = None
    try:
        context = supervised_context()
        selection = inventory_selection()
        _inventory_failures.identity = _inventory_identity(context)
        counts['Total'] = counts['NotAttempted'] = len(selection)
        for position, case_id in enumerate(selection, 1):
            counts['NotAttempted'] -= 1
            try:
                result = persist_originals(case_id, context, selection)
            except _ConfirmedNoWrite as error:
                counts['Failed'] += 1
                failures.append({'Position': position, 'Reason': error.args[0], 'Action': 'Check files and rerun by CaseID'})
                _inventory_failures.items[position] = case_id
                continue
            status = result['Status']
            if status not in ('Saved', 'Unchanged'):
                raise RuntimeError('Unconfirmed inventory result.')
            counts[status] += 1
    except (AttributeError, ImportError, LookupError, NameError, TypeError, ValueError, RuntimeError, OSError,
            OverflowError, PySparkException, Py4JError, EOFError, KeyboardInterrupt) as error:
        _inventory_failures.stopped = True
        if position is None:
            failures.append({'Reason': 'Session or selection unavailable', 'Action': 'Check scope before starting'})
        else:
            counts['NeedsReconciliation'] += 1
            _inventory_failures.items[position] = case_id
            reason = error.args[0] if type(error) is _InventoryStop else 'Scope or SQL tracking not confirmed'
            failures.append({'Position': position, 'Reason': reason,
                             'Action': 'Stop and reconcile before continuing'})
    counts['Status'] = 'Stopped' if _inventory_failures.stopped else ('Incomplete' if failures else 'Complete')
    if failures:
        counts['Failures'] = failures
    print(json.dumps(counts))
    if failures:
        raise RuntimeError('Inventory incomplete. Review the summary before taking action.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Run metadata discovery or stop safely
# - **Before running:** Require SemPy, requests, pyodbc and ODBC Driver 18 for SQL Server. SQL must confirm the same caller, database and both procedure permissions. A missing or expiring token stops discovery. There is no alternate login.
# - **Stop** after a denial, timeout, cancellation or uncertain acknowledgement. Reconcile the original attempt before any manual recovery. Never retry automatically.
# - **Discovery only:** `ChecksumsVerified`, `AttachmentsVerified` and `CompletenessVerified` are always false. This summary is not a capture, a processing decision or a write receipt.

# CELL ********************

# Return only a controlled status; do not expose capture metadata or service errors.
def run_inventory():
    """Check readiness or list metadata under a fresh technical attempt. Never fall back to a writer."""
    try:
        shared_readiness()
        context = notebookutils.runtime.context if "notebookutils" in globals() else None
        mode = inventory_mode(context) if "notebookutils" in globals() else "offline"
        if "bronze_host" in globals() or "execution_tracker" in globals():
            raise PermissionError("Unexpected tracking or writer binding.")
        if type(CaseID) is str and CaseID == "" and mode != "pipeline":
            return mode, None
        if mode == "offline" or type(CaseID) is not str or not CaseID.isascii() or not CaseID.isdigit():
            failure = RuntimeError("Inventory stopped. A direct run and a text CaseID of ASCII digits are required.")
        else:
            require_bronze(context)
            _execution_reference(context["activityId"], limit=256)
            tracker = notebook_discovery_tracker(notebookutils, mode=mode)
            return mode, discover_originals(CaseID, context, notebookutils, tracker)
    except (AttributeError, ImportError, LookupError, NameError, TypeError, ValueError, RuntimeError, OSError,
            OverflowError, PySparkException, Py4JError, KeyboardInterrupt):
        failure = RuntimeError("Inventory stopped. Reconcile the original attempt before retrying.")
    raise failure from None


_inventory_mode, _inventory_status = run_inventory()
if _inventory_status is None:
    print("Inventory definitions loaded. No storage or case checked.")
elif _inventory_mode == "interactive":
    print(_inventory_status)
else:
    notebookutils.notebook.exit(_inventory_status)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
