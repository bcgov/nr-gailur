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
# Check which files are in one case's Bronze folder without opening the documents.
# - **Manual:** Enter a publicly cleared pilot ID in `CaseID` below, in quotes. Keep leading zeros. Fabric may retain edits and run history. Restore `""` after use.
# - **Pipeline:** A Fabric pipeline runs this notebook automatically and supplies the same `CaseID` as text. A blank pipeline ID stops the run.
# - **Readiness:** Leave `CaseID` blank in an unbound interactive session to check the shared definitions without contacting storage.
# - **Discovery:** Check `AllowedCaseIDs` and use the executing identity's Fabric permissions. Record the technical attempt in SQL without another prompt or parameter.
# - **Limits:** Do not open documents, parse embedded attachments or perform OCR. This notebook never creates or populates the `DocumentInventory` or `AttachmentHierarchy` Delta tables.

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
def check_shortcuts(context, root, utils, attempt):
    """Check all shortcut metadata on the attached item, including ancestors of the selected tree."""
    from concurrent.futures import ThreadPoolExecutor
    import requests

    workspace = UUID(context["currentWorkspaceId"])
    lake = UUID(context["defaultLakehouseId"])
    if not workspace.int or not lake.int:
        raise ValueError("Invalid lakehouse binding.")
    endpoint = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace}/items/{lake}/shortcuts"
    selected = tuple(root.casefold().split("/"))

    # The same lakehouse must remain attached through the last page.
    def check_binding():
        """Stop if the activity or the attached item changed while waiting."""
        attempt.require_active()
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
            if path[:len(selected)] == selected or selected[:len(path)] == path:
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
def list_originals(utils, root, attempt):
    """Collect only metadata and reject ambiguous paths or missing byte counts."""
    pending = [root]
    folders = {root}
    files = {}
    while pending:
        folder = pending.pop()
        attempt.require_active()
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
    attempt.require_active()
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
        check_shortcuts(context, root, utils, attempt)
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

# ## Run or stop safely
# - **Before running:** Require SemPy, requests, pyodbc and ODBC Driver 18 for SQL Server. SQL must confirm the same caller, database and both procedure permissions. A missing or expiring token stops discovery. There is no alternate login.
# - **Stop** after a denial, timeout, cancellation or uncertain acknowledgement. Reconcile the original attempt before any manual recovery. Never retry automatically.
# - **Verification:** `ChecksumsVerified`, `AttachmentsVerified` and `CompletenessVerified` are always false. This summary is not a capture, a processing decision or a write receipt.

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
